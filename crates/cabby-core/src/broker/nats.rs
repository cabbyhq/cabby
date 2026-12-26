//! The NATS JetStream broker (upstream `broker/nats.go`).
//!
//! History lives in one JetStream stream per broadcast stream (`_ac_<stream>`),
//! whose sequence numbers are the stream offsets; every subscribed stream has a
//! consumer copying its messages into a node-local [`Memory`] broker, which
//! answers history queries. Sessions are cached in a JetStream key-value
//! bucket (`_anycable_`, TTL = sessions TTL) and the epoch is shared through
//! another bucket (`_anycable_epoch_`) and watched for changes. The latest
//! remote disconnect of each identifiers (D-084) is kept in a third bucket
//! (`_cabby_revocations_`, TTL = sessions TTL + 30 s), under the SHA-256 of
//! the identifiers (hex). TTLs are enforced by the NATS server on its own
//! clock.
//!
//! JetStream is initialized in the background after [`Broker::start`]
//! (upstream waits for a JetStream cluster to become ready); operations that
//! need it wait up to [`JETSTREAM_READY_TIMEOUT`]. Broadcasts made before it
//! is ready are kept in a backlog (up to [`BACKLOG_MAX_BYTES`]) and published
//! once it is.
//!
//! The [`Broker`] trait is synchronous; every NATS operation runs on the
//! shared NATS runtime and the calling thread waits for it
//! ([`crate::nats::client::block_on`], see that module for the rationale).

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, RwLock, Weak};
use std::task::{Context, Poll, ready};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_nats::connection::State;
use async_nats::jetstream::consumer::pull;
use async_nats::jetstream::context::{GetStreamErrorKind, PublishErrorKind};
use async_nats::jetstream::response::Response;
use async_nats::jetstream::stream::LastRawMessageErrorKind;
use async_nats::jetstream::{self, consumer, kv, stream};
use async_nats::{Client, jetstream::ErrorCode};
use serde_json::Value;
use tokio::sync::{OnceCell, oneshot};
use tokio::task::{AbortHandle, JoinSet};
use tokio_stream::StreamExt;

use super::{
    Broadcaster, Broker, BrokerError, Cacheable, Config, Deadlines, DeliveryOrder, Memory, NatsConfig,
    PresenceInfoOptions, StreamPosition, StreamsTracker, SystemClock, TouchFailures, lock, read, revocation_key,
    revocation_ttl, take_by_compare, write,
};
use crate::common::{PresenceEvent, PresenceInfo, RemoteCommandMessage, StreamMessage};
use crate::logger::{Level, Logger};
use crate::nats::HISTORY_STREAM_PREFIX as STREAM_PREFIX;
use crate::nats::client::{self, block_on, runtime};
use crate::utils::{blocking, go_duration, nanoid};
use crate::{log_at, log_debug, log_error, log_info, log_warn};

const KV_BUCKET: &str = "_anycable_";
const EPOCH_BUCKET: &str = "_anycable_epoch_";
const EPOCH_KEY: &str = "_epoch_";
const REVOCATIONS_BUCKET: &str = "_cabby_revocations_";
/// How many times a revocation is written over one that changed meanwhile
/// to an earlier time before the write gives up.
const REVOKE_ATTEMPTS: usize = 16;
const SESSIONS_PREFIX: &str = "";

/// How long operations wait for JetStream to be initialized (upstream
/// `jetstreamReadyTimeout`).
pub const JETSTREAM_READY_TIMEOUT: Duration = Duration::from_secs(1);

/// How long a stream stays "being synced" after its last consumed message
/// (upstream `streamHistorySyncPeriod`).
const STREAM_HISTORY_SYNC_PERIOD: Duration = Duration::from_millis(50);
/// The longest a history read waits for a busy stream (upstream
/// `streamHistorySyncTimeout`).
const STREAM_HISTORY_SYNC_TIMEOUT: Duration = Duration::from_millis(200);

/// How long `Shutdown` waits for the consumers being made or deleted
/// ([`ConsumerRequests::close`]) and for the connection to drain, together.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(2);

/// How many bytes of broadcasts ([`StreamMessage::queued_bytes`]: each message's struct and
/// text) the backlog keeps while JetStream is not ready; a broadcast that
/// does not fit fails (D-227).
pub const BACKLOG_MAX_BYTES: usize = 64 * 1024 * 1024;

/// How many requests of one batch (session touches, stream positions) wait for
/// JetStream at once.
const REQUESTS_IN_FLIGHT: usize = 64;

/// How long JetStream has to answer a stream position request, as long as the
/// client's own requests wait.
const POSITION_TIMEOUT: Duration = Duration::from_secs(10);

/// How often the streams and consumers unused for `--history_ttl` are looked for.
const SWEEP_INTERVAL: Duration = Duration::from_secs(1);

fn err(message: impl Into<String>) -> BrokerError {
    BrokerError { message: message.into() }
}

/// errorx's `Decorate(err, msg)` rendering.
fn decorate(message: impl std::fmt::Display, cause: impl std::fmt::Display) -> BrokerError {
    err(format!("{message}, cause: {cause}"))
}

/// Upstream `shouldRetryOnError`: request timeouts and missing JetStream
/// responses are retried.
fn is_retryable(e: &(dyn std::error::Error + 'static)) -> bool {
    let text = e.to_string();
    text.contains("timed out") || text.contains("no responders")
}

/// The text of a JetStream API error as nats.go reports it: a server without
/// JetStream does not answer API requests, which nats.go reports as
/// `ErrJetStreamNotEnabled`; other errors keep async-nats' text.
fn js_error_text(e: &(dyn std::error::Error + 'static)) -> String {
    let mut cur: Option<&(dyn std::error::Error + 'static)> = Some(e);
    while let Some(err) = cur {
        if let Some(account) = err.downcast_ref::<jetstream::context::AccountError>()
            && account.kind() == jetstream::context::AccountErrorKind::JetStreamUnavailable
        {
            return "nats: API error: code=503 err_code=10076 description=jetstream not enabled".to_owned();
        }
        cur = err.source();
    }
    e.to_string()
}

/// Whether a create failed because a stream with this name exists with a
/// different configuration (Go `jetstream.ErrStreamNameAlreadyInUse`).
fn stream_name_in_use(e: &(dyn std::error::Error + 'static)) -> bool {
    let mut cur: Option<&(dyn std::error::Error + 'static)> = Some(e);
    while let Some(e) = cur {
        if let Some(cse) = e.downcast_ref::<jetstream::context::CreateStreamError>()
            && let jetstream::context::CreateStreamErrorKind::JetStream(js) = cse.kind()
            && js.error_code() == ErrorCode::STREAM_NAME_EXIST
        {
            return true;
        }
        cur = e.source();
    }
    false
}

/// The broker's logger (upstream `l.With("context", "broker").With("provider", "nats")`).
fn log() -> &'static Logger {
    static LOG: OnceLock<Logger> = OnceLock::new();
    LOG.get_or_init(|| Logger::default().with("context", "broker").with("provider", "nats"))
}

/// Upstream `shouldRetryOnError`'s warning before a retry.
fn log_retry(cooldown: Duration, e: &dyn std::fmt::Display) {
    log_warn!(log(), &format!("operation failed, retrying in {}...", go_duration(cooldown)), "error" => e.to_string());
}

fn secs(n: i64) -> Duration {
    Duration::from_secs(u64::try_from(n).unwrap_or(0))
}

/// Broadcasts made before JetStream is ready, and their size in bytes.
#[derive(Default)]
struct Backlog {
    messages: Vec<StreamMessage>,
    bytes: usize,
    /// A broadcast that did not fit was logged (once).
    full_logged: bool,
}

/// JetStream handles, available once initialized. Every operation takes a copy:
/// the buckets, which hold their stream's whole configuration, are shared.
#[derive(Clone)]
struct Js {
    js: jetstream::Context,
    kv: Arc<kv::Store>,
    /// The remote disconnects kept ([`REVOCATIONS_BUCKET`]).
    revocations: Arc<kv::Store>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ReadyState {
    Pending,
    Ready,
    Failed(String),
}

/// Upstream `readyCtx`: resolved once JetStream initialization finishes.
struct Ready {
    state: Mutex<ReadyState>,
    /// Set once the state is [`ReadyState::Ready`], which it then stays: every
    /// operation asks, so it is answered without the lock.
    ready: AtomicBool,
    cv: Condvar,
}

impl Ready {
    fn new(state: ReadyState) -> Self {
        Self { ready: AtomicBool::new(state == ReadyState::Ready), state: Mutex::new(state), cv: Condvar::new() }
    }

    fn set(&self, state: ReadyState) {
        let mut current = lock(&self.state);
        self.ready.store(state == ReadyState::Ready, Ordering::Release);
        *current = state;
        drop(current);
        self.cv.notify_all();
    }

    fn state(&self) -> ReadyState {
        if self.ready.load(Ordering::Acquire) {
            return ReadyState::Ready;
        }
        lock(&self.state).clone()
    }

    /// Waits up to `timeout` while initialization is pending; a settled state
    /// answers at once, without [`blocking::wait`].
    fn wait(&self, timeout: Duration) -> Result<(), BrokerError> {
        let state = match self.state() {
            ReadyState::Pending => blocking::wait(|| {
                let guard = lock(&self.state);
                let (guard, _) = self
                    .cv
                    .wait_timeout_while(guard, timeout, |s| *s == ReadyState::Pending)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                guard.clone()
            }),
            settled => settled,
        };
        match state {
            ReadyState::Ready => Ok(()),
            ReadyState::Pending => Err(err("timeout waiting for JetStream to be ready")),
            ReadyState::Failed(e) => Err(err(e)),
        }
    }
}

/// A JetStream consumer copying a stream into the local broker. Its task
/// makes the consumer again when NATS reports it gone (see [`copy_messages`]).
#[derive(Clone)]
struct ConsumerHandle {
    stream: String,
    state: Arc<CopyState>,
    task: AbortHandle,
}

/// What a consumer's task shares with its handle.
#[derive(Default)]
struct CopyState {
    /// The consumer's name in NATS; a consumer made again has a new one.
    name: Mutex<String>,
    /// Set while the consumer is made again: the copy may lack the latest
    /// messages, so it serves no history.
    stale: AtomicBool,
    /// Tells the task that NATS lost the stream: the consumer went with it.
    lost: tokio::sync::Notify,
    /// [`Inner::epochs`] when the attempt that made the consumer started:
    /// the copy is behind once the broker has taken an epoch since.
    epochs: AtomicU64,
    /// The stream's sync state while this consumer copies it ([`StreamsSynchronizer`]).
    sync: Arc<StreamSync>,
    /// Set once another consumer may take the copy over ([`ConsumerHandle`]
    /// leaves the cache). Held for each change this one makes to the copy, to
    /// the stream's sync state and to its name, so that none comes after that:
    /// aborting the task does not stop a message it is storing, and one stored
    /// in the copy the next consumer has just started again would have it
    /// refuse the messages before.
    retired: Mutex<bool>,
}

impl CopyState {
    /// Makes `change` to the copy, unless the consumer is retired: `None` then.
    fn change_copy<R>(&self, change: impl FnOnce() -> R) -> Option<R> {
        let retired = lock(&self.retired);
        (!*retired).then(change)
    }

    /// Waits for the change being made, if any, and refuses the later ones.
    fn retire(&self) {
        *lock(&self.retired) = true;
    }

    fn is_retired(&self) -> bool {
        *lock(&self.retired)
    }
}

/// The subscribed streams whose consumer could not be made, and when a
/// subscriber may start the next attempt: at most one per `interval` and
/// stream, in the background, so that no subscriber waits for an attempt
/// while NATS keeps refusing (or not answering) them.
struct ConsumerRetries {
    interval: Duration,
    next: Mutex<HashMap<String, Instant>>,
}

/// What a later subscriber of a stream without a consumer does.
#[derive(Debug, PartialEq, Eq)]
enum Attempt {
    /// No attempt failed: it makes the consumer, or waits for the attempt
    /// under way, as the first subscriber does.
    Wait,
    /// The last attempt failed and the next one is due: it starts it in the
    /// background.
    Background,
    /// The last attempt failed, or one started, within the interval.
    NotYet,
}

impl ConsumerRetries {
    fn new(interval: Duration) -> Self {
        Self { interval, next: Mutex::new(HashMap::new()) }
    }

    fn failed(&self, stream: &str) {
        lock(&self.next).insert(stream.to_owned(), Instant::now() + self.interval);
    }

    fn forget(&self, stream: &str) {
        lock(&self.next).remove(stream);
    }

    /// What a later subscriber of `stream` does now; a due attempt puts the
    /// next one an interval away.
    fn next(&self, stream: &str) -> Attempt {
        let now = Instant::now();
        match lock(&self.next).get_mut(stream) {
            None => Attempt::Wait,
            Some(due) if *due <= now => {
                *due = now + self.interval;
                Attempt::Background
            }
            Some(_) => Attempt::NotYet,
        }
    }
}

/// A value of an [`Lru`].
trait Cached: Clone {
    /// Ends the value's work that one made after it for the same key would
    /// repeat. It runs as the value leaves the map, under the map's lock: no
    /// other is made before it returns.
    fn retire(&self) {}
}

impl Cached for i128 {}

impl Cached for ConsumerHandle {
    fn retire(&self) {
        self.state.retire();
        self.task.abort();
    }
}

/// Upstream `lru`: values created on first use and dropped (handed back to the
/// caller for cleanup) once unused for the TTL. Creation runs without the map
/// lock held; concurrent fetches of one key share a single creation, and when
/// it fails or is cancelled, one of those still waiting makes the value. No
/// key has two creations under way, unless the first is invalidated.
///
/// A value is used once its use has worked: callers [`Lru::touch`] it then,
/// so a failed use does not keep a value NATS may no longer have, and
/// [`Lru::invalidate`] one that NATS no longer has.
///
/// A [`Lru::sweep`] drops the unused values. One runs with each creation, and
/// the broker runs one every [`SWEEP_INTERVAL`], so that they go when nothing
/// new is made too.
struct Lru<T: Cached> {
    ttl: Duration,
    /// The deadlines count from here, in nanoseconds.
    start: Instant,
    state: Mutex<LruState<T>>,
}

struct LruState<T> {
    entries: HashMap<Arc<str>, LruEntry<T>>,
    expiration: Deadlines,
}

struct LruEntry<T> {
    cell: Arc<OnceCell<T>>,
    /// The fetches that wait for the value to be made ([`Making`]).
    fetches: usize,
    /// How often it is pinned ([`Lru::pin`]).
    pins: usize,
    /// Its deadline in [`LruState::expiration`].
    slot: usize,
}

impl<T> LruEntry<T> {
    /// Whether it stays past its deadline: it is pinned, or being made.
    fn held(&self) -> bool {
        self.pins > 0 || !self.cell.initialized()
    }
}

/// How many values a sweep looks at each time it takes the map's lock.
const SWEPT_AT_ONCE: usize = 256;

impl<T> Default for LruState<T> {
    fn default() -> Self {
        Self { entries: HashMap::new(), expiration: Deadlines::default() }
    }
}

impl<T: Cached> LruState<T> {
    /// Removes the entry of `key`, and returns its value, retired.
    fn remove(&mut self, key: &str) -> Option<T> {
        let entry = self.entries.remove(key)?;
        self.expiration.remove(entry.slot);
        entry.cell.get().cloned().inspect(Cached::retire)
    }

    /// The entry of `key`, if it still is the one of `cell`.
    fn entry_of(&mut self, key: &str, cell: &Arc<OnceCell<T>>) -> Option<&mut LruEntry<T>> {
        self.entries.get_mut(key).filter(|entry| Arc::ptr_eq(&entry.cell, cell))
    }
}

/// A fetch that waits for the value of `key` to be made in `cell`. The last
/// one to end without a value removes the entry, whether its creation failed or
/// the fetch was cancelled: nothing else would make the value.
struct Making<'a, T: Cached> {
    lru: &'a Lru<T>,
    key: &'a str,
    cell: Arc<OnceCell<T>>,
}

impl<T: Cached> Drop for Making<'_, T> {
    fn drop(&mut self) {
        let state = &mut *lock(&self.lru.state);
        let Some(entry) = state.entry_of(self.key, &self.cell) else { return };
        entry.fetches -= 1;
        if entry.fetches == 0 && !entry.cell.initialized() {
            state.remove(self.key);
        }
    }
}

/// Keeps an entry of an [`Lru`] past its deadline ([`Lru::pin`]).
struct Pinned<'a, T: Cached> {
    lru: &'a Lru<T>,
    key: &'a str,
    cell: Arc<OnceCell<T>>,
}

impl<T: Cached> Drop for Pinned<'_, T> {
    fn drop(&mut self) {
        let state = &mut *lock(&self.lru.state);
        let Some(entry) = state.entry_of(self.key, &self.cell) else { return };
        entry.pins -= 1;
        let slot = entry.slot;
        state.expiration.set(slot, self.lru.deadline(self.lru.now()));
    }
}

impl<T: Cached> Lru<T> {
    fn new(ttl: Duration) -> Self {
        Self { ttl, start: Instant::now(), state: Mutex::default() }
    }

    fn now(&self) -> i64 {
        i64::try_from(self.start.elapsed().as_nanos()).unwrap_or(i64::MAX)
    }

    /// When a value used at `now` expires: once this has passed.
    fn deadline(&self, now: i64) -> i64 {
        now.saturating_add(i64::try_from(self.ttl.as_nanos()).unwrap_or(i64::MAX))
    }

    /// Returns the value for `key` (creating it when missing or expired) and
    /// the values evicted on the way, which the caller must clean up. A value
    /// whose key is `in_use`, that is pinned or still being made, does not expire.
    async fn fetch<E, Fut>(
        &self,
        key: &str,
        in_use: impl Fn(&str) -> bool,
        create: impl FnOnce() -> Fut,
    ) -> (Result<T, E>, Vec<T>)
    where
        Fut: Future<Output = Result<T, E>>,
    {
        let mut evicted = Vec::new();
        let making = {
            let state = &mut *lock(&self.state);
            let now = self.now();
            let kept = state.entries.get(key).is_some_and(|entry| {
                let fresh = state.expiration.at[entry.slot] >= now;
                if !fresh && (entry.held() || in_use(key)) {
                    // A sweep may have found it unused just before: it stays.
                    state.expiration.set(entry.slot, self.deadline(now));
                    return true;
                }
                fresh
            });
            if !kept {
                evicted.extend(state.remove(key));
                let key: Arc<str> = key.into();
                let slot = state.expiration.add(Arc::clone(&key), self.deadline(now));
                state.entries.insert(key, LruEntry { cell: Arc::default(), fetches: 0, pins: 0, slot });
            }
            let entry = state.entries.get_mut(key).expect("kept or just inserted");
            if let Some(v) = entry.cell.get() {
                return (Ok(v.clone()), evicted);
            }
            entry.fetches += 1;
            Making { lru: self, key, cell: Arc::clone(&entry.cell) }
        };
        let made = making.cell.get_or_try_init(create).await.cloned();
        if let Ok(v) = &made {
            if lock(&self.state).entry_of(key, &making.cell).is_none() {
                // Invalidated meanwhile: the next fetch makes the value again, or has.
                v.retire();
                evicted.push(v.clone());
            }
            evicted.extend(self.sweep(|k| k == key || in_use(k)));
        }
        (made, evicted)
    }

    /// Marks the value of `key` as used now.
    fn touch(&self, key: &str) {
        let state = &mut *lock(&self.state);
        if let Some(entry) = state.entries.get(key) {
            state.expiration.set(entry.slot, self.deadline(self.now()));
        }
    }

    /// Keeps the value of `key`, or the one being made, if there is one, for as
    /// long as the result lives, however long that is; dropping it marks the
    /// value as used then.
    fn pin<'a>(&'a self, key: &'a str) -> Option<Pinned<'a, T>> {
        let state = &mut *lock(&self.state);
        let entry = state.entries.get_mut(key)?;
        entry.pins += 1;
        Some(Pinned { lru: self, key, cell: Arc::clone(&entry.cell) })
    }

    /// Whether `key` has a value, or one being made (not a use).
    #[cfg(test)]
    fn contains(&self, key: &str) -> bool {
        lock(&self.state).entries.contains_key(key)
    }

    /// The value of `key`, if it has one (not a use).
    fn peek(&self, key: &str) -> Option<T> {
        lock(&self.state).entries.get(key).and_then(|entry| entry.cell.get().cloned())
    }

    /// Every value (not a use).
    fn values(&self) -> Vec<T> {
        lock(&self.state).entries.values().filter_map(|entry| entry.cell.get().cloned()).collect()
    }

    /// Forgets the value of `key`: the next fetch creates it again.
    fn invalidate(&self, key: &str) -> Option<T> {
        lock(&self.state).remove(key)
    }

    /// Removes the values unused for the TTL and returns them for the caller
    /// to clean up. One that is `in_use`, pinned or still being made counts as
    /// used now. `in_use` is asked without the map's lock, as it takes a lock of
    /// its own that every subscriber needs. A value used
    /// meanwhile (fetched, touched, or its pin let go) has a later deadline by
    /// the time it would be removed, and stays.
    fn sweep(&self, in_use: impl Fn(&str) -> bool) -> Vec<T> {
        let now = self.now();
        let due = {
            let expiration = &mut lock(&self.state).expiration;
            let slots = expiration.due(now - 1);
            slots.into_iter().filter_map(|slot| expiration.keys[slot].clone()).collect::<Vec<_>>()
        };
        let mut evicted = Vec::new();
        for keys in due.chunks(SWEPT_AT_ONCE) {
            let used: Vec<bool> = keys.iter().map(|key| in_use(key)).collect();
            let state = &mut *lock(&self.state);
            for (key, in_use) in keys.iter().zip(used) {
                let Some(entry) = state.entries.get(key) else { continue };
                if state.expiration.at[entry.slot] >= now {
                    continue;
                }
                if in_use || entry.held() {
                    state.expiration.set(entry.slot, self.deadline(now));
                } else {
                    evicted.extend(state.remove(key));
                }
            }
        }
        evicted
    }

    /// Removes every value and returns them, retired.
    fn drain(&self) -> Vec<T> {
        let state = &mut *lock(&self.state);
        let entries = std::mem::take(state).entries;
        entries.into_values().filter_map(|entry| entry.cell.get().cloned()).inspect(Cached::retire).collect()
    }
}

#[derive(Debug)]
struct SyncState {
    active: bool,
    active_since: Instant,
    last_touch: Instant,
}

/// Upstream `streamSync`: a stream is "active" while messages keep being
/// consumed (each within [`STREAM_HISTORY_SYNC_PERIOD`] of the previous one);
/// history reads wait until it is idle. A message arriving after the stream
/// has been active for [`STREAM_HISTORY_SYNC_TIMEOUT`] makes it idle, so reads
/// never wait much longer than that.
struct StreamSync {
    state: Mutex<SyncState>,
    cv: Condvar,
}

impl Default for StreamSync {
    fn default() -> Self {
        Self::new()
    }
}

impl StreamSync {
    fn new() -> Self {
        let now = Instant::now();
        Self { state: Mutex::new(SyncState { active: false, active_since: now, last_touch: now }), cv: Condvar::new() }
    }

    /// Waits until the stream is idle (blocking); an idle stream answers at
    /// once, without [`blocking::wait`].
    fn sync(&self) {
        if Self::busy_for(&mut lock(&self.state)).is_none() {
            return;
        }
        blocking::wait(|| {
            let mut st = lock(&self.state);
            while let Some(left) = Self::busy_for(&mut st) {
                st = self.cv.wait_timeout(st, left).unwrap_or_else(std::sync::PoisonError::into_inner).0;
            }
        });
    }

    /// How long the stream stays active without another message; `None`
    /// once it is idle (marked so when its last message is old enough).
    fn busy_for(st: &mut SyncState) -> Option<Duration> {
        if !st.active {
            return None;
        }
        let left = (st.last_touch + STREAM_HISTORY_SYNC_PERIOD).checked_duration_since(Instant::now());
        if left.is_none_or(|d| d.is_zero()) {
            st.active = false;
            return None;
        }
        left
    }

    fn restart(&self) {
        let now = Instant::now();
        let mut st = lock(&self.state);
        if st.active && now < st.last_touch + STREAM_HISTORY_SYNC_PERIOD {
            if now > st.active_since + STREAM_HISTORY_SYNC_TIMEOUT {
                st.active = false;
                self.cv.notify_all();
            } else {
                st.last_touch = now;
            }
            return;
        }
        st.active = true;
        st.active_since = now;
        st.last_touch = now;
    }

    fn idle(&self) {
        lock(&self.state).active = false;
        self.cv.notify_all();
    }
}

/// Upstream `streamsSynchronizer`. It holds the streams copied here: an
/// entry goes when the stream's consumer is dropped or its last subscriber
/// leaves, and a broadcast to a stream not subscribed here adds none.
///
/// The entry of a stream is the sync state of the consumer that copied it
/// last, so a consumer that goes (or that could not be made) takes its own
/// entry with it, and never that of the one after it. One that a broadcast
/// adds has no consumer: only the stream's last subscriber removes it, so a
/// broadcast adds one only while there is a subscriber. The broker's shutdown
/// removes them all ([`StreamsSynchronizer::close`]).
#[derive(Default)]
struct StreamsSynchronizer {
    entries: RwLock<SyncEntries>,
    /// Called when a broadcast is about to add an entry (tests).
    #[cfg(test)]
    before_added: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

#[derive(Default)]
struct SyncEntries {
    /// The broker is shut down: none is added any more.
    closed: bool,
    by_stream: HashMap<String, Arc<StreamSync>>,
}

impl StreamsSynchronizer {
    fn sync(&self, stream: &str) {
        let syncer = read(&self.entries).by_stream.get(stream).cloned();
        if let Some(s) = syncer {
            s.sync();
        }
    }

    fn touch(&self, stream: &str) {
        let syncer = read(&self.entries).by_stream.get(stream).cloned();
        match syncer {
            Some(s) => s.restart(),
            None => {
                #[cfg(test)]
                {
                    let hook = lock(&self.before_added).take();
                    if let Some(hook) = hook {
                        hook();
                    }
                }
                let entries = &mut *write(&self.entries);
                if !entries.closed {
                    entries.by_stream.entry(stream.to_owned()).or_default().restart();
                }
            }
        }
    }

    /// [`StreamsSynchronizer::touch`] by the consumer whose sync state is
    /// `own`, which is the stream's from now on.
    fn touch_as(&self, stream: &str, own: &Arc<StreamSync>) {
        own.restart();
        if !read(&self.entries).by_stream.get(stream).is_some_and(|s| Arc::ptr_eq(s, own)) {
            let entries = &mut *write(&self.entries);
            if !entries.closed {
                entries.by_stream.insert(stream.to_owned(), Arc::clone(own));
            }
        }
    }

    fn remove(&self, stream: &str) {
        if let Some(s) = write(&self.entries).by_stream.remove(stream) {
            s.idle();
        }
    }

    /// Removes the stream's sync state if it is `own`.
    fn remove_own(&self, stream: &str, own: &Arc<StreamSync>) {
        let mut entries = write(&self.entries);
        if entries.by_stream.get(stream).is_some_and(|s| Arc::ptr_eq(s, own)) {
            entries.by_stream.remove(stream);
        }
        drop(entries);
        own.idle();
    }

    /// Removes every entry; none is added from now on.
    fn close(&self) {
        let removed = {
            let entries = &mut *write(&self.entries);
            entries.closed = true;
            std::mem::take(&mut entries.by_stream)
        };
        removed.values().for_each(|s| s.idle());
    }
}

/// Broker backed by NATS JetStream (upstream `broker.NATS`). History and
/// session TTLs are enforced by the NATS server, on its own clock.
pub struct Nats {
    inner: Arc<Inner>,
}

/// See [`Inner::during_open`].
#[cfg(test)]
type OpenHook = Box<dyn FnOnce(&Inner, &str) + Send>;

struct Inner {
    broadcaster: Option<Arc<dyn Broadcaster>>,
    /// Hands stored broadcasts to the broadcaster in offset order (D-144).
    delivery: DeliveryOrder,
    conf: Config,
    nconf: NatsConfig,
    tracker: StreamsTracker,
    /// Node-local copy of the subscribed streams (upstream `local`).
    local: Memory,
    epoch: RwLock<String>,
    ready: Ready,
    client: Mutex<Option<Arc<Client>>>,
    js: RwLock<Option<Js>>,
    backlog: Mutex<Backlog>,
    /// [`BACKLOG_MAX_BYTES`], lower in tests.
    backlog_max_bytes: usize,
    /// The JetStream streams made, by stream: when NATS created each one (unix
    /// nanoseconds), which tells a stream from one made again under its name.
    jstreams: Lru<i128>,
    jconsumers: Lru<ConsumerHandle>,
    consumer_retries: ConsumerRetries,
    stream_sync: StreamsSynchronizer,
    consumer_requests: Arc<ConsumerRequests>,
    /// Background tasks (initialization, epoch watcher), aborted on shutdown.
    tasks: Mutex<Vec<AbortHandle>>,
    /// The epoch watcher's task, replaced when the epoch bucket is made again.
    watcher: Mutex<Option<AbortHandle>>,
    /// Serializes what follows the loss of a stream, and holds when it last
    /// ended ([`Inner::after_stream_loss`]).
    recovering: tokio::sync::Mutex<Option<Instant>>,
    /// How many epochs the broker has taken from the epoch bucket
    /// ([`Inner::adopt_epoch`]).
    epochs: AtomicU64,
    closed: AtomicBool,
    /// Where a failed JetStream initialization is reported (upstream `done`).
    done: Mutex<Option<std::sync::mpsc::Sender<BrokerError>>>,
    /// Delay before JetStream initialization attempt `n + 1` (upstream `utils.NextRetry`).
    retry_delay: fn(u32) -> Duration,
    /// How many of the next attempts to make a consumer fail once NATS has
    /// made it, as if their first fetch failed (tests).
    #[cfg(test)]
    failing_attempts: std::sync::atomic::AtomicU32,
    /// How long NATS takes to delete a consumer, in milliseconds (tests).
    #[cfg(test)]
    deletion_delay: std::sync::atomic::AtomicU64,
    /// Called once NATS has made the next consumer, before its first fetch,
    /// with the consumer's name (tests).
    #[cfg(test)]
    during_open: Mutex<Option<OpenHook>>,
    /// Called once the next first consumer of a copy works, before the cache
    /// has it, with the consumer's name (tests).
    #[cfg(test)]
    before_cached: Mutex<Option<OpenHook>>,
}

impl Nats {
    /// Upstream `NewNATSBroker(broadcaster, config, natsConfig)`.
    pub fn new(broadcaster: Option<Arc<dyn Broadcaster>>, config: &Config, nats: &NatsConfig) -> Self {
        let history_ttl = secs(config.history_ttl);
        Self {
            inner: Arc::new(Inner {
                delivery: DeliveryOrder::new(broadcaster.clone()),
                broadcaster,
                conf: config.clone(),
                nconf: nats.clone(),
                tracker: StreamsTracker::new(),
                local: Memory::new(None, None, config, Arc::new(SystemClock)),
                epoch: RwLock::new(String::new()),
                ready: Ready::new(ReadyState::Pending),
                client: Mutex::new(None),
                js: RwLock::new(None),
                backlog: Mutex::default(),
                backlog_max_bytes: BACKLOG_MAX_BYTES,
                jstreams: Lru::new(history_ttl),
                jconsumers: Lru::new(history_ttl),
                consumer_retries: ConsumerRetries::new(CONSUMER_RETRY_MAX),
                stream_sync: StreamsSynchronizer::default(),
                consumer_requests: Arc::new(ConsumerRequests::new(CONSUMER_REQUEST_TIMEOUT)),
                tasks: Mutex::new(Vec::new()),
                watcher: Mutex::new(None),
                recovering: tokio::sync::Mutex::new(None),
                epochs: AtomicU64::new(0),
                closed: AtomicBool::new(false),
                done: Mutex::new(None),
                retry_delay: client::next_retry,
                #[cfg(test)]
                failing_attempts: std::sync::atomic::AtomicU32::new(0),
                #[cfg(test)]
                deletion_delay: std::sync::atomic::AtomicU64::new(0),
                #[cfg(test)]
                during_open: Mutex::new(None),
                #[cfg(test)]
                before_cached: Mutex::new(None),
            }),
        }
    }

    /// Where to report a JetStream initialization that failed for good after
    /// [`Broker::start`] (upstream `Start(done)`; the runner exits with it),
    /// or a connection that ran out of reconnect attempts.
    pub fn set_done(&self, done: std::sync::mpsc::Sender<BrokerError>) {
        *lock(&self.inner.done) = Some(done);
    }

    /// Waits until JetStream is initialized (upstream `Ready(timeout)`).
    pub fn ready(&self, timeout: Duration) -> Result<(), BrokerError> {
        self.inner.ready.wait(timeout)
    }

    /// Deletes all sessions and every stream with a single-token subject (the
    /// broker's history streams), as upstream `Reset` does.
    pub fn reset(&self) -> Result<(), BrokerError> {
        let js = self.inner.js_ready()?;
        block_on(async move {
            if let Ok(mut keys) = js.kv.keys().await {
                let mut all = Vec::new();
                while let Some(key) = keys.next().await {
                    match key {
                        Ok(k) => all.push(k),
                        Err(_) => break,
                    }
                }
                for key in all {
                    let _ = js.kv.delete(&key).await;
                }
            }
            for name in stream_names(&js.js, &format!("{SESSIONS_PREFIX}*")).await? {
                let _ = js.js.delete_stream(&name).await;
            }
            Ok(())
        })
    }

    pub fn epoch(&self) -> String {
        self.inner.epoch()
    }

    /// Stores a new epoch in the shared bucket; other brokers pick it up from
    /// their watchers.
    pub fn set_epoch(&self, epoch: &str) -> Result<(), BrokerError> {
        let js = self.inner.js_ready()?;
        let value = epoch.to_owned();
        block_on(async move {
            let bucket = js.js.get_key_value(EPOCH_BUCKET).await.map_err(|e| err(e.to_string()))?;
            bucket.put(EPOCH_KEY, value.into_bytes().into()).await.map_err(|e| err(e.to_string()))?;
            Ok::<_, BrokerError>(())
        })?;
        self.inner.write_epoch(epoch);
        Ok(())
    }

    /// Epoch of the node-local broker (upstream reads `n.local.GetEpoch()`).
    pub fn local_epoch(&self) -> String {
        self.inner.local.epoch()
    }
}

impl Drop for Nats {
    fn drop(&mut self) {
        self.inner.close(DRAIN_TIMEOUT);
    }
}

/// `$JS.API.STREAM.NAMES` filtered by subject (Go `ListStreams(WithStreamListSubject)`).
async fn stream_names(js: &jetstream::Context, subject: &str) -> Result<Vec<String>, BrokerError> {
    #[derive(serde::Deserialize)]
    struct Page {
        #[serde(default)]
        total: usize,
        #[serde(default)]
        streams: Option<Vec<String>>,
    }
    let mut names = Vec::new();
    loop {
        let req = serde_json::json!({"offset": names.len(), "subject": subject});
        let resp: jetstream::response::Response<Page> =
            js.request("STREAM.NAMES", &req).await.map_err(|e| err(e.to_string()))?;
        let page = match resp {
            jetstream::response::Response::Ok(p) => p,
            jetstream::response::Response::Err { error } => return Err(err(error.to_string())),
        };
        let batch = page.streams.unwrap_or_default();
        if batch.is_empty() {
            return Ok(names);
        }
        names.extend(batch);
        if names.len() >= page.total {
            return Ok(names);
        }
    }
}

/// The boxed error of JetStream requests.
type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Why a consumer could not be made, by the step that failed (upstream logs
/// each with its own record).
#[derive(Debug)]
enum ConsumerError {
    Create(BoxError),
    FirstMessages(BoxError),
}

impl ConsumerError {
    fn create(cause: impl Into<BoxError>) -> Self {
        Self::Create(cause.into())
    }

    /// The consumer it was for has been retired.
    fn retired() -> Self {
        Self::create("the consumer was dropped meanwhile")
    }

    fn log(&self, level: Level, stream: &str) {
        match self {
            Self::Create(e) => {
                log_at!(log(), level, "failed to create JetStream stream consumer", "stream" => stream, "error" => e.to_string());
            }
            Self::FirstMessages(e) => {
                log_at!(log(), level, "failed to fetch initial messages from JetStream", "error" => e.to_string());
            }
        }
    }

    fn into_cause(self) -> BoxError {
        match self {
            Self::Create(e) | Self::FirstMessages(e) => e,
        }
    }
}

/// How long NATS has to make or delete a consumer, as long as the client's
/// own requests wait. Those start to count only once the client has room for
/// the request, which it may never have while it is disconnected.
const CONSUMER_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// The requests that make and delete consumers in NATS. Each has a task of
/// its own: one cancelled with the task that waits for it could leave a
/// consumer in NATS that nobody here knows. None outlives the broker's
/// shutdown ([`ConsumerRequests::close`]).
struct ConsumerRequests {
    /// [`CONSUMER_REQUEST_TIMEOUT`], shorter in tests.
    timeout: Duration,
    state: Mutex<RequestsState>,
}

#[derive(Default)]
struct RequestsState {
    /// The broker is being shut down: no consumer is made any more, and those
    /// in `uncached` are the shutdown's to delete.
    closing: bool,
    /// The shutdown is done with the requests: none starts any more.
    ended: bool,
    tasks: JoinSet<()>,
    /// The consumers NATS has made that are not in the broker's cache yet
    /// ([`NewConsumer`]), by name, each with its JetStream stream.
    uncached: HashMap<String, (jetstream::Context, String)>,
}

impl RequestsState {
    /// Runs `work` in a task. The receiver fails when a shutdown cancels it.
    fn start<T: Send + 'static>(&mut self, work: impl Future<Output = T> + Send + 'static) -> oneshot::Receiver<T> {
        let (done, output) = oneshot::channel();
        while self.tasks.try_join_next().is_some() {}
        let work = async move {
            let _ = done.send(work.await);
        };
        self.tasks.spawn_on(work, runtime().handle());
        output
    }

    /// Ready, and no request starts any more, once no task is left, nor any
    /// consumer that is not in the cache: those there are, or that a task
    /// still makes, are deleted.
    fn poll_settled(&mut self, timeout: Duration, cx: &mut Context<'_>) -> Poll<()> {
        loop {
            for (name, (js, stream)) in std::mem::take(&mut self.uncached) {
                self.start(delete_consumer(js, stream, name, timeout));
            }
            if ready!(self.tasks.poll_join_next(cx)).is_none() {
                self.ended = true;
                return Poll::Ready(());
            }
        }
    }
}

impl ConsumerRequests {
    fn new(timeout: Duration) -> Self {
        Self { timeout, state: Mutex::default() }
    }

    /// Runs `work`, which deletes consumers, unless the broker is shut down:
    /// the receiver fails then.
    fn start_deleting(&self, work: impl Future<Output = ()> + Send + 'static) -> oneshot::Receiver<()> {
        let state = &mut *lock(&self.state);
        if state.ended { oneshot::channel().1 } else { state.start(work) }
    }

    /// Has NATS make a consumer of the JetStream stream `stream`, unless the
    /// broker is being shut down.
    async fn create(
        self: &Arc<Self>,
        js: &jetstream::Context,
        stream: &str,
        config: pull::Config,
    ) -> Result<(NewConsumer, consumer::Consumer<pull::Config>), BoxError> {
        let (requests, js, stream) = (Arc::clone(self), js.clone(), stream.to_owned());
        let work = async move {
            let made = tokio::time::timeout(requests.timeout, js.create_consumer_on_stream(config, &stream)).await;
            let cons = made.map_err(|_| "timed out waiting for NATS to make the consumer")??;
            let name = cons.cached_info().name.clone();
            lock(&requests.state).uncached.insert(name.clone(), (js, stream));
            Ok((NewConsumer { requests, name, copy: None }, cons))
        };
        let made = {
            let state = &mut *lock(&self.state);
            (!state.closing).then(|| state.start(work))
        };
        let shut_down = || Err("the broker is shut down".into());
        let Some(made) = made else { return shut_down() };
        made.await.unwrap_or_else(|_| shut_down())
    }

    /// Has NATS delete the consumer `name` of the JetStream stream `stream`.
    fn delete(&self, js: &jetstream::Context, stream: String, name: String) -> oneshot::Receiver<()> {
        self.start_deleting(delete_consumer(js.clone(), stream, name, self.timeout))
    }

    /// Has no consumer made from now on, nor taken by the cache:
    /// [`ConsumerRequests::close`] deletes those that are not in it. The
    /// broker empties the cache only after this, so that a consumer is either
    /// there or one to delete.
    fn begin_close(&self) {
        lock(&self.state).closing = true;
    }

    /// Ends the requests, after [`ConsumerRequests::begin_close`]: none is
    /// left once this returns, and none starts any more. While the client is
    /// `connected`, those under way have until `deadline`, and the consumers
    /// made that are not in the cache are deleted. The others are cancelled: a
    /// client that is not connected, or has no room for them, may keep them
    /// waiting for good.
    async fn close(&self, connected: bool, deadline: tokio::time::Instant) {
        if connected {
            let settled = std::future::poll_fn(|cx| lock(&self.state).poll_settled(self.timeout, cx));
            let _ = tokio::time::timeout_at(deadline, settled).await;
        }
        {
            let state = &mut *lock(&self.state);
            state.ended = true;
            state.tasks.abort_all();
        }
        std::future::poll_fn(|cx| {
            let state = &mut *lock(&self.state);
            while ready!(state.tasks.poll_join_next(cx)).is_some() {}
            state.uncached.clear();
            Poll::Ready(())
        })
        .await;
    }
}

/// Has NATS delete the consumer `name` of the JetStream stream `stream`
/// within `timeout`; one that stays goes once it has been inactive for a while.
async fn delete_consumer(js: jetstream::Context, stream: String, name: String, timeout: Duration) {
    let _ = tokio::time::timeout(timeout, js.delete_consumer_from_stream(name, stream)).await;
}

/// A consumer NATS has made that is not in the broker's cache yet. Dropped
/// before it is ([`NewConsumer::cached`]: the attempt it was made for failed,
/// or was cancelled, wherever it was), it is deleted: NATS would keep it until
/// it is inactive. A shutdown deletes it without waiting for that.
struct NewConsumer {
    requests: Arc<ConsumerRequests>,
    name: String,
    /// Has the copy start, when this is its first consumer: dropped before it
    /// is used, it ends the copy's task.
    copy: Option<oneshot::Sender<()>>,
}

impl NewConsumer {
    /// Leaves it to the cache, which has it now, or to a deletion that has
    /// started, and has its copy start; a shutdown under way deletes it all
    /// the same.
    fn cached(mut self) {
        let copy = self.copy.take();
        let state = &mut *lock(&self.requests.state);
        if !state.closing {
            state.uncached.remove(&self.name);
            if let Some(copy) = copy {
                let _ = copy.send(());
            }
        }
    }

    /// Has NATS delete it, and returns once it has.
    async fn delete(self) {
        if let Some(deleted) = self.discard() {
            let _ = deleted.await;
        }
    }

    /// Has NATS delete it, unless the cache has it or a shutdown sees to it.
    fn discard(&self) -> Option<oneshot::Receiver<()>> {
        let state = &mut *lock(&self.requests.state);
        if state.closing {
            return None;
        }
        let (js, stream) = state.uncached.remove(&self.name)?;
        Some(state.start(delete_consumer(js, stream, self.name.clone(), self.requests.timeout)))
    }
}

impl Drop for NewConsumer {
    fn drop(&mut self) {
        self.discard();
    }
}

/// An attempt to make the first consumer of a copy. Unless it succeeds,
/// however it ends (cancelled, too), it takes the sync state it has given the
/// stream with it: no consumer is there to do so later.
struct FirstAttempt<'a> {
    inner: &'a Inner,
    stream: &'a str,
    state: Arc<CopyState>,
    succeeded: bool,
}

impl Drop for FirstAttempt<'_> {
    fn drop(&mut self) {
        if !self.succeeded {
            self.inner.leave_copy(self.stream, &self.state);
        }
    }
}

/// The longest wait between two attempts to make a consumer again, and the
/// shortest between two attempts subscribers start for a consumer that could
/// not be made.
const CONSUMER_RETRY_MAX: Duration = Duration::from_secs(5);

/// How long a new consumer's first fetch waits for each message (as long as
/// a JetStream request waits for its answer).
const FIRST_FETCH_TIMEOUT: Duration = Duration::from_secs(5);

/// When NATS created a stream (unix nanoseconds).
fn created(info: &stream::Info) -> i128 {
    info.created.unix_timestamp_nanos()
}

/// One JetStream publication and its acknowledgement.
async fn publish_to(
    js: &jetstream::Context,
    subject: &str,
    payload: bytes::Bytes,
) -> Result<jetstream::publish::PublishAck, jetstream::context::PublishError> {
    js.publish(subject.to_owned(), payload).await?.await
}

/// A consumer's task: copies the consumer's messages into the local broker.
/// When its message stream fails or ends (NATS deleted the consumer, a pull
/// was lost with the connection, ...), or the stream is lost, the failure is
/// logged, the copy serves no history, and the consumer is made again
/// ([`Inner::reopen`]). So is a consumer made while the broker took an epoch
/// (the attempt's check of the stream may come from before it). Nothing
/// happens before `cached` tells that the cache has the first consumer
/// ([`NewConsumer::cached`]), by which a shutdown or an eviction finds the
/// later ones.
async fn copy_messages(
    cached: oneshot::Receiver<()>,
    inner: Weak<Inner>,
    js: Js,
    stream: String,
    mut created: i128,
    state: Arc<CopyState>,
    mut messages: pull::Stream,
) {
    if cached.await.is_err() {
        return;
    }
    let behind = |state: &CopyState| inner.upgrade().is_some_and(|inner| inner.copy_behind(state));
    let mut epoch_changed = behind(&state);
    loop {
        let failure = if epoch_changed {
            "the epoch changed while the consumer was made".to_owned()
        } else {
            loop {
                tokio::select! {
                    msg = messages.next() => match msg {
                        Some(Ok(m)) => match inner.upgrade() {
                            Some(inner) => inner.consume_message(&state, &stream, &m),
                            None => return,
                        },
                        Some(Err(e)) => break e.to_string(),
                        None => break "the consumer's messages ended".to_owned(),
                    },
                    () = state.lost.notified() => break "NATS lost the stream".to_owned(),
                }
            }
        };
        state.stale.store(true, Ordering::SeqCst);
        let consumer = lock(&state.name).clone();
        log_warn!(log(), "JetStream consumer failed, creating it again",
            "stream" => &stream, "consumer" => consumer, "error" => failure);
        let Some((next, now_created)) = Inner::reopen(&inner, &js, &stream, created, &state).await else { return };
        (messages, created) = (next, now_created);
        // Cleared before the check, so that an epoch taken after the check
        // finds the flag clear and tells the task.
        state.stale.store(false, Ordering::SeqCst);
        epoch_changed = behind(&state);
    }
}

impl Inner {
    fn epoch(&self) -> String {
        read(&self.epoch).clone()
    }

    fn write_epoch(&self, value: &str) {
        let mut epoch = write(&self.epoch);
        *epoch = value.to_owned();
        self.local.set_epoch(value);
    }

    /// Takes a new epoch found in the epoch bucket (stored by another server,
    /// or made again after NATS lost its JetStream data). The copies hold
    /// messages of the old one, which their streams may no longer have
    /// (offsets start again at 1 in a store that was lost): every consumer
    /// is made again, which checks its stream ([`Inner::open_consumer`]),
    /// one being made now too once it is made ([`Inner::copy_behind`]);
    /// meanwhile the copies serve no history, from before the new epoch is
    /// taken.
    fn adopt_epoch(&self, epoch: &str) {
        log_warn!(log(), "epoch updated", "epoch" => epoch);
        self.epochs.fetch_add(1, Ordering::SeqCst);
        for handle in self.jconsumers.values() {
            if !handle.state.stale.swap(true, Ordering::SeqCst) {
                handle.state.lost.notify_one();
            }
        }
        self.write_epoch(epoch);
    }

    /// Keeps `task` for [`Inner::close`] to abort; aborts it if the broker is
    /// closed. `closed` is read under the lock `close` drains the tasks with,
    /// so a task is never kept after that.
    fn track(&self, task: AbortHandle) {
        let mut tasks = lock(&self.tasks);
        if self.closed.load(Ordering::SeqCst) {
            drop(tasks);
            task.abort();
            return;
        }
        tasks.retain(|t| !t.is_finished());
        tasks.push(task);
    }

    /// Waits for JetStream (upstream `Ready(jetstreamReadyTimeout)`) and returns its handles.
    fn js_ready(&self) -> Result<Js, BrokerError> {
        self.ready.wait(JETSTREAM_READY_TIMEOUT)?;
        read(&self.js).clone().ok_or_else(|| err("NATS broker is shut down"))
    }

    fn js(&self) -> Option<Js> {
        read(&self.js).clone()
    }

    async fn init_jetstream_with_retry(self: &Arc<Self>, client: Client) -> Result<(), String> {
        let mut attempt = 0;
        loop {
            let e = match self.init_jetstream(client.clone()).await {
                Ok(()) => return Ok(()),
                Err(e) => e,
            };
            let delay = (self.retry_delay)(attempt);
            attempt += 1;
            if attempt > 5 {
                return Err(format!("JetStream is unavailable, cause: {e}"));
            }
            log_warn!(log(), "JetStream initialization failed", "error" => e);
            log_info!(log(), &format!("next JetStream initialization attempt in {}", go_duration(delay)));
            tokio::time::sleep(delay).await;
            log_info!(log(), "re-initializing JetStream...");
        }
    }

    async fn init_jetstream(self: &Arc<Self>, client: Client) -> Result<(), String> {
        let js = jetstream::new(client);
        let [(revoked, revoked_ttl, revoked_new_ttl), (sessions, sessions_ttl, sessions_new_ttl)] =
            kv_buckets(&self.conf);
        let failed = |e: BrokerError| format!("failed to connect to JetStream KV, cause: {e}");
        // The session bucket is made first, as the first JetStream request
        // (a server without JetStream fails on it); one that exists with
        // another TTL is left for after the revocation bucket.
        create_bucket(&js, sessions, sessions_ttl).await.map_err(failed)?;
        let revocations = fetch_bucket_with_ttl(&js, revoked, revoked_ttl, revoked_new_ttl).await.map_err(failed)?;
        let kv = fetch_bucket_with_ttl(&js, sessions, sessions_ttl, sessions_new_ttl).await.map_err(failed)?;
        let (epoch, epoch_kv) =
            self.calculate_epoch(&js).await.map_err(|e| format!("failed to calculate epoch, cause: {e}"))?;
        self.write_epoch(&epoch);
        self.local.start().map_err(|e| format!("failed to start internal memory broker, cause: {e}"))?;
        *write(&self.js) = Some(Js { js, kv: Arc::new(kv), revocations: Arc::new(revocations) });
        self.sweep_unused();
        // A failed watcher is not fatal.
        match epoch_kv.watch_with_history(EPOCH_KEY).await {
            Err(e) => log_warn!(log(), "failed to set up epoch watcher", "error" => e.to_string()),
            Ok(watch) => self.watch_epoch(watch),
        }
        log_info!(log(), "NATS broker is ready", "epoch" => epoch);
        Ok(())
    }

    /// Drops the streams and consumers unused for `--history_ttl` every
    /// [`SWEEP_INTERVAL`], until the broker is gone. Those of streams no
    /// client here subscribes to any more used to stay, each with its task and
    /// its consumer in NATS, until the next new stream.
    fn sweep_unused(self: &Arc<Self>) {
        let inner = Arc::downgrade(self);
        let task = runtime().spawn(async move {
            loop {
                tokio::time::sleep(SWEEP_INTERVAL).await;
                let Some(inner) = inner.upgrade() else { return };
                let Some(js) = inner.js() else { return };
                inner.jstreams.sweep(|_| false);
                inner.drop_in_background(&js, inner.jconsumers.sweep(|stream| inner.tracker.has(stream)));
            }
        });
        self.track(task.abort_handle());
    }

    /// Upstream `watchEpoch`'s goroutine: follows epoch changes made by other nodes.
    fn watch_epoch(self: &Arc<Self>, mut watch: kv::Watch) {
        let inner = Arc::downgrade(self);
        let task = runtime().spawn(async move {
            while let Some(entry) = watch.next().await {
                let Ok(entry) = entry else { continue };
                if entry.operation != kv::Operation::Put {
                    continue;
                }
                let Some(inner) = inner.upgrade() else { return };
                let value = String::from_utf8_lossy(&entry.value).into_owned();
                if inner.epoch() != value {
                    inner.adopt_epoch(&value);
                }
            }
        });
        if let Some(previous) = lock(&self.watcher).replace(task.abort_handle()) {
            previous.abort();
        }
        self.track(task.abort_handle());
    }

    /// Upstream `calculateEpoch`: the epoch stored in the epoch bucket, or a new
    /// random one stored there if there is none.
    async fn calculate_epoch(&self, js: &jetstream::Context) -> Result<(String, kv::Store), String> {
        let mut attempts = 5;
        let candidate = nanoid(4);
        let ttl = secs(self.conf.history_ttl.max(self.conf.sessions_ttl)).saturating_mul(10);
        loop {
            let bucket = fetch_bucket_with_ttl(js, EPOCH_BUCKET, ttl, NewTtl::Recreate)
                .await
                .map_err(|e| format!("failed to connect to JetStream KV, cause: {e}"))?;
            match bucket.create(EPOCH_KEY, candidate.clone().into_bytes().into()).await {
                Ok(_) => return Ok((candidate, bucket)),
                Err(e) if e.kind() == kv::CreateErrorKind::AlreadyExists => {
                    let value = bucket
                        .get(EPOCH_KEY)
                        .await
                        .map_err(|e| format!("failed to retrieve key: {EPOCH_KEY}, cause: {e}"))?
                        .ok_or_else(|| format!("failed to retrieve key: {EPOCH_KEY}"))?;
                    return Ok((String::from_utf8_lossy(&value).into_owned(), bucket));
                }
                Err(e) if attempts > 0 && is_retryable(&e) => {
                    attempts -= 1;
                    log_retry(Duration::from_secs(1), &e);
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                Err(e) => return Err(format!("failed to create key: {EPOCH_KEY}, cause: {e}")),
            }
        }
    }

    /// Upstream `ensureStreamExists`: creates the JetStream stream once per
    /// LRU period, and returns when NATS created it. An existing stream with
    /// another configuration is reused.
    async fn ensure_stream_exists(&self, js: &jetstream::Context, stream: &str) -> Result<i128, BrokerError> {
        let name = format!("{STREAM_PREFIX}{stream}");
        let mut attempts = 5;
        loop {
            let (res, _) = self
                .jstreams
                .fetch(
                    stream,
                    |_| false,
                    || async {
                        let config = stream::Config {
                            name: name.clone(),
                            max_messages: i64::try_from(self.conf.history_limit).unwrap_or(i64::MAX),
                            max_age: secs(self.conf.history_ttl),
                            num_replicas: 1,
                            ..Default::default()
                        };
                        let info = match js.create_stream(config).await {
                            Ok(made) => made.cached_info().clone(),
                            Err(e) if stream_name_in_use(&e) => js.get_stream(&name).await?.cached_info().clone(),
                            Err(e) => return Err(BoxError::from(e)),
                        };
                        Ok(created(&info))
                    },
                )
                .await;
            match res {
                Ok(created) => return Ok(created),
                Err(e) if attempts > 0 && is_retryable(e.as_ref()) => {
                    attempts -= 1;
                    log_retry(Duration::from_millis(500), &e);
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
                Err(e) => return Err(err(e.to_string())),
            }
        }
    }

    /// Upstream `add`: publishes to the stream's JetStream stream and returns
    /// the sequence number (the offset). A publication NATS answers with "no
    /// stream" means that NATS lost a stream the cache says exists (restarted
    /// without its store, or the stream deleted): the stream is made again
    /// and the publication sent once more. A healthy publication costs no
    /// round trip but its own.
    async fn add(self: Arc<Self>, js: Js, stream: String, data: String) -> Result<u64, BrokerError> {
        let made = |e| decorate("failed to create JetStream Stream", e);
        self.ensure_stream_exists(&js.js, &stream).await.map_err(made)?;
        // Touch on publish so that a following history read sees this message,
        // for a stream copied here (others leave no entry behind). The last
        // subscriber takes the entry with it, and cannot leave in between.
        self.tracker.while_tracked(&stream, || self.stream_sync.touch(&stream));
        let subject = format!("{STREAM_PREFIX}{stream}");
        let payload = bytes::Bytes::from(data);
        let ack = match publish_to(&js.js, &subject, payload.clone()).await {
            Err(e) if e.kind() == PublishErrorKind::StreamNotFound => {
                log_warn!(log(), "JetStream stream is gone, creating it again", "stream" => &stream);
                self.jstreams.invalidate(&stream);
                // The consumer went with the stream (every consumer, when the
                // epoch went too: the new epoch makes them all again).
                if !self.after_stream_loss(&js).await
                    && let Some(handle) = self.jconsumers.peek(&stream)
                {
                    handle.state.lost.notify_one();
                }
                self.ensure_stream_exists(&js.js, &stream).await.map_err(made)?;
                publish_to(&js.js, &subject, payload).await
            }
            sent => sent,
        }
        .map_err(|e| decorate("failed to publish message to JetStream", e))?;
        self.jstreams.touch(&stream);
        Ok(ack.sequence)
    }

    /// NATS no longer has a stream this broker made or copied: it may have
    /// lost its JetStream store (restarted without it), and the buckets with
    /// it. Makes the session bucket again if it is gone, and takes the epoch
    /// from the epoch bucket: a store that was lost has none, so a new one is
    /// made (here, or by the first server that gets there) and the offsets
    /// that start again at 1 are not taken for old ones. A stream deleted
    /// alone keeps the epoch. True when the epoch changed. Losses found while
    /// another one is handled are handled with it (the copies of many streams
    /// find the same loss at once).
    async fn after_stream_loss(self: &Arc<Self>, js: &Js) -> bool {
        let found = Instant::now();
        let mut last = self.recovering.lock().await;
        if last.is_some_and(|ended| ended >= found) {
            return false;
        }
        let changed = self.refresh_after_loss(js).await;
        *last = Some(Instant::now());
        changed
    }

    /// [`Inner::after_stream_loss`]'s work: the session and revocation
    /// buckets and the epoch.
    async fn refresh_after_loss(self: &Arc<Self>, js: &Js) -> bool {
        for (bucket, ttl, new_ttl) in kv_buckets(&self.conf) {
            if let Err(e) = fetch_bucket_with_ttl(&js.js, bucket, ttl, new_ttl).await {
                log_error!(log(), "failed to connect to JetStream KV", "error" => e.message);
            }
        }
        match self.calculate_epoch(&js.js).await {
            Ok((epoch, _)) if epoch == self.epoch() => false,
            Ok((epoch, bucket)) => {
                self.adopt_epoch(&epoch);
                match bucket.watch_with_history(EPOCH_KEY).await {
                    Err(e) => log_warn!(log(), "failed to set up epoch watcher", "error" => e.to_string()),
                    Ok(watch) => self.watch_epoch(watch),
                }
                true
            }
            Err(e) => {
                log_error!(log(), "failed to calculate epoch", "error" => e);
                false
            }
        }
    }

    /// Stores, publishes and broadcasts a message (JetStream must be ready).
    /// A failure is logged and returned.
    fn publish(self: &Arc<Self>, msg: &StreamMessage) -> Result<(), BrokerError> {
        let js = self.js().ok_or_else(|| err("NATS broker is shut down"))?;
        let ticket = self.delivery.begin(&msg.stream);
        let offset = block_on(self.clone().add(js, msg.stream.clone(), msg.data.clone())).map_err(|e| {
            log_error!(log(), "failed to add message to JetStream stream", "stream" => &msg.stream, "error" => &e.message);
            decorate(format!("failed to add message to JetStream Stream: stream={}", msg.stream), e)
        })?;
        ticket.deliver(StreamMessage { epoch: self.epoch(), offset, ..msg.clone() });
        Ok(())
    }

    /// Keeps `msg` until JetStream is ready; fails when the backlog has no
    /// room for it (D-227).
    fn backlog_add(self: &Arc<Self>, msg: StreamMessage) -> Result<(), BrokerError> {
        let mut backlog = lock(&self.backlog);
        match self.ready.state() {
            ReadyState::Pending => {
                let size = msg.queued_bytes();
                if backlog.bytes.saturating_add(size) > self.backlog_max_bytes {
                    if !std::mem::replace(&mut backlog.full_logged, true) {
                        log_warn!(log(), "JetStream is not ready yet and its backlog is full: broadcasts fail until it is ready",
                            "max_bytes" => self.backlog_max_bytes);
                    }
                    return Err(err("JetStream is not ready yet and the broadcast backlog is full"));
                }
                backlog.bytes += size;
                backlog.messages.push(msg);
            }
            // JetStream became ready meanwhile (the backlog may already be flushed).
            ReadyState::Ready => {
                drop(backlog);
                return self.publish(&msg);
            }
            // It never will be: nothing is kept (the runner exits with the error).
            ReadyState::Failed(_) => {}
        }
        Ok(())
    }

    fn backlog_flush(self: &Arc<Self>) {
        let pending = std::mem::take(&mut *lock(&self.backlog)).messages;
        for msg in pending {
            let _ = self.publish(&msg);
        }
    }

    /// Upstream `addStreamConsumer`: makes sure the stream exists and a
    /// consumer copies it into the local broker. The consumers of streams
    /// subscribed here are kept. A failure is noted while the stream is
    /// subscribed here ([`ConsumerRetries`]).
    async fn add_stream_consumer(self: Arc<Self>, js: Js, stream: String) {
        if self.make_stream_consumer(&js, &stream).await {
            self.consumer_retries.forget(&stream);
        } else if self.tracker.has(&stream) {
            self.consumer_retries.failed(&stream);
            // The last subscriber may have left (and forgotten the stream)
            // since the check: its entry would stay.
            if !self.tracker.has(&stream) {
                self.consumer_retries.forget(&stream);
            }
        }
    }

    /// [`Inner::add_stream_consumer`]'s work; true when the consumer is there.
    /// A consumer made once the broker is shut down stops at once: the
    /// shutdown stops those it finds, and it may have come while this one
    /// was made.
    async fn make_stream_consumer(self: &Arc<Self>, js: &Js, stream: &str) -> bool {
        if let Err(e) = self.ensure_stream_exists(&js.js, stream).await {
            log_error!(log(), "failed to create JetStream stream", "stream" => stream, "error" => e.message);
            return false;
        }
        let mut attempts = 5;
        loop {
            let in_use = |s: &str| self.tracker.has(s);
            let mut made = None;
            let create = {
                let made = &mut made;
                move || async move {
                    let (handle, new) = self.create_consumer(js, stream).await?;
                    *made = Some(new);
                    Ok::<_, BoxError>(handle)
                }
            };
            let (res, mut dropped) = self.jconsumers.fetch(stream, in_use, create).await;
            let closed = self.closed.load(Ordering::SeqCst);
            if closed {
                dropped.extend(res.as_ref().ok().cloned());
            }
            self.drop_in_background(js, dropped);
            // Not before: a shutdown that finds it neither in the cache nor
            // here would leave it in NATS.
            if let Some(new) = made {
                new.cached();
            }
            if closed {
                return false;
            }
            match res {
                Ok(_) => {
                    self.jconsumers.touch(stream);
                    return true;
                }
                Err(e) if attempts > 0 && is_retryable(e.as_ref()) => {
                    attempts -= 1;
                    log_retry(Duration::from_millis(500), &e);
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
                Err(_) => return false,
            }
        }
    }

    /// Makes the consumer that `stream`, subscribed here, lacks (its first
    /// attempt failed, or JetStream was not ready then): a lookup in memory,
    /// and no wait while JetStream is not ready.
    fn add_consumer_if_missing(self: &Arc<Self>, stream: &str) {
        if self.ready.state() == ReadyState::Ready
            && self.jconsumers.peek(stream).is_none()
            && let Some(js) = self.js()
        {
            self.add_missing_consumer(js, stream);
        }
    }

    /// A later subscriber of `stream`, or a history read, finds no consumer:
    /// as the first subscriber, it makes the consumer or waits for the
    /// attempt under way, unless an attempt failed; then it starts the next
    /// one in the background if it is due ([`ConsumerRetries`]), and waits
    /// for none.
    fn add_missing_consumer(self: &Arc<Self>, js: Js, stream: &str) {
        match self.consumer_retries.next(stream) {
            Attempt::Wait => block_on(self.clone().add_stream_consumer(js, stream.to_owned())),
            Attempt::Background => {
                let task = runtime().spawn(self.clone().add_stream_consumer(js, stream.to_owned()));
                self.track(task.abort_handle());
            }
            Attempt::NotYet => {}
        }
    }

    /// Makes the first consumer of a copy of `stream`: its handle, for the
    /// cache, and the consumer, which is [`NewConsumer::cached`] after that.
    async fn create_consumer(
        self: &Arc<Self>,
        js: &Js,
        stream: &str,
    ) -> Result<(ConsumerHandle, NewConsumer), BoxError> {
        let mut attempt = FirstAttempt { inner: self, stream, state: Arc::default(), succeeded: false };
        let (messages, created, mut new) = self.open_consumer(js, stream, None, &attempt.state).await.map_err(|e| {
            e.log(Level::Error, stream);
            e.into_cause()
        })?;
        attempt.succeeded = true;
        let state = Arc::clone(&attempt.state);
        let (start, cached) = oneshot::channel();
        new.copy = Some(start);
        let (inner, copied) = (Arc::downgrade(self), stream.to_owned());
        let copy = copy_messages(cached, inner, js.clone(), copied, created, Arc::clone(&state), messages);
        let task = runtime().spawn(copy);
        #[cfg(test)]
        {
            let hook = lock(&self.before_cached).take();
            if let Some(hook) = hook {
                hook(self, &new.name);
            }
        }
        Ok((ConsumerHandle { stream: stream.to_owned(), state, task: task.abort_handle() }, new))
    }

    /// Makes a consumer that goes on with the copy of `stream`: from the
    /// message after the last one the copy holds, or from the stream's start
    /// when the copy holds none or comes from a stream NATS has made again
    /// since (`copied_from`: when NATS created the stream the copy comes from,
    /// as the consumer being made again knows). A copy without that (its
    /// consumer was dropped unused, or failed after copying) may come from a
    /// stream made again too, so it is copied again from the start. Copies
    /// the messages there are, and returns the consumer's later messages, when
    /// NATS created the stream, and the consumer, which `state` names now. One
    /// made for an attempt that then fails, is cancelled, or finds `state`
    /// retired is deleted.
    async fn open_consumer(
        self: &Arc<Self>,
        js: &Js,
        stream: &str,
        copied_from: Option<i128>,
        state: &CopyState,
    ) -> Result<(pull::Stream, i128, NewConsumer), ConsumerError> {
        let prefixed = format!("{STREAM_PREFIX}{stream}");
        let mut epochs = self.epochs.load(Ordering::SeqCst);
        let mut last = self.local.last_offset(stream);
        let created = if last == 0 && copied_from.is_none() {
            self.ensure_stream_exists(&js.js, stream).await.map_err(ConsumerError::create)?
        } else {
            // Check that the copy continues the stream NATS has (one request,
            // made only when the copy holds messages already or is being made
            // again).
            let (created, last_sequence) = match js.js.get_stream(&prefixed).await {
                Ok(found) => (created(found.cached_info()), found.cached_info().state.last_sequence),
                Err(e) if matches!(e.kind(), GetStreamErrorKind::JetStream(js) if js.error_code() == ErrorCode::STREAM_NOT_FOUND) =>
                {
                    self.jstreams.invalidate(stream);
                    (self.ensure_stream_exists(&js.js, stream).await.map_err(ConsumerError::create)?, 0)
                }
                Err(e) => return Err(ConsumerError::create(e)),
            };
            let made_again = last_sequence < last || copied_from.is_some_and(|c| c != created);
            if made_again {
                log_warn!(log(), "JetStream stream was made again, copying it from its start", "stream" => stream);
                self.after_stream_loss(js).await;
                // The copy starts again from what NATS has now.
                epochs = self.epochs.load(Ordering::SeqCst);
            } else if copied_from.is_none() {
                log_debug!(log(), "copying JetStream stream from its start: nothing shows the copy comes from it",
                    "stream" => stream);
            }
            if made_again || copied_from.is_none() {
                state.change_copy(|| self.restart_copy(stream, 0));
                last = 0;
            }
            created
        };
        let deliver_policy = match last {
            0 => consumer::DeliverPolicy::All,
            last => consumer::DeliverPolicy::ByStartSequence { start_sequence: last + 1 },
        };
        let config = pull::Config { ack_policy: consumer::AckPolicy::None, deliver_policy, ..Default::default() };
        let made = self.consumer_requests.create(&js.js, &prefixed, config).await;
        let (new, cons) = made.map_err(ConsumerError::Create)?;
        log_debug!(log(), "created JetStream consumer", "consumer" => &new.name, "stream" => stream);
        #[cfg(test)]
        {
            let hook = lock(&self.during_open).take();
            if let Some(hook) = hook {
                hook(self, &new.name);
            }
        }
        match self.start_copy(stream, &cons, state).await {
            Ok(messages) => {
                // Whoever retires it deletes the consumer it names then.
                let named = state.change_copy(|| {
                    new.name.clone_into(&mut lock(&state.name));
                    state.epochs.store(epochs, Ordering::SeqCst);
                });
                named.map(|()| (messages, created, new)).ok_or_else(ConsumerError::retired)
            }
            Err(e) => {
                new.delete().await;
                Err(e)
            }
        }
    }

    /// Copies the messages the new consumer `cons` of `stream` has now, and
    /// returns its later ones. A first fetch that fails, or that waits
    /// [`FIRST_FETCH_TIMEOUT`] for a message (its answer lost with the
    /// connection, say), fails the attempt: the copy would lack messages.
    async fn start_copy(
        &self,
        stream: &str,
        cons: &consumer::Consumer<pull::Config>,
        state: &CopyState,
    ) -> Result<pull::Stream, ConsumerError> {
        state.change_copy(|| self.stream_sync.touch_as(stream, &state.sync)).ok_or_else(ConsumerError::retired)?;
        #[cfg(test)]
        if self.failing_attempts.try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1)).is_ok() {
            return Err(ConsumerError::FirstMessages("a first fetch made to fail".into()));
        }
        let batch_size = if self.conf.history_limit == 0 { 100 } else { self.conf.history_limit };
        let mut batch = cons
            .fetch()
            .max_messages(batch_size)
            .messages()
            .await
            .map_err(|e| ConsumerError::FirstMessages(e.into()))?;
        loop {
            match tokio::time::timeout(FIRST_FETCH_TIMEOUT, batch.next()).await {
                Ok(Some(Ok(m))) => self.consume_message(state, stream, &m),
                Ok(Some(Err(e))) => return Err(ConsumerError::FirstMessages(e)),
                Ok(None) => break,
                Err(_) => {
                    return Err(ConsumerError::FirstMessages(
                        "timed out waiting for the consumer's first messages".into(),
                    ));
                }
            }
        }
        cons.messages().await.map_err(ConsumerError::create)
    }

    /// Makes the consumer of `stream` again ([`Inner::open_consumer`]) until
    /// it works or the broker is gone. Each attempt waits for the connection;
    /// failed ones back off from 100 ms to at most 5 s, and the first is
    /// logged. The old consumer is deleted if NATS still has it (a failed
    /// attempt deletes its own).
    async fn reopen(
        inner: &Weak<Self>,
        js: &Js,
        stream: &str,
        copied_from: i128,
        state: &CopyState,
    ) -> Option<(pull::Stream, i128)> {
        let client = js.js.client();
        let old = lock(&state.name).clone();
        for attempt in 0u32.. {
            // A broker shut down (or gone) never connects again, and another
            // consumer has the copy of a retired one.
            let inner = inner.upgrade().filter(|i| !i.closed.load(Ordering::SeqCst) && !state.is_retired())?;
            if client.connection_state() == State::Connected {
                match inner.open_consumer(js, stream, Some(copied_from), state).await {
                    Ok((messages, created, new)) => {
                        // The cache had its handle before the copy started:
                        // it still has, or has let go of it by the name it
                        // has now.
                        new.cached();
                        let _ = inner.consumer_requests.delete(&js.js, format!("{STREAM_PREFIX}{stream}"), old).await;
                        return Some((messages, created));
                    }
                    Err(_) if state.is_retired() => return None,
                    Err(e) => e.log(if attempt == 0 { Level::Error } else { Level::Debug }, stream),
                }
            }
            drop(inner);
            tokio::time::sleep(Duration::from_millis(100 << attempt.min(6)).min(CONSUMER_RETRY_MAX)).await;
        }
        None
    }

    /// Drops consumers that are not in the cache any more: their copies stop at
    /// once, and NATS deletes them in the background, one after the other, so
    /// that no subscriber waits for it.
    fn drop_in_background(&self, js: &Js, evicted: Vec<ConsumerHandle>) {
        if evicted.is_empty() {
            return;
        }
        let dropped: Vec<_> = evicted.iter().map(|handle| (self.stop_copy(handle), handle.stream.clone())).collect();
        let (js, timeout) = (js.js.clone(), self.consumer_requests.timeout);
        #[cfg(test)]
        let delay = Duration::from_millis(self.deletion_delay.load(Ordering::SeqCst));
        self.consumer_requests.start_deleting(async move {
            for (name, stream) in dropped {
                log_debug!(log(), "deleting JetStream consumer", "consumer" => &name, "stream" => &stream);
                #[cfg(test)]
                tokio::time::sleep(delay).await;
                delete_consumer(js.clone(), format!("{STREAM_PREFIX}{stream}"), name, timeout).await;
            }
        });
    }

    /// Stops the copy that the consumer of `handle` makes, and returns the
    /// consumer's name, which stays its last.
    fn stop_copy(&self, handle: &ConsumerHandle) -> String {
        handle.task.abort();
        self.leave_copy(&handle.stream, &handle.state);
        lock(&handle.state.name).clone()
    }

    /// Retires the consumer of `state`, and removes the sync state it has
    /// given `stream`, unless another consumer has given it its own since.
    fn leave_copy(&self, stream: &str, state: &CopyState) {
        state.retire();
        self.stream_sync.remove_own(stream, &state.sync);
    }

    /// Stores a message that the consumer of `state` delivered in the copy of
    /// `stream`, unless the consumer is retired.
    fn consume_message(&self, state: &CopyState, stream: &str, msg: &jetstream::Message) {
        let info = match msg.info() {
            Ok(info) => info,
            Err(e) => {
                log_error!(log(), "failed to get JetStream message metadata", "error" => e.to_string());
                return;
            }
        };
        let nanos = info.published.unix_timestamp_nanos();
        let ts = u64::try_from(nanos).map(|n| UNIX_EPOCH + Duration::from_nanos(n)).unwrap_or(UNIX_EPOCH);
        state.change_copy(|| {
            self.stream_sync.touch_as(stream, &state.sync);
            self.copy_message(stream, &msg.payload, info.stream_sequence, ts);
        });
    }

    /// Stores a message of `stream` in the copy at `offset`. When the copy
    /// stops before `offset - 1`, NATS no longer has the messages in between
    /// (`--history_limit`, `--history_ttl`): the copy starts again at this
    /// one, so a history request from before it is rejected rather than
    /// answered without them.
    fn copy_message(&self, stream: &str, payload: &[u8], offset: u64, ts: SystemTime) {
        let last = self.local.last_offset(stream);
        if last > 0 && offset > last + 1 {
            log_warn!(log(), "JetStream no longer has messages the copy lacks, history before them is not served",
                "stream" => stream, "missing" => format!("{}..{}", last + 1, offset - 1));
            self.restart_copy(stream, offset - 1);
        }
        if let Err(e) = self.local.store(stream, payload, offset, Some(ts)) {
            log_error!(log(), "failed to store message in local broker", "error" => e.message);
        }
    }

    /// Empties the copy of `stream`, which goes on after `offset`.
    fn restart_copy(&self, stream: &str, offset: u64) {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs());
        let deadline = i64::try_from(now).unwrap_or(i64::MAX).saturating_add(self.conf.history_ttl.saturating_mul(10));
        let _ = self.local.restore_stream(stream, offset, deadline, Vec::new());
    }

    /// Fails while the consumer of `stream` is made again (or has to be: one
    /// made while the broker took an epoch, [`Inner::copy_behind`], is made
    /// again now), and while a copy of `stream` has no consumer (dropped
    /// unused, or not made), or the stream is subscribed here without one
    /// (its copy may be empty for want of it): the copy may lack the latest
    /// messages. A copy goes on only with a consumer
    /// ([`Inner::open_consumer`]).
    fn copy_is_current(&self, stream: &str) -> Result<(), BrokerError> {
        let again = || Err(err(format!("the history of {stream} is being copied from JetStream again")));
        match self.jconsumers.peek(stream) {
            Some(handle) if self.copy_behind(&handle.state) => {
                // Made while an epoch was taken, before the epoch could tell
                // its task.
                if !handle.state.stale.swap(true, Ordering::SeqCst) {
                    handle.state.lost.notify_one();
                }
                again()
            }
            Some(handle) if handle.state.stale.load(Ordering::SeqCst) => again(),
            None if self.local.last_offset(stream) > 0 || self.tracker.has(stream) => {
                Err(err(format!("the history of {stream} is not being copied from JetStream")))
            }
            _ => Ok(()),
        }
    }

    /// Whether the broker has taken an epoch since the attempt that made the
    /// consumer of a copy started: its check of the stream may come from
    /// before the epoch, so it is made again.
    fn copy_behind(&self, state: &CopyState) -> bool {
        self.epochs.load(Ordering::SeqCst) != state.epochs.load(Ordering::SeqCst)
    }

    /// Readies the copy of `stream` for a history read: makes the consumer
    /// that a stream subscribed here lacks ([`Inner::add_consumer_if_missing`]),
    /// waits while the copy is busy ([`StreamsSynchronizer::sync`]), and
    /// fails, before and after that wait, while the copy may lack messages
    /// ([`Inner::copy_is_current`]).
    fn ready_for_history(self: &Arc<Self>, stream: &str) -> Result<(), BrokerError> {
        if self.tracker.has(stream) {
            self.add_consumer_if_missing(stream);
        }
        self.copy_is_current(stream)?;
        self.stream_sync.sync(stream);
        self.copy_is_current(stream)
    }

    /// Stops background work and closes the connection (idempotent). The
    /// consumers stay in NATS until they are inactive, except those being made
    /// or deleted now ([`ConsumerRequests::close`]).
    fn close(&self, remaining: Duration) {
        let deadline = tokio::time::Instant::now() + remaining.min(DRAIN_TIMEOUT);
        if self.closed.swap(true, Ordering::SeqCst) {
            return;
        }
        // Before the cache is emptied: see there.
        self.consumer_requests.begin_close();
        // Never published now: their memory goes back.
        *lock(&self.backlog) = Backlog::default();
        for task in lock(&self.tasks).drain(..) {
            task.abort();
        }
        if let Some(watcher) = lock(&self.watcher).take() {
            watcher.abort();
        }
        for handle in self.jconsumers.drain() {
            self.stop_copy(&handle);
        }
        self.stream_sync.close();
        self.jstreams.drain();
        *write(&self.js) = None;
        if let Some(client) = lock(&self.client).take() {
            let requests = Arc::clone(&self.consumer_requests);
            block_on(async move {
                requests.close(client.connection_state() == State::Connected, deadline).await;
                let _ = tokio::time::timeout_at(deadline, client.drain()).await;
            });
        }
        let _ = self.local.shutdown();
        // Unblock anyone still waiting for JetStream.
        let mut state = lock(&self.ready.state);
        if *state == ReadyState::Pending {
            *state = ReadyState::Failed("NATS broker is shut down".into());
        }
        drop(state);
        self.ready.cv.notify_all();
    }
}

/// A session's value and the revision it was read at.
type Revisioned = (bytes::Bytes, u64);

/// The key-value operations of a session keepalive, so that its interleavings
/// with commits can be tested without a server.
trait SessionKv {
    /// The value of `key` and its revision; `None` when the key is missing or
    /// deleted.
    fn latest(&self, key: &str) -> impl Future<Output = Result<Option<Revisioned>, String>> + Send;

    /// Writes `value` to `key` if `revision` is still the key's latest
    /// revision (JetStream's expected last subject sequence); `Ok(false)` when
    /// it is not, including when the key has been deleted or has expired.
    fn update(
        &self,
        key: &str,
        value: bytes::Bytes,
        revision: u64,
    ) -> impl Future<Output = Result<bool, String>> + Send;
}

impl SessionKv for kv::Store {
    async fn latest(&self, key: &str) -> Result<Option<Revisioned>, String> {
        match self.entry(key).await.map_err(|e| e.to_string())? {
            Some(entry) if entry.operation == kv::Operation::Put => Ok(Some((entry.value, entry.revision))),
            _ => Ok(None),
        }
    }

    async fn update(&self, key: &str, value: bytes::Bytes, revision: u64) -> Result<bool, String> {
        match kv::Store::update(self, key, value, revision).await {
            Ok(_) => Ok(true),
            Err(e) if e.kind() == kv::UpdateErrorKind::WrongLastRevision => Ok(false),
            Err(e) => Err(write_error(&e)),
        }
    }
}

/// What a failed conditional write says: the publish error it wraps says more
/// than its kind ("failed getting entry").
fn write_error(e: &kv::UpdateError) -> String {
    std::error::Error::source(e).map_or_else(|| e.to_string(), ToString::to_string)
}

/// Refresh only the revision read. If a move raced the touch, report it.
async fn refresh_session(kv: &impl SessionKv, key: &str) -> Result<(), BrokerError> {
    let (value, revision) = kv
        .latest(key)
        .await
        .map_err(|e| decorate("failed to restore session from NATS", e))?
        .ok_or_else(|| decorate("failed to restore session from NATS", "nats: key not found"))?;
    write_back_session(kv, key, value, revision).await
}

/// The write of [`refresh_session`]: `value` as read at `revision`. A newer
/// revision means a commit has written the key since, which restarted its TTL
/// too, so the touch has nothing left to do and succeeds.
async fn write_back_session(
    kv: &impl SessionKv,
    key: &str,
    value: bytes::Bytes,
    revision: u64,
) -> Result<(), BrokerError> {
    let moved = value.as_ref() == super::MOVED_SESSION;
    let written = kv.update(key, value, revision).await.map_err(|e| decorate("failed to touch session in NATS", e))?;
    if moved
        || (!written
            && kv
                .latest(key)
                .await
                .map_err(|e| decorate("failed to touch session in NATS", e))?
                .is_some_and(|(v, _)| v.as_ref() == super::MOVED_SESSION))
    {
        return Err(BrokerError::session_moved());
    }
    Ok(())
}

/// [`refresh_session`] for each of `keys`, at most [`REQUESTS_IN_FLIGHT`] at
/// once, each on its own: one that fails does not stop the others. The
/// results retain request order so moved IDs match.
async fn refresh_sessions<K>(kv: Arc<K>, keys: Vec<String>) -> Vec<Result<(), BrokerError>>
where
    K: SessionKv + Send + Sync + 'static,
{
    let mut results = vec![Ok(()); keys.len()];
    let mut indices = HashMap::new();
    let mut keys = keys.into_iter().enumerate();
    let mut running = JoinSet::new();
    loop {
        while running.len() < REQUESTS_IN_FLIGHT
            && let Some((index, key)) = keys.next()
        {
            let kv = Arc::clone(&kv);
            let task = running.spawn(async move { refresh_session(&*kv, &key).await });
            indices.insert(task.id(), index);
        }
        let Some(done) = running.join_next_with_id().await else { return results };
        let (id, result) = done.unwrap_or_else(|e| (e.id(), Err(decorate("failed to touch session in NATS", e))));
        results[indices.remove(&id).expect("scheduled session")] = result;
    }
}

/// The output of `work` if it is there by `deadline`. [`tokio::time::timeout_at`]
/// alone also takes one that came later, but before it looked.
async fn by<T>(
    deadline: tokio::time::Instant,
    work: impl Future<Output = T>,
) -> Result<T, tokio::time::error::Elapsed> {
    let output = tokio::time::timeout_at(deadline, work).await?;
    if tokio::time::Instant::now() < deadline {
        return Ok(output);
    }
    tokio::time::timeout_at(deadline, std::future::pending()).await
}

/// The index that ends the `subject` of an answer, written as the request's
/// reply subject has it: `parse` alone takes "00" and "+0" for 0 too.
fn answered_index(subject: &str) -> Option<usize> {
    let (_, index) = subject.rsplit_once('.')?;
    let canonical = index == "0" || index.starts_with(|c| matches!(c, '1'..='9'));
    index.parse().ok().filter(|_| canonical)
}

/// The last sequence of each of the JetStream streams `names`: 0 for one that
/// does not exist, `None` for a name JetStream refuses. One `STREAM.INFO`
/// request each, at most [`REQUESTS_IN_FLIGHT`] unanswered at once; the first
/// that fails, or is not answered within `timeout`, fails the call. The
/// answers are read once a batch is sent, so sending it takes no longer than
/// its first request may wait.
///
/// The answers come to a subscription of the call's own, which goes when the
/// call ends, dropped or not. The client's own requests (`get_stream`) share
/// one that stays, and leave an entry in the client for each request never
/// answered, until the connection is gone: up to a batch of them for each
/// call that fails.
async fn last_sequences(
    js: &jetstream::Context,
    names: &[String],
    timeout: Duration,
) -> Result<Vec<Option<u64>>, BoxError> {
    let deadline = || tokio::time::Instant::now() + timeout;
    let client = js.client();
    let inbox = client.new_inbox();
    let mut answers = by(deadline(), client.subscribe(format!("{inbox}.*"))).await??;
    let mut last = vec![None; names.len()];
    let mut names = names.iter().enumerate();
    // The deadlines by index: the first request was sent first.
    let mut unanswered = BTreeMap::new();
    loop {
        while unanswered.len() < REQUESTS_IN_FLIGHT
            && let Some((index, name)) = names.next()
        {
            // Makes no request: it only checks the name.
            if js.get_stream_no_info(name).await.is_err() {
                continue;
            }
            let request = async_nats::Request::new().inbox(format!("{inbox}.{index}")).payload("null".into());
            let deadline = deadline();
            let first = unanswered.first_key_value().map_or(deadline, |(_, &first)| first);
            by(first, js.send_request(format!("STREAM.INFO.{name}"), request)).await??;
            unanswered.insert(index, deadline);
        }
        let Some((_, &deadline)) = unanswered.first_key_value() else { return Ok(last) };
        let answer = by(deadline, answers.next()).await?.ok_or("the connection is closed")?;
        let index = answered_index(&answer.subject).filter(|index| unanswered.remove(index).is_some());
        let Some(index) = index else { continue };
        if answer.status == Some(async_nats::StatusCode::NO_RESPONDERS) {
            return Err("no responders: is JetStream enabled?".into());
        }
        last[index] = match serde_json::from_slice::<Response<stream::Info>>(&answer.payload)? {
            Response::Ok(info) => Some(info.state.last_sequence),
            Response::Err { error } if error.error_code() == ErrorCode::STREAM_NOT_FOUND => Some(0),
            Response::Err { error } => return Err(error.into()),
        };
    }
}

/// A create or compare-and-set, never an unconditional put over a move.
async fn save_session(kv: &kv::Store, key: &str, data: bytes::Bytes) -> Result<(), BrokerError> {
    let failure = |e| decorate("failed to save session to NATS", e);
    for _ in 0..super::TAKE_ATTEMPTS {
        let saved = match kv.latest(key).await.map_err(failure)? {
            Some((value, _)) if value.as_ref() == super::MOVED_SESSION => return Err(BrokerError::session_moved()),
            Some((_, revision)) => SessionKv::update(kv, key, data.clone(), revision).await.map_err(failure)?,
            None => match kv.create(key, data.clone()).await {
                Ok(_) => true,
                Err(e) if e.kind() == kv::CreateErrorKind::AlreadyExists => false,
                Err(e) => return Err(failure(e.to_string())),
            },
        };
        if saved {
            return Ok(());
        }
    }
    Err(err("too many concurrent session updates"))
}

/// Writes the later of `at` and the time kept under `key` (unix
/// microseconds, as text), at the revision read, so that a write made
/// meanwhile is read again. Every write restarts the entry's age; a write
/// made meanwhile of `at` or later does too, so it is enough. One of an
/// earlier time is written over ([`REVOKE_ATTEMPTS`] times at most).
async fn keep_later_revocation(kv: &kv::Store, key: &str, at: i64) -> Result<(), String> {
    for attempt in 0..REVOKE_ATTEMPTS {
        let kept = kv.latest(key).await?;
        let later = |value: i64| bytes::Bytes::from(value.to_string());
        let written = match kept {
            Some((value, revision)) => {
                let stored = std::str::from_utf8(&value).ok().and_then(|v| v.parse::<i64>().ok());
                if attempt > 0 && stored.is_some_and(|s| s >= at) {
                    return Ok(());
                }
                SessionKv::update(kv, key, later(stored.map_or(at, |s| s.max(at))), revision).await?
            }
            None => match kv.create(key, later(at)).await {
                Ok(_) => true,
                Err(e) if e.kind() == kv::CreateErrorKind::AlreadyExists => false,
                Err(e) => return Err(e.to_string()),
            },
        };
        if written {
            return Ok(());
        }
    }
    Err("the revocation changed on every attempt to write it".to_owned())
}

/// What [`fetch_bucket_with_ttl`] does with an existing bucket whose TTL
/// differs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NewTtl {
    /// Deletes it and creates it again (upstream).
    Recreate,
    /// Sets its TTL, keeping its entries and its other settings, its
    /// replicas included (D-214).
    Update,
}

/// The revocation and session buckets, in the order their TTLs are set,
/// with their TTLs under `conf` and what a new TTL does to each (D-214).
/// The revocation bucket comes first: a start it fails leaves the session
/// bucket as it was (one that was missing is made, empty, before).
fn kv_buckets(conf: &Config) -> [(&'static str, Duration, NewTtl); 2] {
    [(REVOCATIONS_BUCKET, revocation_ttl(conf), NewTtl::Update), (KV_BUCKET, secs(conf.sessions_ttl), NewTtl::Recreate)]
}

/// Upstream `fetchBucketWithTTL`: creates the bucket, or reuses an existing
/// one, recreating it (or updating it, [`NewTtl`]) when its TTL differs from
/// `ttl`.
async fn fetch_bucket_with_ttl(
    js: &jetstream::Context,
    key: &str,
    ttl: Duration,
    new_ttl: NewTtl,
) -> Result<kv::Store, BrokerError> {
    fetch_bucket_updating(js, key, ttl, new_ttl, update_bucket_ttl).await
}

/// [`fetch_bucket_with_ttl`], whose TTL updates `update` makes (as
/// [`update_bucket_ttl`]).
async fn fetch_bucket_updating(
    js: &jetstream::Context,
    key: &str,
    ttl: Duration,
    new_ttl: NewTtl,
    update: impl AsyncFn(
        &jetstream::Context,
        &kv::bucket::Status,
        Duration,
    ) -> Result<(), jetstream::context::UpdateStreamError>,
) -> Result<kv::Store, BrokerError> {
    loop {
        if let Some(store) = create_bucket(js, key, ttl).await? {
            return Ok(store);
        }
        let bucket =
            js.get_key_value(key).await.map_err(|e| decorate(format!("failed to retrieve bucket: {key}"), e))?;
        let status =
            bucket.status().await.map_err(|e| decorate(format!("failed to retrieve bucket status: {key}"), e))?;
        if status.max_age() == ttl {
            return Ok(bucket);
        }
        if new_ttl == NewTtl::Update {
            let old_ttl = go_duration(status.max_age());
            log_info!(log(), "bucket TTL has been changed, updating the bucket", "bucket" => key,
                "old_ttl" => old_ttl.as_str(), "ttl" => go_duration(ttl));
            let Err(e) = update(js, &status, ttl).await else { return Ok(bucket) };
            match after_failed_update(&e.kind(), status.max_age(), ttl) {
                AfterFailedUpdate::CreateAgain => continue,
                AfterFailedUpdate::Keep => {
                    log_warn!(log(), "failed to update the bucket TTL, keeping its TTL", "bucket" => key,
                        "ttl" => old_ttl, "error" => js_error_text(&e));
                }
                AfterFailedUpdate::Refuse => {
                    return Err(decorate(
                        format!(
                            "the bucket {key} keeps entries for {old_ttl}, less than {}: allow the NATS user \
                             $JS.API.STREAM.UPDATE.KV_{key}, set its TTL with the NATS tools, or lower \
                             --sessions_ttl",
                            go_duration(ttl)
                        ),
                        js_error_text(&e),
                    ));
                }
            }
            return Ok(bucket);
        }
        // The TTL changed: discard the bucket and create a new one.
        log_warn!(
            log(),
            "bucket TTL has been changed, recreating the bucket",
            "bucket" => key,
            "old_ttl" => go_duration(status.max_age()),
            "ttl" => go_duration(ttl),
        );
        js.delete_key_value(key).await.map_err(|e| decorate(format!("failed to delete bucket: {key}"), e))?;
    }
}

/// Creates the bucket `key` with TTL `ttl`, or opens it when it has that
/// TTL already (a timed out request is made again): `None` when the bucket
/// exists with another TTL, left as it is.
async fn create_bucket(js: &jetstream::Context, key: &str, ttl: Duration) -> Result<Option<kv::Store>, BrokerError> {
    let mut attempts = 5;
    loop {
        let config = kv::Config { bucket: key.to_owned(), max_age: ttl, num_replicas: 1, ..Default::default() };
        match js.create_key_value(config).await {
            Ok(store) => return Ok(Some(store)),
            Err(e) if e.kind() == jetstream::context::CreateKeyValueErrorKind::TimedOut && attempts > 0 => {
                attempts -= 1;
                log_warn!(log(), "failed to retrieve bucket, retrying in 500ms...", "bucket" => key);
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            Err(e) if stream_name_in_use(&e) => return Ok(None),
            Err(e) => return Err(decorate(format!("failed to create bucket: {key}"), js_error_text(&e))),
        }
    }
}

/// What [`fetch_bucket_with_ttl`] does with a bucket whose TTL it failed
/// to update.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AfterFailedUpdate {
    /// Deleted meanwhile: it is created again.
    CreateAgain,
    /// Refused (as without the permission to update streams), it keeps its
    /// entries as long as asked, or for ever (no TTL): it is used as it is.
    Keep,
    /// Refused, it would drop them before the sessions they refuse expire:
    /// it is not used.
    Refuse,
}

/// [`AfterFailedUpdate`] for an update of a bucket with TTL `old` (zero:
/// none) to `ttl` that failed with `kind`.
fn after_failed_update(
    kind: &jetstream::context::CreateStreamErrorKind,
    old: Duration,
    ttl: Duration,
) -> AfterFailedUpdate {
    if *kind == jetstream::context::CreateStreamErrorKind::NotFound {
        AfterFailedUpdate::CreateAgain
    } else if old.is_zero() || old >= ttl {
        AfterFailedUpdate::Keep
    } else {
        AfterFailedUpdate::Refuse
    }
}

/// Sets the TTL of the existing bucket whose `status` was read to `ttl` (and
/// its duplicate window, which may not exceed it), keeping its entries and
/// other settings.
async fn update_bucket_ttl(
    js: &jetstream::Context,
    status: &kv::bucket::Status,
    ttl: Duration,
) -> Result<(), jetstream::context::UpdateStreamError> {
    let mut config = status.info.config.clone();
    config.max_age = ttl;
    config.duplicate_window = config.duplicate_window.min(ttl);
    js.update_stream(config).await.map(drop)
}

impl Broker for Nats {
    /// Connects (in the background, retrying) and initializes JetStream asynchronously.
    fn start(&self) -> Result<(), BrokerError> {
        let nconf = self.inner.nconf.clone();
        // A client that runs out of reconnect attempts is closed for good: the
        // runner exits with it, as with a JetStream that never initializes.
        let weak = Arc::downgrade(&self.inner);
        let gave_up = move |e: crate::nats::NatsError| {
            if let Some(done) = weak.upgrade().and_then(|inner| lock(&inner.done).take()) {
                let _ = done.send(err(e.0));
            }
        };
        let client =
            block_on(async move { client::connect(&nconf, log().clone(), gave_up).await }).map_err(|e| err(e.0))?;
        *lock(&self.inner.client) = Some(client.clone());
        let inner = self.inner.clone();
        let task = runtime().spawn(async move {
            match inner.init_jetstream_with_retry(Client::clone(&client)).await {
                Ok(()) => {
                    inner.ready.set(ReadyState::Ready);
                    // Publishing blocks on the NATS runtime: flush from a plain thread.
                    let flusher = inner.clone();
                    let _ = std::thread::Builder::new()
                        .name("cabby-nats-backlog".into())
                        .spawn(move || flusher.backlog_flush());
                }
                Err(e) => {
                    inner.ready.set(ReadyState::Failed(e.clone()));
                    // Messages kept while waiting can no longer be published.
                    *lock(&inner.backlog) = Backlog::default();
                    if let Some(done) = lock(&inner.done).take() {
                        let _ = done.send(err(e));
                    }
                }
            }
        });
        self.inner.track(task.abort_handle());
        Ok(())
    }

    fn shutdown(&self) -> Result<(), BrokerError> {
        self.shutdown_within(DRAIN_TIMEOUT)
    }

    fn shutdown_within(&self, remaining: Duration) -> Result<(), BrokerError> {
        self.inner.close(remaining);
        Ok(())
    }

    fn announce(&self) -> String {
        let c = &self.inner.conf;
        format!(
            "Using NATS broker: {} (history limit: {}, history ttl: {}s, sessions ttl: {}s)",
            self.inner.nconf.filtered_servers(),
            c.history_limit,
            c.history_ttl,
            c.sessions_ttl
        )
    }

    fn handle_broadcast(&self, msg: &StreamMessage) -> Result<(), BrokerError> {
        if msg.meta.as_ref().is_some_and(|m| m.transient) {
            if let Some(b) = &self.inner.broadcaster {
                b.broadcast(msg);
            }
            return Ok(());
        }
        if self.inner.ready.wait(JETSTREAM_READY_TIMEOUT).is_err() {
            log_debug!(log(), "JetStream is not ready yet to publish messages, add to backlog");
            return self.inner.backlog_add(msg.clone());
        }
        self.inner.publish(msg)
    }

    fn handle_command(&self, msg: &RemoteCommandMessage) -> Result<(), BrokerError> {
        if let Some(b) = &self.inner.broadcaster {
            b.broadcast_command(msg);
        }
        Ok(())
    }

    fn subscribe(&self, stream: &str) -> String {
        let is_new = self.inner.tracker.add(stream, &mut || {
            if let Some(b) = &self.inner.broadcaster {
                b.subscribe(stream);
            }
        });
        // Without JetStream there is no history to copy (upstream requires it).
        if is_new {
            if let Ok(js) = self.inner.js_ready() {
                block_on(self.inner.clone().add_stream_consumer(js, stream.to_owned()));
            }
        } else {
            self.inner.add_consumer_if_missing(stream);
        }
        stream.to_owned()
    }

    fn unsubscribe(&self, stream: &str) -> String {
        // Its consumer is in use until the tracker lets the stream go, however
        // long the tracker's lock takes: a subscriber that comes back within
        // the TTL finds it, though the sweep evicts the consumers of streams
        // the tracker does not have. Pinned, as the cache's lock cannot be
        // taken under the tracker's, which a fetch takes the other way round.
        let _pinned = self.inner.jconsumers.pin(stream);
        self.inner.tracker.remove(stream, &mut || {
            self.inner.consumer_retries.forget(stream);
            // No history read waits for the stream now (a kept consumer's
            // messages touch it again; dropping it removes that).
            self.inner.stream_sync.remove(stream);
            if let Some(b) = &self.inner.broadcaster {
                b.unsubscribe(stream);
            }
        });
        stream.to_owned()
    }

    fn history_from(&self, stream: &str, epoch: &str, offset: u64) -> Result<Vec<StreamMessage>, BrokerError> {
        self.inner.ready.wait(JETSTREAM_READY_TIMEOUT)?;
        self.inner.ready_for_history(stream)?;
        self.inner.local.history_from(stream, epoch, offset)
    }

    fn history_since(&self, stream: &str, ts: i64) -> Result<Option<Vec<StreamMessage>>, BrokerError> {
        self.inner.ready.wait(JETSTREAM_READY_TIMEOUT)?;
        self.inner.ready_for_history(stream)?;
        self.inner.local.history_since(stream, ts)
    }

    fn commit_session(&self, sid: &str, session: &dyn Cacheable) -> Result<(), BrokerError> {
        let js = self.inner.js_ready()?;
        let data = session.to_cache_entry().map_err(|e| decorate("failed to serialize session", e))?;
        let key = format!("{SESSIONS_PREFIX}{sid}");
        block_on(async move { save_session(&js.kv, &key, data.into()).await })
    }

    fn restore_session(&self, sid: &str) -> Result<Option<Vec<u8>>, BrokerError> {
        let js = self.inner.js_ready()?;
        let key = format!("{SESSIONS_PREFIX}{sid}");
        block_on(async move { js.kv.get(key).await })
            .map(|v| v.filter(|b| b.as_ref() != super::MOVED_SESSION).map(|b| b.to_vec()))
            .map_err(|e| decorate("failed to restore session from NATS", e))
    }

    /// A read and a move at the revision read (JetStream's expected last
    /// subject sequence).
    fn take_session(&self, sid: &str, take: &mut dyn FnMut(&[u8]) -> bool) -> Result<Option<Vec<u8>>, BrokerError> {
        let kv = self.inner.js_ready()?.kv;
        let key = format!("{SESSIONS_PREFIX}{sid}");
        take_by_compare(
            take,
            || {
                let (kv, key) = (kv.clone(), key.clone());
                block_on(async move { kv.latest(&key).await })
                    .map(|v| {
                        v.filter(|(data, _)| data.as_ref() != super::MOVED_SESSION)
                            .map(|(data, revision)| (data.to_vec(), revision))
                    })
                    .map_err(|e| decorate("failed to restore session from NATS", e))
            },
            |_, revision| {
                let (kv, key) = (kv.clone(), key.clone());
                block_on(async move {
                    SessionKv::update(&*kv, &key, bytes::Bytes::from_static(super::MOVED_SESSION), revision)
                        .await
                        .map_err(|e| decorate("failed to move session in NATS", e))
                })
            },
        )
    }

    fn touch_session(&self, sid: &str) -> Result<(), BrokerError> {
        let js = self.inner.js_ready()?;
        let key = format!("{SESSIONS_PREFIX}{sid}");
        block_on(async move { refresh_session(&*js.kv, &key).await })
    }

    /// The touches run on the NATS runtime, several at once
    /// ([`refresh_sessions`]); each as a touch of its session alone runs.
    fn touch_sessions(&self, sids: &[String]) -> Result<Vec<String>, TouchFailures> {
        if sids.is_empty() {
            return Ok(vec![]);
        }
        let js = self.inner.js_ready().map_err(|e| TouchFailures::all(sids.len(), e))?;
        let keys = sids.iter().map(|sid| format!("{SESSIONS_PREFIX}{sid}")).collect();
        TouchFailures::of(sids, block_on(refresh_sessions(js.kv, keys)))
    }

    /// A read, then a write of the later time at the revision read
    /// ([`keep_later_revocation`]).
    fn record_revocation(&self, identifiers: &str, at: i64) -> Result<(), BrokerError> {
        let kv = self.inner.js_ready()?.revocations;
        let key = revocation_key(identifiers);
        block_on(async move { keep_later_revocation(&kv, &key, at).await })
            .map_err(|e| decorate("failed to keep a remote disconnect in NATS", e))
    }

    fn revoked_at(&self, identifiers: &str) -> Result<Option<i64>, BrokerError> {
        let kv = self.inner.js_ready()?.revocations;
        let key = revocation_key(identifiers);
        let value = block_on(async move { kv.get(key).await })
            .map_err(|e| decorate("failed to read remote disconnects from NATS", e))?;
        value
            .map(|v| std::str::from_utf8(&v).ok().and_then(|v| v.parse().ok()))
            .map(|at| at.ok_or_else(|| err("failed to read remote disconnects from NATS, cause: not a time")))
            .transpose()
    }

    fn delete_session(&self, sid: &str) -> Result<(), BrokerError> {
        let js = self.inner.js_ready()?;
        let key = format!("{SESSIONS_PREFIX}{sid}");
        // A delete marker: a missing key is not an error.
        block_on(async move { js.kv.delete(key).await })
            .map_err(|e| decorate("failed to delete session from NATS", e))?;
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
        Err(err("presence not supported"))
    }

    fn presence_remove(&self, _stream: &str, _sid: &str) -> Result<Option<PresenceEvent>, BrokerError> {
        Err(err("presence not supported"))
    }

    fn presence_info(&self, _stream: &str, _opts: Option<&PresenceInfoOptions>) -> Result<PresenceInfo, BrokerError> {
        Err(err("presence not supported"))
    }

    fn touch_presence(&self, _sid: &str) -> Result<(), BrokerError> {
        Ok(())
    }

    fn peak(&self, _stream: &str) -> Result<Option<StreamMessage>, BrokerError> {
        Ok(None)
    }

    /// Read from JetStream (one `STREAM.MSG.GET` request), not from the copy:
    /// a stream not subscribed to here has none, and a copy may be a message
    /// behind one already broadcast. A stream made with a longer `max_age`
    /// than `history_ttl` may still hold a message that is too old.
    fn latest_message(&self, stream: &str) -> Result<Option<StreamMessage>, BrokerError> {
        let js = self.inner.js_ready()?;
        if self.inner.conf.history_limit == 0 {
            return Ok(None);
        }
        let failed = |e: &dyn std::fmt::Display| decorate("failed to read the last message from JetStream", e);
        let subject = format!("{STREAM_PREFIX}{stream}");
        let last = block_on(async move {
            let stream = js.js.get_stream_no_info(&subject).await.map_err(|e| failed(&e))?;
            match stream.get_last_raw_message_by_subject(&subject).await {
                Ok(message) => Ok(Some(message)),
                Err(e) => match e.kind() {
                    LastRawMessageErrorKind::NoMessageFound => Ok(None),
                    LastRawMessageErrorKind::JetStream(js) if js.error_code() == ErrorCode::STREAM_NOT_FOUND => {
                        Ok(None)
                    }
                    _ => Err(failed(&e)),
                },
            }
        })?;
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
        let oldest = i64::try_from(now.as_secs()).unwrap_or(i64::MAX).saturating_sub(self.inner.conf.history_ttl);
        Ok(last.filter(|message| message.time.unix_timestamp() >= oldest).map(|message| StreamMessage {
            stream: stream.to_owned(),
            data: String::from_utf8_lossy(&message.payload).into_owned(),
            offset: message.sequence,
            epoch: self.epoch(),
            meta: None,
        }))
    }

    /// When NATS created the JetStream stream (one `STREAM.INFO` request): a
    /// stream deleted and made again keeps the shared epoch.
    fn stream_incarnation(&self, stream: &str) -> Result<Option<i128>, BrokerError> {
        let js = self.inner.js_ready()?;
        let name = format!("{STREAM_PREFIX}{stream}");
        block_on(async move {
            match js.js.get_stream(&name).await {
                Ok(found) => Ok(Some(created(found.cached_info()))),
                Err(e) => match e.kind() {
                    GetStreamErrorKind::JetStream(js) if js.error_code() == ErrorCode::STREAM_NOT_FOUND => Ok(Some(0)),
                    _ => Err(decorate("failed to read the stream from JetStream", e)),
                },
            }
        })
    }

    fn shares_history(&self) -> bool {
        true
    }

    /// The last sequence of each stream's JetStream stream (one `STREAM.INFO`
    /// request per stream, several at once, [`last_sequences`]) with the shared
    /// epoch. Reads no message and creates no consumer; a stream without a
    /// JetStream stream is empty, and one whose name JetStream refuses unknown.
    /// A request that fails otherwise (not answered in time, refused) fails the
    /// call there, without waiting for the other streams' requests: the
    /// catch-up asks for them again later.
    fn stream_positions(&self, streams: &[&str]) -> Result<Vec<StreamPosition>, BrokerError> {
        let js = self.inner.js_ready()?.js;
        let epoch = self.epoch();
        let names: Vec<String> = streams.iter().map(|s| format!("{STREAM_PREFIX}{s}")).collect();
        let last = block_on(async move { last_sequences(&js, &names, POSITION_TIMEOUT).await })
            .map_err(|e| decorate("failed to read stream positions from JetStream", e))?;
        Ok(last
            .into_iter()
            .map(|seq| match seq {
                Some(0) => StreamPosition::Empty,
                Some(offset) if !epoch.is_empty() => StreamPosition::At { epoch: epoch.clone(), offset },
                _ => StreamPosition::Unknown,
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stream_sync_waits_for_idle() {
        let s = StreamSync::new();
        let start = Instant::now();
        s.sync();
        assert!(start.elapsed() < STREAM_HISTORY_SYNC_PERIOD);

        s.restart();
        let start = Instant::now();
        s.sync();
        let waited = start.elapsed();
        assert!(waited >= STREAM_HISTORY_SYNC_PERIOD / 2, "{waited:?}");
        assert!(waited < STREAM_HISTORY_SYNC_TIMEOUT * 2, "{waited:?}");
    }

    #[test]
    fn stream_sync_idle_releases_waiters() {
        let s = Arc::new(StreamSync::new());
        s.restart();
        s.idle();
        let start = Instant::now();
        s.sync();
        assert!(start.elapsed() < STREAM_HISTORY_SYNC_PERIOD);
    }

    /// A JetStream that is ready, or has failed, and a stream that is idle
    /// answer without a wait: the calling thread keeps its command pool seat
    /// ([`blocking::wait`] is not called). A wait still goes through it.
    #[test]
    fn settled_states_answer_without_a_wait() {
        thread_local! {
            static WAITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        }
        fn hook(wait: &mut dyn FnMut()) {
            WAITS.with(|w| w.set(w.get() + 1));
            wait();
        }
        let waits = || WAITS.with(std::cell::Cell::get);
        blocking::set_thread_hook(Some(hook));
        let ready = Ready::new;
        let lapsed = StreamSync::new();
        lapsed.restart();
        std::thread::sleep(STREAM_HISTORY_SYNC_PERIOD);

        let answers = (
            ready(ReadyState::Ready).wait(Duration::from_secs(1)),
            ready(ReadyState::Failed("e".into())).wait(Duration::from_secs(1)).map_err(|e| e.message),
        );
        StreamSync::new().sync();
        lapsed.sync();
        let without = waits();
        let pending = ready(ReadyState::Pending).wait(Duration::from_millis(1)).map_err(|e| e.message);
        let busy = StreamSync::new();
        busy.restart();
        busy.sync();
        let with = waits();
        blocking::set_thread_hook(None);

        assert_eq!((Ok(()), Err("e".to_owned())), answers);
        assert_eq!(0, without, "no wait for a settled state");
        assert_eq!(Err("timeout waiting for JetStream to be ready".to_owned()), pending);
        assert_eq!(2, with, "a pending JetStream and a busy stream wait through the hook");
    }

    #[derive(Default)]
    struct Recorder(Mutex<Vec<StreamMessage>>);

    impl Broadcaster for Recorder {
        fn broadcast(&self, msg: &StreamMessage) {
            lock(&self.0).push(msg.clone());
        }
        fn broadcast_command(&self, _msg: &RemoteCommandMessage) {}
        fn subscribe(&self, _stream: &str) {}
        fn unsubscribe(&self, _stream: &str) {}
    }

    /// A loopback port that is free now and that no other test of this
    /// process got: the OS can hand a released port to a second `bind(0)`.
    /// Another process may still take it before a server binds it, which
    /// [`NatsProcess::start_on`] reports.
    fn unique_port() -> u16 {
        static TAKEN: OnceLock<Mutex<std::collections::HashSet<u16>>> = OnceLock::new();
        loop {
            let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
            if lock(TAKEN.get_or_init(Default::default)).insert(port) {
                return port;
            }
        }
    }

    /// A new, empty directory for one server of this process.
    fn scratch_dir(tag: &str) -> std::path::PathBuf {
        static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let seq = SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("cabby-broker-{tag}-{}-{seq}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// How long a server may take to start.
    const SERVER_START: Duration = Duration::from_secs(30);

    /// The client port in a `nats-server` ports file (`--ports_file_dir`);
    /// `None` while the file is incomplete.
    fn ports_file_port(text: &str) -> Option<u16> {
        let ports: Value = serde_json::from_str(text).ok()?;
        ports["nats"].as_array()?.iter().find_map(|url| url.as_str()?.rsplit(':').next()?.parse().ok())
    }

    /// A child process (a `nats-server`) and its directory (store, ports
    /// file, output): the process is killed and the directory removed on
    /// drop, also when the test panics.
    struct NatsProcess {
        child: std::process::Child,
        dir: std::path::PathBuf,
        port: u16,
    }

    impl NatsProcess {
        /// Runs `cmd` with its output in `dir`, which the guard then owns.
        fn spawn(mut cmd: std::process::Command, dir: std::path::PathBuf, port: u16) -> Self {
            let log = std::fs::File::create(dir.join("output.log")).unwrap();
            cmd.stdout(log.try_clone().unwrap()).stderr(log);
            match cmd.spawn() {
                Ok(child) => Self { child, dir, port },
                Err(e) => {
                    let _ = std::fs::remove_dir_all(&dir);
                    panic!("spawning {cmd:?}: {e}");
                }
            }
        }

        fn command(bin: &std::path::Path, jetstream: bool, port: &str, dir: &std::path::Path) -> std::process::Command {
            let mut cmd = std::process::Command::new(bin);
            cmd.args(["-a", "127.0.0.1", "-p", port]);
            if jetstream {
                cmd.arg("-js").arg("-sd").arg(dir.join("store"));
            }
            cmd
        }

        /// Starts a server on a port it picks itself (`-p -1`), read from the
        /// ports file it writes into its directory.
        fn start(bin: &std::path::Path, jetstream: bool, tag: &str) -> Self {
            Self::launch(bin, jetstream, tag, None)
        }

        /// As [`NatsProcess::start`] with JetStream, and the configuration
        /// file `conf` too.
        fn start_with_config(bin: &std::path::Path, tag: &str, conf: &str) -> Self {
            Self::launch(bin, true, tag, Some(conf))
        }

        fn launch(bin: &std::path::Path, jetstream: bool, tag: &str, conf: Option<&str>) -> Self {
            let dir = scratch_dir(tag);
            let mut cmd = Self::command(bin, jetstream, "-1", &dir);
            cmd.arg("--ports_file_dir").arg(&dir);
            if let Some(conf) = conf {
                std::fs::write(dir.join("server.conf"), conf).unwrap();
                cmd.arg("-c").arg(dir.join("server.conf"));
            }
            let mut server = Self::spawn(cmd, dir, 0);
            server.port = server.wait_for(|dir| {
                std::fs::read_dir(dir)
                    .ok()?
                    .flatten()
                    .filter(|e| e.path().extension().is_some_and(|x| x == "ports"))
                    .find_map(|e| ports_file_port(&std::fs::read_to_string(e.path()).ok()?))
            });
            server
        }

        /// Starts a server on `port`, for a test that needs the port before
        /// the server runs, and waits until it accepts connections.
        fn start_on(bin: &std::path::Path, jetstream: bool, tag: &str, port: u16) -> Self {
            let dir = scratch_dir(tag);
            let cmd = Self::command(bin, jetstream, &port.to_string(), &dir);
            let mut server = Self::spawn(cmd, dir, port);
            server.wait_listening();
            server
        }

        fn wait_listening(&mut self) {
            let addr = std::net::SocketAddr::from(([127, 0, 0, 1], self.port));
            self.wait_for(|_| std::net::TcpStream::connect_timeout(&addr, Duration::from_millis(200)).ok());
        }

        /// Stops the server; its directory (and JetStream store) stays.
        fn stop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }

        /// Starts a stopped JetStream server again, on its port, with its store.
        fn start_again(&mut self, bin: &std::path::Path) {
            let mut cmd = Self::command(bin, true, &self.port.to_string(), &self.dir);
            let log = std::fs::OpenOptions::new().append(true).open(self.dir.join("output.log")).unwrap();
            cmd.stdout(log.try_clone().unwrap()).stderr(log);
            self.child = cmd.spawn().unwrap_or_else(|e| panic!("spawning {cmd:?}: {e}"));
            self.wait_listening();
        }

        /// Polls `ready` until it gives a value; panics with the server's
        /// output when the server exits first or the start deadline passes.
        fn wait_for<T>(&mut self, mut ready: impl FnMut(&std::path::Path) -> Option<T>) -> T {
            let deadline = Instant::now() + SERVER_START;
            loop {
                if let Some(v) = ready(&self.dir) {
                    return v;
                }
                if let Ok(Some(status)) = self.child.try_wait() {
                    panic!("nats-server exited ({status}), port {}:\n{}", self.port, self.output());
                }
                assert!(Instant::now() < deadline, "nats-server not ready within {SERVER_START:?}:\n{}", self.output());
                std::thread::sleep(Duration::from_millis(20));
            }
        }

        fn output(&self) -> String {
            std::fs::read_to_string(self.dir.join("output.log")).unwrap_or_default()
        }

        fn url(&self) -> String {
            format!("nats://127.0.0.1:{}", self.port)
        }
    }

    impl Drop for NatsProcess {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    #[test]
    fn ports_files_give_the_client_port() {
        let text = r#"{"nats":["nats://127.0.0.1:41234"],"monitoring":["http://127.0.0.1:8222"]}"#;
        assert_eq!(Some(41234), ports_file_port(text));
        assert_eq!(None, ports_file_port(&text[..20]), "a file still being written");
        assert_eq!(None, ports_file_port(r#"{"monitoring":["http://127.0.0.1:8222"]}"#));
    }

    /// The guard kills its process and removes its directory when the test
    /// panics (a stand-in process: `sleep`).
    #[test]
    fn a_server_guard_cleans_up_after_a_panic() {
        let dir = scratch_dir("guard");
        let mut cmd = std::process::Command::new("sleep");
        cmd.arg("60");
        let guard = NatsProcess::spawn(cmd, dir.clone(), 0);
        let pid = guard.child.id().to_string();
        let alive = || {
            let probe =
                std::process::Command::new("kill").args(["-0", &pid]).stderr(std::process::Stdio::null()).status();
            probe.unwrap().success()
        };
        assert!(alive() && dir.is_dir());

        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _guard = guard;
            panic!("a failing test");
        }));

        assert!(panicked.is_err());
        assert!(!alive(), "the process is killed and reaped");
        assert!(!dir.exists(), "the directory is removed");
    }

    fn nats_config(port: u16) -> NatsConfig {
        NatsConfig { servers: format!("nats://127.0.0.1:{port}"), ..NatsConfig::new() }
    }

    /// The `nats-server` for these tests: `CABBY_NATS_SERVER_BIN`, then
    /// `CABBY_NATS_SERVER` (as the server reads them), else the test-services
    /// binary (built by the test kit), if present.
    fn nats_server_binary() -> Option<std::path::PathBuf> {
        let built = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target/test-services/nats-server");
        ["CABBY_NATS_SERVER_BIN", "CABBY_NATS_SERVER"]
            .iter()
            .find_map(|k| std::env::var_os(k).filter(|p| !p.is_empty()))
            .map(std::path::PathBuf::from)
            .or(Some(built))
            .filter(|p| p.is_file())
    }

    /// Before JetStream is initialized (here: never started), operations that
    /// need it fail after the ready timeout instead of panicking as upstream does
    /// (nil JetStream context); `Subscribe` still tracks the stream.
    #[test]
    fn deviation_d025_calls_before_jetstream_is_ready_fail() {
        let rec = Arc::new(Recorder::default());
        // Never started: the broker connects to nothing, so any port does.
        let broker = Nats::new(Some(rec.clone()), &Config::new(), &nats_config(unique_port()));

        let timeout = "timeout waiting for JetStream to be ready";
        assert_eq!(timeout, broker.set_epoch("e").unwrap_err().message);
        assert_eq!(timeout, broker.reset().unwrap_err().message);
        assert_eq!(timeout, broker.restore_session("s").unwrap_err().message);
        assert_eq!("s", broker.subscribe("s"));
        assert!(broker.inner.tracker.has("s"));
        broker.shutdown().unwrap();
    }

    /// A JetStream that never becomes available (a NATS server without
    /// JetStream) is reported through `done` after the retries, as upstream
    /// reports it to the runner (which exits); broadcasts made afterwards are
    /// not kept (D-023: nothing grows once initialization has failed).
    #[test]
    fn jetstream_initialization_failure_is_reported_and_nothing_is_kept() {
        let Some(bin) = nats_server_binary() else { return };
        let server = NatsProcess::start(&bin, false, "nojs");
        let rec = Arc::new(Recorder::default());
        let mut broker = Nats::new(Some(rec.clone()), &Config::new(), &nats_config(server.port));
        Arc::get_mut(&mut broker.inner).expect("not shared yet").retry_delay = |_| Duration::from_millis(10);
        let (done, failed) = std::sync::mpsc::channel();
        broker.set_done(done);
        broker.start().unwrap();

        let e = failed.recv_timeout(Duration::from_secs(30)).expect("the failure is reported");
        let msg = StreamMessage { stream: "s".into(), data: "a".into(), ..Default::default() };
        for _ in 0..100 {
            broker.handle_broadcast(&msg).unwrap();
        }
        let kept = lock(&broker.inner.backlog).messages.len();
        broker.shutdown().unwrap();
        drop(server);

        assert!(
            e.message.starts_with(
                "JetStream is unavailable, cause: failed to connect to JetStream KV, cause: failed to create bucket: _anycable_, cause: nats: API error: code=503 err_code=10076 description=jetstream not enabled"
            ),
            "{e}"
        );
        assert_eq!(0, kept);
        assert!(lock(&rec.0).is_empty());
    }

    /// Pins D-227: while JetStream is not ready, broadcasts are kept up to
    /// the backlog's size in bytes (each message's struct and text); one
    /// that does not fit fails, and is not kept.
    #[test]
    fn deviation_d227_a_broadcast_that_does_not_fit_the_backlog_fails() {
        // Nothing listens: JetStream is not ready during the test.
        let mut broker = Nats::new(None, &Config::new(), &nats_config(unique_port()));
        let msg = |data: &str| StreamMessage { stream: "s".into(), data: data.into(), ..Default::default() };
        let max = msg("abcd").queued_bytes() * 2;
        assert_eq!(max, 2 * (std::mem::size_of::<StreamMessage>() + 5), "a message's struct counts too");
        Arc::get_mut(&mut broker.inner).expect("not shared yet").backlog_max_bytes = max;
        broker.start().unwrap();

        assert!(broker.handle_broadcast(&msg("abcd")).is_ok());
        assert!(broker.handle_broadcast(&msg("efgh")).is_ok(), "exactly full");
        let e = broker.handle_broadcast(&msg("i")).unwrap_err();
        assert_eq!("JetStream is not ready yet and the broadcast backlog is full", e.message);
        let kept: Vec<String> = lock(&broker.inner.backlog).messages.iter().map(|m| m.data.clone()).collect();
        broker.shutdown().unwrap();
        assert_eq!(vec!["abcd", "efgh"], kept);
        assert_eq!(0, lock(&broker.inner.backlog).bytes, "a shutdown gives the backlog's memory back");
    }

    /// Broadcasts made while JetStream is not ready are published once it is
    /// (upstream never publishes them: its backlog is only flushed when
    /// initialization fails, and that flush deadlocks).
    #[test]
    fn deviation_d023_backlog_is_published_once_jetstream_is_ready() {
        let Some(bin) = nats_server_binary() else { return };
        // The broker gets the port before the server runs.
        let port = unique_port();
        let rec = Arc::new(Recorder::default());
        let broker = Nats::new(Some(rec.clone()), &Config::new(), &nats_config(port));
        broker.start().unwrap();

        // No server yet: the broadcast waits for the ready timeout and is kept.
        let msg = StreamMessage { stream: "backlog".into(), data: "a".into(), ..Default::default() };
        broker.handle_broadcast(&msg).unwrap();
        assert!(lock(&rec.0).is_empty());

        let server = NatsProcess::start_on(&bin, true, "backlog", port);

        let deadline = Instant::now() + Duration::from_secs(30);
        while lock(&rec.0).is_empty() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(50));
        }
        let published = lock(&rec.0).clone();
        broker.shutdown().unwrap();
        drop(server);

        assert_eq!(1, published.len(), "{published:?}");
        assert_eq!(("a", 1), (published[0].data.as_str(), published[0].offset));
        assert_eq!(broker.epoch(), published[0].epoch);
    }

    /// A key-value bucket in memory with revisions as JetStream counts them
    /// (one sequence for the whole bucket).
    #[derive(Default)]
    struct FakeKv {
        state: Mutex<(u64, HashMap<String, Revisioned>)>,
        /// The error every `update` returns, if set.
        fail_update: Mutex<Option<String>>,
        /// The reads waiting for an answer, and the most there were at once.
        reading: Mutex<(usize, usize)>,
    }

    impl FakeKv {
        /// A commit (`commit_session`): an unconditional put.
        fn commit(&self, key: &str, value: &'static str) -> u64 {
            let mut st = lock(&self.state);
            st.0 += 1;
            let revision = st.0;
            st.1.insert(key.to_owned(), (bytes::Bytes::from_static(value.as_bytes()), revision));
            revision
        }

        /// A deletion, or an expiry by the bucket's TTL.
        fn remove(&self, key: &str) {
            let mut st = lock(&self.state);
            st.0 += 1;
            st.1.remove(key);
        }

        fn value(&self, key: &str) -> Option<(String, u64)> {
            lock(&self.state).1.get(key).map(|(v, r)| (String::from_utf8_lossy(v).into_owned(), *r))
        }
    }

    impl SessionKv for FakeKv {
        /// Answers after the other tasks ready to run have run, as a read
        /// that waits for the server.
        async fn latest(&self, key: &str) -> Result<Option<Revisioned>, String> {
            {
                let mut reading = lock(&self.reading);
                reading.0 += 1;
                reading.1 = reading.1.max(reading.0);
            }
            tokio::task::yield_now().await;
            lock(&self.reading).0 -= 1;
            Ok(lock(&self.state).1.get(key).cloned())
        }

        async fn update(&self, key: &str, value: bytes::Bytes, revision: u64) -> Result<bool, String> {
            if let Some(e) = lock(&self.fail_update).clone() {
                return Err(e);
            }
            let mut st = lock(&self.state);
            // A deleted or expired key matches no revision that was read
            // (JetStream compares with its delete marker, or with 0).
            if st.1.get(key).map_or(0, |(_, r)| *r) != revision {
                return Ok(false);
            }
            st.0 += 1;
            let next = st.0;
            st.1.insert(key.to_owned(), (value, next));
            Ok(true)
        }
    }

    fn run<F: Future>(fut: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(fut)
    }

    /// The buckets of the test's own on the NATS server at
    /// `CABBY_TEST_NATS_URL`, deleted when dropped, even after a failed
    /// assertion.
    struct TestBuckets {
        rt: tokio::runtime::Runtime,
        js: jetstream::Context,
        names: Vec<String>,
    }

    impl TestBuckets {
        /// None without `CABBY_TEST_NATS_URL` (the test is skipped).
        fn new(kinds: &[&str]) -> Option<Self> {
            let url = std::env::var("CABBY_TEST_NATS_URL").ok().filter(|u| !u.is_empty())?;
            let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            let js = rt.block_on(async { jetstream::new(async_nats::connect(&url).await.expect("connected")) });
            let tag = format!("{}_{}", std::process::id(), unique_port());
            Some(Self { rt, js, names: kinds.iter().map(|k| format!("cabby_test_{k}_{tag}")).collect() })
        }

        /// Creates bucket `name` with TTL `ttl` and an entry, then gives it
        /// a setting an operator may change (as replicas on a cluster).
        async fn made_with_an_entry(&self, name: &str, ttl: Duration) -> jetstream::stream::Config {
            let kv = fetch_bucket_with_ttl(&self.js, name, ttl, NewTtl::Recreate).await.expect("a bucket");
            kv.put("k", "1".into()).await.expect("put");
            let mut config = self.config(name).await;
            config.max_bytes = 1 << 20;
            self.js.update_stream(config.clone()).await.expect("updated");
            config
        }

        async fn config(&self, name: &str) -> jetstream::stream::Config {
            self.js.get_stream(format!("KV_{name}")).await.expect("the stream").cached_info().config.clone()
        }

        /// Whether bucket `name` holds the entry, and its TTL, whether it
        /// keeps the operator's setting and its duplicate window.
        async fn kept(&self, kv: &kv::Store, name: &str) -> (bool, Duration, bool, Duration) {
            let config = self.config(name).await;
            let entry = kv.get("k").await.expect("get").is_some();
            (entry, config.max_age, config.max_bytes == 1 << 20, config.duplicate_window)
        }
    }

    impl Drop for TestBuckets {
        fn drop(&mut self) {
            self.rt.block_on(async {
                for name in &self.names {
                    let _ = self.js.delete_key_value(name).await;
                }
            });
        }
    }

    /// What a new TTL does to each bucket the broker starts with, in the
    /// order it fetches them.
    #[test]
    fn deviation_d214_a_new_ttl_updates_the_revocation_bucket_only() {
        let policies = kv_buckets(&Config::new()).map(|(bucket, _, new_ttl)| (bucket, new_ttl));
        assert_eq!([(REVOCATIONS_BUCKET, NewTtl::Update), (KV_BUCKET, NewTtl::Recreate)], policies);
    }

    /// Pins D-214 on the NATS server at `CABBY_TEST_NATS_URL` (skipped
    /// without it), in buckets of the test's own: a new TTL changes the
    /// revocation bucket's in place, keeping its entries and the settings an
    /// operator changed (its duplicate window follows the TTL down); the
    /// session bucket is made again, as before.
    #[test]
    fn deviation_d214_a_new_ttl_keeps_the_revocations() {
        let Some(buckets) = TestBuckets::new(&["rev", "sess"]) else { return };
        let ttl = Duration::from_secs(90);
        let (revocations, sessions) = buckets.rt.block_on(async {
            let mut kept = Vec::new();
            for (name, new_ttl) in buckets.names.iter().zip([NewTtl::Update, NewTtl::Recreate]) {
                buckets.made_with_an_entry(name, Duration::from_secs(330)).await;
                let kv = fetch_bucket_with_ttl(&buckets.js, name, ttl, new_ttl).await.expect("the bucket");
                kept.push(buckets.kept(&kv, name).await);
            }
            (kept[0], kept[1])
        });
        assert_eq!((true, ttl, true, ttl), revocations, "kept, with the operator's setting, under the new TTL");
        assert_eq!((false, ttl, false, ttl), sessions, "the session bucket is made again");
    }

    /// A NATS user with every permission (`admin`), and one that may not
    /// update streams (`limited`).
    const USERS: &str = r#"authorization { users = [
        { user: admin, password: a }
        { user: limited, password: l, permissions: { publish: { deny: ["$JS.API.STREAM.UPDATE.>"] } } }
    ] }"#;

    /// A client of `url` as `user` (`password`), whose requests time out
    /// after a second (a refused update gets no answer).
    async fn client_as(url: &str, user: &str, password: &str) -> Client {
        let options = async_nats::ConnectOptions::with_user_and_password(user.into(), password.into())
            .request_timeout(Some(Duration::from_secs(1)));
        options.connect(url).await.expect("connected")
    }

    /// The TTL of `bucket`, and whether it holds `key`.
    async fn bucket_state(js: &jetstream::Context, bucket: &str, key: &str) -> (Duration, bool) {
        let kv = js.get_key_value(bucket).await.expect("the bucket");
        let ttl = kv.status().await.expect("its status").max_age();
        (ttl, kv.get(key).await.expect("get").is_some())
    }

    /// Pins D-214: when NATS refuses to update the revocation bucket (a
    /// user without the permission to update streams; needs `nats-server`),
    /// a bucket that keeps its entries at least as long as asked is used as
    /// it is, with its TTL and entries; a shorter one fails, naming the
    /// permission, so that the server does not start with it.
    #[test]
    fn deviation_d214_a_refused_update_keeps_a_longer_bucket_only() {
        let Some(bin) = nats_server_binary() else { return };
        let server = NatsProcess::start_with_config(&bin, "refused", USERS);
        let url = server.url();
        let outcomes = block_on(async move {
            let admin = jetstream::new(client_as(&url, "admin", "a").await);
            let limited = jetstream::new(client_as(&url, "limited", "l").await);
            let mut outcomes = Vec::new();
            for (name, ttl, wanted) in [("longer", 330, 90), ("forever", 0, 90), ("shorter", 90, 330)] {
                let kv = fetch_bucket_with_ttl(&admin, name, Duration::from_secs(ttl), NewTtl::Update)
                    .await
                    .expect("a bucket");
                kv.put("k", "1".into()).await.expect("put");
                let fetched = fetch_bucket_with_ttl(&limited, name, Duration::from_secs(wanted), NewTtl::Update).await;
                let (max_age, entry) = bucket_state(&admin, name, "k").await;
                outcomes.push((fetched.map(|_| ()).map_err(|e| e.message), entry, max_age.as_secs()));
            }
            outcomes
        });
        let [longer, forever, (refused, entry, max_age)] = <[_; 3]>::try_from(outcomes).expect("three");
        assert_eq!((Ok(()), true, 330), longer, "the entry, under the TTL it had");
        assert_eq!((Ok(()), true, 0), forever, "a bucket that keeps its entries for ever");
        assert_eq!((true, 90), (entry, max_age), "left as it is");
        let message = refused.expect_err("a bucket that keeps entries too briefly");
        assert!(
            message.starts_with(
                "the bucket shorter keeps entries for 1m30s, less than 5m30s: allow the NATS user \
                 $JS.API.STREAM.UPDATE.KV_shorter, set its TTL with the NATS tools, or lower --sessions_ttl, cause: "
            ),
            "{message}"
        );
    }

    /// Pins D-214: a start that the revocation bucket fails (its update
    /// refused, and its TTL shorter than asked) leaves the session bucket as
    /// it was, with its TTL and entries (needs `nats-server`).
    #[test]
    fn deviation_d214_a_refused_start_leaves_the_session_bucket() {
        let Some(bin) = nats_server_binary() else { return };
        let server = NatsProcess::start_with_config(&bin, "refusedstart", USERS);
        let broker = Nats::new(None, &Config { sessions_ttl: 300, ..Config::new() }, &nats_config(server.port));
        let (inner, url) = (Arc::clone(&broker.inner), server.url());
        let (started, sessions) = block_on(async move {
            let admin = jetstream::new(client_as(&url, "admin", "a").await);
            fetch_bucket_with_ttl(&admin, REVOCATIONS_BUCKET, Duration::from_secs(90), NewTtl::Update).await.unwrap();
            let kv = fetch_bucket_with_ttl(&admin, KV_BUCKET, Duration::from_secs(60), NewTtl::Recreate).await.unwrap();
            kv.put("sid", "{}".into()).await.expect("put");
            let started = inner.init_jetstream(client_as(&url, "limited", "l").await).await;
            (started, bucket_state(&admin, KV_BUCKET, "sid").await)
        });
        assert!(started.is_err_and(|e| e.contains("$JS.API.STREAM.UPDATE.KV__cabby_revocations_")));
        assert_eq!((Duration::from_secs(60), true), sessions);
    }

    /// What a failed update of the revocation bucket's TTL leads to (D-214).
    #[test]
    fn deviation_d214_a_failed_update_keeps_only_a_bucket_long_enough() {
        use jetstream::context::CreateStreamErrorKind::{NotFound, TimedOut};
        let secs = Duration::from_secs;
        assert_eq!(AfterFailedUpdate::CreateAgain, after_failed_update(&NotFound, secs(90), secs(330)));
        assert_eq!(AfterFailedUpdate::Keep, after_failed_update(&TimedOut, secs(330), secs(90)));
        assert_eq!(AfterFailedUpdate::Keep, after_failed_update(&TimedOut, Duration::ZERO, secs(90)), "no TTL");
        assert_eq!(AfterFailedUpdate::Refuse, after_failed_update(&TimedOut, secs(90), secs(330)));
    }

    /// Pins D-214 on the NATS server at `CABBY_TEST_NATS_URL` (skipped
    /// without it): a bucket deleted between the read of its status and its
    /// update is reported missing, and the fetch creates it again and hands
    /// out the new bucket.
    #[test]
    fn deviation_d214_a_bucket_deleted_meanwhile_is_created_again() {
        let Some(buckets) = TestBuckets::new(&["gone"]) else { return };
        let (gone, fetched, created) = buckets.rt.block_on(async {
            let (js, name) = (&buckets.js, buckets.names[0].as_str());
            fetch_bucket_with_ttl(js, name, Duration::from_secs(330), NewTtl::Update).await.unwrap();
            let gone = Mutex::new(Vec::new());
            let delete_first = async |js: &jetstream::Context, status: &kv::bucket::Status, ttl| {
                js.delete_key_value(name).await.expect("deleted");
                let updated = update_bucket_ttl(js, status, ttl).await;
                lock(&gone).push(updated.as_ref().map_err(|e| e.kind()).copied());
                updated
            };
            let kv = fetch_bucket_updating(js, name, Duration::from_secs(90), NewTtl::Update, delete_first).await;
            let kv = kv.expect("a bucket");
            kv.put("k", "1".into()).await.expect("put");
            let fetched = kv.get("k").await.expect("get");
            (gone.into_inner().unwrap(), fetched, buckets.config(name).await.max_age)
        });
        assert_eq!(vec![Err(jetstream::context::CreateStreamErrorKind::NotFound)], gone, "updated once");
        assert_eq!((Some("1".into()), Duration::from_secs(90)), (fetched, created));
    }

    /// Pins D-214 through the broker's start: a server that starts with a
    /// new `--sessions_ttl` updates the revocation bucket in place, keeping
    /// its remote disconnects, and makes the session bucket again (needs
    /// `nats-server`).
    #[test]
    fn deviation_d214_a_start_with_a_new_sessions_ttl_keeps_the_revocations() {
        let Some(bin) = nats_server_binary() else { return };
        let server = NatsProcess::start(&bin, true, "newttl");
        let session: Vec<u8> = b"{}".to_vec();
        let start = |sessions_ttl: i64| {
            let broker = Nats::new(None, &Config { sessions_ttl, ..Config::new() }, &nats_config(server.port));
            broker.start().unwrap();
            broker.ready(Duration::from_secs(30)).expect("JetStream ready");
            broker
        };
        let first = start(300);
        first.record_revocation("ids", 42).expect("recorded");
        first.commit_session("sid", &session).expect("committed");
        first.shutdown().unwrap();

        let second = start(60);
        let kept = (second.revoked_at("ids").expect("read"), second.restore_session("sid").ok().flatten());
        second.shutdown().unwrap();
        let url = server.url();
        let ttls = block_on(async move {
            let js = jetstream::new(async_nats::connect(url).await.expect("connected"));
            let mut ttls = Vec::new();
            for bucket in [REVOCATIONS_BUCKET, KV_BUCKET] {
                let info = js.get_stream(format!("KV_{bucket}")).await.expect("the stream");
                ttls.push(info.cached_info().config.max_age);
            }
            ttls
        });
        assert_eq!((Some(42), None), kept, "the remote disconnect is kept, the session is not");
        assert_eq!(vec![Duration::from_secs(90), Duration::from_secs(60)], ttls);
    }

    /// Pins D-214 after a loss of JetStream data: the refresh updates the
    /// revocation bucket in place, keeping its remote disconnects, and makes
    /// the session bucket again, when their TTLs differ (needs
    /// `nats-server`).
    #[test]
    fn deviation_d214_a_refresh_after_a_loss_keeps_the_revocations() {
        let Some(bin) = nats_server_binary() else { return };
        let server = NatsProcess::start(&bin, true, "refresh");
        let broker = Nats::new(None, &Config { sessions_ttl: 60, ..Config::new() }, &nats_config(server.port));
        broker.start().unwrap();
        broker.ready(Duration::from_secs(30)).expect("JetStream ready");
        broker.record_revocation("ids", 42).expect("recorded");
        broker.commit_session("sid", &b"{}".to_vec()).expect("committed");
        let (inner, js) = (Arc::clone(&broker.inner), broker.inner.js_ready().expect("JetStream"));
        let states = block_on(async move {
            for bucket in [REVOCATIONS_BUCKET, KV_BUCKET] {
                let mut config = js.js.get_stream(format!("KV_{bucket}")).await.unwrap().cached_info().config.clone();
                config.max_age = Duration::from_secs(600);
                js.js.update_stream(config).await.expect("changed");
            }
            inner.refresh_after_loss(&js).await;
            let revocation = bucket_state(&js.js, REVOCATIONS_BUCKET, &revocation_key("ids")).await;
            (revocation, bucket_state(&js.js, KV_BUCKET, "sid").await)
        });
        broker.shutdown().unwrap();
        assert_eq!(((Duration::from_secs(90), true), (Duration::from_secs(60), false)), states);
    }

    /// Pins D-214 after a loss of JetStream data: a revocation bucket the
    /// refresh may not use (its update refused, and its TTL shorter than
    /// asked) is left as it is, and the refresh goes on, as a running server
    /// does (needs `nats-server`).
    #[test]
    fn deviation_d214_a_refused_refresh_leaves_the_bucket_and_goes_on() {
        let Some(bin) = nats_server_binary() else { return };
        let server = NatsProcess::start_with_config(&bin, "refusedrefresh", USERS);
        let broker = Nats::new(None, &Config { sessions_ttl: 300, ..Config::new() }, &nats_config(server.port));
        let (inner, url) = (Arc::clone(&broker.inner), server.url());
        let (refreshed, revocations) = block_on(async move {
            let admin = jetstream::new(client_as(&url, "admin", "a").await);
            let revocations =
                fetch_bucket_with_ttl(&admin, REVOCATIONS_BUCKET, Duration::from_secs(90), NewTtl::Update)
                    .await
                    .unwrap();
            revocations.put("k", "1".into()).await.expect("put");
            let kv =
                fetch_bucket_with_ttl(&admin, KV_BUCKET, Duration::from_secs(300), NewTtl::Recreate).await.unwrap();
            let js = Js {
                js: jetstream::new(client_as(&url, "limited", "l").await),
                kv: kv.into(),
                revocations: revocations.into(),
            };
            let refreshed = inner.refresh_after_loss(&js).await;
            (refreshed, bucket_state(&admin, REVOCATIONS_BUCKET, "k").await)
        });
        assert!(refreshed, "the epoch, read after the buckets");
        assert_eq!((Duration::from_secs(90), true), revocations);
    }

    /// A touch writes the value back as a new revision, which restarts the
    /// key's TTL.
    #[test]
    fn deviation_d088_a_touch_writes_the_session_back() {
        let kv = FakeKv::default();
        kv.commit("sid", "a");

        run(refresh_session(&kv, "sid")).unwrap();

        assert_eq!(Some(("a".to_owned(), 2)), kv.value("sid"));
    }

    /// A commit that lands while a touch waits for JetStream stays the latest
    /// value: the touch's write is conditional on the revision it read, and
    /// a newer revision counts as refreshed.
    #[test]
    fn deviation_d088_a_touch_does_not_overwrite_a_newer_commit() {
        let kv = FakeKv::default();
        kv.commit("sid", "a");
        let (value, revision) = run(kv.latest("sid")).unwrap().unwrap();
        let newer = kv.commit("sid", "b");

        run(write_back_session(&kv, "sid", value, revision)).unwrap();

        assert_eq!(Some(("b".to_owned(), newer)), kv.value("sid"));
    }

    /// A touch of a missing key fails, as in AnyCable, and a key that expires
    /// or is deleted while a touch waits is not written back.
    #[test]
    fn deviation_d088_a_touch_does_not_create_a_session() {
        let kv = FakeKv::default();
        assert_eq!(
            "failed to restore session from NATS, cause: nats: key not found",
            run(refresh_session(&kv, "sid")).unwrap_err().message
        );
        assert_eq!(None, kv.value("sid"));

        kv.commit("sid", "a");
        let (value, revision) = run(kv.latest("sid")).unwrap().unwrap();
        kv.remove("sid");

        run(write_back_session(&kv, "sid", value, revision)).unwrap();

        assert_eq!(None, kv.value("sid"));
    }

    /// A write that fails for another reason than a newer revision fails the
    /// touch with its cause, and nothing is written.
    #[test]
    fn deviation_d088_a_touch_reports_a_failed_write() {
        let kv = FakeKv::default();
        kv.commit("sid", "a");
        *lock(&kv.fail_update) = Some("nats: timeout".to_owned());

        assert_eq!(
            "failed to touch session in NATS, cause: nats: timeout",
            run(refresh_session(&kv, "sid")).unwrap_err().message
        );
        assert_eq!(Some(("a".to_owned(), 1)), kv.value("sid"));
    }

    /// A batch's touches wait for the bucket several at once, at most
    /// [`REQUESTS_IN_FLIGHT`]; each session is touched on its own, so one
    /// without a key fails alone.
    #[test]
    fn a_batch_of_touches_runs_several_at_once() {
        let kv = Arc::new(FakeKv::default());
        let keys: Vec<String> = (0..3 * REQUESTS_IN_FLIGHT).map(|i| format!("sid-{i}")).collect();
        let committed = keys.iter().map(|key| kv.commit(key, "a")).max().unwrap();
        let batch = std::iter::once("missing".to_owned()).chain(keys.iter().cloned()).collect();

        let results = run(refresh_sessions(Arc::clone(&kv), batch));

        let failed: Vec<String> = results.into_iter().filter_map(Result::err).map(|e| e.message).collect();
        assert_eq!(vec!["failed to restore session from NATS, cause: nats: key not found"], failed);
        assert!(keys.iter().all(|key| kv.value(key).is_some_and(|(_, r)| r > committed)), "every key is written back");
        let most = lock(&kv.reading).1;
        assert!((2..=REQUESTS_IN_FLIGHT).contains(&most), "{most} touches waited at once");
    }

    /// Connects to the server at `url`, retrying until the start deadline,
    /// and creates a bucket.
    async fn session_bucket(url: &str, config: kv::Config) -> Result<kv::Store, String> {
        let deadline = Instant::now() + SERVER_START;
        let client = loop {
            match async_nats::connect(url).await {
                Ok(c) => break c,
                Err(e) if Instant::now() > deadline => return Err(e.to_string()),
                Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
            }
        };
        jetstream::new(client).create_key_value(config).await.map_err(|e| e.to_string())
    }

    /// The same interleavings on a JetStream bucket (needs `nats-server`).
    #[test]
    fn deviation_d088_touches_on_jetstream_keep_newer_commits_and_create_nothing() {
        let Some(bin) = nats_server_binary() else { return };
        let server = NatsProcess::start(&bin, true, "touch");
        let url = server.url();

        let outcome = block_on(async move {
            let s = |e: &dyn std::fmt::Display| e.to_string();
            let kv = session_bucket(&url, kv::Config { bucket: "touch".into(), ..Default::default() }).await?;

            // A plain touch writes a new revision.
            let first = kv.put("sid", "a".into()).await.map_err(|e| s(&e))?;
            refresh_session(&kv, "sid").await.map_err(|e| e.message)?;
            let touched: Option<Revisioned> = kv.latest("sid").await?;

            // A commit between the touch's read and its write stays the latest.
            let (value, revision) = kv.latest("sid").await?.ok_or("no value")?;
            let newer = kv.put("sid", "b".into()).await.map_err(|e| s(&e))?;
            write_back_session(&kv, "sid", value, revision).await.map_err(|e| e.message)?;
            let kept: Option<Revisioned> = kv.latest("sid").await?;

            // A missing key, and one deleted meanwhile, are not created.
            let missing = refresh_session(&kv, "none").await.err().map(|e| e.message);
            let none: Option<Revisioned> = kv.latest("none").await?;
            kv.put("gone", "a".into()).await.map_err(|e| s(&e))?;
            let (value, revision) = kv.latest("gone").await?.ok_or("no value")?;
            kv.delete("gone").await.map_err(|e| s(&e))?;
            write_back_session(&kv, "gone", value, revision).await.map_err(|e| e.message)?;
            let gone = kv.get("gone").await.map_err(|e| s(&e))?;
            Ok::<_, String>((first, touched, newer, kept, missing, none, gone))
        });
        drop(server);

        let (first, touched, newer, kept, missing, none, gone) = outcome.unwrap();
        let (value, revision) = touched.unwrap();
        assert_eq!(("a", true), (std::str::from_utf8(&value).unwrap(), revision > first));
        assert_eq!(Some((bytes::Bytes::from_static(b"b"), newer)), kept);
        assert_eq!(Some("failed to restore session from NATS, cause: nats: key not found".to_owned()), missing);
        assert_eq!((None, None), (none, gone));
    }

    /// A key that the bucket's `max_age` expires while a touch waits is not
    /// written back, and a touch after the expiry fails as for a missing key
    /// (needs `nats-server`).
    #[test]
    fn deviation_d088_a_touch_on_jetstream_does_not_recreate_an_expired_session() {
        let Some(bin) = nats_server_binary() else { return };
        let server = NatsProcess::start(&bin, true, "expiry");
        let url = server.url();

        let outcome = block_on(async move {
            let s = |e: &dyn std::fmt::Display| e.to_string();
            let config = kv::Config { bucket: "expiry".into(), max_age: Duration::from_secs(1), ..Default::default() };
            let kv = session_bucket(&url, config).await?;
            kv.put("sid", "a".into()).await.map_err(|e| s(&e))?;
            let (value, revision) = kv.latest("sid").await?.ok_or("no value")?;

            // The bucket's TTL removes the message; no delete marker is left.
            let deadline = Instant::now() + Duration::from_secs(10);
            while kv.latest("sid").await?.is_some() {
                if Instant::now() > deadline {
                    return Err("the key did not expire within 10s".to_owned());
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }

            write_back_session(&kv, "sid", value, revision).await.map_err(|e| e.message)?;
            let written_back = kv.get("sid").await.map_err(|e| s(&e))?;
            let touched = refresh_session(&kv, "sid").await.err().map(|e| e.message);
            let after_touch = kv.get("sid").await.map_err(|e| s(&e))?;
            Ok::<_, String>((written_back, touched, after_touch))
        });
        drop(server);

        let (written_back, touched, after_touch) = outcome.unwrap();
        assert_eq!(None, written_back, "the expired key is not written back");
        assert_eq!(Some("failed to restore session from NATS, cause: nats: key not found".to_owned()), touched);
        assert_eq!(None, after_touch);
    }

    /// Polls `f` every 50 ms until it gives a value or `timeout` passes.
    fn eventually<T>(timeout: Duration, mut f: impl FnMut() -> Option<T>) -> Option<T> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(v) = f() {
                return Some(v);
            }
            if Instant::now() >= deadline {
                return None;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    fn message(stream: &str, data: &str) -> StreamMessage {
        StreamMessage { stream: stream.into(), data: data.into(), ..Default::default() }
    }

    /// The data and offset of every message in the broker's history of
    /// `stream`, in the broker's epoch.
    fn history(broker: &Nats, stream: &str) -> Vec<(String, u64)> {
        let messages = broker.history_since(stream, 0).ok().flatten().unwrap_or_default();
        let epoch = broker.epoch();
        messages.into_iter().filter(|m| m.epoch == epoch).map(|m| (m.data, m.offset)).collect()
    }

    /// A started broker whose JetStream is ready, connected to `url`.
    fn ready_broker(url: &str) -> Nats {
        ready_broker_with(url, None)
    }

    /// [`ready_broker`], handing what it broadcasts to `broadcaster`.
    fn ready_broker_with(url: &str, broadcaster: Option<Arc<dyn Broadcaster>>) -> Nats {
        let nats = NatsConfig { servers: url.to_owned(), ..NatsConfig::new() };
        let broker = Nats::new(broadcaster, &Config::new(), &nats);
        broker.start().unwrap();
        broker.ready(SERVER_START).unwrap();
        broker
    }

    /// Waits until the broker's client is connected and the JetStream of the
    /// server at `url` answers.
    fn wait_connected(broker: &Nats, url: &str) -> Option<()> {
        let url = url.to_owned();
        let answers = block_on(async move {
            let deadline = Instant::now() + SERVER_START;
            while Instant::now() < deadline {
                if let Ok(client) = async_nats::connect(&url).await
                    && jetstream::new(client).query_account().await.is_ok()
                {
                    return true;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            false
        });
        let client = lock(&broker.inner.client).clone()?;
        let connected = || (client.connection_state() == State::Connected).then_some(());
        answers.then(|| eventually(SERVER_START, connected)).flatten()
    }

    /// When NATS created the JetStream stream of `stream`, and its last
    /// sequence; `None` when NATS has no such stream.
    fn stream_state(url: &str, stream: &str) -> Option<(i128, u64)> {
        let (url, name) = (url.to_owned(), format!("{STREAM_PREFIX}{stream}"));
        block_on(async move {
            let js = jetstream::new(async_nats::connect(url).await.ok()?);
            let found = js.get_stream(name).await.ok()?;
            Some((created(found.cached_info()), found.cached_info().state.last_sequence))
        })
    }

    /// The names of the consumers NATS has on the JetStream stream of `stream`.
    fn consumers(url: &str, stream: &str) -> Vec<String> {
        let (url, name) = (url.to_owned(), format!("{STREAM_PREFIX}{stream}"));
        block_on(async move {
            let js = jetstream::new(async_nats::connect(url).await.unwrap());
            let mut names = js.get_stream(name).await.unwrap().consumer_names();
            let mut all = Vec::new();
            while let Some(n) = names.next().await {
                all.push(n.unwrap());
            }
            all
        })
    }

    /// NATS deletes an ephemeral consumer that has had no pending pull for
    /// its inactivity threshold (after a stalled link, say): the broker makes
    /// the consumer again from the message after the last one it copied, so
    /// its history has every message, none twice. It used to stop copying
    /// without a word, and the history stayed without the later messages.
    #[test]
    fn a_consumer_nats_deleted_is_made_again_from_where_the_copy_stopped() {
        let Some(bin) = nats_server_binary() else { return };
        let server = NatsProcess::start(&bin, true, "consumer");
        let url = server.url();
        let broker = ready_broker(&url);
        broker.subscribe("s");
        for data in ["1", "2", "3"] {
            broker.handle_broadcast(&message("s", data)).unwrap();
        }
        let copied = eventually(Duration::from_secs(10), || (history(&broker, "s").len() == 3).then_some(()));

        let [consumer] = &consumers(&url, "s")[..] else { panic!("one consumer") };
        let (deleted_url, deleted) = (url.clone(), consumer.clone());
        block_on(async move {
            let js = jetstream::new(async_nats::connect(deleted_url).await.unwrap());
            js.delete_consumer_from_stream(deleted, format!("{STREAM_PREFIX}s")).await.unwrap();
        });
        for data in ["4", "5", "6"] {
            broker.handle_broadcast(&message("s", data)).unwrap();
        }
        let expected: Vec<(String, u64)> = (1..=6).map(|n| (n.to_string(), n)).collect();
        let complete = eventually(Duration::from_secs(10), || (history(&broker, "s") == expected).then_some(()));
        let (got, left) = (history(&broker, "s"), consumers(&url, "s"));
        broker.shutdown().unwrap();
        drop(server);

        assert!(copied.is_some(), "the first messages are copied");
        assert!(complete.is_some(), "every message once, in order: {got:?}");
        assert_eq!(1, left.len(), "one consumer again: {left:?}");
    }

    /// NATS restarted without its JetStream store: a broadcast to a stream
    /// the broker had made makes the stream again and is stored, in a new
    /// epoch (the store lost the epoch, and offsets start again at 1), and
    /// the session cache works again. Every such broadcast used to fail
    /// while the stream stayed in use.
    #[test]
    fn a_broadcast_to_a_stream_nats_lost_makes_it_again_in_a_new_epoch() {
        let Some(bin) = nats_server_binary() else { return };
        let port = unique_port();
        let first = NatsProcess::start_on(&bin, true, "lost-store", port);
        let broker = ready_broker(&first.url());
        broker.subscribe("s");
        broker.handle_broadcast(&message("s", "before")).unwrap();
        let old_epoch = broker.epoch();
        let copied = eventually(Duration::from_secs(10), || (history(&broker, "s").len() == 1).then_some(()));

        // Stopped, its directory (and store) removed; a new server, empty.
        drop(first);
        let second = NatsProcess::start_on(&bin, true, "empty-store", port);
        let stored = eventually(Duration::from_secs(30), || broker.handle_broadcast(&message("s", "after")).ok());
        let epoch = broker.epoch();
        let after = vec![("after".to_owned(), 1)];
        let copy = eventually(Duration::from_secs(10), || (history(&broker, "s") == after).then_some(()));
        let (got, sessions) = (history(&broker, "s"), broker.restore_session("sid"));
        broker.shutdown().unwrap();
        drop(second);

        assert!(copied.is_some(), "the first message is copied");
        assert!(stored.is_some(), "a broadcast is stored again");
        assert_ne!(old_epoch, epoch, "a new epoch");
        assert!(copy.is_some(), "the history holds the new stream's message, in the new epoch: {got:?}");
        assert_eq!(Ok(None), sessions.map_err(|e| e.message), "the session cache answers");
    }

    /// NATS restarted without its JetStream store, on a server where no
    /// client copies the stream: the first broadcast to it after the
    /// reconnection is stored (offset 1, in a new epoch), at once, and the
    /// stream is made again once. Only the broadcast itself can find the
    /// loss here: there is no consumer whose failure would.
    #[test]
    fn the_broadcast_that_meets_a_lost_stream_is_stored() {
        let Some(bin) = nats_server_binary() else { return };
        let port = unique_port();
        let first = NatsProcess::start_on(&bin, true, "lost-publish", port);
        let rec = Arc::new(Recorder::default());
        let broker = ready_broker_with(&first.url(), Some(rec.clone()));
        broker.handle_broadcast(&message("s", "before")).unwrap();
        let old_epoch = broker.epoch();

        drop(first);
        let second = NatsProcess::start_on(&bin, true, "empty-publish", port);
        let connected = wait_connected(&broker, &second.url());
        let started = Instant::now();
        let stored = broker.handle_broadcast(&message("s", "after"));
        let took = started.elapsed();
        let made = stream_state(&second.url(), "s");
        std::thread::sleep(Duration::from_secs(1));
        let later = stream_state(&second.url(), "s");
        let delivered = lock(&rec.0).last().map(|m| (m.data.clone(), m.offset, m.epoch.clone()));
        broker.shutdown().unwrap();
        drop(second);

        assert!(connected.is_some(), "the broker reconnects");
        assert_eq!(Ok(()), stored.map_err(|e| e.message), "the broadcast that finds the stream gone");
        assert!(took < Duration::from_secs(3), "stored at once: {took:?}");
        let epoch = delivered.as_ref().map(|d| d.2.clone()).unwrap_or_default();
        assert_eq!(Some(("after".to_owned(), 1, epoch.clone())), delivered);
        assert_ne!(old_epoch, epoch, "a new epoch");
        assert_eq!(made.map(|(created, _)| (created, 1)), later, "the stream is made again once, with the broadcast");
    }

    /// A copy that would make its consumer again once the broker is shut down
    /// (its handle was kept after the shutdown aborted the others: a consumer
    /// made while the broker shut down) stops at once, also while its client
    /// is not connected (here one that never connects). It used to wait for
    /// the connection, which a shut-down broker never makes again, and kept
    /// its task and NATS client for good.
    #[test]
    fn a_copy_stops_making_its_consumer_again_once_the_broker_is_shut_down() {
        let Some(bin) = nats_server_binary() else { return };
        let server = NatsProcess::start(&bin, true, "reopen-closed");
        let broker = ready_broker(&server.url());
        let kept = broker.inner.js().unwrap();
        broker.shutdown().unwrap();
        let unreachable = nats_config(unique_port());
        let inner = Arc::downgrade(&broker.inner);
        let reopened = block_on(async move {
            let client = client::connect(&unreachable, Logger::root(), |_| {}).await.unwrap();
            let js = Js { js: jetstream::new(Client::clone(&client)), ..kept };
            let state = CopyState::default();
            let reopen = Inner::reopen(&inner, &js, "s", 0, &state);
            tokio::time::timeout(Duration::from_secs(2), reopen).await.map(|opened| opened.is_none())
        });
        drop(server);
        assert_eq!(Ok(true), reopened.map_err(|_| "still trying after 2 s"));
    }

    /// An attempt to make a consumer again that fails once NATS has made the
    /// consumer (its first fetch, here) deletes that consumer before the next
    /// attempt: when the copy goes on, NATS has one consumer for the stream,
    /// the one the broker names. The consumers of failed attempts used to
    /// stay until NATS dropped them as inactive.
    #[test]
    fn a_failed_attempt_to_make_a_consumer_again_leaves_none_behind() {
        let Some(bin) = nats_server_binary() else { return };
        let server = NatsProcess::start(&bin, true, "failed-attempt");
        let url = server.url();
        let broker = ready_broker(&url);
        broker.subscribe("s");
        broker.handle_broadcast(&message("s", "1")).unwrap();
        let copied = eventually(Duration::from_secs(10), || (history(&broker, "s").len() == 1).then_some(()));

        broker.inner.failing_attempts.store(2, Ordering::SeqCst);
        let handle = broker.inner.jconsumers.peek("s").unwrap();
        handle.state.lost.notify_one();
        broker.handle_broadcast(&message("s", "2")).unwrap();
        let expected: Vec<(String, u64)> = (1..=2).map(|n| (n.to_string(), n)).collect();
        let goes_on = eventually(Duration::from_secs(10), || {
            (history(&broker, "s") == expected && !handle.state.stale.load(Ordering::SeqCst)).then_some(())
        });
        let (failed, left, named) = (
            broker.inner.failing_attempts.load(Ordering::SeqCst),
            consumers(&url, "s"),
            lock(&handle.state.name).clone(),
        );
        broker.shutdown().unwrap();
        drop(server);

        assert!(copied.is_some() && goes_on.is_some(), "copied: {copied:?}, goes on: {goes_on:?}");
        assert_eq!(0, failed, "both failing attempts were made");
        assert_eq!(vec![named], left, "the consumer the broker names, alone");
    }

    /// An epoch another server stores (as after NATS lost its JetStream
    /// data, when offsets start again at 1) reaches this server through its
    /// watcher, and every copy here checks its stream again: its consumer is
    /// made again, and the history, in the new epoch, is complete. Only a
    /// broadcast that found its stream gone made the copies check theirs;
    /// until each consumer failed on its own, the copies served what they
    /// held in the new epoch.
    #[test]
    fn an_epoch_from_another_server_makes_every_copy_check_its_stream() {
        let Some(bin) = nats_server_binary() else { return };
        let server = NatsProcess::start(&bin, true, "foreign-epoch");
        let (here, there) = (ready_broker(&server.url()), ready_broker(&server.url()));
        here.subscribe("s");
        for data in ["1", "2"] {
            here.handle_broadcast(&message("s", data)).unwrap();
        }
        let copied = eventually(Duration::from_secs(10), || (history(&here, "s").len() == 2).then_some(()));
        let handle = here.inner.jconsumers.peek("s").unwrap();
        let first = lock(&handle.state.name).clone();

        there.set_epoch("other").unwrap();
        let adopted = eventually(Duration::from_secs(10), || (here.epoch() == "other").then_some(()));
        let remade = eventually(Duration::from_secs(5), || {
            let name = lock(&handle.state.name).clone();
            (name != first && !handle.state.stale.load(Ordering::SeqCst)).then_some(())
        });
        let expected: Vec<(String, u64)> = vec![("1".into(), 1), ("2".into(), 2)];
        let got = history(&here, "s");
        here.shutdown().unwrap();
        there.shutdown().unwrap();
        drop(server);

        assert!(copied.is_some() && adopted.is_some(), "copied: {copied:?}, adopted: {adopted:?}");
        assert!(remade.is_some(), "the consumer is made again");
        assert_eq!(expected, got, "the history in the new epoch");
    }

    /// An epoch taken while a consumer is being made (here once NATS has
    /// made it, before its first fetch) makes it again, which checks its
    /// stream: when the stream's consumer is first made, and when it is made
    /// again. Such a consumer used to go on copying, its copy serving
    /// history in the new epoch without that check.
    #[test]
    fn an_epoch_taken_while_a_consumer_is_made_makes_it_again() {
        let Some(bin) = nats_server_binary() else { return };
        let server = NatsProcess::start(&bin, true, "epoch-while-made");
        let broker = ready_broker(&server.url());
        for data in ["1", "2"] {
            broker.handle_broadcast(&message("s", data)).unwrap();
        }
        let mut made_again = Vec::new();
        for epoch in ["second", "third"] {
            let (made_tx, made) = std::sync::mpsc::channel();
            *lock(&broker.inner.during_open) = Some(Box::new(move |inner: &Inner, name: &str| {
                inner.adopt_epoch(epoch);
                let _ = made_tx.send(name.to_owned());
            }));
            match broker.inner.jconsumers.peek("s") {
                None => drop(broker.subscribe("s")),
                Some(handle) => handle.state.lost.notify_one(),
            }
            let during = made.recv_timeout(Duration::from_secs(10)).expect("a consumer is made");
            let handle = broker.inner.jconsumers.peek("s").expect("the stream's consumer");
            let again = eventually(Duration::from_secs(10), || {
                let name = lock(&handle.state.name).clone();
                (name != during && !handle.state.stale.load(Ordering::SeqCst)).then_some(())
            });
            made_again.push((epoch, again.is_some()));
        }
        let requests = &broker.inner.consumer_requests;
        let in_use = eventually(Duration::from_secs(5), || (requests.uncached() == 0).then_some(()));
        let got = history(&broker, "s");
        let epoch = broker.epoch();
        broker.shutdown().unwrap();
        drop(server);

        assert_eq!(vec![("second", true), ("third", true)], made_again, "made again after each epoch");
        assert!(in_use.is_some(), "the consumers in use are not the shutdown's to delete");
        assert_eq!("third", epoch);
        assert_eq!(vec![("1".to_owned(), 1), ("2".to_owned(), 2)], got, "the history in the last epoch");
    }

    /// A first fetch that NATS does not answer (here the server stops once
    /// it has made the consumer) fails the attempt to make the consumer once
    /// no message has come for [`FIRST_FETCH_TIMEOUT`]. The attempt used to
    /// wait for the answer without end: the subscriber with it, and every
    /// later one of the stream.
    #[test]
    fn a_first_fetch_nats_does_not_answer_fails_the_attempt() {
        let Some(bin) = nats_server_binary() else { return };
        let server = NatsProcess::start(&bin, true, "unanswered-fetch");
        let broker = ready_broker(&server.url());
        broker.handle_broadcast(&message("s", "1")).unwrap();
        let pid = server.child.id().to_string();
        let signal = move |sig: &str| {
            std::process::Command::new("kill").args([sig, &pid]).status().unwrap();
        };
        let stop = signal.clone();
        *lock(&broker.inner.during_open) = Some(Box::new(move |_: &Inner, _: &str| stop("-STOP")));
        let (inner, js) = (broker.inner.clone(), broker.inner.js_ready().unwrap());
        let started = Instant::now();
        let attempt = block_on(async move {
            let made = tokio::time::timeout(Duration::from_secs(20), inner.create_consumer(&js, "s")).await;
            made.map(|made| made.map(|_| ()).map_err(|e| e.to_string()))
        });
        let took = started.elapsed();
        signal("-CONT");
        broker.shutdown().unwrap();
        drop(server);

        let failed = Ok(Err("timed out waiting for the consumer's first messages".to_owned()));
        assert_eq!(failed, attempt.map_err(|_| "still waiting after 20 s"));
        assert!(took >= FIRST_FETCH_TIMEOUT, "{took:?}");
    }

    /// A broker that is shut down makes no consumer, here with a connection of
    /// the test's own, as its own is closed. It used to make one, whose task
    /// it then stopped, and which stayed in NATS until it was inactive.
    #[test]
    fn a_broker_that_is_shut_down_makes_no_consumer() {
        let Some(bin) = nats_server_binary() else { return };
        let server = NatsProcess::start(&bin, true, "made-after-shutdown");
        let url = server.url();
        let broker = ready_broker(&url);
        let kept = broker.inner.js().unwrap();
        broker.shutdown().unwrap();
        let (inner, config) = (broker.inner.clone(), nats_config(server.port));
        let made = block_on(async move {
            let client = client::connect(&config, Logger::root(), |_| {}).await.unwrap();
            let js = Js { js: jetstream::new(Client::clone(&client)), ..kept };
            inner.make_stream_consumer(&js, "s").await
        });
        let (cached, left) = (broker.inner.jconsumers.contains("s"), consumers(&url, "s"));
        drop(server);
        assert_eq!((false, false, Vec::<String>::new()), (made, cached, left));
    }

    /// A second consumer made for a stream that has one (two subscribes at
    /// the same time) is dropped, and the stream's sync state stays with the
    /// consumer that copies it: a history read still waits until the copy
    /// has caught up. Dropping the second consumer used to take it away.
    #[test]
    fn dropping_a_second_consumer_of_a_stream_keeps_its_sync_state() {
        let Some(bin) = nats_server_binary() else { return };
        let server = NatsProcess::start(&bin, true, "second-consumer");
        let broker = ready_broker(&server.url());
        broker.subscribe("s");
        let live = broker.inner.jconsumers.peek("s").expect("the stream's consumer").state;
        let (inner, js) = (broker.inner.clone(), broker.inner.js_ready().unwrap());
        let kept = block_on(async move {
            let (second, new) = inner.create_consumer(&js, "s").await.expect("a second consumer");
            // The live consumer has just copied a message.
            inner.stream_sync.touch_as("s", &live.sync);
            inner.drop_in_background(&js, vec![second]);
            new.cached();
            read(&inner.stream_sync.entries).by_stream.get("s").map(|s| lock(&s.state).active)
        });
        broker.shutdown().unwrap();
        drop(server);

        assert_eq!(Some(true), kept, "the stream's sync state, still active");
    }

    /// A broadcast to a stream no client here subscribes to leaves nothing
    /// for history reads to wait for (no copy of it is made here), and the
    /// last subscriber of a stream whose consumer could not be made takes
    /// what it left with it. Each stream broadcast through a server used to
    /// leave an entry for good.
    #[test]
    fn broadcasts_and_subscriptions_leave_no_sync_state_behind() {
        let Some(bin) = nats_server_binary() else { return };
        let server = NatsProcess::start(&bin, true, "sync-state");
        let broker = ready_broker(&server.url());
        for n in 0..20 {
            broker.handle_broadcast(&message(&format!("s{n}"), "a")).unwrap();
        }
        let after_broadcasts = read(&broker.inner.stream_sync.entries).by_stream.len();

        broker.inner.failing_attempts.store(1, Ordering::SeqCst);
        broker.subscribe("failed");
        let consumer = broker.inner.jconsumers.peek("failed").map(|h| h.stream);
        broker.unsubscribe("failed");
        let after_unsubscribe = read(&broker.inner.stream_sync.entries).by_stream.len();
        broker.shutdown().unwrap();
        drop(server);

        assert_eq!(0, after_broadcasts, "broadcasts to streams not subscribed here");
        assert_eq!(None, consumer, "the consumer could not be made");
        assert_eq!(0, after_unsubscribe, "the last subscriber is gone");
    }

    /// The consumer of a stream without subscribers here is dropped after a
    /// while (`--history_ttl`), and its copy stays. When a client subscribes
    /// again, nothing shows that the copy comes from the stream NATS has:
    /// here NATS deleted the stream meanwhile and it was made again with more
    /// messages than the copy held. The new consumer copies the stream from
    /// its start, so the history holds the new stream's messages only. It
    /// used to go on after the copy's last offset and serve the old messages
    /// and the new ones as one history. Until a consumer copies the stream
    /// again (here: before the subscription; also when making the consumer
    /// fails), the copy serves no history: it used to serve the old messages
    /// as the stream's history.
    #[test]
    fn a_copy_whose_consumer_was_dropped_is_copied_again_from_the_start() {
        let Some(bin) = nats_server_binary() else { return };
        let server = NatsProcess::start(&bin, true, "dropped");
        let url = server.url();
        let mut broker = Nats::new(None, &Config::new(), &nats_config(server.port));
        let unused_for = Duration::from_millis(100);
        Arc::get_mut(&mut broker.inner).expect("not shared yet").jconsumers = Lru::new(unused_for);
        broker.start().unwrap();
        broker.ready(SERVER_START).unwrap();
        broker.subscribe("s");
        for data in ["1", "2", "3"] {
            broker.handle_broadcast(&message("s", data)).unwrap();
        }
        let copied = eventually(Duration::from_secs(10), || (history(&broker, "s").len() == 3).then_some(()));

        broker.unsubscribe("s");
        std::thread::sleep(unused_for * 2);
        // Another stream's consumer drops the unused one.
        broker.subscribe("t");
        let dropped = broker.inner.jconsumers.peek("s").is_none();
        let (deleted_url, name) = (url.clone(), format!("{STREAM_PREFIX}s"));
        block_on(async move {
            let js = jetstream::new(async_nats::connect(deleted_url).await.unwrap());
            js.delete_stream(name).await.unwrap();
        });
        for data in ["a", "b", "c", "d", "e"] {
            broker.handle_broadcast(&message("s", data)).unwrap();
        }
        let uncopied = (
            broker.history_since("s", 0).map(|_| ()).map_err(|e| e.message),
            broker.history_from("s", &broker.epoch(), 1).map(|_| ()).map_err(|e| e.message),
        );
        broker.subscribe("s");
        let expected: Vec<(String, u64)> =
            ["a", "b", "c", "d", "e"].iter().zip(1..).map(|(d, n)| (d.to_string(), n)).collect();
        let complete = eventually(Duration::from_secs(10), || (history(&broker, "s") == expected).then_some(()));
        let got = history(&broker, "s");
        broker.shutdown().unwrap();
        drop(server);

        assert!(copied.is_some() && dropped, "copied: {copied:?}, dropped: {dropped}");
        let reason = "the history of s is not being copied from JetStream".to_owned();
        assert_eq!((Err(reason.clone()), Err(reason)), uncopied, "history while no consumer copies the stream");
        assert!(complete.is_some(), "the new stream's messages only: {got:?}");
    }

    /// While the consumer of a stream is made again, history requests for the
    /// stream are rejected (the copy may lack the latest messages); once the
    /// consumer is back, history is served again, complete. Here NATS is down
    /// when the consumer fails, so it cannot be made again until NATS is back.
    #[test]
    fn history_is_refused_while_the_consumer_is_made_again() {
        let Some(bin) = nats_server_binary() else { return };
        let mut server = NatsProcess::start_on(&bin, true, "remade", unique_port());
        let url = server.url();
        let broker = ready_broker(&url);
        broker.subscribe("s");
        for data in ["1", "2", "3"] {
            broker.handle_broadcast(&message("s", data)).unwrap();
        }
        let copied = eventually(Duration::from_secs(10), || (history(&broker, "s").len() == 3).then_some(()));

        server.stop();
        let client = lock(&broker.inner.client).clone().unwrap();
        let down = eventually(SERVER_START, || (client.connection_state() != State::Connected).then_some(()));
        // The consumer's messages fail (as they do once its heartbeats stop).
        let handle = broker.inner.jconsumers.peek("s").unwrap();
        handle.state.lost.notify_one();
        let failed = eventually(Duration::from_secs(5), || handle.state.stale.load(Ordering::SeqCst).then_some(()));
        let refused = (broker.history_since("s", 0), broker.history_from("s", &broker.epoch(), 1));

        server.start_again(&bin);
        let back = wait_connected(&broker, &url);
        broker.handle_broadcast(&message("s", "4")).unwrap();
        let expected: Vec<(String, u64)> = (1..=4).map(|n| (n.to_string(), n)).collect();
        let served = eventually(Duration::from_secs(15), || (history(&broker, "s") == expected).then_some(()));
        let got = history(&broker, "s");
        broker.shutdown().unwrap();
        drop(server);

        assert!(copied.is_some() && down.is_some() && failed.is_some(), "{copied:?} {down:?} {failed:?}");
        let refused = (refused.0.map(|_| ()).map_err(|e| e.message), refused.1.map(|_| ()).map_err(|e| e.message));
        let reason = "the history of s is being copied from JetStream again".to_owned();
        assert_eq!((Err(reason.clone()), Err(reason)), refused, "history while the consumer is made again");
        assert!(back.is_some(), "the broker reconnects");
        assert!(served.is_some(), "history is served again, complete: {got:?}");
    }

    /// A copy serves no history from the moment the broker takes an epoch
    /// from the epoch bucket until its consumer is made again: the epoch the
    /// copy's offsets belong to may be gone. Before, the copy served its old
    /// messages under the new epoch until its task woke up.
    #[test]
    fn a_copy_serves_no_history_once_the_epoch_changes() {
        let Some(bin) = nats_server_binary() else { return };
        let server = NatsProcess::start(&bin, true, "epoch-window");
        let broker = ready_broker(&server.url());
        broker.subscribe("s");
        for data in ["1", "2"] {
            broker.handle_broadcast(&message("s", data)).unwrap();
        }
        let copied = eventually(Duration::from_secs(10), || (history(&broker, "s").len() == 2).then_some(()));

        broker.inner.adopt_epoch("other");
        let served = broker.history_from("s", "other", 1).map(|m| m.len()).map_err(|e| e.message);
        broker.shutdown().unwrap();
        drop(server);

        assert!(copied.is_some());
        assert_eq!(Err("the history of s is being copied from JetStream again".to_owned()), served);
    }

    /// A stream subscribed here whose consumer could not be made serves no
    /// history, also while its copy holds nothing: JetStream may hold
    /// messages the copy lacks. Before, its history was served, empty.
    #[test]
    fn a_subscribed_stream_without_a_consumer_serves_no_history() {
        let Some(bin) = nats_server_binary() else { return };
        let server = NatsProcess::start(&bin, true, "no-consumer");
        let broker = ready_broker(&server.url());
        for data in ["1", "2"] {
            broker.handle_broadcast(&message("s", data)).unwrap();
        }
        broker.inner.failing_attempts.store(1, Ordering::SeqCst);
        broker.subscribe("s");
        let without = broker.inner.jconsumers.peek("s").is_none();
        let served = broker.history_since("s", 0).map(|m| m.map(|m| m.len())).map_err(|e| e.message);
        broker.shutdown().unwrap();
        drop(server);

        assert!(without, "the consumer was not made");
        assert_eq!(Err("the history of s is not being copied from JetStream".to_owned()), served);
    }

    /// A stream subscribed before JetStream was ready gets its consumer when
    /// its history is read, which then has the stream's messages. Before, it
    /// had no consumer until another client subscribed to it, and its history
    /// was served, empty.
    #[test]
    fn a_stream_subscribed_before_jetstream_was_ready_is_copied_when_read() {
        let Some(bin) = nats_server_binary() else { return };
        let server = NatsProcess::start(&bin, true, "late-ready");
        let broker = ready_broker(&server.url());
        broker.handle_broadcast(&message("s", "1")).unwrap();
        broker.inner.ready.set(ReadyState::Pending);
        broker.subscribe("s");
        let without = broker.inner.jconsumers.peek("s").is_none();

        broker.inner.ready.set(ReadyState::Ready);
        let served = history(&broker, "s");
        broker.shutdown().unwrap();
        drop(server);

        assert!(without, "no consumer while JetStream was not ready");
        assert_eq!(vec![("1".to_owned(), 1)], served);
    }

    /// How many JetStream API requests of the account NATS answered with an
    /// error.
    fn api_errors(url: &str) -> u64 {
        let url = url.to_owned();
        block_on(async move {
            let js = jetstream::new(async_nats::connect(url).await.unwrap());
            js.query_account().await.unwrap().requests.errors
        })
    }

    /// A stream whose consumer NATS refuses (here its JetStream stream takes
    /// one consumer, and has one) is tried again at most once per
    /// [`CONSUMER_RETRY_MAX`], when a client subscribes, and in the
    /// background: the subscribers in between make no attempt, so none waits
    /// for one, and the consumer is made once NATS takes it. Every later
    /// subscriber used to make an attempt itself and wait for it (up to
    /// seconds while the attempts time out).
    #[test]
    fn a_consumer_nats_refuses_is_tried_again_at_most_once_per_interval() {
        let Some(bin) = nats_server_binary() else { return };
        let server = NatsProcess::start(&bin, true, "refused");
        let url = server.url();
        let (taken_url, name) = (url.clone(), format!("{STREAM_PREFIX}s"));
        let js = block_on(async move { jetstream::new(async_nats::connect(taken_url).await.unwrap()) });
        let (taken_js, taken_name) = (js.clone(), name.clone());
        block_on(async move {
            let config = stream::Config { name: taken_name, max_consumers: 1, ..Default::default() };
            let made = taken_js.create_stream(config).await.unwrap();
            let durable = pull::Config { durable_name: Some("taken".to_owned()), ..Default::default() };
            made.create_consumer(durable).await.unwrap();
        });
        let broker = ready_broker(&url);

        broker.subscribe("s");
        let after_first = api_errors(&url);
        for _ in 0..3 {
            broker.subscribe("s");
        }
        let within_first_interval = api_errors(&url) - after_first;

        std::thread::sleep(CONSUMER_RETRY_MAX);
        broker.subscribe("s");
        let tried_again = eventually(Duration::from_secs(5), || {
            (api_errors(&url) > after_first + within_first_interval).then_some(())
        });
        let after_retry = api_errors(&url);
        for _ in 0..3 {
            broker.subscribe("s");
        }
        let within_second_interval = api_errors(&url) - after_retry;

        block_on(async move { js.delete_consumer_from_stream("taken", name).await.unwrap() });
        std::thread::sleep(CONSUMER_RETRY_MAX);
        broker.subscribe("s");
        let made = eventually(Duration::from_secs(10), || broker.inner.jconsumers.peek("s").map(|_| ()));
        let left = consumers(&url, "s");
        broker.shutdown().unwrap();
        drop(server);

        assert!(after_first > 0, "the first subscriber's attempt is refused");
        assert_eq!(0, within_first_interval, "no attempt until the interval has passed");
        assert!(tried_again.is_some(), "a subscriber after the interval starts one attempt");
        assert_eq!(after_first + 1, after_retry, "one attempt");
        assert_eq!(0, within_second_interval, "no attempt until the interval has passed again");
        assert!(made.is_some(), "the consumer is made once NATS takes it");
        assert_eq!(1, left.len(), "{left:?}");
    }

    /// A subscriber does not wait for NATS to delete the consumers its
    /// subscription evicts (those of streams no client here subscribed to
    /// for `--history_ttl`): their copies stop at once, and NATS deletes them
    /// in the background (here each deletion takes 3 s). A subscriber used to
    /// wait for every deletion, one request after the other.
    #[test]
    fn a_subscriber_does_not_wait_for_evicted_consumers_to_be_deleted() {
        let Some(bin) = nats_server_binary() else { return };
        let server = NatsProcess::start(&bin, true, "evicted");
        let url = server.url();
        let config = Config { history_ttl: 1, ..Config::new() };
        let broker = Nats::new(None, &config, &NatsConfig { servers: url.clone(), ..NatsConfig::new() });
        broker.start().unwrap();
        broker.ready(SERVER_START).unwrap();
        for stream in ["a", "b"] {
            broker.subscribe(stream);
            broker.unsubscribe(stream);
        }
        std::thread::sleep(Duration::from_millis(1100));
        broker.inner.deletion_delay.store(3000, Ordering::SeqCst);

        let started = Instant::now();
        broker.subscribe("c");
        let took = started.elapsed();
        let evicted = ["a", "b"].map(|s| broker.inner.jconsumers.peek(s).is_none());
        let deleted = eventually(Duration::from_secs(15), || {
            ["a", "b"].iter().all(|s| consumers(&url, s).is_empty()).then_some(())
        });
        broker.shutdown().unwrap();
        drop(server);

        assert!(took < Duration::from_secs(2), "the subscriber waited {took:?}");
        assert_eq!([true, true], evicted, "the expired consumers are evicted");
        assert!(deleted.is_some(), "NATS deletes them");
    }

    /// Without a failed attempt a subscriber waits for the consumer; after
    /// one, a single subscriber per interval and stream starts the next
    /// attempt; a consumer made (or the last subscriber gone) clears it.
    #[test]
    fn consumer_retries_start_one_attempt_per_interval_after_a_failure() {
        let retries = ConsumerRetries::new(Duration::from_millis(40));
        assert_eq!(Attempt::Wait, retries.next("s"));
        retries.failed("s");
        assert_eq!(Attempt::NotYet, retries.next("s"));
        std::thread::sleep(Duration::from_millis(50));
        assert_eq!(Attempt::Background, retries.next("s"));
        assert_eq!(Attempt::NotYet, retries.next("s"), "one attempt per interval");
        assert_eq!(Attempt::Wait, retries.next("t"), "per stream");
        retries.forget("s");
        assert_eq!(Attempt::Wait, retries.next("s"));
    }

    /// Stream positions: the last sequence of a stream's JetStream stream,
    /// empty without one, unknown for a name JetStream refuses. A request
    /// NATS does not answer (here a server without JetStream, which answers
    /// none at once) fails the call at that stream, so the pub/sub catch-up
    /// asks for the streams again later. Before, the call answered `Unknown`
    /// for such a stream, which the catch-up does not ask for again, and went
    /// on with the next one: with requests that time out (10 s each), a batch
    /// of 100 streams held the catch-up for some 17 minutes.
    #[test]
    fn stream_positions_fail_when_nats_does_not_answer() {
        let Some(bin) = nats_server_binary() else { return };
        let mut server = NatsProcess::start(&bin, true, "positions");
        let broker = ready_broker(&server.url());
        broker.handle_broadcast(&message("s", "1")).unwrap();
        let read = broker.stream_positions(&["s", "none", "a.b"]);
        let at = StreamPosition::At { epoch: broker.epoch(), offset: 1 };

        server.stop();
        let _plain = NatsProcess::start_on(&bin, false, "positions-plain", server.port);
        let client = lock(&broker.inner.client).clone().unwrap();
        let reconnected = eventually(SERVER_START, || (client.connection_state() == State::Connected).then_some(()));
        let unanswered = broker.stream_positions(&["s", "none"]);
        broker.shutdown().unwrap();

        assert_eq!(Ok(vec![at, StreamPosition::Empty, StreamPosition::Unknown]), read);
        assert!(reconnected.is_some(), "the broker connects to the server without JetStream");
        assert!(unanswered.is_err(), "{unanswered:?}");
    }

    /// A fetch is not a use: only a value touched after a use that worked
    /// stays; one whose key is in use is never evicted; one NATS no longer
    /// has is forgotten.
    #[test]
    fn lru_keeps_values_used_with_success_or_in_use_only() {
        let lru = Lru::<u32>::new(Duration::from_millis(40));
        let rt = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
        rt.block_on(async {
            let unused = |_: &str| false;
            for key in ["used", "failed", "in use"] {
                let _ = lru.fetch(key, unused, || async { Ok::<_, ()>(1) }).await;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
            let _ = lru.fetch("failed", unused, || async { Ok::<_, ()>(2) }).await;
            let _ = lru.fetch("used", unused, || async { Ok::<_, ()>(2) }).await;
            lru.touch("used");
            tokio::time::sleep(Duration::from_millis(25)).await;

            let (_, evicted) = lru.fetch("new", |k: &str| k == "in use", || async { Ok::<_, ()>(3) }).await;
            assert_eq!(vec![1], evicted, "the value whose use failed");
            assert_eq!((Some(1), Some(1), None), (lru.peek("used"), lru.peek("in use"), lru.peek("failed")));

            assert_eq!(Some(1), lru.invalidate("used"));
            let (v, _) = lru.fetch("used", unused, || async { Ok::<_, ()>(4) }).await;
            assert_eq!(Ok(4), v, "made again");
        });
    }

    /// A fetch that waited for another one's creation, which failed, creates
    /// the value itself, and the value stays in the map. It used to be kept
    /// nowhere: a consumer made so was never evicted, and the next fetch made
    /// another.
    #[test]
    fn a_value_made_after_a_failed_creation_is_kept() {
        let lru = Lru::<u32>::new(Duration::from_secs(60));
        let unused = |_: &str| false;
        let (refuse, refused) = tokio::sync::oneshot::channel::<()>();
        run(async {
            let failing = lru.fetch("k", unused, || async {
                let _ = refused.await;
                Err::<u32, _>("refused")
            });
            let waiting = async {
                // Starts once the failing creation is under way, and waits for it.
                tokio::task::yield_now().await;
                lru.fetch("k", unused, || async { Ok::<_, &str>(2) }).await
            };
            let trigger = async {
                for _ in 0..3 {
                    tokio::task::yield_now().await;
                }
                let _ = refuse.send(());
            };
            let ((failed, _), (made, evicted), ()) = tokio::join!(failing, waiting, trigger);
            assert_eq!((Err("refused"), Ok(2), vec![]), (failed, made, evicted));
        });
        assert_eq!(Some(2), lru.peek("k"), "the value made is kept");
    }

    /// When a creation fails while another fetch waits for it, that one makes
    /// the value, and a fetch that comes then waits for it too: a key never
    /// has two creations under way, which for a consumer would be two writers
    /// of one copy. The failed creation used to remove the entry, and the
    /// later fetch made a second value.
    #[test]
    fn a_fetch_after_a_failed_creation_joins_the_one_that_took_over() {
        let lru = Lru::<u32>::new(Duration::from_secs(60));
        let unused = |_: &str| false;
        let (refuse, refused) = tokio::sync::oneshot::channel::<()>();
        let (finish, finished) = tokio::sync::oneshot::channel::<()>();
        run(async {
            let failing = lru.fetch("k", unused, || async {
                let _ = refused.await;
                Err::<u32, _>("refused")
            });
            let waiting = async {
                tokio::task::yield_now().await;
                lru.fetch("k", unused, || async {
                    let _ = finished.await;
                    Ok::<_, &str>(2)
                })
                .await
            };
            let joining = async {
                for _ in 0..3 {
                    tokio::task::yield_now().await;
                }
                let _ = refuse.send(());
                for _ in 0..3 {
                    tokio::task::yield_now().await;
                }
                // Its TTL passing changes nothing while it is being made.
                expire_now(&lru, "k");
                lru.fetch("k", unused, || async { Ok::<_, &str>(3) }).await
            };
            let trigger = async {
                for _ in 0..12 {
                    tokio::task::yield_now().await;
                }
                let _ = finish.send(());
            };
            let ((failed, _), made, joined, ()) = tokio::join!(failing, waiting, joining, trigger);
            assert_eq!((Err("refused"), (Ok(2), vec![]), (Ok(2), vec![])), (failed, made, joined));
        });
        assert_eq!(Some(2), lru.peek("k"));
    }

    /// When a fetch's creation ends after the key's entry was invalidated, the
    /// value it made is handed back as evicted, for the caller to clean up,
    /// and does not stay in the map or take the place of a newer one.
    #[test]
    fn a_value_made_for_an_invalidated_entry_is_handed_back() {
        for made_again in [false, true] {
            let lru = Lru::<u32>::new(Duration::from_secs(60));
            let unused = |_: &str| false;
            let (finish, finished) = tokio::sync::oneshot::channel::<()>();
            run(async {
                let making = lru.fetch("k", unused, || async {
                    let _ = finished.await;
                    Ok::<_, &str>(2)
                });
                let replacing = async {
                    tokio::task::yield_now().await;
                    assert_eq!(None, lru.invalidate("k"), "still being made");
                    if made_again {
                        assert_eq!((Ok(3), vec![]), lru.fetch("k", unused, || async { Ok::<_, &str>(3) }).await);
                    }
                    let _ = finish.send(());
                };
                assert_eq!((Ok(2), vec![2]), tokio::join!(making, replacing).0);
            });
            assert_eq!(made_again.then_some(3), lru.peek("k"));
        }
    }

    /// A fetch cancelled while it makes the value leaves nothing in the map,
    /// unless another waits for the value: that one makes it. The entry used
    /// to stay for good, each sweep taking it for one still being made.
    #[test]
    fn a_cancelled_fetch_leaves_no_entry() {
        let lru = Lru::<u32>::new(Duration::from_secs(60));
        let unused = |_: &str| false;
        let never = std::future::pending::<Result<u32, &str>>;
        run(async {
            for expired in [false, true] {
                let mut making = Box::pin(lru.fetch("k", unused, never));
                tokio::select! {
                    biased;
                    _ = &mut making => unreachable!("never made"),
                    () = tokio::task::yield_now() => {}
                }
                if expired {
                    expire_now(&lru, "k");
                    assert_eq!(Vec::<u32>::new(), lru.sweep(unused));
                }
                assert!(lru.contains("k"), "being made");
                drop(making);
                assert!(!lru.contains("k"), "cancelled");
                assert_eq!(0, lock(&lru.state).expiration.at.len(), "no deadline is left either");
            }

            let mut first = Box::pin(lru.fetch("k", unused, never));
            let mut second = Box::pin(lru.fetch("k", unused, || async { Ok::<_, &str>(2) }));
            tokio::select! {
                biased;
                _ = &mut first => unreachable!("never made"),
                _ = &mut second => unreachable!("waits for the first"),
                () = tokio::task::yield_now() => {}
            }
            drop(first);
            assert!(lru.contains("k"), "the second one makes it");
            assert_eq!((Ok(2), vec![]), second.await);
        });
        assert_eq!(Some(2), lru.peek("k"));
        expire_now(&lru, "k");
        assert_eq!(vec![2], lru.sweep(unused), "made, it expires as any other");
        assert_eq!(0, lock(&lru.state).expiration.at.len());
    }

    /// When NATS no longer has the messages between the copy's last one and
    /// the next it delivers, the copy starts again at that one: history from
    /// before it is rejected, not answered without them.
    #[test]
    fn a_gap_the_copy_cannot_close_restarts_it() {
        let broker = Nats::new(None, &Config::new(), &nats_config(unique_port()));
        let (inner, now) = (&broker.inner, SystemTime::now());
        for offset in [1, 2, 6] {
            inner.copy_message("s", offset.to_string().as_bytes(), offset, now);
        }
        let epoch = inner.local.epoch();
        let offsets = |from| inner.local.history_from("s", &epoch, from).map(|h| h.iter().map(|m| m.offset).collect());

        assert_eq!(
            Err("requested offset couldn't be found: 2, lowest: 6".to_owned()),
            offsets(2).map_err(|e| e.message)
        );
        assert!(offsets(5).is_err(), "the copy has no message 5 to go on from");
        assert_eq!(Ok(vec![]), offsets(6).map_err(|e| e.message));
        let since = inner.local.history_since("s", 0).unwrap().unwrap_or_default();
        assert_eq!(vec![6], since.iter().map(|m| m.offset).collect::<Vec<_>>());
        broker.shutdown().unwrap();
    }

    #[test]
    fn lru_reuses_values_and_evicts_expired_ones() {
        let lru = Lru::<u32>::new(Duration::from_millis(30));
        let rt = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
        rt.block_on(async {
            let unused = |_: &str| false;
            let (v, ev) = lru.fetch("a", unused, || async { Ok::<_, ()>(1) }).await;
            assert_eq!((Ok(1), vec![]), (v, ev));
            let (v, _) = lru.fetch("a", unused, || async { Ok::<_, ()>(2) }).await;
            assert_eq!(Ok(1), v);
            tokio::time::sleep(Duration::from_millis(50)).await;
            let (v, ev) = lru.fetch("b", unused, || async { Ok::<_, ()>(3) }).await;
            assert_eq!((Ok(3), vec![1]), (v, ev));
            let (v, _) = lru.fetch("c", unused, || async { Err::<u32, _>("boom") }).await;
            assert_eq!(Err("boom"), v);
            assert!(!lru.contains("c"));
        });
    }

    impl Cached for u32 {}
    impl Cached for usize {}

    /// Lets the TTL of `key`'s value pass.
    fn expire_now<T: Cached>(lru: &Lru<T>, key: &str) {
        let state = &mut *lock(&lru.state);
        state.expiration.set(state.entries[key].slot, -1);
    }

    /// A sweep hands back the values unused for the TTL though nothing was
    /// fetched since, once, and leaves those touched, in use or still being
    /// made. They used to stay until the next value was made.
    #[test]
    fn lru_sweeps_the_unused_values_without_a_miss() {
        let lru = Lru::<u32>::new(Duration::from_secs(60));
        let in_use = |key: &str| key == "in use";
        run(async {
            for (value, key) in (1..).zip(["idle", "touched", "in use", "new"]) {
                let _ = lru.fetch(key, in_use, || async { Ok::<_, ()>(value) }).await;
            }
            assert_eq!(Vec::<u32>::new(), lru.sweep(in_use));
            for key in ["idle", "touched", "in use"] {
                expire_now(&lru, key);
            }
            lru.touch("touched");
            let making = lru.fetch("being made", in_use, || async {
                expire_now(&lru, "being made");
                assert_eq!(vec![1], lru.sweep(in_use));
                assert!(lru.contains("being made"), "another fetch waits for it");
                Ok::<_, ()>(5)
            });
            assert_eq!((Ok(5), vec![]), making.await);
        });
        let mut left = lru.values();
        left.sort_unstable();
        assert_eq!(vec![2, 3, 4, 5], left);
        assert_eq!(Vec::<u32>::new(), lru.sweep(|_| false), "one found in use has the TTL from then");
        assert_eq!(left.len(), lock(&lru.state).expiration.at.iter().filter(|at| **at != i64::MAX).count());
    }

    /// A sweep asks whether a value is in use without the map's lock, so no
    /// subscriber waits for it; one that finds the value meanwhile keeps it.
    #[test]
    fn lru_sweeps_leave_the_map_free_and_keep_what_is_fetched_meanwhile() {
        let lru = Lru::<u32>::new(Duration::from_secs(60));
        let unused = |_: &str| false;
        run(async {
            for key in ["fetched", "touched", "idle"] {
                let _ = lru.fetch(key, unused, || async { Ok::<_, ()>(1) }).await;
            }
        });
        for key in ["fetched", "touched", "idle"] {
            expire_now(&lru, key);
        }
        let asked = std::cell::Cell::new(0);
        let evicted = lru.sweep(|key| {
            asked.set(asked.get() + 1);
            assert!(lru.state.try_lock().is_ok(), "the map's lock is held");
            match key {
                // Its first subscriber comes right after the sweep asked.
                "fetched" => {
                    assert_eq!((Ok(1), vec![]), run(lru.fetch(key, |_| true, || async { Err::<u32, _>("made again") })))
                }
                "touched" => lru.touch(key),
                _ => {}
            }
            false
        });
        assert_eq!((3, vec![1]), (asked.get(), evicted));
        assert!(lru.contains("fetched") && lru.contains("touched") && !lru.contains("idle"));
    }

    /// A sweep of more values than it looks at together evicts every idle one.
    #[test]
    fn lru_sweeps_go_through_every_due_value() {
        let lru = Lru::<usize>::new(Duration::from_secs(60));
        let n = 3 * SWEPT_AT_ONCE + 7;
        run(async {
            for i in 0..n {
                let _ = lru.fetch(&i.to_string(), |_| false, || async { Ok::<_, ()>(i) }).await;
            }
        });
        for i in 0..n {
            expire_now(&lru, &i.to_string());
        }
        let odd = |key: &str| key.parse::<usize>().unwrap() % 2 == 1;
        let mut evicted = lru.sweep(odd);
        evicted.sort_unstable();
        assert_eq!((0..n).step_by(2).collect::<Vec<_>>(), evicted);
        assert_eq!(n / 2, lru.values().len());
    }

    /// The consumer of a stream no client subscribes to any more goes after
    /// `--history_ttl`, here and in NATS, though nothing else is asked of the
    /// broker; that of a subscribed one stays. It used to stay, with its task
    /// and its messages in memory, until the next stream without a consumer.
    #[test]
    fn an_idle_consumer_is_dropped_without_another_subscription() {
        let Some(bin) = nats_server_binary() else { return };
        let server = NatsProcess::start(&bin, true, "idle");
        let url = server.url();
        let config = Config { history_ttl: 1, ..Config::new() };
        let broker = Nats::new(None, &config, &NatsConfig { servers: url.clone(), ..NatsConfig::new() });
        broker.start().unwrap();
        broker.ready(SERVER_START).unwrap();
        for stream in ["idle", "kept"] {
            broker.subscribe(stream);
        }
        let task = broker.inner.jconsumers.peek("idle").expect("a consumer").task;
        let kept = consumers(&url, "kept");
        broker.unsubscribe("idle");

        let dropped = eventually(Duration::from_secs(15), || {
            (broker.inner.jconsumers.peek("idle").is_none() && task.is_finished()).then_some(())
        });
        let deleted = eventually(Duration::from_secs(15), || consumers(&url, "idle").is_empty().then_some(()));
        let streams = eventually(Duration::from_secs(5), || broker.inner.jstreams.values().is_empty().then_some(()));
        let still = (broker.inner.jconsumers.peek("kept").is_some(), consumers(&url, "kept"));
        // However long it was in use, it has the TTL from its last subscriber.
        expire_now(&broker.inner.jconsumers, "kept");
        broker.unsubscribe("kept");
        let evicted = broker.inner.jconsumers.sweep(|stream| broker.inner.tracker.has(stream)).len();
        broker.shutdown().unwrap();
        drop(server);

        assert!(dropped.is_some(), "the idle consumer's entry and task are gone");
        assert!(deleted.is_some(), "NATS deletes it");
        assert!(streams.is_some(), "the unused streams' entries are gone");
        assert_eq!((1, (true, kept.clone())), (kept.len(), still), "the subscribed stream keeps its consumer");
        assert_eq!(0, evicted, "just left");
    }

    /// A consumer that copies nothing.
    fn idle_consumer(stream: &str) -> ConsumerHandle {
        let task = runtime().spawn(std::future::pending::<()>()).abort_handle();
        ConsumerHandle { stream: stream.into(), state: Arc::default(), task }
    }

    /// `data` as a consumer of `stream` delivers it, at `offset`.
    fn delivered(js: &Js, stream: &str, data: &str, offset: u64) -> jetstream::Message {
        let reply = format!("$JS.ACK.{STREAM_PREFIX}{stream}.consumer.1.{offset}.{offset}.1700000000000000000.0");
        let message = async_nats::Message {
            subject: format!("{STREAM_PREFIX}{stream}").into(),
            reply: Some(reply.into()),
            payload: data.to_owned().into(),
            headers: None,
            status: None,
            description: None,
            length: data.len(),
        };
        jetstream::Message { message, context: js.js.clone() }
    }

    /// Pins D-152 while a sweep evicts more consumers than it looks at
    /// together: a subscriber comes back to a stream of the first part before
    /// the sweep looks at the second. The new consumer starts the copy again,
    /// and before it has copied anything the evicted one, whose task a sweep
    /// used to stop only at its end (and which may be storing a message as it
    /// is stopped), delivers message 3. The copy then held 3 alone, as it
    /// refused 1 and 2 after it.
    #[test]
    fn deviation_d152_an_evicted_consumer_writes_nothing_in_the_copy_of_the_next_one() {
        let Some(bin) = nats_server_binary() else { return };
        let server = NatsProcess::start(&bin, true, "fence");
        let broker = ready_broker(&server.url());
        let inner = &broker.inner;
        broker.subscribe("s");
        for data in ["1", "2", "3"] {
            broker.handle_broadcast(&message("s", data)).unwrap();
        }
        let copied = eventually(Duration::from_secs(10), || (history(&broker, "s").len() == 3).then_some(()));
        let (js, old) = (inner.js().unwrap(), inner.jconsumers.peek("s").expect("a consumer"));
        broker.unsubscribe("s");
        let idle: Vec<String> = (0..SWEPT_AT_ONCE).map(|i| format!("idle{i}")).collect();
        for stream in &idle {
            let _ = run(inner.jconsumers.fetch(stream, |_| true, || async { Ok::<_, ()>(idle_consumer(stream)) }));
        }
        for stream in idle.iter().map(String::as_str).chain(["s"]) {
            expire_now(&inner.jconsumers, stream);
        }

        let (late, writer) = (delivered(&js, "s", "3", 3), Arc::clone(&old.state));
        let (wrote, written) = std::sync::mpsc::channel();
        *lock(&inner.during_open) = Some(Box::new(move |inner: &Inner, _: &str| {
            inner.consume_message(&writer, "s", &late);
            let _ = wrote.send(inner.local.last_offset("s"));
        }));
        let came_back = std::cell::Cell::new(false);
        let evicted = inner.jconsumers.sweep(|stream| {
            if !inner.jconsumers.contains("s") && !came_back.replace(true) {
                broker.subscribe("s");
            }
            inner.tracker.has(stream)
        });
        let stopped = eventually(Duration::from_secs(5), || old.task.is_finished().then_some(()));
        let during = written.recv_timeout(Duration::from_secs(5));
        let messages = history(&broker, "s");
        // Nor does it take the copy back by being made again.
        let reopened = block_on({
            let (inner, js, state) = (Arc::downgrade(inner), js.clone(), Arc::clone(&old.state));
            async move { Inner::reopen(&inner, &js, "s", 0, &state).await.is_some() }
        });
        let after = history(&broker, "s");
        broker.shutdown().unwrap();
        drop(server);

        assert!(copied.is_some(), "the first consumer copies the stream");
        assert!(came_back.get() && evicted.iter().any(|handle| handle.stream == "s"), "evicted before the second part");
        let all: Vec<(String, u64)> = (1..=3).map(|i| (i.to_string(), i)).collect();
        assert_eq!((&all, Ok(0)), (&messages, during), "the evicted consumer's message is refused");
        assert!(stopped.is_some(), "its task stops as it is evicted");
        assert_eq!((false, &all), (reopened, &after));
    }

    impl ConsumerRequests {
        /// How many consumers a shutdown would delete.
        fn uncached(&self) -> usize {
            lock(&self.state).uncached.len()
        }

        /// How many have not ended yet.
        fn pending(&self) -> usize {
            let tasks = &mut lock(&self.state).tasks;
            while tasks.try_join_next().is_some() {}
            tasks.len()
        }
    }

    /// The streams with a sync state.
    fn synced(broker: &Nats) -> Vec<String> {
        read(&broker.inner.stream_sync.entries).by_stream.keys().cloned().collect()
    }

    /// Has the next consumer made wait in `hook` ([`Inner::during_open`] or
    /// [`Inner::before_cached`]): the name of the consumer comes once it does,
    /// and it goes on once it is told to. The runtime's few workers, which the
    /// other tests need too, go on meanwhile.
    fn pause_next(hook: &Mutex<Option<OpenHook>>) -> (std::sync::mpsc::Receiver<String>, std::sync::mpsc::Sender<()>) {
        let ((paused, opened), (resume, resumed)) = (std::sync::mpsc::channel(), std::sync::mpsc::channel());
        *lock(hook) = Some(Box::new(move |_: &Inner, name: &str| {
            paused.send(name.to_owned()).unwrap();
            let _ = tokio::task::block_in_place(|| resumed.recv_timeout(Duration::from_secs(20)));
        }));
        (opened, resume)
    }

    /// How long NATS has to delete a consumer that it was asked to: less than
    /// the 5 s it leaves an inactive one that nobody deletes.
    const DELETED_WITHIN: Duration = Duration::from_secs(2);

    /// A consumer evicted while it is made again (here once NATS has made the
    /// new one, before its first fetch) leaves nothing behind: no sync state
    /// for its stream, which the message or the attempt under way used to make
    /// again for good once the eviction had removed it, and no consumer in
    /// NATS, which used to keep the new one until it had been inactive for 5 s.
    #[test]
    fn a_consumer_evicted_while_it_is_made_again_leaves_nothing_behind() {
        let Some(bin) = nats_server_binary() else { return };
        let server = NatsProcess::start(&bin, true, "evicted-remade");
        let url = server.url();
        let broker = ready_broker(&url);
        let inner = &broker.inner;
        broker.subscribe("s");
        broker.handle_broadcast(&message("s", "1")).unwrap();
        let copied = eventually(Duration::from_secs(10), || (history(&broker, "s").len() == 1).then_some(()));
        let (js, old) = (inner.js().unwrap(), inner.jconsumers.peek("s").expect("a consumer"));
        let first = lock(&old.state.name).clone();
        broker.unsubscribe("s");

        let (opened, resume) = pause_next(&broker.inner.during_open);
        old.state.lost.notify_one();
        let second = opened.recv_timeout(Duration::from_secs(10)).expect("a consumer is made again");
        expire_now(&inner.jconsumers, "s");
        let evicted = inner.jconsumers.sweep(|stream| inner.tracker.has(stream));
        let count = evicted.len();
        inner.drop_in_background(&js, evicted);
        let only_new = eventually(Duration::from_secs(10), || (consumers(&url, "s") == [second.clone()]).then_some(()));
        inner.consume_message(&old.state, "s", &delivered(&js, "s", "2", 2));
        resume.send(()).unwrap();
        let stopped = eventually(Duration::from_secs(10), || old.task.is_finished().then_some(()));
        let deleted = eventually(DELETED_WITHIN, || consumers(&url, "s").is_empty().then_some(()));
        let synced = synced(&broker);
        let named = lock(&old.state.name).clone();
        broker.shutdown().unwrap();
        drop(server);

        assert!(copied.is_some() && count == 1 && only_new.is_some(), "evicted while NATS has the new consumer only");
        assert!(stopped.is_some(), "its task stops");
        assert_eq!(Vec::<String>::new(), synced, "the sync state left");
        assert!(deleted.is_some(), "NATS deletes the new consumer");
        assert_eq!(first, named, "a retired consumer takes no other name");
    }

    /// A consumer being made that is given up at any of the times it waits (its
    /// task cancelled, or its state retired and its task left to end) leaves
    /// none in NATS once the one its state names then, if any, is deleted: not
    /// one that NATS was still making, whose name nobody here knew yet, nor
    /// one named later. NATS used to keep them until they had been inactive for
    /// 5 s.
    #[test]
    fn a_consumer_given_up_while_it_is_made_is_deleted() {
        let Some(bin) = nats_server_binary() else { return };
        let server = NatsProcess::start(&bin, true, "given-up-consumer");
        let url = server.url();
        let broker = ready_broker(&url);
        broker.handle_broadcast(&message("s", "1")).unwrap();
        let (inner, js) = (broker.inner.clone(), broker.inner.js().unwrap());
        let given_up = block_on(async move {
            let mut given_up = [0, 0];
            for (cancelled, given_up) in [true, false].into_iter().zip(&mut given_up) {
                loop {
                    // From an empty copy: each waits for the consumer, then for its first messages.
                    inner.restart_copy("s", 0);
                    let state = CopyState::default();
                    let (mut waits, mut named) = (0, None);
                    {
                        let mut making = std::pin::pin!(inner.open_consumer(&js, "s", None, &state));
                        std::future::poll_fn(|cx| {
                            if making.as_mut().poll(cx).is_ready() {
                                return Poll::Ready(());
                            }
                            if waits == *given_up {
                                state.retire();
                                named = Some(lock(&state.name).clone());
                            }
                            waits += 1;
                            if cancelled && named.is_some() { Poll::Ready(()) } else { Poll::Pending }
                        })
                        .await;
                    }
                    let made = named.is_none();
                    let name = named.unwrap_or_else(|| lock(&state.name).clone());
                    if !name.is_empty() {
                        inner.consumer_requests.delete(&js.js, format!("{STREAM_PREFIX}s"), name).await.unwrap();
                    }
                    if made {
                        break;
                    }
                    *given_up += 1;
                }
            }
            given_up
        });
        let gone = eventually(DELETED_WITHIN, || consumers(&url, "s").is_empty().then_some(()));
        let left = consumers(&url, "s").len();
        broker.shutdown().unwrap();
        drop(server);
        assert!(gone.is_some(), "{left} consumers left of those given up at {given_up:?} waits");
        assert!(given_up.iter().all(|waits| *waits > 1), "given up at each wait: {given_up:?}");
    }

    /// A consumer being made when the broker is shut down, and that goes on
    /// only after that, leaves nothing behind: no sync state for its stream,
    /// and no consumer in NATS, as the shutdown deletes it before it closes
    /// the connection. Here a stream's first consumer, and one made again.
    #[test]
    fn a_consumer_being_made_at_the_shutdown_leaves_nothing_behind() {
        let Some(bin) = nats_server_binary() else { return };
        for again in [false, true] {
            let server = NatsProcess::start(&bin, true, "made-at-shutdown");
            let url = server.url();
            let broker = ready_broker(&url);
            broker.handle_broadcast(&message("s", "1")).unwrap();
            let task = again.then(|| {
                broker.subscribe("s");
                broker.inner.jconsumers.peek("s").expect("a consumer")
            });
            let (opened, resume) = pause_next(&broker.inner.during_open);
            let (took, made, left, ended) = std::thread::scope(|scope| {
                let subscriber = match &task {
                    None => Some(scope.spawn(|| broker.subscribe("s"))),
                    Some(handle) => {
                        handle.state.lost.notify_one();
                        None
                    }
                };
                let made = opened.recv_timeout(Duration::from_secs(10)).expect("a consumer is made");
                let started = Instant::now();
                broker.shutdown().unwrap();
                let took = started.elapsed();
                let left = consumers(&url, "s");
                resume.send(()).unwrap();
                let ended = eventually(Duration::from_secs(10), || {
                    let ended = subscriber.as_ref().is_none_or(std::thread::ScopedJoinHandle::is_finished)
                        && task.as_ref().is_none_or(|handle| handle.task.is_finished());
                    ended.then_some(())
                });
                (took, made, left, ended)
            });
            let after = (synced(&broker), broker.inner.consumer_requests.pending());
            drop(server);

            assert!(!left.contains(&made), "again: {again}: {made} is left of {left:?}");
            assert!(ended.is_some(), "again: {again}: it ends");
            assert_eq!((Vec::<String>::new(), 0), after, "again: {again}");
            assert!(took < DRAIN_TIMEOUT, "again: {again}: the shutdown took {took:?}");
        }
    }

    /// A shutdown that begins as a consumer has just been made leaves nothing
    /// behind either: one the cache takes once the shutdown sees to it is
    /// deleted all the same, and one it took before is dropped.
    #[test]
    fn a_consumer_made_as_the_shutdown_begins_leaves_nothing_behind() {
        let Some(bin) = nats_server_binary() else { return };
        let server = NatsProcess::start(&bin, true, "made-as-shutdown");
        let url = server.url();
        let broker = ready_broker(&url);
        broker.handle_broadcast(&message("s", "1")).unwrap();
        let (inner, js) = (Arc::clone(&broker.inner), broker.inner.js().unwrap());
        let prefixed = format!("{STREAM_PREFIX}s");

        inner.closed.store(true, Ordering::SeqCst);
        let made = block_on({
            let (inner, js) = (Arc::clone(&inner), js.clone());
            async move { inner.make_stream_consumer(&js, "s").await }
        });
        let state = inner.jconsumers.peek("s").map(|handle| (handle.state.is_retired(), handle.stream));
        let dropped = eventually(DELETED_WITHIN, || consumers(&url, "s").is_empty().then_some(()));
        let synced = synced(&broker);
        inner.closed.store(false, Ordering::SeqCst);

        block_on({
            let (requests, js) = (Arc::clone(&inner.consumer_requests), js.js.clone());
            async move {
                let (new, _) = requests.create(&js, &prefixed, pull::Config::default()).await.unwrap();
                requests.begin_close();
                new.cached();
            }
        });
        broker.shutdown().unwrap();
        let left = consumers(&url, "s");
        drop(server);

        assert_eq!((false, Some((true, "s".to_owned()))), (made, state), "retired");
        assert!(dropped.is_some(), "NATS deletes it");
        assert_eq!(Vec::<String>::new(), synced);
        assert_eq!(Vec::<String>::new(), left, "the consumer taken once the shutdown sees to it");
    }

    /// A stream's first consumer that its copy takes as the broker shuts down,
    /// before the shutdown empties the cache or after it, and that is not in
    /// the cache until the shutdown is over, leaves nothing behind either. The
    /// shutdown used to find it neither in the cache nor among those being
    /// made, and then to refuse its deletion.
    #[test]
    fn a_consumer_on_its_way_to_the_cache_at_the_shutdown_leaves_nothing_behind() {
        let Some(bin) = nats_server_binary() else { return };
        for after_drain in [false, true] {
            let server = NatsProcess::start(&bin, true, "taken-at-shutdown");
            let url = server.url();
            let broker = ready_broker(&url);
            broker.handle_broadcast(&message("s", "1")).unwrap();
            let inner = &broker.inner;
            let (opened, resume_open) = pause_next(&inner.during_open);
            let (taken, resume) = pause_next(&inner.before_cached);
            let (made, before, took, left, ended) = std::thread::scope(|scope| {
                let subscriber = scope.spawn(|| broker.subscribe("s"));
                let made = opened.recv_timeout(Duration::from_secs(10)).expect("a consumer is made");
                let take = || {
                    resume_open.send(()).unwrap();
                    taken.recv_timeout(Duration::from_secs(10)).expect("the copy takes it");
                };
                let shut_down = || {
                    let started = Instant::now();
                    broker.shutdown().unwrap();
                    started.elapsed()
                };
                let (before, took) = if after_drain {
                    // The shutdown waits for this once it has emptied the cache.
                    let connection = read(&inner.js);
                    let shutdown = scope.spawn(shut_down);
                    let drained = || (!inner.jconsumers.contains("s")).then_some(());
                    eventually(Duration::from_secs(10), drained).expect("the cache is emptied");
                    take();
                    let before = consumers(&url, "s");
                    drop(connection);
                    (before, shutdown.join().unwrap())
                } else {
                    take();
                    (consumers(&url, "s"), shut_down())
                };
                let left = consumers(&url, "s");
                resume.send(()).unwrap();
                let ended = eventually(Duration::from_secs(10), || subscriber.is_finished().then_some(()));
                (made, before, took, left, ended)
            });
            let after = (synced(&broker), inner.consumer_requests.pending(), inner.jconsumers.contains("s"));
            drop(server);

            assert_eq!(vec![made], before, "after the drain: {after_drain}: the consumer taken");
            assert_eq!(Vec::<String>::new(), left, "after the drain: {after_drain}: the consumers left");
            assert!(ended.is_some(), "after the drain: {after_drain}: the subscriber goes on");
            assert_eq!((Vec::new(), 0, false), after, "after the drain: {after_drain}");
            assert!(took < DRAIN_TIMEOUT, "after the drain: {after_drain}: the shutdown took {took:?}");
        }
    }

    /// A broker whose client has lost its server and has no room for another
    /// request, with a consumer being made and one being deleted, each in a
    /// request that waits for that room; and the client.
    fn with_requests_stuck(bin: &std::path::Path, timeout: Duration) -> (Nats, Client) {
        let mut server = NatsProcess::start(bin, true, "stuck-requests");
        let mut broker = Nats::new(None, &Config::new(), &nats_config(server.port));
        Arc::get_mut(&mut broker.inner).expect("not shared yet").consumer_requests =
            Arc::new(ConsumerRequests::new(timeout));
        broker.start().unwrap();
        broker.ready(SERVER_START).unwrap();
        broker.subscribe("deleted");
        let js = broker.inner.js().unwrap();
        let client = js.js.client();
        server.stop();
        block_on({
            let client = client.clone();
            async move {
                while client.connection_state() == State::Connected {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                let full = |sent: Result<_, _>| sent.is_err();
                while !full(tokio::time::timeout(Duration::from_millis(100), client.publish("x", "".into())).await) {}
            }
        });
        let requests = Arc::clone(&broker.inner.consumer_requests);
        let config = pull::Config::default();
        runtime().spawn({
            let js = js.js.clone();
            async move { requests.create(&js, "made", config).await.map(|_| ()) }
        });
        broker.unsubscribe("deleted");
        expire_now(&broker.inner.jconsumers, "deleted");
        broker.inner.drop_in_background(&js, broker.inner.jconsumers.sweep(|_| false));
        (broker, client)
    }

    /// The requests to make and to delete a consumer end with the broker's
    /// shutdown, at once when the client is not connected, also while they
    /// wait for room in the client: async-nats has no time limit for that
    /// wait, and they used to stay for good.
    #[test]
    fn a_shutdown_ends_the_consumer_requests_that_wait_for_the_client() {
        let Some(bin) = nats_server_binary() else { return };
        let (broker, client) = with_requests_stuck(&bin, CONSUMER_REQUEST_TIMEOUT);
        let requests = &broker.inner.consumer_requests;
        let stuck = eventually(Duration::from_secs(5), || (requests.pending() == 2).then_some(()));
        std::thread::sleep(Duration::from_millis(200));
        let before = (requests.pending(), client.connection_state());
        let (ended, shut_down) = std::thread::scope(|scope| {
            let started = Instant::now();
            let shutdown = scope.spawn(|| broker.shutdown().unwrap());
            let ended = eventually(Duration::from_secs(1), || (requests.pending() == 0).then_some(()));
            shutdown.join().unwrap();
            (ended, started.elapsed())
        });
        let after = requests.pending();
        let refused = block_on(requests.start_deleting(async {})).is_err();

        assert!(stuck.is_some() && before.0 == 2 && before.1 != State::Connected, "both wait: {before:?}");
        assert!(ended.is_some(), "they end at once");
        assert_eq!((0, true), (after, refused), "the requests left, and later ones");
        assert!(shut_down < DRAIN_TIMEOUT + Duration::from_secs(1), "the shutdown took {shut_down:?}");
    }

    /// Without a shutdown, the same requests end once their time is up, the
    /// wait for the client included.
    #[test]
    fn consumer_requests_that_wait_for_the_client_time_out() {
        let Some(bin) = nats_server_binary() else { return };
        let (broker, _client) = with_requests_stuck(&bin, Duration::from_millis(300));
        let ended =
            eventually(Duration::from_secs(5), || (broker.inner.consumer_requests.pending() == 0).then_some(()));
        broker.shutdown().unwrap();
        assert!(ended.is_some(), "they still wait");
    }

    /// The last subscriber leaves while the stream's consumer is made again
    /// in the background, and then the attempt fails (its first fetch) or is
    /// cancelled: the sync state that the attempt gave the stream goes with
    /// it. It used to stay for good, as nothing was left to remove it: no
    /// subscriber, no consumer.
    #[test]
    fn a_retry_that_fails_after_the_last_subscriber_left_leaves_no_sync_state() {
        let Some(bin) = nats_server_binary() else { return };
        let server = NatsProcess::start(&bin, true, "abandoned-retry");
        let url = server.url();
        let mut broker = Nats::new(None, &Config::new(), &nats_config(server.port));
        Arc::get_mut(&mut broker.inner).expect("not shared yet").consumer_retries =
            ConsumerRetries::new(Duration::ZERO);
        broker.start().unwrap();
        broker.ready(SERVER_START).unwrap();
        let inner = &broker.inner;
        inner.failing_attempts.store(1, Ordering::SeqCst);
        broker.subscribe("s");
        let first = (inner.jconsumers.contains("s"), synced(&broker));

        let (opened, resume) = pause_next(&broker.inner.during_open);
        broker.subscribe("s");
        opened.recv_timeout(Duration::from_secs(10)).expect("a retry in the background");
        broker.unsubscribe("s");
        broker.unsubscribe("s");
        inner.failing_attempts.store(1, Ordering::SeqCst);
        resume.send(()).unwrap();
        let ended = eventually(Duration::from_secs(10), || (!inner.jconsumers.contains("s")).then_some(()));
        let failed = (inner.failing_attempts.load(Ordering::SeqCst), synced(&broker));

        let cancelled = block_on({
            let (inner, js) = (Arc::clone(inner), inner.js().unwrap());
            async move {
                let has_state = || read(&inner.stream_sync.entries).by_stream.contains_key("s");
                let mut making = Box::pin(inner.create_consumer(&js, "s"));
                let made = std::future::poll_fn(|cx| match making.as_mut().poll(cx) {
                    Poll::Pending if has_state() => Poll::Ready(false),
                    poll => poll.map(|_| true),
                });
                let made = made.await;
                drop(making);
                (made, has_state())
            }
        });
        let left = eventually(DELETED_WITHIN, || consumers(&url, "s").is_empty().then_some(()));
        broker.shutdown().unwrap();
        drop(server);

        assert!(ended.is_some(), "the retry ends");
        assert_eq!((0, vec![]), failed, "a retry that failed");
        assert_eq!((false, vec![]), first, "a first attempt that failed, with its subscriber there");
        assert_eq!((false, false), cancelled, "an attempt cancelled during its first fetch");
        assert!(left.is_some(), "NATS has no consumer");
    }

    /// An epoch taken while a stream's first consumer is made has it made
    /// again only once the cache has it: a shutdown before that finds the one
    /// consumer there is, and leaves nothing behind. The copy used to make the
    /// second one at once, and the shutdown to delete the first only.
    #[test]
    fn a_consumer_is_not_made_again_before_the_cache_has_it() {
        let Some(bin) = nats_server_binary() else { return };
        let server = NatsProcess::start(&bin, true, "remade-uncached");
        let url = server.url();
        let broker = ready_broker(&url);
        broker.handle_broadcast(&message("s", "1")).unwrap();
        let inner = &broker.inner;
        *lock(&inner.during_open) = Some(Box::new(|inner: &Inner, _: &str| inner.adopt_epoch("other")));
        let (taken, resume) = pause_next(&inner.before_cached);
        let (made, again, left, ended) = std::thread::scope(|scope| {
            let subscriber = scope.spawn(|| broker.subscribe("s"));
            let made = vec![taken.recv_timeout(Duration::from_secs(10)).expect("a consumer is made")];
            let again =
                eventually(Duration::from_millis(500), || Some(consumers(&url, "s")).filter(|now| *now != made));
            broker.shutdown().unwrap();
            let left = consumers(&url, "s");
            resume.send(()).unwrap();
            let ended = eventually(Duration::from_secs(10), || subscriber.is_finished().then_some(()));
            (made, again, left, ended)
        });
        let after = (synced(&broker), inner.consumer_requests.pending(), inner.jconsumers.contains("s"));
        drop(server);

        assert_eq!(Vec::<String>::new(), left, "the consumers left, of {made:?}, then {again:?}");
        assert_eq!(None, again, "the consumers there are before the cache has {made:?}");
        assert!(ended.is_some(), "the subscriber goes on");
        assert_eq!((Vec::new(), 0, false), after);
    }

    /// A broadcast about to add a sync state when the broker shuts down, and
    /// that fails once it has, adds none: the shutdown has removed them all.
    #[test]
    fn a_failed_broadcast_adds_no_sync_state_after_the_shutdown() {
        let Some(bin) = nats_server_binary() else { return };
        let server = NatsProcess::start(&bin, true, "broadcast-shutdown");
        let broker = ready_broker(&server.url());
        let inner = &broker.inner;
        broker.subscribe("s");
        broker.unsubscribe("s");
        broker.subscribe("s");
        let before = synced(&broker);
        let refused = message("s", &"x".repeat(2 << 20));
        let ((adds, adding), (shut_down, shutdown)) = (std::sync::mpsc::channel(), std::sync::mpsc::channel());
        *lock(&inner.stream_sync.before_added) = Some(Box::new(move || {
            adds.send(()).unwrap();
            let _ = tokio::task::block_in_place(|| shutdown.recv_timeout(Duration::from_secs(20)));
        }));
        let sent = std::thread::scope(|scope| {
            let broadcast = scope.spawn(|| broker.handle_broadcast(&refused).map_err(|e| e.to_string()));
            adding.recv_timeout(Duration::from_secs(10)).expect("the broadcast adds a sync state");
            broker.shutdown().unwrap();
            shut_down.send(()).unwrap();
            broadcast.join().unwrap()
        });
        let after = synced(&broker);
        drop(server);

        assert_eq!(Vec::<String>::new(), before, "a kept consumer has no sync state");
        assert!(sent.is_err(), "NATS refuses the broadcast");
        assert_eq!(Vec::<String>::new(), after, "the sync state added after the shutdown");
    }

    /// The last subscriber of a stream whose consumer is kept leaves just as a
    /// broadcast, which NATS then refuses (here for its size), is about to add
    /// a sync state: none is left. The broadcast had found the subscriber just
    /// before, and the state it added used to stay for good, as it is no
    /// consumer's.
    #[test]
    fn a_failed_broadcast_as_the_last_subscriber_leaves_adds_no_sync_state() {
        let Some(bin) = nats_server_binary() else { return };
        let server = NatsProcess::start(&bin, true, "failed-broadcast");
        let broker = ready_broker(&server.url());
        let inner = &broker.inner;
        broker.subscribe("s");
        broker.unsubscribe("s");
        broker.subscribe("s");
        let kept = (inner.jconsumers.contains("s"), synced(&broker));

        let refused = message("s", &"x".repeat(2 << 20));
        let ((adds, adding), (left, leaving)) = (std::sync::mpsc::channel(), std::sync::mpsc::channel());
        *lock(&inner.stream_sync.before_added) = Some(Box::new(move || {
            adds.send(()).unwrap();
            // The subscriber cannot leave before the state is added.
            let _ = tokio::task::block_in_place(|| leaving.recv_timeout(Duration::from_millis(300)));
        }));
        let sent = std::thread::scope(|scope| {
            let broadcast = scope.spawn(|| broker.handle_broadcast(&refused).map_err(|e| e.to_string()));
            adding.recv_timeout(Duration::from_secs(10)).expect("the broadcast adds a sync state");
            broker.unsubscribe("s");
            let _ = left.send(());
            broadcast.join().unwrap()
        });
        let after = (inner.jconsumers.contains("s"), synced(&broker));

        broker.subscribe("s");
        broker.handle_broadcast(&refused).unwrap_err();
        let subscribed = synced(&broker);
        broker.shutdown().unwrap();
        let shut_down = synced(&broker);
        drop(server);

        assert_eq!((true, vec![]), kept, "the consumer is kept, without a sync state");
        assert!(sent.is_err(), "NATS refuses the broadcast");
        assert_eq!((true, vec![]), after, "the sync state left without a subscriber");
        assert_eq!((vec!["s".to_owned()], vec![]), (subscribed, shut_down), "with a subscriber, until the shutdown");
    }

    /// A consumer that goes takes the stream's sync state with it only if no
    /// other has given the stream its own since, which stays active.
    #[test]
    fn a_consumer_takes_only_its_own_sync_state_with_it() {
        let streams = StreamsSynchronizer::default();
        let current = || read(&streams.entries).by_stream.get("s").cloned();
        let (old, new) = (Arc::new(StreamSync::new()), Arc::new(StreamSync::new()));
        streams.touch("s");
        streams.touch_as("s", &old);
        streams.touch_as("s", &new);
        streams.remove_own("s", &old);
        assert!(current().is_some_and(|s| Arc::ptr_eq(&s, &new) && lock(&s.state).active), "the new one's stays");
        assert!(!lock(&old.state).active, "nobody waits for the old one");
        streams.remove_own("s", &new);
        assert!(current().is_none());
    }

    /// Once the broker is shut down, nobody waits for a sync state it had, and
    /// neither a broadcast nor a consumer adds one.
    #[test]
    fn a_shutdown_ends_the_sync_states_and_none_is_added_later() {
        let streams = StreamsSynchronizer::default();
        let (own, late) = (Arc::new(StreamSync::new()), Arc::new(StreamSync::new()));
        streams.touch_as("s", &own);
        let before = lock(&own.state).active;
        streams.close();
        streams.touch("broadcast");
        streams.touch_as("s", &late);
        assert_eq!((true, false), (before, lock(&own.state).active), "a history read waits for it no longer");
        assert!(read(&streams.entries).by_stream.is_empty());
    }

    /// Sweeps when the broker has let go of a stream, before anything else.
    #[derive(Default)]
    struct Sweeping(OnceLock<Weak<Inner>>, Mutex<Vec<usize>>);

    impl Broadcaster for Sweeping {
        fn broadcast(&self, _: &StreamMessage) {}
        fn broadcast_command(&self, _: &RemoteCommandMessage) {}
        fn subscribe(&self, _: &str) {}
        fn unsubscribe(&self, _: &str) {
            let inner = self.0.get().and_then(Weak::upgrade).expect("the broker");
            lock(&self.1).push(inner.jconsumers.sweep(|_| false).len());
        }
    }

    /// A broker without a server, subscribed to "s" with an idle consumer,
    /// which [`Sweeping`] sweeps.
    fn swept_as_streams_go() -> (Nats, Arc<Sweeping>) {
        let sweeping = Arc::new(Sweeping::default());
        let broker = Nats::new(Some(sweeping.clone()), &Config::new(), &nats_config(unique_port()));
        sweeping.0.set(Arc::downgrade(&broker.inner)).unwrap();
        broker.inner.tracker.add("s", &mut || {});
        let _ = run(broker.inner.jconsumers.fetch("s", |_| true, || async { Ok::<_, ()>(idle_consumer("s")) }));
        (broker, sweeping)
    }

    /// The last subscriber leaves a consumer the TTL however long it waits to
    /// leave: here another stream holds the tracker's lock until the TTL has
    /// passed, and a sweep comes as soon as the stream has no subscriber. The
    /// TTL used to count from before the wait, and the sweep evicted it.
    #[test]
    fn a_subscriber_that_waits_past_the_ttl_to_leave_keeps_the_consumer() {
        let (broker, sweeping) = swept_as_streams_go();
        let inner = &broker.inner;
        let pins = || lock(&inner.jconsumers.state).entries.get("s").map(|entry| entry.pins);
        let waited = std::thread::scope(|scope| {
            let mut waited = None;
            inner.tracker.add("other", &mut || {
                scope.spawn(|| broker.unsubscribe("s"));
                waited = eventually(Duration::from_secs(5), || (pins() == Some(1)).then_some(()));
                expire_now(&inner.jconsumers, "s");
            });
            waited
        });
        let as_it_left = lock(&sweeping.1).clone();
        let after = (pins(), inner.jconsumers.sweep(|_| false).len());
        broker.shutdown().unwrap();
        assert_eq!((vec![0], (Some(0), 0)), (as_it_left, after), "evicted as it left, and just after");
        assert!(waited.is_some(), "it waits for the tracker's lock");
    }

    /// A pinned value outlives its deadline, for a fetch too, for as long as
    /// any pin is left, and has the TTL from then on. A pin on a value that is
    /// invalidated meanwhile leaves the one made after it alone.
    #[test]
    fn lru_keeps_a_pinned_value_and_refreshes_it_as_the_last_pin_goes() {
        let lru = Lru::<u32>::new(Duration::from_secs(60));
        let fetch = |n: u32| run(lru.fetch("k", |_| false, || async move { Ok::<_, ()>(n) })).0;
        let sweep = || {
            expire_now(&lru, "k");
            lru.sweep(|_| false)
        };
        assert!(lru.pin("k").is_none(), "nothing to pin");
        assert_eq!(Ok(1), fetch(1));
        let (first, second) = (lru.pin("k"), lru.pin("k"));
        assert_eq!(Vec::<u32>::new(), sweep());
        drop(first);
        assert_eq!(Vec::<u32>::new(), sweep(), "still pinned");
        expire_now(&lru, "k");
        assert_eq!(Ok(1), fetch(2), "a fetch finds it");
        expire_now(&lru, "k");
        drop(second);
        assert_eq!(Vec::<u32>::new(), lru.sweep(|_| false), "just let go");

        let stale = lru.pin("k");
        assert_eq!(Some(1), lru.invalidate("k"));
        assert_eq!(Ok(3), fetch(3));
        expire_now(&lru, "k");
        drop(stale);
        assert_eq!(vec![3], lru.sweep(|_| false), "the pin was not on this one");
    }

    /// The last subscriber leaves a consumer the TTL, whenever a sweep comes:
    /// by the time the stream has no subscriber any more, the consumer counts
    /// as just used. It was marked so only after that, and a sweep in between
    /// evicted it.
    #[test]
    fn a_sweep_as_the_last_subscriber_leaves_keeps_the_consumer() {
        let (broker, sweeping) = swept_as_streams_go();
        let inner = Arc::clone(&broker.inner);
        expire_now(&inner.jconsumers, "s");
        broker.unsubscribe("s");
        assert_eq!((vec![0], true), (lock(&sweeping.1).clone(), inner.jconsumers.contains("s")));

        // The same with sweeps at any moment, and fetches, which take both
        // locks. A stream each time: a deadline only ever moves on in the
        // broker, and a sweep that asked before it did relies on that.
        let (kept, evicted) = std::thread::scope(|scope| {
            let subscriber = scope.spawn(|| {
                let kept = (0..2_000).filter(|i| {
                    let stream = format!("s{i}");
                    inner.tracker.add(&stream, &mut || {});
                    let has = |stream: &str| inner.tracker.has(stream);
                    let _ = run(inner.jconsumers.fetch(&stream, has, || async { Ok::<_, ()>(idle_consumer(&stream)) }));
                    expire_now(&inner.jconsumers, &stream);
                    broker.unsubscribe(&stream);
                    inner.jconsumers.invalidate(&stream).is_some()
                });
                kept.count()
            });
            let mut evicted = 0;
            while !subscriber.is_finished() {
                evicted += inner.jconsumers.sweep(|stream| inner.tracker.has(stream)).len();
            }
            (subscriber.join().unwrap(), evicted)
        });
        assert_eq!((2_000, 0), (kept, evicted));
        broker.shutdown().unwrap();
    }

    /// A batch of position requests that fails (one refused, none answered in
    /// time) or is dropped leaves nothing behind: its answers' subscription is
    /// gone, and with it every request not answered. The client's own requests
    /// share a subscription that stays, and each one given up left an entry in
    /// the client. At most [`REQUESTS_IN_FLIGHT`] wait at once.
    #[test]
    fn position_requests_given_up_leave_nothing_in_the_client() {
        let Some(bin) = nats_server_binary() else { return };
        // Without JetStream: the test answers the requests, or does not.
        let server = NatsProcess::start(&bin, false, "given-up");
        let url = server.url();
        let names: Vec<String> = (0..3 * REQUESTS_IN_FLIGHT).map(|i| format!("s{i}")).collect();
        let given_up = block_on(async move {
            let client = async_nats::connect(&url).await.unwrap();
            let answering = async_nats::connect(&url).await.unwrap();
            let js = jetstream::new(client);
            let mut given_up = Vec::new();
            for how in ["refused", "not answered", "dropped"] {
                let mut requests = answering.subscribe("$JS.API.STREAM.INFO.*").await.unwrap();
                // An answer, here that nobody listens, shows that the server has
                // the subscription; a flush only sends it.
                answering.request("nobody", "".into()).await.unwrap_err();
                let timeout = Duration::from_secs(if how == "not answered" { 1 } else { 60 });
                let (task, mut replies) = {
                    let (js, names) = (js.clone(), names.clone());
                    let task =
                        tokio::spawn(
                            async move { last_sequences(&js, &names, timeout).await.map_err(|e| e.to_string()) },
                        );
                    (task, Vec::new())
                };
                // The whole batch, however slow, and then any request too many.
                let mut wait = Duration::from_secs(10);
                while let Ok(Some(request)) = tokio::time::timeout(wait, requests.next()).await {
                    replies.push(request.reply.expect("a reply subject"));
                    if replies.len() >= REQUESTS_IN_FLIGHT {
                        wait = Duration::from_millis(200);
                    }
                }
                let error = r#"{"error":{"code":503,"err_code":10008,"description":"unavailable"}}"#;
                match how {
                    "refused" => answering.publish(replies[5].clone(), error.into()).await.unwrap(),
                    "dropped" => task.abort(),
                    _ => {}
                }
                let failed = tokio::time::timeout(Duration::from_secs(10), task).await.expect("the call ends");
                // A subject no one subscribes to any more answers at once.
                let mut left = replies.len();
                for _ in 0..50 {
                    left = 0;
                    for reply in &replies {
                        let asked = answering.request(reply.clone(), "".into());
                        let answer = tokio::time::timeout(Duration::from_millis(100), asked).await;
                        let gone = |e: async_nats::RequestError| e.kind() == async_nats::RequestErrorKind::NoResponders;
                        if !answer.is_ok_and(|answer| answer.is_err_and(gone)) {
                            left += 1;
                            break;
                        }
                    }
                    if left == 0 {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                let failed = !matches!(failed, Ok(Ok(_)));
                given_up.push((how, replies.len(), failed, left));
            }
            given_up
        });
        drop(server);
        let expected = |how| (how, REQUESTS_IN_FLIGHT, true, 0);
        assert_eq!(["refused", "not answered", "dropped"].map(expected).to_vec(), given_up);
    }

    /// A NATS server for one client, which takes `pause` to read each request
    /// and then answers that its stream does not exist. Before its first
    /// answer it refuses requests that were not made: those to the client's
    /// inbox ending in each of `strays`.
    fn slow_nats(pause: Duration, strays: &'static [&'static str]) -> String {
        use std::io::{BufRead, BufReader, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("nats://{}", listener.local_addr().unwrap());
        std::thread::spawn(move || -> std::io::Result<()> {
            let (mut client, _) = listener.accept()?;
            client.write_all(b"INFO {\"headers\":true,\"max_payload\":1048576}\r\n")?;
            let error = |code, err_code| format!(r#"{{"error":{{"code":{code},"err_code":{err_code}}}}}"#);
            let mut strays = strays.iter();
            let mut sid = String::new();
            let mut lines = BufReader::new(client.try_clone()?).lines();
            while let Some(line) = lines.next().transpose()? {
                let mut answer = |subject: &str, sid: &str, body: &str| {
                    write!(client, "MSG {subject} {sid} {}\r\n{body}\r\n", body.len())
                };
                match line.split(' ').collect::<Vec<_>>()[..] {
                    ["PING"] => client.write_all(b"PONG\r\n")?,
                    ["SUB", _, id] => id.clone_into(&mut sid),
                    ["PUB", _, reply, _] => {
                        lines.next().transpose()?;
                        std::thread::sleep(pause);
                        let (inbox, _) = reply.rsplit_once('.').expect("an inbox");
                        for stray in strays.by_ref() {
                            answer(&format!("{inbox}.{stray}"), &sid, &error(503, 10008))?;
                        }
                        answer(reply, &sid, &error(404, 10059))?;
                    }
                    _ => {}
                }
            }
            Ok(())
        });
        url
    }

    /// The positions of a batch of streams with names of `name_len` bytes,
    /// and their number, asked for from `server` through a client that queues
    /// one command.
    fn positions_from(server: String, name_len: usize, timeout: Duration) -> Result<Vec<Option<u64>>, String> {
        let names: Vec<String> = (0..REQUESTS_IN_FLIGHT).map(|i| "s".repeat(name_len) + &i.to_string()).collect();
        block_on(async move {
            let client = async_nats::ConnectOptions::new().client_capacity(1).connect(server).await.unwrap();
            last_sequences(&jetstream::new(client), &names, timeout).await.map_err(|e| e.to_string())
        })
    }

    /// A batch of position requests that takes long to send fails as soon as
    /// its first request has waited for the timeout. Here the server reads
    /// 16 MiB of requests, more than the sockets hold: in 0.6 s, which is in
    /// time, and in 6 s, which is not. Each request had the whole timeout to
    /// be sent, and an answer that was there when the call came to read it
    /// counted, however late.
    #[test]
    fn position_requests_slow_to_send_wait_no_longer_than_the_timeout() {
        let positions = |pause, timeout| {
            let started = Instant::now();
            let server = slow_nats(Duration::from_millis(pause), &[]);
            (positions_from(server, 256 * 1024, timeout), started.elapsed())
        };
        assert_eq!(Ok(vec![Some(0); REQUESTS_IN_FLIGHT]), positions(10, Duration::from_secs(60)).0);
        let (late, took) = positions(100, Duration::from_millis(500));
        assert_eq!(Err("deadline has elapsed".to_owned()), late);
        assert!(took < Duration::from_secs(2), "failed after {took:?}");
    }

    /// An output that is ready when it is looked at, but after its deadline, is late.
    #[test]
    fn an_output_after_its_deadline_is_late() {
        let got = block_on(async {
            let now = tokio::time::Instant::now();
            let ready = || std::future::ready(());
            (by(now + Duration::from_secs(60), ready()).await.is_ok(), by(now, ready()).await.is_ok())
        });
        assert_eq!((true, false), got);
    }

    /// Only an answer to the very subject a request gave is one to it: the
    /// index in it is taken as it was written. One to `.00` or `.+0` used to
    /// answer the first request.
    #[test]
    fn answers_to_other_subjects_answer_no_position_request() {
        let index = |last: &str| answered_index(&format!("_INBOX.id.{last}"));
        for taken in [0, 1, 9, 10, 63, 100, usize::MAX] {
            assert_eq!(Some(taken), index(&taken.to_string()));
        }
        for other in ["", "00", "+0", "000000", "01", "+1", "-1", "1+", " 1", "1a", "x", "18446744073709551616"] {
            assert_eq!(None, index(other), "{other:?}");
        }
        assert_eq!(None, answered_index("0"), "no inbox");

        let server = slow_nats(Duration::ZERO, &["00", "+0", "000000"]);
        assert_eq!(Ok(vec![Some(0); REQUESTS_IN_FLIGHT]), positions_from(server, 8, Duration::from_secs(60)));
    }

    /// The positions of more streams than are asked for at once come in the
    /// order of the streams, whichever answer comes first.
    #[test]
    fn stream_positions_keep_the_order_of_the_streams() {
        let Some(bin) = nats_server_binary() else { return };
        let server = NatsProcess::start(&bin, true, "order");
        let broker = ready_broker(&server.url());
        let names: Vec<String> = (0..2 * REQUESTS_IN_FLIGHT + 5)
            .map(|i| if i % 5 == 4 { format!("refused.{i}") } else { format!("s{i}") })
            .collect();
        let offset = |i: usize| if i % 5 < 3 { i as u64 % 5 + 1 } else { 0 };
        for (i, name) in names.iter().enumerate() {
            for _ in 0..offset(i) {
                broker.handle_broadcast(&message(name, "x")).unwrap();
            }
        }
        let epoch = broker.epoch();
        let expected: Vec<StreamPosition> = (0..names.len())
            .map(|i| match i % 5 {
                3 => StreamPosition::Empty,
                4 => StreamPosition::Unknown,
                _ => StreamPosition::At { epoch: epoch.clone(), offset: offset(i) },
            })
            .collect();
        let refs: Vec<&str> = names.iter().map(String::as_str).collect();
        let (read, none) = (broker.stream_positions(&refs), broker.stream_positions(&[]));
        broker.shutdown().unwrap();
        drop(server);

        assert_eq!(Ok(expected), read);
        assert_eq!(Ok(vec![]), none);
    }
}
