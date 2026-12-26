//! Hub routing (upstream package `hub`): sessions, stream subscriptions sharded
//! over gates, broadcast fan-out and remote disconnects.
//!
//! # Design
//!
//! This is the server's hot path. Behavior follows upstream; the internals differ:
//!
//! * **Sharding.** Streams are assigned to gates (shards) by FNV-1a 64 of the stream
//!   name, as upstream. Each gate owns one OS thread that performs its broadcasts,
//!   fed by a bounded FIFO queue of [`BROADCAST_QUEUE_SIZE`] messages; a full queue
//!   blocks the broadcaster (upstream's buffered channel back-pressure). A
//!   broadcaster on an async runtime's worker waits through
//!   [`blocking::wait`], so the runtime's other tasks (every connection's I/O)
//!   move to another thread meanwhile.
//! * **No central dispatcher.** Upstream funnels every broadcast through the hub's
//!   `Run` goroutine, which only forwards it to the stream's gate. Here
//!   [`Hub::broadcast_message`] routes to the gate queue directly from the caller's
//!   thread. Messages for one stream from one producer stay in order (one FIFO
//!   queue, one consumer), which is the ordering upstream guarantees; nothing is
//!   ordered across gates in either implementation. [`Hub::run`] only parks until
//!   [`Hub::shutdown`].
//! * **Cached snapshots.** Upstream copies a stream's (session, identifier) rows on
//!   every broadcast. A gate here keeps, per stream, an immutable snapshot grouped by
//!   identifier behind an `Arc`, built on the first broadcast after a subscription
//!   change. Broadcasting to an unchanged stream takes a read lock for an `Arc`
//!   clone; the lock is never held while sessions are called.
//! * **Encode once.** Each broadcast builds one [`CachedEncodedMessage`] per channel
//!   identifier (the stream data is parsed once even when several identifiers
//!   subscribe the stream), and sessions fetch their encoder's frame from it, so a
//!   frame is encoded once per encoder and shared (`Arc<SentFrame>`) across
//!   sessions.
//! * **Locks.** Hub-level bookkeeping (which sessions are registered, their
//!   identifiers) is one `RwLock`, taken to register, unregister and find sessions.
//!   A subscription looks its session up in one of `SESSION_SHARDS` tables, each
//!   with its own lock, and each session's list of subscriptions has its own mutex,
//!   so subscribing different sessions shares no hub-wide lock. Lock order is hub
//!   state, then session shard, then session list, then gate. Session methods
//!   (`get_id`, `send`, ...) are never called while any hub or gate lock is held,
//!   so sessions may call into the hub while holding their own locks.
//! * **Memory per subscription.** Most streams have one subscriber and most
//!   subscribers one identifier, so those collections are [`CompactMap`]s, which keep
//!   one entry without an allocation. A name (a session id, a stream, an identifier)
//!   is one `Arc<str>` wherever it is kept: a subscription takes the stream's name
//!   from the gate and the identifier from another subscriber of the stream, if it
//!   has the same one ([`Hub::subscribe_session_shared`]).
//!
//! The hub is generic over the session type so the node can use its concrete
//! session (`Hub<Session>`, static dispatch, `find_by_identifier` returning the
//! concrete type); the default is `dyn HubSession`.

use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::hash::{BuildHasher, BuildHasherDefault, Hasher};
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender, TrySendError};
use std::sync::{
    Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard, Weak,
};

use crate::common::{
    self, BroadcastData, DisconnectMessage, RemoteDisconnectMessage, Reply, StreamMessage, filtered_identifier,
};
/// The messages a hub hands to sessions (upstream `encoders.EncodedMessage`, which
/// the hub always passes as an `encoders.CachedEncodedMessage`). Its `to_json` is
/// the `encoders.JSON` payload.
pub use crate::encoders::CachedEncodedMessage as EncodedMessage;
pub use crate::encoders::{CachedEncodedMessage, SharedFrame};
use crate::logger::{Level, LogValuer, Logger};
use crate::utils::{CompactMap, GoPool, SPAWN_RETRY, blocking, shrink_sparse};
use crate::{log_debug, log_error, log_warn};

/// Capacity of each gate's broadcast queue (upstream `make(chan ..., 256)`).
pub const BROADCAST_QUEUE_SIZE: usize = 256;

/// Size of the worker pool running remote commands (upstream `NewGoPool("remote commands", 256)`).
pub const REMOTE_COMMANDS_POOL_SIZE: usize = 256;

/// A session as seen by the hub (upstream `hub.HubSession`).
///
/// `send` and `disconnect_with_message` are called from gate threads (and the
/// remote-commands pool); they must not block for long. A session typically
/// fetches its encoder's frame with [`CachedEncodedMessage::fetch_with`] and queues
/// the shared frame for its writer.
pub trait HubSession: Send + Sync {
    fn get_id(&self) -> String;
    fn get_identifiers(&self) -> String;
    fn send(&self, msg: &EncodedMessage);
    fn disconnect_with_message(&self, msg: &EncodedMessage, code: &str);

    /// [`HubSession::get_id`], shared: each subscription keeps it, and a session
    /// that keeps it as such lends its own.
    fn shared_id(&self) -> Arc<str> {
        self.get_id().into()
    }

    /// Whether the session's subscription `identifier` takes whispers on
    /// `stream` (its whisper stream is `stream`): a whisper (`meta.whisper`)
    /// is delivered only to those. None by default.
    fn whispers_to(&self, _identifier: &str, _stream: &str) -> bool {
        false
    }
}

pub type SessionRef = Arc<dyn HubSession>;

// ------------------------------------------------------------- helpers ---

fn read<T: ?Sized>(lock: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(PoisonError::into_inner)
}

fn write<T: ?Sized>(lock: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    lock.write().unwrap_or_else(PoisonError::into_inner)
}

fn lock<T: ?Sized>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Sessions are keyed by allocation address, as upstream keys gate maps by the
/// `HubSession` interface value (pointer identity).
fn session_key<S: ?Sized>(session: &Arc<S>) -> usize {
    Arc::as_ptr(session) as *const () as usize
}

/// Hasher for session keys (addresses, not attacker-controlled): one multiply and
/// a fold so that both the low bits (bucket index) and the high bits carry entropy.
#[derive(Default)]
struct AddrHasher(u64);

impl Hasher for AddrHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for b in bytes {
            self.0 = (self.0.rotate_left(8) ^ u64::from(*b)).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        }
    }

    fn write_usize(&mut self, n: usize) {
        let h = (n as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        self.0 = h ^ (h >> 29);
    }
}

type ByAddr = BuildHasherDefault<AddrHasher>;

type BySession<V> = HashMap<usize, V, ByAddr>;

/// Upstream `index(stream, size)`: FNV-1a 64 of the stream modulo the gate count.
fn gate_index(stream: &str, size: usize) -> usize {
    if size <= 1 {
        return 0;
    }
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for b in stream.as_bytes() {
        hash ^= u64::from(*b);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    (hash % size as u64) as usize
}

/// The reply for subscribers of `identifier` (upstream `buildMessage` before
/// wrapping), around the broadcast's data, which its replies share.
fn reply_for(msg: &StreamMessage, identifier: &str, data: BroadcastData) -> Reply {
    let mut reply = msg.to_reply_with(identifier, data);
    if let Some(meta) = &msg.meta {
        reply.kind = meta.broadcast_type.clone();
    }
    reply
}

/// Builds the reply delivered to subscribers of `identifier` (upstream unexported
/// `buildMessage`).
pub fn build_message(msg: &StreamMessage, identifier: &str) -> EncodedMessage {
    let reply = reply_for(msg, identifier, BroadcastData::new(&msg.data));
    CachedEncodedMessage::new(common::EncodedMessage::Reply(reply))
}

// ---------------------------------------------------------------- gate ---

enum GateCommand {
    Broadcast(StreamMessage),
    Stop,
}

type GateSender = SyncSender<GateCommand>;

struct ContextInner {
    cancelled: AtomicBool,
    /// Queues of the gates started with this context, woken on cancel.
    gates: Mutex<Vec<Weak<GateSender>>>,
}

/// Cancellation scope of gate broadcast loops (upstream passes a
/// `context.Context` to `hub.NewGate`). Clones share the scope.
#[derive(Clone)]
pub struct GateContext {
    inner: Arc<ContextInner>,
}

impl GateContext {
    pub fn new() -> Self {
        Self { inner: Arc::new(ContextInner { cancelled: AtomicBool::new(false), gates: Mutex::new(Vec::new()) }) }
    }

    /// Cancels the context. Gates stop delivering: a message dequeued after this
    /// returns is dropped, and idle loops exit.
    pub fn cancel(&self) {
        if self.inner.cancelled.swap(true, Ordering::SeqCst) {
            return;
        }
        let gates = std::mem::take(&mut *lock(&self.inner.gates));
        for gate in gates.iter().filter_map(Weak::upgrade) {
            // A full queue needs no wake-up: the loop sees the flag on its next message.
            let _ = gate.try_send(GateCommand::Stop);
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.inner.cancelled.load(Ordering::SeqCst)
    }

    /// Adds a gate's queue to those woken on cancel; on a cancelled context,
    /// wakes it now (the flag is set before `cancel` takes the list).
    fn register(&self, gate: &Arc<GateSender>) {
        let mut gates = lock(&self.inner.gates);
        if self.is_cancelled() {
            drop(gates);
            let _ = gate.try_send(GateCommand::Stop);
            return;
        }
        gates.retain(|g| g.strong_count() > 0);
        gates.push(Arc::downgrade(gate));
    }
}

impl Default for GateContext {
    fn default() -> Self {
        Self::new()
    }
}

struct Subscriber<S: ?Sized> {
    session: Arc<S>,
    sid: Arc<str>,
    identifiers: CompactMap<Arc<str>, ()>,
}

struct Member<S: ?Sized> {
    sid: Arc<str>,
    session: Arc<S>,
}

/// Subscribers of one stream and channel identifier.
struct Group<S: ?Sized> {
    identifier: Arc<str>,
    members: Vec<Member<S>>,
}

/// Immutable delivery list of one stream (upstream `createStreamSessionsSnapshot`).
struct Snapshot<S: ?Sized> {
    groups: Vec<Group<S>>,
}

/// The first subscription or last departure for a (stream, identifier) pair.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transition {
    Occupied,
    Vacated,
}

type Observer = Arc<dyn Fn(&str, &str, Transition) + Send + Sync>;
type CountObserver = Arc<dyn Fn(&str, &str, usize) + Send + Sync>;

#[derive(Default)]
struct ObservedCounts {
    counts: HashMap<Arc<str>, CompactMap<Arc<str>, usize>>,
    /// Called in the order they were installed.
    observers: Vec<Observer>,
    count_observers: Vec<CountObserver>,
}

impl ObservedCounts {
    fn notify(&self, stream: &str, identifier: &str, transition: Transition) {
        for observer in &self.observers {
            observer(stream, identifier, transition);
        }
    }

    fn notify_count(&self, stream: &str, identifier: &str, count: usize) {
        for observer in &self.count_observers {
            observer(stream, identifier, count);
        }
    }
}

/// The subscription counts of one gate, as [`SubscriptionCounts::read_gate`]
/// lends them.
pub struct GateCounts<'a>(&'a ObservedCounts);

impl GateCounts<'_> {
    /// Each stream and identifier with subscribers, and how many.
    pub fn iter(&self) -> impl Iterator<Item = (&Arc<str>, &str, usize)> {
        self.0.counts.iter().flat_map(|(stream, ids)| ids.iter().map(move |(id, count)| (stream, &**id, *count)))
    }
}

trait ObservedGate: Send + Sync {
    fn read_counts(&self, read: &mut dyn FnMut(&GateCounts<'_>));
}

impl<S: ?Sized + HubSession> ObservedGate for GateShared<S> {
    fn read_counts(&self, read_counts: &mut dyn FnMut(&GateCounts<'_>)) {
        if let Some(counts) = &read(&self.state).counts {
            read_counts(&GateCounts(counts));
        }
    }
}

/// Reads a hub's observed subscription counts gate by gate, without keeping
/// the hub.
pub struct SubscriptionCounts(Vec<Weak<dyn ObservedGate>>);

impl SubscriptionCounts {
    /// The number of gates.
    pub fn gates(&self) -> usize {
        self.0.len()
    }

    /// The gate a stream belongs to.
    pub fn gate_of(&self, stream: &str) -> usize {
        gate_index(stream, self.0.len())
    }

    /// Runs `read` with the counts of a gate, under its read lock: observers
    /// were told about exactly these changes. `read` must not call back into
    /// the hub. Does nothing once the hub is gone.
    pub fn read_gate(&self, gate: usize, mut read: impl FnMut(&GateCounts<'_>)) {
        if let Some(gate) = self.0.get(gate).and_then(Weak::upgrade) {
            gate.read_counts(&mut read);
        }
    }
}

/// A stream with subscribers, as [`Hub::active_streams`] lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveStream {
    pub stream: String,
    /// Sessions subscribed to the stream, each counted once.
    pub sessions: usize,
    /// Whether one of its subscriptions has an identifier the caller asked for.
    pub identifier_matches: bool,
}

/// Up to how many identifiers of a stream a snapshot is built by comparing
/// them rather than hashing them.
const SCANNED_GROUPS: usize = 4;

struct StreamSubscribers<S: ?Sized> {
    sessions: CompactMap<usize, Subscriber<S>, ByAddr>,
    /// Built lazily by the broadcast loop; reset whenever `sessions` changes.
    snapshot: OnceLock<Arc<Snapshot<S>>>,
}

impl<S: ?Sized> StreamSubscribers<S> {
    fn new() -> Self {
        Self { sessions: CompactMap::default(), snapshot: OnceLock::new() }
    }

    /// `identifier` as a subscriber of the stream keeps it, if the one looked at has
    /// it: the subscribers of a stream mostly share their identifier.
    fn interned(&self, identifier: &str) -> Option<Arc<str>> {
        let subscriber = self.sessions.values().next()?;
        subscriber.identifiers.get_key_value(identifier).map(|(id, ())| Arc::clone(id))
    }

    fn snapshot(&self) -> Arc<Snapshot<S>> {
        Arc::clone(self.snapshot.get_or_init(|| {
            // Of every group, once there are more than are compared.
            let mut index: HashMap<Arc<str>, usize> = HashMap::new();
            let mut groups: Vec<Group<S>> = Vec::new();
            for sub in self.sessions.values() {
                for id in sub.identifiers.keys() {
                    let known = if groups.len() <= SCANNED_GROUPS {
                        // The subscribers mostly share the identifier itself.
                        let same = |g: &Group<S>| Arc::ptr_eq(&g.identifier, id) || g.identifier == *id;
                        groups.iter().position(same)
                    } else {
                        index.get(id).copied()
                    };
                    let i = known.unwrap_or_else(|| {
                        // Most streams have one identifier, with every subscriber.
                        let members = if groups.is_empty() { self.sessions.len() } else { 0 };
                        groups.push(Group { identifier: Arc::clone(id), members: Vec::with_capacity(members) });
                        if groups.len() > SCANNED_GROUPS {
                            let new = groups.iter().enumerate().skip(index.len());
                            index.extend(new.map(|(i, g)| (Arc::clone(&g.identifier), i)));
                        }
                        groups.len() - 1
                    });
                    groups[i].members.push(Member { sid: Arc::clone(&sub.sid), session: Arc::clone(&sub.session) });
                }
            }
            groups.iter_mut().for_each(|g| g.members.shrink_to_fit());
            Arc::new(Snapshot { groups })
        }))
    }
}

struct GateState<S: ?Sized> {
    /// stream -> session -> identifiers (upstream `streams`).
    streams: HashMap<Arc<str>, StreamSubscribers<S>>,
    // Only observed gates maintain counts. The same write lock protects both
    // indexes and orders transition notifications per stream.
    counts: Option<ObservedCounts>,
}

struct GateShared<S: ?Sized> {
    state: RwLock<GateState<S>>,
}

/// Values removed under a gate lock, dropped after it is released (dropping may
/// release the last reference to a session).
type Garbage<S> = (Option<Subscriber<S>>, Option<StreamSubscribers<S>>, Option<Arc<Snapshot<S>>>);

impl<S: ?Sized + HubSession> GateShared<S> {
    /// Delivers `msg` to the stream's subscribers; a whisper only to those
    /// that take whispers on the stream ([`HubSession::whispers_to`]).
    fn perform_broadcast(&self, mut msg: StreamMessage) {
        let mut raw = Some(std::mem::take(&mut msg.data));
        let snapshot = match read(&self.state).streams.get(msg.stream.as_str()) {
            Some(subs) => subs.snapshot(),
            None => return,
        };

        let exclude = msg.meta.as_ref().map_or("", |m| m.excluded_sid());
        let whisper = msg.meta.as_ref().is_some_and(|m| m.whisper);
        // The data is encoded once per broadcast, when its first subscriber
        // is found; the replies of every identifier share it.
        let mut data: Option<BroadcastData> = None;

        for group in &snapshot.groups {
            let mut encoded: Option<EncodedMessage> = None;
            for member in &group.members {
                if !exclude.is_empty() && *member.sid == *exclude {
                    continue;
                }
                if whisper && !member.session.whispers_to(&group.identifier, &msg.stream) {
                    continue;
                }
                let encoded = encoded.get_or_insert_with(|| {
                    let data = data.get_or_insert_with(|| BroadcastData::from_string(raw.take().unwrap_or_default()));
                    let reply = reply_for(&msg, &group.identifier, data.clone());
                    CachedEncodedMessage::new(common::EncodedMessage::Reply(reply))
                });
                member.session.send(encoded);
            }
        }
    }
}

fn gate_loop<S: ?Sized + HubSession>(shared: Arc<GateShared<S>>, queue: Receiver<GateCommand>, ctx: GateContext) {
    while let Ok(cmd) = queue.recv() {
        if ctx.is_cancelled() {
            return;
        }
        match cmd {
            // A panicking session must not end the gate's deliveries for every other
            // stream it serves (D-013; a Go panic would end the process).
            GateCommand::Broadcast(msg) => {
                let _ = std::panic::catch_unwind(AssertUnwindSafe(|| shared.perform_broadcast(msg)));
            }
            GateCommand::Stop => return,
        }
    }
}

/// One shard of the hub: subscriptions for some streams and their broadcast
/// queue and thread (upstream `hub.Gate`). Dropping the gate ends its thread
/// once the queue is drained.
pub struct Gate<S: ?Sized = dyn HubSession> {
    shared: Arc<GateShared<S>>,
    queue: Arc<GateSender>,
    log: Logger,
}

impl<S: ?Sized + HubSession + 'static> Gate<S> {
    /// Upstream `hub.NewGate(ctx, slog.Default())`: starts the broadcast loop.
    pub fn new(ctx: &GateContext) -> Self {
        Self::with_logger(ctx, Logger::default())
    }

    /// Upstream `hub.NewGate(ctx, logger)`: starts the broadcast loop.
    pub fn with_logger(ctx: &GateContext, log: Logger) -> Self {
        let shared = Arc::new(GateShared { state: RwLock::new(GateState { streams: HashMap::new(), counts: None }) });
        let (tx, rx) = mpsc::sync_channel(BROADCAST_QUEUE_SIZE);
        let queue = Arc::new(tx);
        ctx.register(&queue);

        let loop_shared = Arc::clone(&shared);
        let loop_ctx = ctx.clone();
        std::thread::Builder::new()
            .name("cabby-hub-gate".to_owned())
            .spawn(move || gate_loop(loop_shared, rx, loop_ctx))
            .expect("failed to spawn a hub gate thread");

        Self { shared, queue, log }
    }
}

impl<S: ?Sized + HubSession> Gate<S> {
    /// Queues `msg` for the stream's subscribers; a stream without subscribers is
    /// skipped. Blocks while the queue is full, without holding a thread an
    /// async runtime needs for its other tasks ([`blocking::wait`]); `msg` is
    /// queued before this returns, so one caller's messages enter the queue in
    /// the order it sent them.
    pub fn broadcast(&self, msg: StreamMessage) {
        log_debug!(self.log, "schedule broadcast", "stream" => &msg.stream, "message" => msg.log_value());
        if !read(&self.shared.state).streams.contains_key(msg.stream.as_str()) {
            log_debug!(self.log, "no sessions", "stream" => &msg.stream);
            return;
        }
        match self.queue.try_send(GateCommand::Broadcast(msg)) {
            // Disconnected only when the loop has ended (context cancelled): the
            // message is dropped.
            Ok(()) | Err(TrySendError::Disconnected(_)) => {}
            Err(TrySendError::Full(cmd)) => blocking::wait(|| {
                // Disconnected meanwhile: dropped as above.
                let _ = self.queue.send(cmd);
            }),
        }
    }

    pub fn subscribe(&self, session: &Arc<S>, stream: &str, identifier: &str) {
        self.subscribe_as(session, &session.shared_id(), &stream.into(), &identifier.into());
    }

    /// [`Gate::subscribe`] with the session id already known (the hub calls it
    /// while holding the session's subscription list, where session methods must
    /// not be called). Returns the stream and the identifier as the gate keeps
    /// them, and whether the subscription is new.
    fn subscribe_as(
        &self,
        session: &Arc<S>,
        sid: &Arc<str>,
        stream: &Arc<str>,
        identifier: &Arc<str>,
    ) -> (SharedSubscription, bool) {
        let key = session_key(session);

        let _garbage: Option<Arc<Snapshot<S>>>;
        let mut state = write(&self.shared.state);
        let GateState { streams, counts } = &mut *state;
        let (stream, subs) = match streams.entry(Arc::clone(stream)) {
            Entry::Occupied(entry) => (Arc::clone(entry.key()), entry.into_mut()),
            Entry::Vacant(entry) => (Arc::clone(stream), entry.insert(StreamSubscribers::new())),
        };
        let known = subs.sessions.get(&key).and_then(|sub| sub.identifiers.get_key_value(&**identifier));
        if let Some((identifier, ())) = known {
            return ((stream, Arc::clone(identifier)), false);
        }
        let identifier = subs.interned(identifier).unwrap_or_else(|| Arc::clone(identifier));
        if let Some(observed) = counts {
            let entry = observed.counts.entry(Arc::clone(&stream)).or_default();
            let count = if let Some(count) = entry.get_mut(&*identifier) {
                *count += 1;
                *count
            } else {
                entry.insert(Arc::clone(&identifier), 1);
                observed.notify(&stream, &identifier, Transition::Occupied);
                1
            };
            observed.notify_count(&stream, &identifier, count);
        }
        if let Some(sub) = subs.sessions.get_mut(&key) {
            sub.identifiers.insert(Arc::clone(&identifier), ());
        } else {
            let mut identifiers = CompactMap::default();
            identifiers.insert(Arc::clone(&identifier), ());
            subs.sessions.insert(key, Subscriber { session: Arc::clone(session), sid: Arc::clone(sid), identifiers });
        }
        _garbage = subs.snapshot.take();
        ((stream, identifier), true)
    }

    pub fn unsubscribe(&self, session: &Arc<S>, stream: &str, identifier: &str) {
        self.remove(session_key(session), stream, identifier);
    }

    fn remove(&self, key: usize, stream: &str, identifier: &str) {
        let _garbage: Garbage<S>;
        let mut state = write(&self.shared.state);
        let GateState { streams, counts } = &mut *state;
        let Some(subs) = streams.get_mut(stream) else { return };
        let Some(sub) = subs.sessions.get_mut(&key) else { return };
        if sub.identifiers.remove(identifier).is_none() {
            return;
        }
        let removed = if sub.identifiers.is_empty() { subs.sessions.remove(&key) } else { None };
        let snapshot = subs.snapshot.take();
        if let Some(observed) = counts {
            let entry = observed.counts.get_mut(stream).expect("observed stream");
            let count = entry.get_mut(identifier).expect("subscribed identifier");
            *count -= 1;
            let count = *count;
            if count == 0 {
                entry.remove(identifier);
                if entry.is_empty() {
                    observed.counts.remove(stream);
                    shrink_sparse(&mut observed.counts);
                }
                observed.notify(stream, identifier, Transition::Vacated);
            }
            observed.notify_count(stream, identifier, count);
        }
        let stream_entry = if subs.sessions.is_empty() { streams.remove(stream) } else { None };
        if stream_entry.is_some() {
            shrink_sparse(streams);
        }
        _garbage = (removed, stream_entry, snapshot);
    }

    /// Number of unique streams.
    pub fn size(&self) -> usize {
        read(&self.shared.state).streams.len()
    }

    /// Number of sessions subscribed to this stream under this identifier.
    pub fn stream_identifier_count(&self, stream: &str, identifier: &str) -> usize {
        let state = read(&self.shared.state);
        if let Some(observed) = &state.counts {
            return observed.counts.get(stream).and_then(|counts| counts.get(identifier)).copied().unwrap_or(0);
        }
        let Some(subs) = state.streams.get(stream) else { return 0 };
        subs.sessions.values().filter(|sub| sub.identifiers.contains_key(identifier)).count()
    }

    /// Counts sessions once per matching stream, omitting zero counts.
    /// `matcher_for` runs once per matching stream under the gate's read lock;
    /// neither callback may re-enter the gate.
    pub fn matching_stream_counts<P, F, M>(&self, mut stream_matches: P, mut matcher_for: F) -> Vec<(String, usize)>
    where
        P: FnMut(&str) -> bool,
        F: FnMut(&str) -> M,
        M: Fn(&str) -> bool,
    {
        let mut counts = Vec::new();
        for (stream, subs) in read(&self.shared.state).streams.iter() {
            if !stream_matches(stream) {
                continue;
            }
            let identifier_matches = matcher_for(stream);
            let count =
                subs.sessions.values().filter(|sub| sub.identifiers.keys().any(|id| identifier_matches(id))).count();
            if count > 0 {
                counts.push((stream.to_string(), count));
            }
        }
        counts
    }

    /// Adds the gate's streams that `stream_matches` to `first`, which keeps
    /// the first `limit` by name; returns how many there are.
    fn active_streams(
        &self,
        stream_matches: &impl Fn(&str) -> bool,
        limit: usize,
        identifier_matches: &impl Fn(&str) -> bool,
        first: &mut BTreeMap<String, ActiveStream>,
    ) -> usize {
        let state = read(&self.shared.state);
        let mut total = 0;
        for (stream, subs) in state.streams.iter().filter(|(stream, _)| stream_matches(stream)) {
            total += 1;
            if first.len() >= limit && first.last_key_value().is_none_or(|(last, _)| **stream >= **last) {
                continue;
            }
            let matches = match state.counts.as_ref().and_then(|observed| observed.counts.get(stream)) {
                Some(counts) => counts.keys().any(|id| identifier_matches(id)),
                None => subs.sessions.values().flat_map(|sub| sub.identifiers.keys()).any(|id| identifier_matches(id)),
            };
            let active =
                ActiveStream { stream: stream.to_string(), sessions: subs.sessions.len(), identifier_matches: matches };
            first.insert(stream.to_string(), active);
            if first.len() > limit {
                first.pop_last();
            }
        }
        total
    }

    /// Number of sessions with at least one subscription in this gate (upstream
    /// tests read the unexported `sessionsStreams` map, which upstream declares
    /// but never fills; this is the index it describes).
    pub fn sessions_streams_size(&self) -> usize {
        let state = read(&self.shared.state);
        let streams = &state.streams;
        streams.values().flat_map(|s| s.sessions.keys()).collect::<HashSet<_>>().len()
    }
}

// ----------------------------------------------------------------- hub ---

/// A stream and a channel identifier, as the hub keeps them.
pub type SharedSubscription = (Arc<str>, Arc<str>);

#[derive(Default)]
struct SessionStreams {
    /// Set once the session is unregistered; later subscriptions are ignored.
    removed: bool,
    /// Set when the session is registered again: the new entry took the list.
    replaced: bool,
    /// Set when `unsubscribe_session_from_all_channels` kept `list` after removing
    /// gate memberships, so re-subscribing does not duplicate retained pairs.
    detached: bool,
    /// Stream-identifier pairs, in subscription order (upstream
    /// `HubSessionInfo.streams`), each once.
    list: Vec<SharedSubscription>,
}

impl SessionStreams {
    /// Adds a pair; the first one takes room for itself only, as most sessions have
    /// few.
    fn push(&mut self, subscription: SharedSubscription) {
        if self.list.capacity() == 0 {
            self.list.reserve_exact(1);
        }
        self.list.push(subscription);
    }

    /// Gives back the room of pairs removed, if most of the list is.
    fn shrink(&mut self) {
        if self.list.capacity() >= 4 * self.list.len() {
            self.list.shrink_to(2 * self.list.len());
        }
    }
}

/// A registered session (upstream `HubSessionInfo`).
struct SessionInfo<S: ?Sized> {
    session: Arc<S>,
    /// The connection identifiers it is registered with.
    identifiers: Arc<str>,
    /// Its place in the order in which sessions were registered with their
    /// identifiers: a remote disconnect ends those registered before it.
    /// Registered again with the same identifiers, it keeps its place; removed
    /// in between, it gets a new one. Set before the entry can be met.
    registration: AtomicU64,
    streams: Mutex<SessionStreams>,
}

/// Keyed as in gates: several sessions may have the same id (D-077).
type Registered<S> = BySession<Arc<SessionInfo<S>>>;
/// The sessions registered with one connection identifier: mostly one.
struct OfIdentifier<S: ?Sized> {
    sessions: CompactMap<usize, Arc<SessionInfo<S>>, ByAddr>,
    /// Monotonic counter from [`HubState::membership_seq`], updated on each
    /// genuine registration or removal for this identifier.
    membership_seq: u64,
}

impl<S: ?Sized> Default for OfIdentifier<S> {
    fn default() -> Self {
        Self { sessions: CompactMap::default(), membership_seq: 0 }
    }
}

/// How often [`Hub::find_session`] looks at the sessions of an identifier
/// that others are being registered with.
const FIND_ATTEMPTS: usize = 8;

/// How many parts the registered sessions are looked up in.
const SESSION_SHARDS: usize = 16;

/// The registered sessions of some addresses ([`HubInner::shard`]), on cache
/// lines of its own: each subscription and unsubscription looks its session up
/// here, without waiting for those of other sessions.
#[repr(align(128))]
struct SessionShard<S: ?Sized>(Mutex<Registered<S>>);

/// Which sessions are registered. Changed together with their
/// [`SessionShard`], under both locks.
struct HubState<S: ?Sized> {
    /// The latest [`SessionInfo::registration`].
    registrations: u64,
    /// Monotonic counter incremented on every genuine registration or removal
    /// (excluding same-identifier replacements), copied into the affected
    /// identifier's [`OfIdentifier::membership_seq`].
    membership_seq: u64,
    /// How many sessions are registered.
    size: usize,
    /// Connection identifiers -> their sessions.
    identifiers: HashMap<Arc<str>, OfIdentifier<S>>,
}

impl<S: ?Sized> HubState<S> {
    /// Registers the session's entry, returning the one it replaces, whose
    /// place it takes if it has the same identifiers.
    fn insert(
        &mut self,
        shard: &mut Registered<S>,
        key: usize,
        info: &Arc<SessionInfo<S>>,
    ) -> Option<Arc<SessionInfo<S>>> {
        if shard.get(&key).is_some_and(|old| old.identifiers == info.identifiers) {
            let old = shard.insert(key, Arc::clone(info));
            if let Some(old_info) = &old {
                info.registration.store(old_info.registration.load(Ordering::Relaxed), Ordering::Relaxed);
            }
            if let Some(entry) = self.identifiers.get_mut(&info.identifiers) {
                entry.sessions.insert(key, Arc::clone(info));
            }
            return old;
        }
        let replaced = self.remove(shard, key);
        self.registrations += 1;
        self.membership_seq += 1;
        info.registration.store(self.registrations, Ordering::Relaxed);
        let entry = self.identifiers.entry(Arc::clone(&info.identifiers)).or_default();
        entry.membership_seq = self.membership_seq;
        entry.sessions.insert(key, Arc::clone(info));
        shard.insert(key, Arc::clone(info));
        self.size += 1;
        replaced
    }

    /// Unregisters the session's entry.
    fn remove(&mut self, shard: &mut Registered<S>, key: usize) -> Option<Arc<SessionInfo<S>>> {
        let info = shard.remove(&key)?;
        self.membership_seq += 1;
        if let Some(entry) = self.identifiers.get_mut(&info.identifiers) {
            entry.sessions.remove(&key);
            if entry.sessions.is_empty() {
                self.identifiers.remove(&info.identifiers);
                shrink_sparse(&mut self.identifiers);
            } else {
                entry.membership_seq = self.membership_seq;
            }
        }
        shrink_sparse(shard);
        self.size -= 1;
        Some(info)
    }

    /// The sessions registered with `identifier`.
    fn of(&self, identifier: &str) -> impl Iterator<Item = &Arc<SessionInfo<S>>> {
        self.identifiers.get(identifier).into_iter().flat_map(|entry| entry.sessions.values())
    }
}

#[derive(Default)]
struct Lifecycle {
    shutdown: bool,
    running: usize,
}

/// A remote disconnect: the identifiers it names, and whether the client
/// may reconnect.
type Disconnect = (Arc<str>, bool);

/// A [`Disconnect`] waiting in the queue.
#[derive(Clone, Copy)]
struct Queued {
    /// The number it was queued under.
    number: u64,
    /// The latest session registered when it was asked for: those registered
    /// later stay.
    last: u64,
}

/// Remote disconnects waiting for the remote-commands pool, in arrival
/// order, each command once: the queue holds at most two per identifier
/// (`reconnect` true and false), and only for identifiers with a session in
/// the hub ([`Disconnects::remove`]).
#[derive(Default)]
struct DisconnectQueue {
    /// The commands in arrival order, each with the number it was queued
    /// under: an entry whose command left the queue, or was queued again
    /// since, is skipped.
    order: VecDeque<(Disconnect, u64)>,
    /// The commands waiting.
    queued: HashMap<Disconnect, Queued>,
    /// The number the next command is queued under.
    next: u64,
}

impl DisconnectQueue {
    /// How many commands an empty queue keeps room for.
    const KEPT_CAPACITY: usize = 64;

    /// Queues `command` for the sessions registered up to `last`; false when
    /// the same command waits already, which then ends these too.
    fn push(&mut self, command: Disconnect, last: u64) -> bool {
        match self.queued.entry(command) {
            Entry::Occupied(mut entry) => {
                entry.get_mut().last = last;
                false
            }
            Entry::Vacant(entry) => {
                self.order.push_back((entry.key().clone(), self.next));
                entry.insert(Queued { number: self.next, last });
                self.next += 1;
                true
            }
        }
    }

    /// Whether `command` still waits as queued under `number`.
    fn waits(queued: &HashMap<Disconnect, Queued>, command: &Disconnect, number: u64) -> bool {
        queued.get(command).is_some_and(|q| q.number == number)
    }

    /// The next command, and the latest session it ends.
    fn pop(&mut self) -> Option<(Disconnect, u64)> {
        let next =
            std::iter::from_fn(|| self.order.pop_front()).find(|(command, n)| Self::waits(&self.queued, command, *n));
        let next = next.and_then(|(command, _)| {
            let queued = self.queued.remove(&command)?;
            Some((command, queued.last))
        });
        self.give_back_memory();
        next
    }

    /// Drops the commands of `identifier`, whose last session left the hub.
    fn remove(&mut self, identifier: &Arc<str>) {
        for reconnect in [true, false] {
            self.queued.remove(&(Arc::clone(identifier), reconnect));
        }
        // The entries skipped take no more room than the commands waiting.
        if self.order.len() > 2 * self.queued.len() + Self::KEPT_CAPACITY {
            self.order.retain(|(command, n)| Self::waits(&self.queued, command, *n));
        }
        self.give_back_memory();
    }

    /// Gives back the memory of a backlog once no command waits.
    fn give_back_memory(&mut self) {
        if !self.queued.is_empty() {
            return;
        }
        self.order.clear();
        if self.order.capacity() > Self::KEPT_CAPACITY {
            self.order.shrink_to(Self::KEPT_CAPACITY);
            self.queued.shrink_to(Self::KEPT_CAPACITY);
        }
    }
}

/// The hub's [`DisconnectQueue`], and whether a command waits in it, which
/// is read without the queue's lock.
#[derive(Default)]
struct Disconnects {
    queue: Mutex<DisconnectQueue>,
    /// Whether the queue holds a command, set under its lock. Commands are
    /// queued only under the hub state's read lock, so under its write lock
    /// the flag can turn false (a worker took the last command) but not true.
    waiting: AtomicBool,
}

impl Disconnects {
    /// Queues `command` for the sessions registered up to `last`, under the
    /// hub state's read lock: whether the queue was empty, and whether the
    /// command was added (it was not waiting yet).
    fn push(&self, command: Disconnect, last: u64) -> (bool, bool) {
        let mut queue = lock(&self.queue);
        let first = queue.queued.is_empty();
        let added = queue.push(command, last);
        self.waiting.store(true, Ordering::Relaxed);
        (first, added)
    }

    /// The next command, and the latest session it ends.
    fn pop(&self) -> Option<(Disconnect, u64)> {
        let mut queue = lock(&self.queue);
        let next = queue.pop();
        self.waiting.store(!queue.queued.is_empty(), Ordering::Relaxed);
        next
    }

    /// Drops the commands of `identifier`, whose last session left the hub,
    /// under the hub state's write lock: no command is queued meanwhile, so
    /// with none waiting the queue's lock is not taken.
    fn remove(&self, identifier: &Arc<str>) {
        if !self.waiting.load(Ordering::Relaxed) {
            return;
        }
        let mut queue = lock(&self.queue);
        queue.remove(identifier);
        self.waiting.store(!queue.queued.is_empty(), Ordering::Relaxed);
    }
}

struct HubInner<S: ?Sized> {
    gates: Box<[Gate<S>]>,
    /// Upstream `l.With("component", "hub")`.
    log: Logger,
    ctx: GateContext,
    state: RwLock<HubState<S>>,
    sessions: [SessionShard<S>; SESSION_SHARDS],
    pool: GoPool,
    /// Remote disconnects waiting for the pool's workers
    /// ([`Hub::remote_disconnect`]).
    disconnects: Disconnects,
    lifecycle: Mutex<Lifecycle>,
    lifecycle_changed: Condvar,
}

impl<S: ?Sized + HubSession> HubInner<S> {
    fn gate(&self, stream: &str) -> &Gate<S> {
        &self.gates[gate_index(stream, self.gates.len())]
    }

    /// The part of the registered sessions that has the session `key`.
    fn shard(&self, key: usize) -> &Mutex<Registered<S>> {
        // Bits the tables themselves do not start from.
        &self.sessions[(ByAddr::default().hash_one(key) >> 40) as usize % SESSION_SHARDS].0
    }

    fn info(&self, session: &Arc<S>) -> Option<Arc<SessionInfo<S>>> {
        let key = session_key(session);
        let info = lock(self.shard(key)).get(&key).cloned();
        #[cfg(test)]
        tests::AFTER_LOOKUP.with(|hook| hook.borrow_mut().take().map(|hook| hook()));
        info
    }

    /// Whether the session of the entry `met` has been registered with its
    /// identifiers ever since.
    fn still_registered(&self, met: &SessionInfo<S>) -> bool {
        let registration = |info: &SessionInfo<S>| info.registration.load(Ordering::Relaxed);
        self.info(&met.session).is_some_and(|info| registration(&info) == registration(met))
    }

    /// Drops the queued remote disconnects of the identifiers `left` was
    /// registered with once no session has them. Called under the state's
    /// write lock, so that a remote disconnect of a session registered
    /// meanwhile stays queued.
    fn drop_disconnects_of(&self, state: &HubState<S>, left: &SessionInfo<S>) {
        if !state.identifiers.contains_key(&left.identifiers) {
            self.disconnects.remove(&left.identifiers);
        }
    }

    /// Tries again to start a pool worker for queued remote disconnects left
    /// without one, as no thread could be started: at most every
    /// [`SPAWN_RETRY`], without waiting, and only while a command waits.
    /// Called by every session registration, removal and remote
    /// disconnect, outside the state's lock.
    fn retry_queued(&self) {
        if self.disconnects.waiting.load(Ordering::Relaxed) {
            self.pool.ensure_worker(std::time::Duration::ZERO);
        }
    }

    /// A remote-commands pool task: runs the queued remote disconnects until
    /// none is left ([`Hub::remote_disconnect`]).
    fn disconnect_queued(&self) {
        // Not `while let`: the queue's lock must not be held while sessions disconnect.
        loop {
            let Some(((identifier, reconnect), last)) = self.disconnects.pop() else { return };
            self.disconnect_sessions(&identifier, reconnect, last);
        }
    }

    /// Upstream `disconnectSessions`' scheduled task: disconnects every session
    /// registered with `identifier` up to the registration `last`, as AnyCable
    /// 1.6.23 does (1.6.21 disconnected the first one it found). The sessions
    /// are collected under the lock and disconnected after it is released, each
    /// with the same message, so a session may unregister itself while it
    /// disconnects.
    fn disconnect_sessions(&self, identifier: &str, reconnect: bool, last: u64) {
        let sessions: Vec<Arc<S>> = {
            let state = read(&self.state);
            let infos = state.of(identifier).filter(|info| info.registration.load(Ordering::Relaxed) <= last);
            infos.map(|info| Arc::clone(&info.session)).collect()
        };
        if sessions.is_empty() {
            return;
        }
        let msg = CachedEncodedMessage::new(common::EncodedMessage::Disconnect(DisconnectMessage {
            kind: common::DISCONNECT_TYPE.to_owned(),
            reason: common::REMOTE_DISCONNECT_REASON.to_owned(),
            reconnect,
        }));
        for session in &sessions {
            // A panicking session must not keep the identifier's other sessions
            // connected (as D-013 for broadcasts).
            let _ = std::panic::catch_unwind(AssertUnwindSafe(|| {
                session.disconnect_with_message(&msg, common::REMOTE_DISCONNECT_REASON);
            }));
        }
    }
}

/// Stores all sessions and their subscriptions; broadcasts are routed through
/// `pool_size` gates (shards) (upstream `hub.Hub`). See the module docs.
pub struct Hub<S: ?Sized = dyn HubSession> {
    inner: Arc<HubInner<S>>,
}

impl<S: ?Sized + HubSession + 'static> Hub<S> {
    /// Upstream `hub.NewHub(poolSize, logger)`. Starts the gates; `pool_size` 0 is
    /// treated as 1 (upstream would divide by zero on the first broadcast).
    pub fn new(pool_size: usize) -> Self {
        Self::with_logger(pool_size, &Logger::default())
    }

    /// Upstream `hub.NewHub(poolSize, logger)` with the caller's logger (the
    /// node passes its own): the hub logs with `component=hub`, gates also with
    /// `gate=<index>`.
    pub fn with_logger(pool_size: usize, log: &Logger) -> Self {
        let ctx = GateContext::new();
        let log = log.with("component", "hub");
        let gates = (0..pool_size.max(1)).map(|i| Gate::with_logger(&ctx, log.with("gate", i))).collect();
        Self {
            inner: Arc::new(HubInner {
                gates,
                log,
                ctx,
                state: RwLock::new(HubState {
                    registrations: 0,
                    membership_seq: 0,
                    size: 0,
                    identifiers: HashMap::new(),
                }),
                sessions: std::array::from_fn(|_| SessionShard(Mutex::default())),
                // Created eagerly, as upstream: it is listed by `utils::all_pools()`
                // (the runner's "Go pools initialized" log line).
                pool: GoPool::new("remote commands", REMOTE_COMMANDS_POOL_SIZE),
                disconnects: Disconnects::default(),
                lifecycle: Mutex::new(Lifecycle::default()),
                lifecycle_changed: Condvar::new(),
            }),
        }
    }

    /// [`Hub::remote_disconnect`] on the calling thread: once it returns,
    /// every session registered with `msg.identifier` before the call is
    /// closed, and gets nothing that is broadcast from then on.
    pub fn remote_disconnect_now(&self, msg: &RemoteDisconnectMessage) {
        let last = read(&self.inner.state).registrations;
        self.inner.disconnect_sessions(&msg.identifier, msg.reconnect, last);
    }

    /// Keeps the hub from carrying out the remote disconnects it queues, as
    /// while its pool is busy. For tests only, on a hub that has got none.
    #[cfg(any(test, feature = "test-support"))]
    pub fn stall_remote_disconnects(&self) {
        self.inner.pool.fail_spawns(usize::MAX);
    }

    /// Enqueues a remote disconnect command: every session registered with
    /// `msg.identifier` receives a `remote` disconnect message, on the
    /// remote-commands pool. One registered after this call stays, however
    /// late the pool carries it out.
    ///
    /// The caller (a pub/sub reader, which hands over the broadcasts after
    /// it) does not wait for the pool: the command joins the hub's queue of
    /// remote disconnects (unless the same command waits there already),
    /// and a pool task takes the commands from it until it is empty. A task
    /// is started for each command while the pool has room; a full pool has
    /// tasks waiting in its own queue, which its workers start after the
    /// command joined. Only a pool left without a worker, as no thread could
    /// be started, has none to run its queue: then the command that finds
    /// the queue empty, when no start failed within the last
    /// [`SPAWN_RETRY`], tries again [`SPAWN_RETRY`] after its failed start,
    /// and every other call does not wait, so a backlog does not hold the
    /// caller: one that queues a command tries once, and one that finds the
    /// same command queued tries only when no start failed within the last
    /// [`SPAWN_RETRY`]. While commands wait without a worker, every session
    /// registration, removal and remote disconnect tries too, at most every
    /// [`SPAWN_RETRY`] (`HubInner::retry_queued`). The queue drops an identifier's commands once its
    /// last session leaves the hub.
    pub fn remote_disconnect(&self, msg: RemoteDisconnectMessage) {
        // Queued under the state's lock: a command whose identifier's last
        // session left is not queued after it was dropped from the queue.
        let queued = {
            let state = read(&self.inner.state);
            state
                .identifiers
                .get_key_value(msg.identifier.as_str())
                .map(|(identifier, _)| (Arc::clone(identifier), msg.reconnect))
                .map(|command| self.inner.disconnects.push(command, state.registrations))
        };
        let Some((first, added)) = queued else {
            log_debug!(self.inner.log, "cannot disconnect session",
                "identifier" => &msg.identifier, "reason" => "not found");
            self.inner.retry_queued();
            return;
        };
        // Read before this command's own start can fail: a queue emptied by
        // departing sessions does not make the next command wait again.
        let retry = first && !self.inner.pool.start_failed_within(SPAWN_RETRY);
        if added {
            // A task left in the pool's queue does not keep the hub.
            let inner = Arc::downgrade(&self.inner);
            let task = move || {
                if let Some(inner) = inner.upgrade() {
                    inner.disconnect_queued();
                }
            };
            // Refused by a full pool: the tasks in its queue take the command.
            let _full = self.inner.pool.try_schedule(Box::new(task));
        }
        self.inner.pool.ensure_worker(if retry { SPAWN_RETRY } else { std::time::Duration::ZERO });
    }
}

impl<S: ?Sized + HubSession> Hub<S> {
    /// Blocks until [`Hub::shutdown`] (upstream `go hub.Run()`). Broadcasts do not
    /// depend on it: they are routed to the gates by the caller.
    pub fn run(&self) {
        let mut life = lock(&self.inner.lifecycle);
        if life.shutdown {
            return;
        }
        life.running += 1;
        while !life.shutdown {
            life = self.inner.lifecycle_changed.wait(life).unwrap_or_else(PoisonError::into_inner);
        }
        life.running -= 1;
        self.inner.lifecycle_changed.notify_all();
    }

    /// Stops the gates and [`Hub::run`], and waits for `run` to return.
    pub fn shutdown(&self) {
        self.inner.ctx.cancel();
        let mut life = lock(&self.inner.lifecycle);
        life.shutdown = true;
        self.inner.lifecycle_changed.notify_all();
        while life.running > 0 {
            life = self.inner.lifecycle_changed.wait(life).unwrap_or_else(PoisonError::into_inner);
        }
    }

    /// Enqueues `data` for every subscriber of `stream`.
    pub fn broadcast(&self, stream: &str, data: &str) {
        self.broadcast_message(StreamMessage {
            stream: stream.to_owned(),
            data: data.to_owned(),
            ..Default::default()
        });
    }

    /// Enqueues a pre-built stream message. A whisper (`meta.whisper`) reaches
    /// only the subscriptions that take whispers on its stream
    /// ([`HubSession::whispers_to`]).
    pub fn broadcast_message(&self, msg: StreamMessage) {
        self.inner.gate(&msg.stream).broadcast(msg);
    }

    /// Number of registered sessions.
    pub fn size(&self) -> usize {
        read(&self.inner.state).size
    }

    /// Number of unique connection identifiers.
    pub fn uniq_size(&self) -> usize {
        read(&self.inner.state).identifiers.len()
    }

    /// Adds an observer of subscription transitions; install every observer
    /// before accepting subscriptions. Each transition reaches all of them, in
    /// the order they were installed. Calls run while the stream's gate write
    /// lock is held so transitions for a stream stay in order; an observer
    /// must not block or call back into the hub.
    pub fn observe_subscriptions(&self, observer: impl Fn(&str, &str, Transition) + Send + Sync + 'static) {
        let observer: Observer = Arc::new(observer);
        self.install_observer(|counts| counts.observers.push(Arc::clone(&observer)));
    }

    /// Adds an observer of the number of sessions subscribed to a stream under
    /// an identifier, called with the new number after every change. The rules
    /// of [`Hub::observe_subscriptions`] apply. Returns a reader of the same
    /// counts, for an observer that missed some.
    pub fn observe_subscription_counts(
        &self,
        observer: impl Fn(&str, &str, usize) + Send + Sync + 'static,
    ) -> SubscriptionCounts
    where
        S: 'static,
    {
        let observer: CountObserver = Arc::new(observer);
        self.install_observer(|counts| counts.count_observers.push(Arc::clone(&observer)));
        let gates = self.inner.gates.iter().map(|gate| {
            let gate: Weak<dyn ObservedGate> = Arc::downgrade(&gate.shared) as _;
            gate
        });
        SubscriptionCounts(gates.collect())
    }

    fn install_observer(&self, install: impl Fn(&mut ObservedCounts)) {
        for gate in &self.inner.gates {
            let mut state = write(&gate.shared.state);
            assert!(state.streams.is_empty(), "install observer before subscribing");
            install(state.counts.get_or_insert_default());
        }
    }

    fn remove_subscription(&self, session: &Arc<S>, stream: &str, identifier: &str) {
        self.inner.gate(stream).remove(session_key(session), stream, identifier);
    }

    /// Number of unique streams across gates.
    pub fn streams_size(&self) -> usize {
        self.inner.gates.iter().map(Gate::size).sum()
    }

    /// Counts sessions subscribed under this identifier, reading only the stream's gate.
    pub fn stream_identifier_count(&self, stream: &str, identifier: &str) -> usize {
        self.inner.gate(stream).stream_identifier_count(stream, identifier)
    }

    /// Counts matching sessions once per stream, omitting zero counts. Reads one gate
    /// at a time. Callbacks run under its read lock and must not re-enter the hub.
    pub fn matching_stream_counts<P, F, M>(&self, mut stream_matches: P, mut matcher_for: F) -> Vec<(String, usize)>
    where
        P: FnMut(&str) -> bool,
        F: FnMut(&str) -> M,
        M: Fn(&str) -> bool,
    {
        let mut counts = Vec::new();
        for gate in &self.inner.gates {
            counts.extend(gate.matching_stream_counts(&mut stream_matches, &mut matcher_for));
        }
        counts
    }

    /// The first `limit` streams by name that `stream_matches` and have
    /// subscribers, and how many such streams there are. Reads one gate at a
    /// time; the callbacks run under its read lock and must not re-enter the
    /// hub.
    pub fn active_streams(
        &self,
        stream_matches: impl Fn(&str) -> bool,
        limit: usize,
        identifier_matches: impl Fn(&str) -> bool,
    ) -> (Vec<ActiveStream>, usize) {
        let mut first = BTreeMap::new();
        let total = self
            .inner
            .gates
            .iter()
            .map(|g| g.active_streams(&stream_matches, limit, &identifier_matches, &mut first))
            .sum();
        (first.into_values().collect(), total)
    }

    /// Registers a session. A session registered again keeps its
    /// subscriptions: they are removed with it.
    pub fn add_session(&self, session: Arc<S>) {
        let uid = self.inner.log.enabled(Level::Debug).then(|| session.get_id());
        let identifiers: Arc<str> = session.get_identifiers().into();
        let key = session_key(&session);
        let info = Arc::new(SessionInfo {
            session,
            identifiers: Arc::clone(&identifiers),
            registration: AtomicU64::new(0),
            streams: Mutex::new(SessionStreams::default()),
        });

        let mut state = write(&self.inner.state);
        let mut shard = lock(self.inner.shard(key));
        let replaced = state.insert(&mut shard, key, &info);
        if let Some(old) = &replaced {
            // Registered again under other identifiers, the session may have
            // been the last one of its old identifiers.
            self.inner.drop_disconnects_of(&state, old);
            // The gates keep the session's subscriptions, so the new entry
            // takes over their list, and the replaced one (which a
            // subscription in progress may hold) takes no more. No one else
            // sees the new entry before the shard's lock is released.
            let mut old = lock(&old.streams);
            old.removed = true;
            old.replaced = true;
            lock(&info.streams).list = std::mem::take(&mut old.list);
        }
        drop(shard);
        drop(state);
        // Dropped outside the locks.
        drop(replaced);
        self.inner.retry_queued();

        if let Some(uid) = uid {
            log_debug!(self.inner.log, "registered", "sid" => uid, "ids" => &*identifiers);
        }
    }

    /// Unsubscribes the session from all its streams and unregisters it;
    /// returns whether it was registered.
    pub fn remove_session(&self, session: &Arc<S>) -> bool {
        let key = session_key(session);
        let removed = {
            let mut state = write(&self.inner.state);
            let removed = state.remove(&mut lock(self.inner.shard(key)), key);
            if let Some(info) = &removed {
                self.inner.drop_disconnects_of(&state, info);
            }
            removed
        };
        self.inner.retry_queued();
        let Some(info) = removed else {
            log_warn!(self.inner.log, "session hasn't been registered", "sid" => session.get_id());
            return false;
        };

        let streams = {
            let mut streams = lock(&info.streams);
            streams.removed = true;
            std::mem::take(&mut streams.list)
        };
        for (stream, identifier) in &streams {
            self.remove_subscription(session, stream, identifier);
        }

        log_debug!(self.inner.log, "unregistered", "sid" => session.get_id());
        true
    }

    /// Runs `f` on the stream list of the session's registered entry, under
    /// the list's lock; `None` for a session not registered. An entry
    /// replaced after the lookup (the session registered again) is looked up
    /// again: the new entry took its list over.
    fn with_streams<R>(&self, session: &Arc<S>, f: impl FnOnce(&mut SessionStreams) -> R) -> Option<R> {
        loop {
            let info = self.inner.info(session)?;
            let mut streams = lock(&info.streams);
            if !streams.replaced {
                return Some(f(&mut streams));
            }
        }
    }

    /// Upstream unexported `unsubscribeSessionFromAllChannels`: removes the gate
    /// subscriptions but keeps the session's bookkeeping, as upstream.
    pub fn unsubscribe_session_from_all_channels(&self, session: &Arc<S>) {
        self.remove_channels(session, None);
    }

    fn remove_channels(&self, session: &Arc<S>, channel: Option<&str>) {
        self.with_streams(session, |streams| {
            streams.list.retain(|(stream, id)| {
                if channel.is_some_and(|c| *c != **id) {
                    return true;
                }
                self.remove_subscription(session, stream, id);
                channel.is_none()
            });
            if channel.is_none() && !streams.list.is_empty() {
                streams.detached = true;
            }
            streams.shrink();
        });
    }

    /// Removes every stream subscribed under the channel `identifier`.
    pub fn unsubscribe_session_from_channel(&self, session: &Arc<S>, identifier: &str) {
        self.remove_channels(session, Some(identifier));

        log_debug!(self.inner.log, "unsubscribed",
            "sid" => session.get_id(), "identifier" => filtered_identifier(identifier).log_value());
    }

    /// Subscribes a registered session to `stream` under the channel `identifier`.
    /// Unregistered sessions are ignored (upstream logs an error).
    pub fn subscribe_session(&self, session: &Arc<S>, stream: &str, identifier: &str) {
        self.subscribe_session_shared(session, &stream.into(), &identifier.into());
    }

    /// [`Hub::subscribe_session`], returning the two names as the hub keeps them
    /// (those given, or equal ones that other subscriptions have), for a caller that
    /// keeps them too; `None` for a session not registered.
    pub fn subscribe_session_shared(
        &self,
        session: &Arc<S>,
        stream: &Arc<str>,
        identifier: &Arc<str>,
    ) -> Option<SharedSubscription> {
        let sid = session.shared_id();
        let subscription = self
            .with_streams(session, |streams| {
                if streams.removed {
                    return None;
                }
                let (kept, new) = self.inner.gate(stream).subscribe_as(session, &sid, stream, identifier);
                if new && (!streams.detached || !streams.list.iter().any(|(s, i)| **s == *kept.0 && **i == *kept.1)) {
                    streams.push(kept.clone());
                }
                Some(kept)
            })
            .flatten();

        if subscription.is_none() {
            log_error!(self.inner.log, "attempted to subscribe a session without registration", "sid" => &*sid);
            return None;
        }

        log_debug!(self.inner.log, "subscribed",
            "sid" => &*sid, "identifier" => filtered_identifier(identifier).log_value(), "stream" => &**stream);
        subscription
    }

    /// Removes the session's subscription to `stream` under the channel
    /// `identifier`, from its gate and from the session's list together (under
    /// the list's lock, as a subscription adds it), so a subscription made
    /// meanwhile is kept or removed in full.
    pub fn unsubscribe_session(&self, session: &Arc<S>, stream: &str, identifier: &str) {
        if self
            .with_streams(session, |streams| {
                self.remove_subscription(session, stream, identifier);
                if let Some(pos) = streams.list.iter().position(|(s, id)| **s == *stream && **id == *identifier) {
                    streams.list.remove(pos);
                    streams.shrink();
                }
            })
            .is_none()
        {
            self.remove_subscription(session, stream, identifier);
        }

        log_debug!(self.inner.log, "unsubscribed",
            "sid" => session.get_id(), "identifier" => filtered_identifier(identifier).log_value(), "stream" => stream);
    }

    /// A session registered with the connection `identifier`, if any.
    pub fn find_by_identifier(&self, identifier: &str) -> Option<Arc<S>> {
        read(&self.inner.state).of(identifier).next().map(|info| Arc::clone(&info.session))
    }

    /// The session registered with the connection `identifier` and the id
    /// `sid`, if any.
    ///
    /// The sessions are asked for their ids while others may come and go. One
    /// that is registered all along with the id is always found. When others are
    /// registered with `identifier` meanwhile, it looks again, a few times at
    /// most: it may miss one that came during the lookup if more keep coming.
    pub fn find_session(&self, identifier: &str, sid: &str) -> Option<Arc<S>> {
        for _ in 0..FIND_ATTEMPTS {
            let (met, seq) = {
                let state = read(&self.inner.state);
                let entry = state.identifiers.get(identifier)?;
                (entry.sessions.values().cloned().collect::<Vec<_>>(), entry.membership_seq)
            };
            // Asked with no lock held. One that has left since it was met may
            // have got the id only then.
            let mut found = met.iter().filter(|info| *info.session.shared_id() == *sid);
            if let Some(info) = found.find(|info| self.inner.still_registered(info)) {
                return Some(Arc::clone(&info.session));
            }
            // Retry if any session registered or left under this identifier
            // since the pass began, even if a transient session left before
            // this recheck.
            let unchanged =
                read(&self.inner.state).identifiers.get(identifier).is_none_or(|entry| entry.membership_seq == seq);
            if unchanged {
                break;
            }
        }
        None
    }

    /// All registered sessions.
    pub fn sessions(&self) -> Vec<Arc<S>> {
        let state = read(&self.inner.state);
        let mut sessions = Vec::with_capacity(state.size);
        sessions.extend(
            state.identifiers.values().flat_map(|entry| entry.sessions.values()).map(|info| Arc::clone(&info.session)),
        );
        sessions
    }
}

impl<S: ?Sized> Drop for Hub<S> {
    fn drop(&mut self) {
        // Pending remote-command tasks may still hold the inner state; the gates
        // must stop with the hub regardless.
        self.inner.ctx.cancel();
    }
}

/// Test doubles for callers of a hub gate (the hub's and the brokers' tests).
#[cfg(test)]
pub(crate) mod test_doubles {
    use super::*;

    /// A session whose deliveries wait until the test opens it, then are
    /// recorded: it holds its gate's loop.
    pub(crate) struct Held {
        state: Mutex<(bool, bool)>,
        changed: Condvar,
        frames: std::sync::mpsc::Sender<String>,
    }

    impl Held {
        /// Waits until the gate's loop is inside a delivery.
        pub(crate) fn wait_entered(&self) {
            let st = lock(&self.state);
            let deadline = std::time::Duration::from_secs(5);
            let (st, _) = self.changed.wait_timeout_while(st, deadline, |(entered, _)| !*entered).unwrap();
            assert!(st.0, "the gate's loop took no message");
        }

        pub(crate) fn open(&self) {
            lock(&self.state).1 = true;
            self.changed.notify_all();
        }
    }

    impl HubSession for Held {
        fn get_id(&self) -> String {
            "held".into()
        }

        fn get_identifiers(&self) -> String {
            "held".into()
        }

        fn send(&self, msg: &EncodedMessage) {
            let mut st = lock(&self.state);
            st.0 = true;
            self.changed.notify_all();
            while !st.1 {
                st = self.changed.wait(st).unwrap_or_else(PoisonError::into_inner);
            }
            drop(st);
            let reply: serde_json::Value = serde_json::from_slice(&msg.to_json()).unwrap();
            let _ = self.frames.send(reply["message"].to_string());
        }

        fn disconnect_with_message(&self, _msg: &EncodedMessage, _code: &str) {}
    }

    /// A hub of one gate whose loop is held in a delivery to stream `s` and
    /// whose queue is full, with the channel the deliveries arrive on.
    pub(crate) fn held_hub() -> (Arc<Hub>, Arc<Held>, std::sync::mpsc::Receiver<String>) {
        let (tx, frames) = std::sync::mpsc::channel();
        let hub: Arc<Hub> = Arc::new(Hub::new(1));
        let held = Arc::new(Held { state: Mutex::new((false, false)), changed: Condvar::new(), frames: tx });
        let session: SessionRef = held.clone();
        hub.add_session(Arc::clone(&session));
        hub.subscribe_session(&session, "s", "c");
        hub.broadcast("s", "0");
        held.wait_entered();
        for i in 1..=BROADCAST_QUEUE_SIZE {
            hub.broadcast("s", &i.to_string());
        }
        (hub, held, frames)
    }

    /// The `n` deliveries after the ones [`held_hub`] queued.
    pub(crate) fn deliveries_after_the_full_queue(frames: &std::sync::mpsc::Receiver<String>, n: usize) -> Vec<String> {
        let next = || frames.recv_timeout(std::time::Duration::from_secs(5)).expect("a delivery");
        for i in 0..=BROADCAST_QUEUE_SIZE {
            assert_eq!(i.to_string(), next());
        }
        (0..n).map(|_| next()).collect()
    }

    pub(crate) fn two_worker_runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread().worker_threads(2).build().unwrap()
    }

    /// Waits (yielding) until `cond` holds; panics after 5 s.
    pub(crate) fn wait_until(what: &str, cond: impl Fn() -> bool) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !cond() {
            assert!(std::time::Instant::now() < deadline, "timed out waiting: {what}");
            std::thread::yield_now();
        }
    }

    /// A broker's broadcaster that hands messages to a hub.
    pub(crate) struct ToHub(pub(crate) Arc<Hub>);

    impl crate::broker::Broadcaster for ToHub {
        fn broadcast(&self, msg: &StreamMessage) {
            self.0.broadcast_message(msg.clone());
        }
        fn broadcast_command(&self, _msg: &common::RemoteCommandMessage) {}
        fn subscribe(&self, _stream: &str) {}
        fn unsubscribe(&self, _stream: &str) {}
    }

    /// `publishers` tasks of a two-worker runtime each publish one message
    /// (`"p<i>"`) to stream `s` of a [`held_hub`] with `publish`, which waits
    /// for the gate: other tasks of the runtime still run meanwhile, and every
    /// publication is delivered once the gate catches up.
    pub(crate) fn assert_waiting_publishers_leave_the_runtime(
        publishers: usize,
        (hub, held, frames): (Arc<Hub>, Arc<Held>, std::sync::mpsc::Receiver<String>),
        publish: impl Fn(StreamMessage) + Send + Sync + 'static,
    ) {
        let rt = two_worker_runtime();
        let publish = Arc::new(publish);
        let started = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let waiting: Vec<_> = (0..publishers)
            .map(|i| {
                let (publish, started) = (Arc::clone(&publish), Arc::clone(&started));
                let msg = StreamMessage { stream: "s".into(), data: format!("\"p{i}\""), ..Default::default() };
                rt.spawn(async move {
                    started.fetch_add(1, Ordering::SeqCst);
                    publish(msg);
                })
            })
            .collect();
        // Every worker runs a publisher that waits (a publisher never yields
        // once started); with more publishers than workers, the others run on
        // the workers a waiting publisher handed over.
        wait_until("the publishers run", || started.load(Ordering::SeqCst) >= publishers.min(2));
        std::thread::sleep(std::time::Duration::from_millis(50));

        let (tx, rx) = std::sync::mpsc::channel();
        rt.spawn(async move { tx.send(()).unwrap() });
        let ran = rx.recv_timeout(std::time::Duration::from_secs(2));

        held.open();
        for task in waiting {
            rt.block_on(task).expect("the publisher finishes");
        }
        assert!(ran.is_ok(), "an unrelated task waited for the gate");
        let mut late = deliveries_after_the_full_queue(&frames, publishers);
        late.sort();
        let mut sent: Vec<String> = (0..publishers).map(|i| format!("\"p{i}\"")).collect();
        sent.sort();
        assert_eq!(sent, late);
        hub.shutdown();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use super::test_doubles::*;
    use super::*;

    thread_local! {
        /// Runs once, on the thread that set it, after a session's entry is
        /// looked up and the hub's lock released: a test registers the
        /// session again there.
        pub(super) static AFTER_LOOKUP: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
            const { std::cell::RefCell::new(None) };
    }

    /// A hub with the session `1` registered, and the session.
    fn hub_with_a_session() -> (Arc<Hub>, SessionRef) {
        let hub: Arc<Hub> = Arc::new(Hub::new(1));
        let (tx, _rx) = std::sync::mpsc::channel();
        let session: SessionRef = Arc::new(Recorder { sid: "1".into(), frames: tx });
        hub.add_session(Arc::clone(&session));
        (hub, session)
    }

    #[test]
    fn subscription_transitions_preserve_per_stream_order() {
        let (hub, session) = hub_with_a_session();
        let (tx, rx) = std::sync::mpsc::channel();
        hub.observe_subscriptions(move |stream, id, change| {
            tx.send((stream.to_owned(), id.to_owned(), change)).unwrap();
        });
        hub.subscribe_session(&session, "room", "chat");
        hub.subscribe_session(&session, "room", "chat");
        hub.unsubscribe_session_from_channel(&session, "chat");
        hub.subscribe_session(&session, "room", "chat");
        hub.unsubscribe_session_from_all_channels(&session);
        hub.remove_session(&session);
        assert_eq!(
            rx.try_iter().collect::<Vec<_>>(),
            vec![
                ("room".to_owned(), "chat".to_owned(), Transition::Occupied),
                ("room".to_owned(), "chat".to_owned(), Transition::Vacated),
                ("room".to_owned(), "chat".to_owned(), Transition::Occupied),
                ("room".to_owned(), "chat".to_owned(), Transition::Vacated),
            ]
        );

        // Concurrent subscribe/unsubscribe across sessions must strictly alternate Occupied/Vacated.
        let (frames_tx, _frames_rx) = std::sync::mpsc::channel();
        let sessions: Vec<SessionRef> = (0..4)
            .map(|i| {
                let s: SessionRef = Arc::new(Recorder { sid: format!("s{i}"), frames: frames_tx.clone() });
                hub.add_session(Arc::clone(&s));
                s
            })
            .collect();
        std::thread::scope(|scope| {
            for s in &sessions {
                let hub = Arc::clone(&hub);
                scope.spawn(move || {
                    for _ in 0..200 {
                        hub.subscribe_session(s, "shared", "chat");
                        hub.unsubscribe_session(s, "shared", "chat");
                    }
                });
            }
        });
        let events: Vec<Transition> = rx.try_iter().map(|(_, _, t)| t).collect();
        assert!(!events.is_empty());
        assert_eq!(0, events.len() % 2);
        for (i, &t) in events.iter().enumerate() {
            let expected = if i % 2 == 0 { Transition::Occupied } else { Transition::Vacated };
            assert_eq!(expected, t, "out-of-order transition at index {i}");
        }
        hub.shutdown();
    }

    /// A name is kept once: the subscribers of a stream share its name and their
    /// identifier, and a session's list has the same ones, each pair once.
    #[test]
    fn subscriptions_share_their_names() {
        let (hub, first) = hub_with_a_session();
        let (tx, _rx) = std::sync::mpsc::channel();
        let second: SessionRef = Arc::new(Recorder { sid: "2".into(), frames: tx });
        hub.add_session(Arc::clone(&second));
        let subscribe = |session, stream: &str, id: &str| {
            hub.subscribe_session_shared(session, &stream.into(), &id.into()).expect("a registered session")
        };
        let same = |a: &SharedSubscription, b: &SharedSubscription| (Arc::ptr_eq(&a.0, &b.0), Arc::ptr_eq(&a.1, &b.1));

        let kept = subscribe(&first, "room", "chat");
        assert_eq!(("room", "chat"), (&*kept.0, &*kept.1));
        assert_eq!((true, true), same(&kept, &subscribe(&second, "room", "chat")), "another session");
        assert_eq!((true, true), same(&kept, &subscribe(&first, "room", "chat")), "again");
        assert_eq!((true, false), same(&kept, &subscribe(&second, "room", "other")));

        let list = |session| hub.with_streams(session, |streams| streams.list.clone()).unwrap();
        assert_eq!(vec![("room".into(), "chat".into())], list(&first), "subscribed twice, listed once");
        assert_eq!((true, true), same(&kept, &list(&first)[0]));
        assert_eq!((true, true), same(&kept, &list(&second)[0]));

        hub.unsubscribe_session(&first, "room", "chat");
        assert!(list(&first).is_empty());
        assert_eq!(0, hub.with_streams(&first, |streams| streams.list.capacity()).unwrap());
        assert_eq!(1, hub.stream_identifier_count("room", "chat"));
        hub.shutdown();
    }

    /// What one more subscriber, stream or session costs, apart from its names.
    #[test]
    fn hub_entries_stay_small() {
        struct Concrete;
        assert!(size_of::<Subscriber<Concrete>>() <= 48);
        assert!(size_of::<StreamSubscribers<Concrete>>() <= 80, "{}", size_of::<StreamSubscribers<Concrete>>());
        assert!(size_of::<SessionInfo<Concrete>>() <= 80, "{}", size_of::<SessionInfo<Concrete>>());
        assert!(size_of::<SharedSubscription>() <= 32);
    }

    /// The tables of a hub shrink after a peak.
    #[test]
    fn the_hub_gives_back_the_memory_of_a_peak() {
        let (hub, _session) = hub_with_a_session();
        let (tx, _rx) = std::sync::mpsc::channel();
        let sessions: Vec<SessionRef> =
            (0..5000).map(|i| Arc::new(Recorder { sid: i.to_string(), frames: tx.clone() }) as SessionRef).collect();
        for (i, session) in sessions.iter().enumerate() {
            hub.add_session(Arc::clone(session));
            hub.subscribe_session(session, &format!("room {i}"), "chat");
        }
        // Of each table of sessions, and of the streams.
        let room = || {
            let mut room: Vec<usize> = hub.inner.sessions.iter().map(|shard| lock(&shard.0).capacity()).collect();
            room.push(read(&hub.inner.gates[0].shared.state).streams.capacity());
            room
        };
        let peak = room();
        assert!(peak[..SESSION_SHARDS].iter().sum::<usize>() >= 5000 && peak[SESSION_SHARDS] >= 5000, "{peak:?}");
        for session in &sessions {
            assert!(hub.remove_session(session));
        }
        assert!(room().iter().all(|n| *n <= 128), "{:?}", room());
        hub.shutdown();
    }

    /// D-248: every installed observer gets every transition, in order.
    #[test]
    fn deviation_d248_subscription_observers_compose() {
        let (hub, session) = hub_with_a_session();
        let (tx, rx) = std::sync::mpsc::channel();
        for observer in ["first", "second"] {
            let tx = tx.clone();
            hub.observe_subscriptions(move |stream, id, change| {
                tx.send((observer, stream.to_owned(), id.to_owned(), change)).unwrap();
            });
        }
        hub.subscribe_session(&session, "room", "chat");
        hub.remove_session(&session);
        let event = |observer, change| (observer, "room".to_owned(), "chat".to_owned(), change);
        assert_eq!(
            rx.try_iter().collect::<Vec<_>>(),
            vec![
                event("first", Transition::Occupied),
                event("second", Transition::Occupied),
                event("first", Transition::Vacated),
                event("second", Transition::Vacated),
            ]
        );
        hub.shutdown();
    }

    /// D-250: a count observer gets the new number after every change, and
    /// nothing for a subscription the session has already.
    #[test]
    fn deviation_d250_count_observers_get_every_change() {
        let (hub, first) = hub_with_a_session();
        let (tx, _rx) = std::sync::mpsc::channel();
        let second: SessionRef = Arc::new(Recorder { sid: "2".into(), frames: tx });
        hub.add_session(Arc::clone(&second));
        let (tx, rx) = std::sync::mpsc::channel();
        let counts = hub.observe_subscription_counts(move |stream, id, count| {
            tx.send((stream.to_owned(), id.to_owned(), count)).unwrap();
        });
        assert_eq!(hub.inner.gates.len(), counts.gates());
        let read = |stream: &str| {
            let mut found = Vec::new();
            counts.read_gate(counts.gate_of(stream), |gate| {
                found.extend(gate.iter().map(|(stream, id, count)| (stream.to_string(), id.to_owned(), count)));
            });
            found.sort();
            found
        };
        hub.subscribe_session(&first, "room", "chat");
        hub.subscribe_session(&first, "room", "chat");
        hub.subscribe_session(&second, "room", "chat");
        hub.subscribe_session(&second, "room", "other");
        assert_eq!([("room".into(), "chat".into(), 2), ("room".into(), "other".into(), 1)], *read("room"));
        hub.unsubscribe_session(&first, "room", "chat");
        hub.remove_session(&second);
        assert!(read("room").is_empty());
        let mut changes: Vec<_> = rx.try_iter().collect();
        // A departing session's subscriptions go in no particular order.
        changes[4..].sort();
        let change = |id: &str, count| ("room".to_owned(), id.to_owned(), count);
        assert_eq!(
            changes,
            [
                change("chat", 1),
                change("chat", 2),
                change("other", 1),
                change("chat", 1),
                change("chat", 0),
                change("other", 0)
            ]
        );
        hub.shutdown();
    }

    /// D-248: active streams are listed by name across gates, within the
    /// limit, with and without observers.
    #[test]
    fn deviation_d248_active_streams_are_sorted_bounded_and_counted() {
        for observed in [false, true] {
            let hub: Hub = Hub::new(4);
            if observed {
                hub.observe_subscriptions(|_, _, _| {});
            }
            let (tx, _rx) = std::sync::mpsc::channel();
            let sessions: Vec<SessionRef> = (0..2)
                .map(|i| {
                    let s: SessionRef = Arc::new(Recorder { sid: i.to_string(), frames: tx.clone() });
                    hub.add_session(Arc::clone(&s));
                    s
                })
                .collect();
            for i in (0..10).rev() {
                hub.subscribe_session(&sessions[0], &format!("room-{i}"), "chat");
            }
            hub.subscribe_session(&sessions[0], "room-1", "other");
            hub.subscribe_session(&sessions[1], "room-1", "chat");
            hub.subscribe_session(&sessions[1], "elsewhere", "chat");

            let (streams, total) = hub.active_streams(|s| s.starts_with("room-"), 3, |id| id == "other");
            let expected: Vec<_> = [("room-0", 1, false), ("room-1", 2, true), ("room-2", 1, false)]
                .map(|(stream, sessions, identifier_matches)| ActiveStream {
                    stream: stream.to_owned(),
                    sessions,
                    identifier_matches,
                })
                .into();
            assert_eq!((expected, 10), (streams, total));
            assert_eq!((11, 11), {
                let (streams, total) = hub.active_streams(|_| true, 100, |_| false);
                (streams.len(), total)
            });
            assert_eq!((Vec::new(), 0), hub.active_streams(|_| false, 100, |_| true));
            hub.shutdown();
        }
    }

    #[test]
    fn stream_identifier_count_tracks_only_the_requested_subscription() {
        let (hub, session) = hub_with_a_session();
        assert_eq!(0, hub.stream_identifier_count("room", "chat"));
        hub.subscribe_session(&session, "room", "other");
        hub.subscribe_session(&session, "elsewhere", "chat");
        assert_eq!(0, hub.stream_identifier_count("room", "chat"));
        hub.subscribe_session(&session, "room", "chat");
        assert_eq!(1, hub.stream_identifier_count("room", "chat"));
        hub.unsubscribe_session(&session, "room", "chat");
        assert_eq!(0, hub.stream_identifier_count("room", "chat"));
        assert_eq!(1, hub.stream_identifier_count("room", "other"));
        hub.shutdown();
    }

    #[test]
    fn matching_stream_counts_counts_each_matching_session_once() {
        let hub: Hub = Hub::new(4);
        let (tx, _rx) = std::sync::mpsc::channel();
        for sid in ["1", "2"] {
            let session: SessionRef = Arc::new(Recorder { sid: sid.into(), frames: tx.clone() });
            hub.add_session(session.clone());
            hub.subscribe_session(&session, "a", "a1");
            hub.subscribe_session(&session, "a", "a2");
            hub.subscribe_session(&session, "b", if sid == "1" { "b1" } else { "other" });
            hub.subscribe_session(&session, "c", "other");
            hub.subscribe_session(&session, "d", "d1");
        }
        let mut counts = hub.matching_stream_counts(
            |s| s != "d",
            |s| {
                assert_ne!("d", s);
                let prefix = s.to_owned();
                move |id: &str| id.starts_with(&prefix)
            },
        );
        counts.sort();
        assert_eq!(vec![("a".into(), 2), ("b".into(), 1)], counts);
        hub.shutdown();
    }

    /// Every subscription is delivered to, whether its identifiers are few
    /// enough to be compared or are looked up.
    #[test]
    fn broadcasts_reach_the_subscriptions_of_many_identifiers() {
        for identifiers in [1, SCANNED_GROUPS, SCANNED_GROUPS + 1, 3 * SCANNED_GROUPS] {
            let hub: Hub = Hub::new(1);
            let mut sent = Vec::new();
            for i in 0..identifiers + 2 {
                let (tx, frames) = std::sync::mpsc::channel();
                let session: SessionRef = Arc::new(Recorder { sid: i.to_string(), frames: tx });
                hub.add_session(Arc::clone(&session));
                // Two of them each, from another one on.
                let mut ids = [i % identifiers, (i + 1) % identifiers].map(|id| format!("c{id}")).to_vec();
                ids.sort();
                ids.dedup();
                ids.iter().for_each(|id| hub.subscribe_session(&session, "s", id));
                sent.push((ids, frames));
            }
            hub.broadcast("s", "1");
            for (ids, frames) in sent {
                let frame = || frames.recv_timeout(std::time::Duration::from_secs(5)).expect("a frame");
                let mut got: Vec<_> = ids.iter().map(|_| String::from_utf8(frame()).unwrap()).collect();
                got.sort();
                let want: Vec<_> = ids.iter().map(|id| format!(r#"{{"identifier":"{id}","message":1}}"#)).collect();
                assert_eq!(want, got, "{identifiers} identifiers");
            }
            hub.shutdown();
        }
    }

    /// Registers the session again once the next call has looked its entry up.
    fn register_again_during_the_next_call(hub: &Arc<Hub>, session: &SessionRef) {
        let (hub, session) = (Arc::clone(hub), Arc::clone(session));
        AFTER_LOOKUP.with(|hook| *hook.borrow_mut() = Some(Box::new(move || hub.add_session(session))));
    }

    /// A session registered again while it subscribes is subscribed: the
    /// subscription goes to the new entry. Before, it was dropped (logged as
    /// a subscription without registration).
    #[test]
    fn a_session_registered_again_while_it_subscribes_is_subscribed() {
        let (hub, session) = hub_with_a_session();
        register_again_during_the_next_call(&hub, &session);
        hub.subscribe_session(&session, "s", "c");
        assert_eq!(1, hub.streams_size());

        hub.remove_session(&session);
        assert_eq!(0, hub.streams_size());
        hub.shutdown();
    }

    /// A session registered again while it leaves a channel or a stream
    /// leaves it: the new entry, which took the subscriptions over, lets go
    /// of them. Before, the replaced entry's empty list was used: a channel's
    /// streams stayed subscribed, and a stream left stayed listed.
    #[test]
    fn a_session_registered_again_while_it_unsubscribes_leaves_its_streams() {
        let (hub, session) = hub_with_a_session();
        hub.subscribe_session(&session, "a", "c");
        hub.subscribe_session(&session, "b", "c");
        register_again_during_the_next_call(&hub, &session);
        hub.unsubscribe_session_from_channel(&session, "c");
        assert_eq!(0, hub.streams_size());

        hub.subscribe_session(&session, "a", "c");
        register_again_during_the_next_call(&hub, &session);
        hub.unsubscribe_session(&session, "a", "c");
        let info = hub.inner.info(&session).expect("registered");
        assert_eq!(0, lock(&info.streams).list.len(), "the stream left is not listed");
        hub.shutdown();
    }

    #[test]
    fn gate_index_is_fnv1a_64() {
        // FNV-1a 64 of "test" is 0xf9e6e6ef197c2b25.
        assert_eq!((0xf9e6_e6ef_197c_2b25u64 % 10) as usize, gate_index("test", 10));
        assert_eq!(0, gate_index("anything", 1));
    }

    struct Recorder {
        sid: String,
        frames: std::sync::mpsc::Sender<Vec<u8>>,
    }

    impl HubSession for Recorder {
        fn get_id(&self) -> String {
            self.sid.clone()
        }

        fn get_identifiers(&self) -> String {
            self.sid.clone()
        }

        fn send(&self, msg: &EncodedMessage) {
            let json = msg.to_json();
            assert!(!json.windows(5).any(|w| w == b"panic"), "session failure");
            let _ = self.frames.send(json);
        }

        fn disconnect_with_message(&self, msg: &EncodedMessage, _code: &str) {
            self.send(msg);
        }
    }

    /// D-013: a panic in `HubSession::send` does not stop the gate.
    #[test]
    fn deviation_d013_gate_survives_a_panicking_session() {
        let hub: Hub = Hub::new(1);
        let (tx, rx) = std::sync::mpsc::channel();
        let session: SessionRef = Arc::new(Recorder { sid: "1".into(), frames: tx });
        hub.add_session(Arc::clone(&session));
        hub.subscribe_session(&session, "s", "c");

        hub.broadcast("s", "\"panic\"");
        hub.broadcast("s", "\"ok\"");

        let frame = rx.recv_timeout(std::time::Duration::from_secs(5)).expect("delivered after the panic");
        assert_eq!(b"{\"identifier\":\"c\",\"message\":\"ok\"}".to_vec(), frame);
        hub.shutdown();
    }

    /// A gate started on a cancelled context ends its loop at once, as one
    /// whose context is cancelled later does. Before, the loop waited for a
    /// message until the gate was dropped.
    #[test]
    fn a_gate_started_on_a_cancelled_context_ends_its_loop() {
        let ctx = GateContext::new();
        ctx.cancel();
        let gate: Gate = Gate::new(&ctx);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        // The loop holds the gate's shared state until it ends.
        while Arc::strong_count(&gate.shared) > 1 {
            assert!(std::time::Instant::now() < deadline, "the gate's loop still runs");
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }

    /// Deviation D-077: sessions with the same id are registered, subscribed and
    /// unregistered independently.
    #[test]
    fn deviation_d077_sessions_with_the_same_id_are_independent() {
        let hub: Hub = Hub::new(1);
        let connect = || {
            let (tx, rx) = std::sync::mpsc::channel();
            let session: SessionRef = Arc::new(Recorder { sid: "1".into(), frames: tx });
            hub.add_session(Arc::clone(&session));
            (session, rx)
        };
        let next = |rx: &std::sync::mpsc::Receiver<Vec<u8>>| {
            String::from_utf8(rx.recv_timeout(std::time::Duration::from_secs(5)).expect("a frame")).unwrap()
        };

        let (a, a_frames) = connect();
        hub.subscribe_session(&a, "a", "c");
        let (b, b_frames) = connect();
        hub.subscribe_session(&a, "late", "c");
        hub.subscribe_session(&b, "b", "c");
        assert_eq!((2, 1, 3), (hub.size(), hub.uniq_size(), hub.streams_size()));

        hub.remove_session(&a);
        assert_eq!((1, 1, 1), (hub.size(), hub.uniq_size(), hub.streams_size()));
        assert!(hub.find_by_identifier("1").is_some_and(|s| Arc::ptr_eq(&s, &b)));
        hub.subscribe_session(&b, "later", "c");
        hub.broadcast("a", "1");
        hub.broadcast("later", "2");
        assert_eq!(r#"{"identifier":"c","message":2}"#, next(&b_frames));
        assert!(a_frames.try_recv().is_err());

        hub.remove_session(&b);
        assert_eq!((0, 0, 0), (hub.size(), hub.uniq_size(), hub.streams_size()));
        hub.shutdown();
    }

    /// A session whose identifiers change between registration and removal.
    struct Renamed(Mutex<&'static str>);

    impl HubSession for Renamed {
        fn get_id(&self) -> String {
            "1".into()
        }

        fn get_identifiers(&self) -> String {
            lock(&self.0).to_string()
        }

        fn send(&self, _msg: &EncodedMessage) {}

        fn disconnect_with_message(&self, _msg: &EncodedMessage, _code: &str) {}
    }

    /// A session is unregistered from the identifiers it was registered with.
    #[test]
    fn registration_remembers_the_identifiers() {
        let hub: Hub = Hub::new(1);
        let renamed = Arc::new(Renamed(Mutex::new("a")));
        let session: SessionRef = renamed.clone();
        hub.add_session(Arc::clone(&session));
        *lock(&renamed.0) = "b";
        hub.remove_session(&session);
        assert_eq!((0, 0), (hub.size(), hub.uniq_size()));

        // Registered again with other identifiers: only those are kept.
        hub.add_session(Arc::clone(&session));
        *lock(&renamed.0) = "c";
        hub.add_session(Arc::clone(&session));
        assert_eq!((1, 1), (hub.size(), hub.uniq_size()));
        assert!(hub.find_by_identifier("b").is_none());
        assert!(hub.find_by_identifier("c").is_some());
        hub.remove_session(&session);
        assert_eq!((0, 0), (hub.size(), hub.uniq_size()));
        hub.shutdown();
    }

    /// A session is found by its identifiers and its id together.
    #[test]
    fn a_session_is_found_by_its_identifiers_and_id() {
        let hub: Hub = Hub::new(1);
        let (frames, _) = std::sync::mpsc::channel();
        let two: SessionRef = Arc::new(Recorder { sid: "2".into(), frames });
        let one: SessionRef = Arc::new(Renamed(Mutex::new("2")));
        hub.add_session(Arc::clone(&two));
        hub.add_session(Arc::clone(&one));

        assert!(hub.find_session("2", "1").is_some_and(|s| Arc::ptr_eq(&s, &one)));
        assert!(hub.find_session("2", "2").is_some_and(|s| Arc::ptr_eq(&s, &two)));
        assert!(hub.find_session("2", "3").is_none());
        assert!(hub.find_session("1", "1").is_none());
        hub.shutdown();
    }

    /// What happens when the session is asked for its id, before it answers:
    /// given how often it was asked before.
    type Meanwhile = fn(&Arc<Hub>, &Arc<Asked>, usize);

    /// A session of the identifiers `account`.
    struct Asked {
        me: Weak<Asked>,
        hub: Weak<Hub>,
        id: Mutex<&'static str>,
        times: AtomicUsize,
        meanwhile: Meanwhile,
    }

    impl Asked {
        /// The session `id`, registered.
        fn register(hub: &Arc<Hub>, id: &'static str, meanwhile: Meanwhile) -> Arc<Self> {
            let asked = Arc::new_cyclic(|me| Self {
                me: Weak::clone(me),
                hub: Arc::downgrade(hub),
                id: Mutex::new(id),
                times: AtomicUsize::new(0),
                meanwhile,
            });
            hub.add_session(asked.clone());
            asked
        }

        fn rename(&self, id: &'static str) {
            *lock(&self.id) = id;
        }

        fn remove(self: &Arc<Self>, hub: &Hub) {
            let session: SessionRef = self.clone();
            assert!(hub.remove_session(&session));
        }

        fn is(&self, session: &SessionRef) -> bool {
            session_key(session) == self as *const Self as usize
        }
    }

    impl HubSession for Asked {
        fn get_id(&self) -> String {
            let times = self.times.fetch_add(1, Ordering::Relaxed);
            let (hub, me) = (self.hub.upgrade().unwrap(), self.me.upgrade().unwrap());
            (self.meanwhile)(&hub, &me, times);
            lock(&self.id).to_string()
        }

        fn get_identifiers(&self) -> String {
            "account".into()
        }

        fn send(&self, _msg: &EncodedMessage) {}

        fn disconnect_with_message(&self, _msg: &EncodedMessage, _code: &str) {}
    }

    /// Looks the session `new` up while `meanwhile` happens to the session
    /// `id`: whether that is found, and how often it was asked for its id.
    fn look_up_during(id: &'static str, meanwhile: Meanwhile) -> (bool, usize) {
        let hub: Arc<Hub> = Arc::new(Hub::new(1));
        let asked = Asked::register(&hub, id, meanwhile);
        let found = hub.find_session("account", "new");
        let times = asked.times.load(Ordering::Relaxed);
        assert!(found.as_ref().is_none_or(|found| asked.is(found)));
        hub.shutdown();
        (found.is_some(), times)
    }

    /// A session removed during the lookup that gets the id looked for only
    /// then never was the session of both.
    #[test]
    fn a_session_renamed_after_its_removal_is_not_found() {
        let renamed = look_up_during("old", |hub, asked, _| {
            asked.remove(hub);
            asked.rename("new");
        });
        assert_eq!((false, 1), renamed);
    }

    /// One that is registered with the id looked for is found, though it was
    /// not when the lookup began.
    #[test]
    fn a_session_registered_again_during_a_lookup_is_found() {
        let registered_again = look_up_during("old", |hub, asked, times| {
            if times == 0 {
                asked.remove(hub);
                asked.rename("new");
                hub.add_session(asked.clone());
            }
        });
        assert_eq!((true, 2), registered_again);
        assert_eq!((true, 1), look_up_during("old", |_, asked, _| asked.rename("new")), "renamed while registered");
    }

    /// A session registered again whenever it is asked for its id, without
    /// having left, has been registered all along: it is asked once.
    #[test]
    fn a_lookup_ends_though_the_session_is_registered_again_each_time() {
        let again: Meanwhile = |hub, asked, _| hub.add_session(asked.clone());
        assert_eq!((true, 1), look_up_during("new", again));
        assert_eq!((false, 1), look_up_during("old", again));
    }

    /// A session that leaves and comes back whenever it is asked for its id is
    /// not looked at for ever, and hides no other session.
    #[test]
    fn a_lookup_ends_though_sessions_come_and_go_each_time() {
        let come_and_go: Meanwhile = |hub, asked, _| {
            asked.remove(hub);
            hub.add_session(asked.clone());
        };
        assert_eq!((false, FIND_ATTEMPTS), look_up_during("new", come_and_go));
        assert_eq!((false, FIND_ATTEMPTS), look_up_during("old", come_and_go));

        // Whichever of them it meets before the one that stays, it asks each at
        // most once.
        let hub: Arc<Hub> = Arc::new(Hub::new(1));
        let coming: Vec<_> = (0..32).map(|_| Asked::register(&hub, "new", come_and_go)).collect();
        let stays = Asked::register(&hub, "new", |_, _, _| ());
        assert!(hub.find_session("account", "new").is_some_and(|found| stays.is(&found)));
        assert!(coming.iter().all(|asked| asked.times.load(Ordering::Relaxed) <= 1));
        hub.shutdown();
    }

    /// The session `new` leaves, or gets another id, during the lookup, but not
    /// before another `new` is registered: as there always was one, that is
    /// found.
    #[test]
    fn a_session_registered_before_another_leaves_is_found() {
        fn succeeded(hub: &Arc<Hub>, times: usize) {
            if times == 0 {
                Asked::register(hub, "new", |_, _, _| ());
            }
        }
        let changes: [Meanwhile; 3] = [
            |hub, asked, times| {
                succeeded(hub, times);
                asked.rename("old");
            },
            |hub, asked, times| {
                succeeded(hub, times);
                asked.remove(hub);
            },
            |hub, asked, times| {
                succeeded(hub, times);
                asked.remove(hub);
                asked.rename("old");
            },
        ];
        for (i, change) in changes.into_iter().enumerate() {
            let hub: Arc<Hub> = Arc::new(Hub::new(1));
            let first = Asked::register(&hub, "new", change);
            let found = hub.find_session("account", "new").unwrap_or_else(|| panic!("change {i}: none found"));
            assert!(!first.is(&found) && found.get_id() == "new", "change {i}");
            hub.shutdown();
        }
    }

    /// A transient registration that bridges a continuous match from a leaving
    /// session to an already-scanned session, then leaves before the pass ends,
    /// still causes a retry so the handed-off session is found.
    #[test]
    fn a_transient_registration_handoff_to_an_earlier_session_is_found() {
        struct Handoff {
            me: Weak<Self>,
            hub: Weak<Hub>,
            id: Mutex<&'static str>,
            first: Arc<Mutex<Option<Arc<Self>>>>,
        }

        impl HubSession for Handoff {
            fn get_id(&self) -> String {
                let mut first = lock(&self.first);
                if first.is_none() {
                    *first = self.me.upgrade();
                    return lock(&self.id).to_string();
                }
                let earlier = first.as_ref().unwrap().clone();
                if Arc::ptr_eq(&earlier, &self.me.upgrade().unwrap()) {
                    return lock(&self.id).to_string();
                }
                drop(first);

                let hub = self.hub.upgrade().unwrap();
                let transient = Asked::register(&hub, "new", |_, _, _| ());
                let me: SessionRef = self.me.upgrade().unwrap();
                assert!(hub.remove_session(&me));
                *lock(&earlier.id) = "new";
                transient.remove(&hub);
                "new".into()
            }

            fn get_identifiers(&self) -> String {
                "account".into()
            }

            fn send(&self, _msg: &EncodedMessage) {}

            fn disconnect_with_message(&self, _msg: &EncodedMessage, _code: &str) {}
        }

        for _ in 0..20 {
            let hub: Arc<Hub> = Arc::new(Hub::new(1));
            let first = Arc::new(Mutex::new(None));
            let make = || {
                let s = Arc::new_cyclic(|me| Handoff {
                    me: Weak::clone(me),
                    hub: Arc::downgrade(&hub),
                    id: Mutex::new("old"),
                    first: Arc::clone(&first),
                });
                hub.add_session(s.clone());
                s
            };
            let _a = make();
            let _b = make();
            let found = hub.find_session("account", "new").expect("handed-off session must be found");
            let earlier = lock(&first).as_ref().unwrap().clone();
            assert_eq!(session_key(&found), Arc::as_ptr(&earlier) as usize);
            hub.shutdown();
        }
    }

    /// A session registered again keeps its subscriptions, and they end when
    /// it is removed.
    #[test]
    fn a_session_registered_again_keeps_its_subscriptions_until_it_is_removed() {
        let hub: Hub = Hub::new(1);
        let (tx, rx) = std::sync::mpsc::channel();
        let session: SessionRef = Arc::new(Recorder { sid: "1".into(), frames: tx });
        hub.add_session(Arc::clone(&session));
        hub.subscribe_session(&session, "s", "c");
        hub.add_session(Arc::clone(&session));
        hub.broadcast("s", "1");
        let frame = rx.recv_timeout(std::time::Duration::from_secs(5)).expect("still subscribed");
        assert_eq!(br#"{"identifier":"c","message":1}"#.to_vec(), frame);

        hub.remove_session(&session);
        assert_eq!((0, 0, 0), (hub.size(), hub.uniq_size(), hub.streams_size()));
        hub.shutdown();
    }

    /// A session that subscribes to `s` under `c` from the first `get_id` call
    /// once armed (the hub calls it holding no lock, so it may call the hub).
    #[derive(Default)]
    struct Subscribing {
        hub: OnceLock<Weak<Hub>>,
        me: OnceLock<Weak<dyn HubSession>>,
        armed: AtomicBool,
    }

    impl HubSession for Subscribing {
        fn get_id(&self) -> String {
            if self.armed.swap(false, Ordering::SeqCst)
                && let (Some(hub), Some(me)) =
                    (self.hub.get().and_then(Weak::upgrade), self.me.get().and_then(Weak::upgrade))
            {
                hub.subscribe_session(&me, "s", "c");
            }
            "1".into()
        }

        fn get_identifiers(&self) -> String {
            "ids".into()
        }

        fn send(&self, _msg: &EncodedMessage) {}

        fn disconnect_with_message(&self, _msg: &EncodedMessage, _code: &str) {}
    }

    /// The session subscribes to a stream while an unsubscribe of the same
    /// stream runs: the subscription is either kept in full or removed in
    /// full, so removing the session leaves no stream behind.
    #[test]
    fn an_unsubscribe_meeting_a_subscribe_leaves_no_stream_behind() {
        let hub = Arc::new(Hub::new(1));
        let subscribing = Arc::new(Subscribing::default());
        let session: SessionRef = subscribing.clone();
        assert!(subscribing.hub.set(Arc::downgrade(&hub)).is_ok());
        assert!(subscribing.me.set(Arc::downgrade(&session)).is_ok());
        hub.add_session(Arc::clone(&session));
        subscribing.armed.store(true, Ordering::SeqCst);
        hub.unsubscribe_session(&session, "s", "c");
        subscribing.armed.store(false, Ordering::SeqCst);

        hub.remove_session(&session);
        assert_eq!((0, 0), (hub.size(), hub.streams_size()));
        hub.shutdown();
    }

    /// A session for remote disconnects: records the disconnect frame it gets
    /// (with its name), closes, and unregisters itself from the hub while it
    /// disconnects, as a node's session does.
    struct Connection {
        name: &'static str,
        sid: &'static str,
        identifiers: &'static str,
        closed: AtomicBool,
        panics: bool,
        frames: FrameSender,
        hub: Weak<Hub>,
        me: Weak<Connection>,
    }

    impl HubSession for Connection {
        fn get_id(&self) -> String {
            self.sid.to_owned()
        }

        fn get_identifiers(&self) -> String {
            self.identifiers.to_owned()
        }

        fn send(&self, msg: &EncodedMessage) {
            let _ = self.frames.send((self.name, msg.to_json()));
        }

        fn disconnect_with_message(&self, msg: &EncodedMessage, code: &str) {
            assert_eq!(common::REMOTE_DISCONNECT_REASON, code);
            assert!(!self.panics, "session failure");
            if let (Some(hub), Some(me)) = (self.hub.upgrade(), self.me.upgrade()) {
                let me: SessionRef = me;
                hub.remove_session(&me);
            }
            self.closed.store(true, Ordering::SeqCst);
            self.send(msg);
        }
    }

    /// A frame and the name of the session it was sent to.
    type Frame = (&'static str, Vec<u8>);
    type FrameSender = std::sync::mpsc::Sender<Frame>;
    type Frames = std::sync::mpsc::Receiver<Frame>;

    /// A hub (shared with its sessions) and the channel their frames arrive on.
    fn remote_hub() -> (Arc<Hub>, FrameSender, Frames) {
        let (tx, rx) = std::sync::mpsc::channel();
        (Arc::new(Hub::new(1)), tx, rx)
    }

    fn connection(
        hub: &Arc<Hub>,
        frames: &FrameSender,
        name: &'static str,
        sid: &'static str,
        identifiers: &'static str,
        panics: bool,
    ) -> Arc<Connection> {
        let conn = Arc::new_cyclic(|me| Connection {
            name,
            sid,
            identifiers,
            closed: AtomicBool::new(false),
            panics,
            frames: frames.clone(),
            hub: Arc::downgrade(hub),
            me: me.clone(),
        });
        let session: SessionRef = conn.clone();
        hub.add_session(Arc::clone(&session));
        hub.subscribe_session(&session, &format!("stream-{name}"), "c");
        conn
    }

    /// The names of the sessions that received `n` frames, sorted; every frame is
    /// the remote disconnect message.
    fn disconnected(frames: &Frames, n: usize, reconnect: bool) -> Vec<&'static str> {
        let want = format!(r#"{{"type":"disconnect","reason":"remote","reconnect":{reconnect}}}"#);
        let mut names: Vec<_> = (0..n)
            .map(|_| {
                let (name, frame) = frames.recv_timeout(std::time::Duration::from_secs(5)).expect("a disconnect frame");
                assert_eq!(want, String::from_utf8(frame).unwrap(), "frame of {name}");
                name
            })
            .collect();
        names.sort_unstable();
        names
    }

    /// A remote disconnect closes every session registered with the identifier
    /// (two of them), as in AnyCable 1.6.23; a session with other identifiers
    /// stays connected.
    /// Each session unregisters itself while it disconnects, so the hub's lock is
    /// not held then (the frames arrive within a deadline instead of deadlocking).
    #[test]
    fn remote_disconnect_closes_every_session_of_the_identifier() {
        let (hub, tx, frames) = remote_hub();
        let a = connection(&hub, &tx, "a", "1", "user-1", false);
        let b = connection(&hub, &tx, "b", "2", "user-1", false);
        let other = connection(&hub, &tx, "other", "3", "user-2", false);

        hub.remote_disconnect(RemoteDisconnectMessage { identifier: "user-1".into(), reconnect: true });

        assert_eq!(vec!["a", "b"], disconnected(&frames, 2, true));
        assert!(a.closed.load(Ordering::SeqCst) && b.closed.load(Ordering::SeqCst));
        assert!(!other.closed.load(Ordering::SeqCst));
        assert_eq!((1, 1, 1), (hub.size(), hub.uniq_size(), hub.streams_size()), "only the other session is left");

        // The other session is still registered and subscribed.
        hub.broadcast("stream-other", "1");
        let (name, frame) = frames.recv_timeout(std::time::Duration::from_secs(5)).expect("a broadcast");
        assert_eq!(("other", r#"{"identifier":"c","message":1}"#), (name, String::from_utf8(frame).unwrap().as_str()));
        assert!(frames.try_recv().is_err());
        hub.shutdown();
    }

    /// Three sessions of one identifier, two of which share a session id (D-077):
    /// each of them gets the same message and is closed.
    #[test]
    fn deviation_d077_three_sessions_of_one_identifier_are_closed() {
        let (hub, tx, frames) = remote_hub();
        let conns =
            [("a", "1"), ("b", "1"), ("c", "2")].map(|(name, sid)| connection(&hub, &tx, name, sid, "user-1", false));
        let other = connection(&hub, &tx, "other", "1", "user-2", false);
        assert_eq!(4, hub.size());

        hub.remote_disconnect(RemoteDisconnectMessage { identifier: "user-1".into(), reconnect: false });

        assert_eq!(vec!["a", "b", "c"], disconnected(&frames, 3, false));
        assert!(conns.iter().all(|c| c.closed.load(Ordering::SeqCst)));
        assert!(!other.closed.load(Ordering::SeqCst));
        assert_eq!(1, hub.size());
        assert!(hub.find_by_identifier("user-1").is_none());
        assert!(hub.find_by_identifier("user-2").is_some_and(|s| s.get_id() == "1"));
        assert!(frames.try_recv().is_err());
        hub.shutdown();
    }

    /// A remote disconnect for an identifier no session has changes nothing.
    #[test]
    fn remote_disconnect_of_an_unknown_identifier_is_a_no_op() {
        let (hub, tx, frames) = remote_hub();
        let a = connection(&hub, &tx, "a", "1", "user-1", false);

        for identifier in ["user-2", "user", ""] {
            hub.inner.disconnect_sessions(identifier, true, u64::MAX);
        }
        hub.remote_disconnect(RemoteDisconnectMessage { identifier: "user-2".into(), reconnect: true });

        assert!(frames.try_recv().is_err());
        assert!(!a.closed.load(Ordering::SeqCst));
        assert_eq!((1, 1, 1), (hub.size(), hub.uniq_size(), hub.streams_size()));
        hub.shutdown();
    }

    /// A session that panics while it disconnects does not keep the other
    /// sessions of the identifier connected (the pool task survives, D-009).
    #[test]
    fn deviation_d009_a_panicking_session_does_not_stop_the_others() {
        let (hub, tx, frames) = remote_hub();
        let failing = connection(&hub, &tx, "failing", "1", "user-1", true);
        let a = connection(&hub, &tx, "a", "2", "user-1", false);
        let b = connection(&hub, &tx, "b", "3", "user-1", false);

        hub.remote_disconnect(RemoteDisconnectMessage { identifier: "user-1".into(), reconnect: true });

        assert_eq!(vec!["a", "b"], disconnected(&frames, 2, true));
        assert!(a.closed.load(Ordering::SeqCst) && b.closed.load(Ordering::SeqCst));
        assert!(!failing.closed.load(Ordering::SeqCst));
        assert_eq!(1, hub.size(), "the failing session is still registered");
        hub.shutdown();
    }

    /// A remote disconnect whose pool task got no worker, as its thread
    /// could not be started, is run once a retry starts one, [`SPAWN_RETRY`]
    /// after the failed start: it does not wait for the next remote
    /// disconnect.
    #[test]
    fn deviation_d203_a_remote_disconnect_left_without_a_worker_is_run_on_a_retry() {
        let (hub, tx, frames) = remote_hub();
        let a = connection(&hub, &tx, "a", "1", "user-1", false);
        hub.inner.pool.fail_spawns(1);

        let started = std::time::Instant::now();
        hub.remote_disconnect(RemoteDisconnectMessage { identifier: "user-1".into(), reconnect: true });
        let took = started.elapsed();

        assert!(took >= SPAWN_RETRY, "retried after {took:?}");
        assert_eq!(vec!["a"], disconnected(&frames, 1, true));
        assert!(a.closed.load(Ordering::SeqCst));
        hub.shutdown();
    }

    /// While no pool thread can start, only the command that finds the
    /// queue empty waits for a retry: later ones, and a command already
    /// queued, do not wait. Once [`SPAWN_RETRY`] has passed since the last
    /// failed start, a repeated command that finds a thread can start again
    /// runs the queue.
    #[test]
    fn deviation_d203_only_the_first_queued_remote_disconnect_waits_for_a_retry() {
        let (hub, tx, frames) = remote_hub();
        let a = connection(&hub, &tx, "a", "1", "user-1", false);
        // Distinct identifiers, so each later call queues a new command.
        let others: Vec<_> = (2..32)
            .map(|i| {
                let leak = |s: String| -> &'static str { s.leak() };
                connection(&hub, &tx, leak(format!("s{i}")), leak(i.to_string()), leak(format!("user-{i}")), false)
            })
            .collect();
        hub.inner.pool.fail_spawns(usize::MAX);
        let disconnect = |identifier: &str| {
            hub.remote_disconnect(RemoteDisconnectMessage { identifier: identifier.into(), reconnect: true })
        };

        disconnect("user-1");
        let started = std::time::Instant::now();
        (2..32).for_each(|i| disconnect(&format!("user-{i}")));
        let took = started.elapsed();
        assert!(took < std::time::Duration::from_secs(2), "30 later calls took {took:?}");
        assert!(!a.closed.load(Ordering::SeqCst), "no thread started");
        assert!(others.iter().all(|s| !s.closed.load(Ordering::SeqCst)), "no thread started");

        hub.inner.pool.fail_spawns(0);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while frames.recv_timeout(SPAWN_RETRY).is_err() {
            assert!(std::time::Instant::now() < deadline, "no thread started");
            disconnect("user-1");
        }
        assert_eq!(30, disconnected(&frames, 30, true).len());
        hub.shutdown();
    }

    /// A remote disconnect carried out late ends the sessions registered when
    /// it was asked for (the last time, when it waited already), and not one
    /// that connected since. A session registered again meanwhile is ended.
    #[test]
    fn deviation_d251_a_late_remote_disconnect_spares_the_sessions_that_came_after_it() {
        let (hub, tx, frames) = remote_hub();
        hub.inner.pool.fail_spawns(usize::MAX);
        let disconnect =
            || hub.remote_disconnect(RemoteDisconnectMessage { identifier: "user-1".into(), reconnect: true });

        let first = connection(&hub, &tx, "first", "1", "user-1", false);
        disconnect();
        let second = connection(&hub, &tx, "second", "2", "user-1", false);
        disconnect();
        let third = connection(&hub, &tx, "third", "3", "user-1", false);
        hub.add_session(first.clone());
        assert!(frames.try_recv().is_err(), "nothing ran yet");

        hub.inner.disconnect_queued();
        assert_eq!(vec!["first", "second"], disconnected(&frames, 2, true));
        assert!(second.closed.load(Ordering::SeqCst) && !third.closed.load(Ordering::SeqCst));
        assert!(frames.try_recv().is_err());

        disconnect();
        hub.inner.disconnect_queued();
        assert_eq!(vec!["third"], disconnected(&frames, 1, true));
        hub.shutdown();
    }

    /// A hub dropped after its shutdown, with remote disconnects queued for
    /// a pool that has no worker (none could start), is freed.
    #[test]
    fn deviation_d203_a_hub_with_queued_remote_disconnects_is_freed() {
        let (hub, tx, _frames) = remote_hub();
        let _a = connection(&hub, &tx, "a", "1", "user-1", false);
        hub.inner.pool.fail_spawns(usize::MAX);
        hub.remote_disconnect(RemoteDisconnectMessage { identifier: "user-1".into(), reconnect: true });
        let inner = Arc::downgrade(&hub.inner);
        hub.shutdown();
        drop(hub);
        assert!(inner.upgrade().is_none(), "the hub is still held");
    }

    /// A queued remote disconnect leaves the queue once the last session of
    /// its identifier leaves the hub: while the pool has no worker, sessions
    /// that come, are disconnected remotely and go leave nothing queued.
    #[test]
    fn deviation_d203_a_queued_remote_disconnect_leaves_with_the_last_session_of_its_identifier() {
        let hub: Arc<Hub> = Arc::new(Hub::new(1));
        hub.inner.pool.fail_spawns(usize::MAX);
        let session = |identifiers: &str| -> SessionRef {
            Arc::new(StalledSession { identifiers: identifiers.into(), stalled: Default::default() })
        };
        let kept = session("kept");
        hub.add_session(kept.clone());
        hub.remote_disconnect(RemoteDisconnectMessage { identifier: "kept".into(), reconnect: true });
        for i in 0..200 {
            let (first, second) = (session(&format!("user-{i}")), session(&format!("user-{i}")));
            hub.add_session(first.clone());
            hub.add_session(second.clone());
            hub.remote_disconnect(RemoteDisconnectMessage { identifier: format!("user-{i}"), reconnect: i % 2 == 0 });
            hub.remove_session(&first);
            assert_eq!(2, queued_disconnects(&hub).0, "a session of the identifier is left");
            hub.remove_session(&second);
        }
        let (queued, entries) = queued_disconnects(&hub);
        assert_eq!(1, queued, "only the identifier with a session");
        assert!(entries <= 2 * queued + DisconnectQueue::KEPT_CAPACITY, "{entries} entries for {queued} queued");
        hub.remove_session(&kept);
        assert_eq!(0, queued_disconnects(&hub).0, "no identifier has a session");
        hub.shutdown();
    }

    /// The queue's commands leave with their identifiers' last sessions
    /// after a worker took another one, and after another identifier's
    /// commands left.
    #[test]
    fn deviation_d203_queued_remote_disconnects_leave_after_others_were_taken_or_dropped() {
        let hub: Hub = Hub::new(1);
        hub.inner.pool.fail_spawns(usize::MAX);
        let sessions: Vec<SessionRef> = ["x", "y", "z"]
            .into_iter()
            .map(|identifiers| -> SessionRef {
                Arc::new(StalledSession { identifiers: identifiers.into(), stalled: Default::default() })
            })
            .collect();
        for session in &sessions {
            hub.add_session(Arc::clone(session));
            hub.remote_disconnect(RemoteDisconnectMessage { identifier: session.get_identifiers(), reconnect: true });
        }
        assert_eq!(Some((Arc::from("x"), true)), hub.inner.disconnects.pop().map(|(x, _)| x), "as a worker takes it");
        hub.remove_session(&sessions[1]);
        assert_eq!(1, queued_disconnects(&hub).0, "z's command waits");
        hub.remove_session(&sessions[2]);
        assert_eq!(0, queued_disconnects(&hub).0);
        hub.shutdown();
    }

    /// A queued remote disconnect whose own start failed, a moment after
    /// another failed start, so that it did not wait for a retry, is run
    /// once the next session registration, removal or remote disconnect
    /// finds that a worker can start, [`SPAWN_RETRY`] after the failed start.
    #[test]
    fn deviation_d203_a_queued_remote_disconnect_left_without_a_worker_is_run_on_later_hub_calls() {
        let stalled = |identifiers: &str| -> SessionRef {
            Arc::new(StalledSession { identifiers: identifiers.into(), stalled: Default::default() })
        };
        // Each call takes a session registered before the commands queued.
        type Trigger = fn(&Hub, &mut Vec<SessionRef>, &dyn Fn(&str) -> SessionRef);
        let triggers: [(&str, Trigger); 3] = [
            ("a registration", |hub, _, stalled| hub.add_session(stalled("user-3"))),
            ("a removal", |hub, spare, _| {
                hub.remove_session(&spare.pop().expect("a spare session"));
            }),
            ("a remote disconnect", |hub, _, _| {
                hub.remote_disconnect(RemoteDisconnectMessage { identifier: "nobody".into(), reconnect: true })
            }),
        ];
        for (trigger, call) in triggers {
            // A pause past `SPAWN_RETRY` before `b`'s command makes it wait for
            // a retry, which starts a worker: then the scenario is set up again.
            let (hub, mut spare, frames) = (1..=5)
                .find_map(|_| {
                    let (hub, tx, frames) = remote_hub();
                    let spare: Vec<SessionRef> = (0..1000).map(|_| stalled("spare")).collect();
                    spare.iter().for_each(|s| hub.add_session(Arc::clone(s)));
                    hub.inner.pool.fail_spawns(3);
                    let a: SessionRef = connection(&hub, &tx, "a", "1", "user-1", false);
                    // Waits for a retry, which fails too (two failed starts).
                    hub.remote_disconnect(RemoteDisconnectMessage { identifier: "user-1".into(), reconnect: true });
                    hub.remove_session(&a);
                    let _b = connection(&hub, &tx, "b", "2", "user-2", false);
                    // Its own start fails (the third), and it does not wait.
                    hub.remote_disconnect(RemoteDisconnectMessage { identifier: "user-2".into(), reconnect: true });
                    let left_without_worker = queued_disconnects(&hub).0 == 1;
                    left_without_worker.then_some((hub, spare, frames))
                })
                .expect("a command left without a worker");

            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            loop {
                call(&hub, &mut spare, &stalled);
                if let Ok((name, _)) = frames.recv_timeout(SPAWN_RETRY / 10) {
                    assert_eq!("b", name, "{trigger}");
                    break;
                }
                assert!(std::time::Instant::now() < deadline, "not run on {trigger}");
            }
            hub.shutdown();
        }
    }

    /// The retry that session registrations and removals make for a queued
    /// remote disconnect left without a worker never waits: while no thread
    /// can start, they return at once.
    #[test]
    fn deviation_d203_hub_calls_do_not_wait_for_a_retry() {
        let hub: Hub = Hub::new(1);
        hub.inner.pool.fail_spawns(usize::MAX);
        let session = |identifiers: &str| -> SessionRef {
            Arc::new(StalledSession { identifiers: identifiers.into(), stalled: Default::default() })
        };
        hub.add_session(session("queued"));
        hub.remote_disconnect(RemoteDisconnectMessage { identifier: "queued".into(), reconnect: true });
        assert_eq!(1, queued_disconnects(&hub).0, "left without a worker");

        // The quickest of several, so that one pause of the thread does not count.
        let quickest = (0..10)
            .map(|_| {
                let other = session("other");
                let started = std::time::Instant::now();
                hub.add_session(Arc::clone(&other));
                hub.remove_session(&other);
                started.elapsed()
            })
            .min()
            .expect("timed calls");
        assert!(quickest < std::time::Duration::from_millis(20), "a registration and removal took {quickest:?}");
        assert_eq!(1, queued_disconnects(&hub).0, "still without a worker");
        hub.shutdown();
    }

    /// A session registered again under other identifiers takes the queued
    /// remote disconnects of its old ones with it, once no session has them.
    #[test]
    fn deviation_d203_a_session_registered_again_under_other_identifiers_leaves_no_disconnect_queued() {
        let hub: Hub = Hub::new(1);
        hub.inner.pool.fail_spawns(usize::MAX);
        let renamed = Arc::new(Renamed(Mutex::new("old")));
        let session: SessionRef = renamed.clone();
        hub.add_session(Arc::clone(&session));
        hub.remote_disconnect(RemoteDisconnectMessage { identifier: "old".into(), reconnect: true });
        assert_eq!(1, queued_disconnects(&hub).0);

        *lock(&renamed.0) = "new";
        hub.add_session(Arc::clone(&session));
        assert_eq!(0, queued_disconnects(&hub).0, "no session has the old identifiers");
        hub.shutdown();
    }

    /// While no pool thread can start, a queue emptied by departing sessions
    /// does not make the next command wait for a retry again: only a command
    /// that finds the queue empty with no failed start within the last
    /// [`SPAWN_RETRY`] waits.
    #[test]
    fn deviation_d203_a_queue_emptied_by_departing_sessions_does_not_make_the_next_command_wait() {
        let hub: Hub = Hub::new(1);
        hub.inner.pool.fail_spawns(usize::MAX);
        let session = |i: usize| -> SessionRef {
            Arc::new(StalledSession { identifiers: format!("user-{i}"), stalled: Default::default() })
        };
        // How long a remote disconnect of a newly registered session takes.
        let disconnect = |session: &SessionRef| {
            hub.add_session(Arc::clone(session));
            let started = std::time::Instant::now();
            hub.remote_disconnect(RemoteDisconnectMessage { identifier: session.get_identifiers(), reconnect: true });
            started.elapsed()
        };

        let first = session(0);
        let took = disconnect(&first);
        assert!(took >= SPAWN_RETRY, "the first command waits for a retry, took {took:?}");
        hub.remove_session(&first);

        // A pause past `SPAWN_RETRY` between two calls makes the next one wait
        // again, rightly: the one after it does not.
        let waits: Vec<_> = (1..=10)
            .map(session)
            .map(|next| {
                assert_eq!(0, queued_disconnects(&hub).0, "the last session took its command along");
                let took = disconnect(&next);
                hub.remove_session(&next);
                took
            })
            .take_while(|took| *took >= SPAWN_RETRY / 2)
            .collect();
        assert!(waits.len() < 10, "every command after an emptied queue waited: {waits:?}");
        hub.shutdown();
    }

    /// Commands queued, and entries the queue holds.
    fn queued_disconnects(hub: &Hub) -> (usize, usize) {
        let queue = lock(&hub.inner.disconnects.queue);
        (queue.queued.len(), queue.order.len())
    }

    /// The queue of remote disconnects holds each command once while it
    /// waits, in arrival order, and gives back a backlog's memory once it
    /// is empty.
    #[test]
    fn deviation_d203_queued_remote_disconnects_are_kept_once() {
        let command = |identifier: &str, reconnect| (Arc::<str>::from(identifier), reconnect);
        let mut queue = DisconnectQueue::default();
        assert!(queue.push(command("a", true), 0));
        assert!(!queue.push(command("a", true), 0), "already waiting");
        assert!(queue.push(command("a", false), 0));
        assert!(queue.push(command("b", true), 0));
        assert!(!queue.push(command("a", true), 7), "already waiting, for later sessions too");
        assert_eq!(Some((command("a", true), 7)), queue.pop());
        assert!(queue.push(command("a", true), 0), "taken already, so waiting again");
        queue.remove(&"b".into());
        assert!(queue.push(command("b", true), 0), "dropped, so queued again, last");
        let rest: Vec<_> = std::iter::from_fn(|| queue.pop()).map(|(command, _)| command).collect();
        assert_eq!(vec![command("a", false), command("a", true), command("b", true)], rest);

        (0..1000).for_each(|i| assert!(queue.push(command(&i.to_string(), true), 0)));
        while queue.pop().is_some() {}
        assert!(queue.order.capacity() <= 2 * DisconnectQueue::KEPT_CAPACITY, "{}", queue.order.capacity());
        assert!(queue.queued.capacity() <= 2 * DisconnectQueue::KEPT_CAPACITY, "{}", queue.queued.capacity());

        // Identifiers that come and go leave no entries behind.
        assert!(queue.push(command("kept", true), 0));
        for i in 0..1000 {
            let identifier: Arc<str> = i.to_string().into();
            assert!(queue.push((Arc::clone(&identifier), true), 0));
            queue.remove(&identifier);
        }
        assert!(queue.order.len() <= 1 + DisconnectQueue::KEPT_CAPACITY, "{}", queue.order.len());
        assert_eq!(Some((command("kept", true), 0)), queue.pop());
        assert_eq!(None, queue.pop());
    }

    /// Sessions whose disconnects wait until the test lets them go, as a
    /// node's sessions do while the broker does not answer; it counts the
    /// disconnects that returned.
    #[derive(Default)]
    struct Stalled {
        /// Whether disconnects may return, and how many have.
        state: Mutex<(bool, usize)>,
        changed: Condvar,
    }

    impl Stalled {
        fn open(&self) {
            lock(&self.state).0 = true;
            self.changed.notify_all();
        }

        /// Whether `n` disconnects have returned within 10 s.
        fn wait_disconnected(&self, n: usize) -> bool {
            let st = lock(&self.state);
            let deadline = std::time::Duration::from_secs(10);
            let (st, _) = self.changed.wait_timeout_while(st, deadline, |(_, done)| *done < n).unwrap();
            st.1 >= n
        }
    }

    struct StalledSession {
        identifiers: String,
        stalled: Arc<Stalled>,
    }

    impl HubSession for StalledSession {
        fn get_id(&self) -> String {
            self.identifiers.clone()
        }

        fn get_identifiers(&self) -> String {
            self.identifiers.clone()
        }

        fn send(&self, _msg: &EncodedMessage) {}

        fn disconnect_with_message(&self, _msg: &EncodedMessage, _code: &str) {
            let st = lock(&self.stalled.state);
            let limit = std::time::Duration::from_secs(30);
            let (mut st, _) = self.stalled.changed.wait_timeout_while(st, limit, |(open, _)| !*open).unwrap();
            st.1 += 1;
            self.stalled.changed.notify_all();
        }
    }

    /// Remote disconnects whose sessions take long to disconnect hold up
    /// neither their caller (a pub/sub reader) nor the broadcasts it hands
    /// over next: with more of them than the remote-commands pool has
    /// workers and queue room, every call returns while the disconnects
    /// wait, and a broadcast after them is delivered meanwhile. Every session
    /// is disconnected once the disconnects can go on (D-203).
    #[test]
    fn deviation_d203_remote_disconnects_past_the_pool_hold_up_neither_the_caller_nor_broadcasts() {
        let n = REMOTE_COMMANDS_POOL_SIZE + REMOTE_COMMANDS_POOL_SIZE / 2 + 16;
        let (hub, tx, frames) = remote_hub();
        let stalled = Arc::new(Stalled::default());
        for i in 0..n {
            let session: SessionRef =
                Arc::new(StalledSession { identifiers: format!("user-{i}"), stalled: stalled.clone() });
            hub.add_session(session);
        }
        let _listener = connection(&hub, &tx, "listener", "l", "listener", false);

        let (returned, calls) = std::sync::mpsc::channel();
        let caller = Arc::clone(&hub);
        std::thread::spawn(move || {
            for i in 0..n {
                caller.remote_disconnect(RemoteDisconnectMessage { identifier: format!("user-{i}"), reconnect: true });
            }
            caller.broadcast("stream-listener", "1");
            let _ = returned.send(());
        });
        let deadline = std::time::Duration::from_secs(5);
        let (calls, delivery) = (calls.recv_timeout(deadline), frames.recv_timeout(deadline));
        stalled.open();
        assert!(calls.is_ok(), "the caller waited for the disconnects");
        assert_eq!(Ok(("listener", br#"{"identifier":"c","message":1}"#.to_vec())), delivery);
        assert!(stalled.wait_disconnected(n), "every session is disconnected");
        hub.shutdown();
    }

    /// As many broadcasters as the runtime has workers wait for room in a
    /// full gate queue: other tasks of the runtime still run meanwhile, and
    /// the waiting broadcasts are delivered once the gate catches up.
    #[test]
    fn broadcasters_waiting_for_a_full_gate_leave_the_runtime_to_other_tasks() {
        let held = held_hub();
        let hub = Arc::clone(&held.0);
        assert_waiting_publishers_leave_the_runtime(2, held, move |msg| hub.broadcast_message(msg));
    }

    /// Callers that are not a multi-threaded runtime's workers (a plain
    /// thread, a current-thread runtime, a thread that only entered a
    /// multi-threaded runtime) wait for room in a full gate queue too, and
    /// are delivered once it has room.
    #[test]
    fn other_callers_wait_for_a_full_gate_queue() {
        let (hub, held, frames) = held_hub();
        let entered_rt = two_worker_runtime();
        let callers = [
            std::thread::spawn({
                let hub = Arc::clone(&hub);
                move || hub.broadcast("s", "\"plain\"")
            }),
            std::thread::spawn({
                let hub = Arc::clone(&hub);
                move || {
                    let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
                    rt.block_on(async { hub.broadcast("s", "\"current\"") });
                }
            }),
            std::thread::spawn({
                let (hub, handle) = (Arc::clone(&hub), entered_rt.handle().clone());
                move || {
                    let _entered = handle.enter();
                    hub.broadcast("s", "\"entered\"");
                }
            }),
        ];
        std::thread::sleep(std::time::Duration::from_millis(100));
        assert!(callers.iter().all(|c| !c.is_finished()), "a broadcast went past a full queue");

        held.open();
        for caller in callers {
            caller.join().expect("no caller panics");
        }
        let mut late = deliveries_after_the_full_queue(&frames, 3);
        late.sort();
        assert_eq!(vec!["\"current\"", "\"entered\"", "\"plain\""], late);
        hub.shutdown();
    }

    /// Each broadcaster's messages reach the stream in the order it sent
    /// them, while it waits for room in a full gate queue on a runtime worker.
    #[test]
    fn a_broadcasters_messages_keep_their_order_through_a_full_gate_queue() {
        const EACH: usize = 300;
        let (hub, held, frames) = held_hub();
        let rt = two_worker_runtime();
        let started = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let senders: Vec<_> = ["a", "b"]
            .into_iter()
            .map(|name| {
                let (hub, started) = (Arc::clone(&hub), Arc::clone(&started));
                rt.spawn(async move {
                    started.fetch_add(1, Ordering::SeqCst);
                    for i in 0..EACH {
                        hub.broadcast("s", &format!("\"{name}{i}\""));
                    }
                })
            })
            .collect();
        wait_until("both broadcasters run", || started.load(Ordering::SeqCst) == 2);
        held.open();
        for task in senders {
            rt.block_on(task).expect("the broadcaster finishes");
        }

        let late = deliveries_after_the_full_queue(&frames, 2 * EACH);
        for name in ["a", "b"] {
            let sent: Vec<String> = (0..EACH).map(|i| format!("\"{name}{i}\"")).collect();
            let got: Vec<String> = late.iter().filter(|m| m.starts_with(&format!("\"{name}"))).cloned().collect();
            assert_eq!(sent, got, "the order of {name}'s messages");
        }
    }

    /// A session that takes whispers on the (identifier, stream) pairs it
    /// lists; its frames reach the test with its id.
    struct Listener {
        sid: &'static str,
        whispers: &'static [(&'static str, &'static str)],
        frames: std::sync::mpsc::Sender<(&'static str, String)>,
    }

    impl HubSession for Listener {
        fn get_id(&self) -> String {
            self.sid.to_owned()
        }

        fn get_identifiers(&self) -> String {
            self.sid.to_owned()
        }

        fn send(&self, msg: &EncodedMessage) {
            let _ = self.frames.send((self.sid, String::from_utf8(msg.to_json()).unwrap()));
        }

        fn disconnect_with_message(&self, _msg: &EncodedMessage, _code: &str) {}

        fn whispers_to(&self, identifier: &str, stream: &str) -> bool {
            self.whispers.contains(&(identifier, stream))
        }
    }

    /// A whisper reaches the subscriptions that take whispers on its stream,
    /// under each of their identifiers, but not the sender nor a subscription
    /// of the stream without whispers (or with whispers on another stream).
    /// A broadcast afterwards reaches everyone, in order after the whisper.
    #[test]
    fn a_whisper_reaches_only_the_subscriptions_that_take_whispers_on_its_stream() {
        let hub: Hub = Hub::new(1);
        let (tx, rx) = std::sync::mpsc::channel();
        let subscribe = |sid, whispers, identifier| {
            let session: SessionRef = Arc::new(Listener { sid, whispers, frames: tx.clone() });
            hub.add_session(Arc::clone(&session));
            hub.subscribe_session(&session, "s", identifier);
        };
        subscribe("sender", &[("a", "s")], "a");
        subscribe("peer", &[("a", "s")], "a");
        subscribe("other-identifier", &[("b", "s")], "b");
        subscribe("no-whispers", &[], "a");
        subscribe("whispers-elsewhere", &[("a", "t")], "a");

        let meta = common::StreamMessageMetadata {
            exclude_socket: "sender".into(),
            transient: true,
            whisper: true,
            ..Default::default()
        };
        hub.broadcast_message(StreamMessage {
            stream: "s".into(),
            data: "\"psst\"".into(),
            meta: Some(meta),
            ..Default::default()
        });
        hub.broadcast("s", "\"marker\"");

        let mut got: std::collections::BTreeMap<&str, Vec<String>> = std::collections::BTreeMap::new();
        for _ in 0..7 {
            let (sid, frame) = rx.recv_timeout(std::time::Duration::from_secs(5)).expect("a frame");
            got.entry(sid).or_default().push(frame);
        }
        let frames = |id: &str, texts: &[&str]| -> Vec<String> {
            texts.iter().map(|text| format!(r#"{{"identifier":"{id}","message":"{text}"}}"#)).collect()
        };
        let want = std::collections::BTreeMap::from([
            ("no-whispers", frames("a", &["marker"])),
            ("other-identifier", frames("b", &["psst", "marker"])),
            ("peer", frames("a", &["psst", "marker"])),
            ("sender", frames("a", &["marker"])),
            ("whispers-elsewhere", frames("a", &["marker"])),
        ]);
        assert_eq!(want, got);
        assert!(rx.try_recv().is_err());
        hub.shutdown();
    }

    #[test]
    fn cached_message_encodes_once_per_encoder() {
        let msg = build_message(&StreamMessage { stream: "s".into(), data: "1".into(), ..Default::default() }, "c");
        let calls = std::cell::Cell::new(0);
        let encode = |m: &common::EncodedMessage| {
            calls.set(calls.get() + 1);
            Ok(Some(crate::encoders::SentFrame::text(m.to_json())))
        };
        let a = msg.fetch("json", encode).expect("frame");
        let b = msg.fetch("json", encode).expect("frame");
        assert!(Arc::ptr_eq(&a, &b));
        let _ = msg.fetch("other", encode).expect("frame");
        let _ = msg.fetch("other", encode).expect("frame");
        assert_eq!(2, calls.get());
        assert_eq!(b"{\"identifier\":\"c\",\"message\":1}".to_vec(), a.payload);
    }

    #[test]
    fn repeated_unsubscribe_all_and_resubscribe_does_not_duplicate_bookkeeping() {
        let hub: Hub = Hub::new(1);
        let (tx, _rx) = std::sync::mpsc::channel();
        let session: SessionRef = Arc::new(Listener { sid: "s1", whispers: &[], frames: tx });
        hub.add_session(Arc::clone(&session));

        let stream: Arc<str> = Arc::from("room");
        let channel: Arc<str> = Arc::from("chat");
        for _ in 0..4 {
            assert!(hub.subscribe_session_shared(&session, &stream, &channel).is_some());
            hub.unsubscribe_session_from_all_channels(&session);
            assert_eq!(0, hub.streams_size());
        }
        let info = hub.inner.info(&session).expect("registered");
        let streams = lock(&info.streams);
        assert_eq!(1, streams.list.len(), "retained bookkeeping must not duplicate pairs");
        drop(streams);
        hub.shutdown();
    }
}
