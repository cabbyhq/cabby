//! Delivers what a server's clients missed while its pub/sub connection was
//! down (deviation D-146).
//!
//! A multi-node subscriber hands every stream message to the node through a
//! [`CatchUp`], which remembers, for each stream with subscribers on this
//! server, the epoch and the highest offset it handed over. When the
//! connection is lost ([`CatchUp::lost`]), those streams start holding their
//! live messages. Once the connection is back and every stream is subscribed
//! again ([`CatchUp::restored`]), each held stream is read from the broker
//! from its position, and what was read is handed over, followed by the held
//! messages that the read did not contain, in that order and under the
//! stream's lock: every message once. The read is in offset order; the held
//! messages go in the order they arrived, as live ones do: in offset order
//! when the broker and pub/sub order a stream's messages across servers, and
//! otherwise each server's messages in offset order (D-144). A held message
//! is dropped only when the read delivered it: one below the position is
//! still handed over (another server's message that arrived after a higher
//! offset). The missed messages reach clients as ordinary live messages.
//! A whisper from another server, which arrives as a remote command
//! (D-155), takes the live path of its stream too.
//!
//! A loss before a stream is caught up sends it back to waiting: it keeps
//! the messages it holds, what a read made before the loss returns is
//! dropped, and the stream is read again from its position once the
//! connection is back. A restore reported for a connection that was lost
//! since ([`CatchUp::generation`]) is ignored.
//!
//! Holding the live messages is what makes this work: a message that arrives
//! after the resubscription is also in a read made after it, and handing it
//! over first would move the position past the messages the read still has to
//! deliver. Reading starts only once the subscriptions are active, so nothing
//! falls between the read and the live messages.
//!
//! The reads need a broker whose history all servers share
//! ([`Handler::shared_history`]); without one (the memory and SQLite brokers,
//! where each server keeps only its own history) nothing is tracked, held or
//! read.
//!
//! A stream that has had no message here has no position. It takes one from
//! the broker ([`Broker::stream_positions`]: its epoch and newest offset, no
//! message read) once it has kept a subscriber on this server for
//! [`SEED_DELAY`], so that a stream that is quiet until the connection drops
//! is caught up too. Seeds are cheap and never urgent: one thread asks for
//! the due streams in batches of up to [`SEED_BATCH`] (one request at a time,
//! so at most one of the broker's connections), a stream that got a message
//! or lost its subscribers meanwhile is not asked for, a stream asked for is
//! not asked for again within [`SEED_COOLDOWN`] (a page that subscribes and
//! leaves again and again), and at most [`SEED_QUEUE_LIMIT`] streams wait
//! (others are counted and not caught up unless they get a message). A
//! request that fails is made again for the streams it asked for, together,
//! after a growing wait, up to [`SEED_TRIES`] requests (then one warning, at
//! most once a minute). A broker without such a request tells nothing, and
//! only streams that got a message are caught up. When the connection comes
//! back, one warning counts the subscribed streams that had no position and
//! so were not caught up.
//!
//! A held or live copy of a message a read already delivered (a publication
//! that was queued while the connection was down and sent late) is dropped:
//! a stream remembers the offsets its last [`RECOVERED_KEPT`] reads
//! delivered. A message is known by its epoch and offset, so dropping a copy
//! never drops another message.
//!
//! [`READERS`] threads read, one stream at a time each: a slow read holds
//! back its own stream only. A read that fails is tried again, with growing
//! waits, until [`CATCH_UP_DEADLINE`] after the connection came back; a
//! stream still unread then, or exceeding [`HOLD_LIMIT`] or the shared [`HOLD_BYTES`],
//! hands its held messages over without the missed ones. A catch-up logs one
//! line when it is done, plus one warning for the streams whose missed
//! messages are no longer all in the history (or which got a new epoch), one
//! error for the streams that could not be read, one line for the streams
//! the connection was lost again before (read by the next one), and one for
//! those that dropped messages while they were read (read again with those).
//!
//! A subscriber that drops messages on their way here while its connection
//! stays up ([`CatchUp::dropped`], D-229) names the streams they were for
//! (or all of them). Those with a position hold at once; they are read
//! together, at most one such catch-up starting every
//! [`DROP_ROUND_SPACING`], and further drops meanwhile only add streams to
//! the next one. A stream whose read is queued keeps its place (the read
//! covers the new drops); one whose read has started is read again by the
//! next catch-up. A subscriber that queues what it receives tells how far
//! it is ([`Backlog`]): when a read finds a gap (the history no longer has
//! the first messages after the position), the stream keeps holding until
//! everything received by the end of the read was handed over, and held
//! messages older than the first one read go first, so the stream stays in
//! offset order. A read without a gap waits for nothing. Such a catch-up
//! logs one line when it is done (plus the warnings and errors above).

use std::cmp::Ordering as Order;
use std::collections::binary_heap::{BinaryHeap, PeekMut};
use std::collections::{HashMap, VecDeque};
use std::hash::{BuildHasher, RandomState};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError, RwLock};
use std::time::{Duration, Instant};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::{Activations, Handler};
use crate::broker::{Broker, BrokerError, StreamPosition};
use crate::common::{RemoteCommandMessage, StreamMessage};
use crate::logger::Logger;
use crate::utils::blocking;
use crate::{log_debug, log_error, log_info, log_warn};

/// Streams read at the same time after the connection comes back.
pub const READERS: usize = 4;
/// How long after the connection came back a failed read is tried again.
pub const CATCH_UP_DEADLINE: Duration = Duration::from_secs(10);
/// The most live messages a stream holds while it is caught up.
pub const HOLD_LIMIT: usize = 10_000;
/// The most bytes held across all streams of one subscriber.
pub const HOLD_BYTES: usize = 64 << 20;
/// How long a stream keeps a subscriber here before its position is read:
/// long enough that a page that subscribes and is left right away (a
/// redirect, a prefetch, a quick navigation) costs nothing, short enough
/// that a pub/sub outage seldom falls in it.
pub const SEED_DELAY: Duration = Duration::from_secs(1);
/// A stream whose position was read is not read again within this time,
/// however often its subscribers come and go.
pub const SEED_COOLDOWN: Duration = Duration::from_secs(60);
/// The most streams asked for in one request.
pub const SEED_BATCH: usize = 100;
/// The most streams waiting for their position.
pub const SEED_QUEUE_LIMIT: usize = 10_000;
/// The most requests for a stream's position when they fail; each one after
/// the first waits twice as long as the one before, from [`SEED_DELAY`].
pub const SEED_TRIES: u32 = 5;
/// How many reads' ranges of delivered offsets a stream remembers.
const RECOVERED_KEPT: usize = 8;
/// Streams due within this time of the first one go out in the same request,
/// so a burst of subscriptions (a page with many streams) is one request.
const SEED_SLACK: Duration = Duration::from_millis(50);
/// The least time between the starts of two catch-ups of dropped messages:
/// drops that keep coming are read together.
pub const DROP_ROUND_SPACING: Duration = Duration::from_secs(1);
/// The first and the longest wait before a failed read is tried again.
const RETRY_FIRST: Duration = Duration::from_millis(100);
const RETRY_MAX: Duration = Duration::from_secs(2);
/// The first and the longest wait while a read waits for the subscriber to
/// hand over what it had received ([`Backlog`]).
const BACKLOG_WAIT_FIRST: Duration = Duration::from_millis(1);
const BACKLOG_WAIT_MAX: Duration = Duration::from_millis(20);
/// The warning for holds let go of because they held too many messages is
/// logged at most this often (it counts them), and with the line of each
/// catch-up that had any.
const HOLD_WARN_EVERY: Duration = Duration::from_secs(1);

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A message's place in its stream, if it has one.
fn place(msg: &StreamMessage) -> Option<(&str, u64)> {
    (msg.offset > 0 && !msg.epoch.is_empty()).then_some((msg.epoch.as_str(), msg.offset))
}

/// The last message of a stream handed to this server's clients
/// ([`StreamPosition::Unknown`]: none, and none read from the broker yet).
impl StreamPosition {
    /// Whether `msg` comes after this position (a message without a place
    /// always does, and so does one of another epoch).
    fn precedes(&self, msg: &StreamMessage) -> bool {
        match (self, place(msg)) {
            (StreamPosition::At { epoch, offset }, Some((e, o))) => e != epoch || o > *offset,
            _ => true,
        }
    }

    fn advance(&mut self, msg: &StreamMessage) {
        let Some((e, o)) = place(msg) else { return };
        match self {
            StreamPosition::At { epoch, offset } if epoch == e => *offset = (*offset).max(o),
            _ => *self = StreamPosition::At { epoch: e.to_owned(), offset: o },
        }
    }
}

/// The tracked streams, in shards so that deliveries to different streams
/// from several threads don't contend on one lock.
struct Lanes {
    shards: [RwLock<HashMap<Box<str>, Arc<Lane>>>; 32],
    hasher: RandomState,
}

impl Lanes {
    fn new() -> Self {
        Self { shards: std::array::from_fn(|_| RwLock::default()), hasher: RandomState::new() }
    }

    fn shard(&self, stream: &str) -> &RwLock<HashMap<Box<str>, Arc<Lane>>> {
        &self.shards[(self.hasher.hash_one(stream) % self.shards.len() as u64) as usize]
    }

    fn get(&self, stream: &str) -> Option<Arc<Lane>> {
        self.shard(stream).read().unwrap_or_else(PoisonError::into_inner).get(stream).cloned()
    }

    /// A new lane for `stream`; `None` when it has one.
    fn add(&self, stream: &str) -> Option<Arc<Lane>> {
        let mut shard = self.shard(stream).write().unwrap_or_else(PoisonError::into_inner);
        if shard.contains_key(stream) {
            return None;
        }
        let lane = Arc::new(Lane::default());
        shard.insert(stream.into(), Arc::clone(&lane));
        Some(lane)
    }

    fn remove(&self, stream: &str) -> Option<Arc<Lane>> {
        self.shard(stream).write().unwrap_or_else(PoisonError::into_inner).remove(stream)
    }

    fn all(&self) -> Vec<(Box<str>, Arc<Lane>)> {
        self.matching(|_| true)
    }

    fn matching(&self, matches: impl Fn(&str) -> bool) -> Vec<(Box<str>, Arc<Lane>)> {
        let mut found = Vec::new();
        for shard in &self.shards {
            let shard = shard.read().unwrap_or_else(PoisonError::into_inner);
            found.extend(shard.iter().filter(|(s, _)| matches(s)).map(|(s, l)| (s.clone(), Arc::clone(l))));
        }
        found
    }
}

/// One stream with subscribers on this server.
#[derive(Default)]
struct Lane(Mutex<LaneState>);

impl Lane {
    /// The lane's state. Its lock is held while messages are handed over
    /// (live ones, and those a read recovered), which may wait for a full hub
    /// gate, so a caller waits for it without holding a thread an async
    /// runtime needs ([`blocking::lock`]).
    fn state(&self) -> MutexGuard<'_, LaneState> {
        blocking::lock(&self.0)
    }
}

#[derive(Default)]
struct LaneState {
    position: StreamPosition,
    /// Set from the loss of the connection until the stream is caught up.
    hold: Option<Hold>,
    /// The stream has no subscribers here any more.
    removed: bool,
    /// Waiting in the seed queue.
    seed_queued: bool,
    /// Messages were dropped before the stream had a position (a drop can be
    /// noticed after a message queued behind it): the first message that
    /// gives it one makes it hold and join the next catch-up of dropped
    /// messages. A seed gives it an empty position at once, another once the
    /// mark is settled ([`Shared::settled`]). A mark older than the
    /// catch-up's deadline is cleared, not acted on.
    dropped_unseen: Option<Unseen>,
    /// The offsets each of the last [`RECOVERED_KEPT`] reads delivered, per
    /// epoch (inclusive), oldest first: a held or live copy of one of them is
    /// dropped.
    recovered: Vec<(String, u64, u64)>,
}

/// Messages of a stream without a position were dropped.
#[derive(Debug, Clone, Copy)]
struct Unseen {
    /// What the subscriber had received when the drop was noticed: once it
    /// handed those over, the stream's messages queued before the drop have
    /// reached it.
    received: u64,
    at: Instant,
}

#[derive(Default)]
struct Hold {
    /// The catch-up that reads the stream (0: none yet, the connection is
    /// not back or the next catch-up of dropped messages has not started).
    round: u64,
    /// The read for `round` has started: it may lack messages dropped from
    /// now on.
    reading: bool,
    /// What last made the stream wait for another catch-up than the one it
    /// waited for.
    reset_by: Option<Cause>,
    held: Vec<StreamMessage>,
    /// Returned on every exit, including unsubscribe and interrupted reads.
    bytes: Option<OwnedSemaphorePermit>,
}

impl Hold {
    fn push(&mut self, msg: &StreamMessage, budget: &Arc<Semaphore>) -> bool {
        if self.held.len() >= HOLD_LIMIT {
            return false;
        }
        let Ok(size) = u32::try_from(msg.queued_bytes()) else { return false };
        let Ok(charge) = budget.clone().try_acquire_many_owned(size) else { return false };
        match &mut self.bytes {
            Some(total) => total.merge(charge),
            None => self.bytes = Some(charge),
        }
        self.held.push(msg.clone());
        true
    }
}

/// Why a read handed nothing over.
enum Unread {
    /// The stream waits for another catch-up: the connection was lost again
    /// (it is read once it is back), or messages were dropped while it was
    /// read (it is read with them).
    Superseded(Cause),
    /// The stream has no subscribers here any more, or handed its held
    /// messages over without the missed ones (too many held).
    Gone,
}

impl LaneState {
    fn waits_for(&self, round: u64) -> Result<(), Unread> {
        match &self.hold {
            Some(hold) if !self.removed && hold.round == round => Ok(()),
            Some(hold) if !self.removed => Err(Unread::Superseded(hold.reset_by.unwrap_or(Cause::Outage))),
            _ => Err(Unread::Gone),
        }
    }

    /// Messages of the stream were dropped: it holds from now on; true when
    /// it now waits for the next catch-up of dropped messages. A queued read
    /// keeps its place (it covers the drops); one that has started no longer
    /// counts. One without a position is marked with `unseen`.
    fn hold_dropped(&mut self, unseen: Unseen) -> bool {
        match &mut self.hold {
            Some(hold) if hold.reading => {
                (hold.round, hold.reading, hold.reset_by) = (0, false, Some(Cause::Dropped));
                true
            }
            Some(_) => false,
            None if self.removed => false,
            None if self.position == StreamPosition::Unknown => {
                self.dropped_unseen = Some(unseen);
                false
            }
            None => {
                self.hold = Some(Hold { reset_by: Some(Cause::Dropped), ..Hold::default() });
                true
            }
        }
    }

    /// Whether a read delivered `msg` already.
    fn recovered(&self, msg: &StreamMessage) -> bool {
        place(msg).is_some_and(|(e, o)| self.recovered.iter().any(|(re, lo, hi)| re == e && (*lo..=*hi).contains(&o)))
    }

    /// Notes that the read delivered `msg`; `from` is the first range of
    /// this read. A read's messages are every message of the stream between
    /// its first and last offsets, so one range per epoch holds them exactly.
    fn note_recovered(&mut self, msg: &StreamMessage, from: usize) {
        let Some((e, o)) = place(msg) else { return };
        match self.recovered[from..].iter_mut().find(|(re, _, _)| re == e) {
            Some((_, lo, hi)) => (*lo, *hi) = ((*lo).min(o), (*hi).max(o)),
            None => self.recovered.push((e.to_owned(), o, o)),
        }
    }

    /// Forgets all but the last [`RECOVERED_KEPT`] ranges.
    fn forget_old_recoveries(&mut self) {
        let old = self.recovered.len().saturating_sub(RECOVERED_KEPT);
        self.recovered.drain(..old);
    }
}

/// How many streams had something happen, and one of them for the log.
#[derive(Default)]
struct Tally {
    count: usize,
    example: Option<Box<str>>,
}

impl Tally {
    fn add(&mut self, stream: &str) {
        self.count += 1;
        self.example.get_or_insert_with(|| stream.into());
    }

    fn example(&self) -> &str {
        self.example.as_deref().unwrap_or_default()
    }
}

#[derive(Default)]
struct Report {
    streams: usize,
    messages: usize,
    trimmed: Tally,
    new_epoch: Tally,
    failed: Tally,
    error: Option<String>,
    /// Streams the connection was lost again before.
    superseded: Tally,
    /// Streams that dropped messages while they were read: read again with
    /// those.
    read_again: Tally,
}

/// What a catch-up makes up for; its log lines say which.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Cause {
    /// The connection was lost and is back ([`CatchUp::restored`]).
    Outage,
    /// The subscriber dropped messages ([`CatchUp::dropped`]).
    Dropped,
}

/// The log lines of a catch-up ([`Cause::lines`]).
struct Lines {
    /// Logged when it starts, if at all.
    reading: Option<&'static str>,
    delivered: &'static str,
    /// For the streams read again by the next one, if they are logged.
    superseded: Option<&'static str>,
    /// For the streams read again with messages dropped while they were
    /// read, if they are logged.
    read_again: Option<&'static str>,
    trimmed: &'static str,
    new_epoch: &'static str,
    failed: &'static str,
}

impl Cause {
    fn lines(self) -> &'static Lines {
        match self {
            Self::Outage => &Lines {
                reading: Some("pub/sub connection is back, reading the messages missed meanwhile"),
                delivered: "delivered the messages missed while pub/sub was disconnected",
                superseded: Some(
                    "pub/sub was disconnected again before these streams were caught up, they are read once it is back",
                ),
                read_again: Some(
                    "pub/sub messages of these streams were dropped while they were caught up, they are read again with the dropped ones",
                ),
                trimmed: "some messages missed while pub/sub was disconnected are no longer in the history, the rest were delivered (raise --history_limit or --history_ttl to keep more)",
                new_epoch: "streams got a new epoch while pub/sub was disconnected, the messages kept in it were delivered",
                failed: "failed to read the messages missed while pub/sub was disconnected, they were not delivered",
            },
            // One line per catch-up: drops that go on start one every
            // [`DROP_ROUND_SPACING`].
            Self::Dropped => &Lines {
                reading: None,
                delivered: "delivered the pub/sub messages dropped while the node was not keeping up",
                superseded: None,
                read_again: None,
                trimmed: "some pub/sub messages dropped while the node was not keeping up are no longer in the history, the rest were delivered (raise --history_limit or --history_ttl to keep more)",
                new_epoch: "streams got a new epoch while the node was not keeping up with pub/sub, the messages kept in it were delivered",
                failed: "failed to read the pub/sub messages dropped while the node was not keeping up, they were not delivered",
            },
        }
    }
}

/// One catch-up: the streams held when the connection came back.
struct Round {
    id: u64,
    cause: Cause,
    started: Instant,
    /// After it, a failed read is not tried again.
    deadline: Instant,
    /// Streams not done yet.
    left: AtomicUsize,
    /// A read failed: after the deadline, streams are no longer read.
    failing: AtomicBool,
    report: Mutex<Report>,
}

impl Round {
    fn past_deadline(&self) -> bool {
        Instant::now() >= self.deadline
    }
}

struct Read {
    stream: Box<str>,
    lane: Arc<Lane>,
    round: Arc<Round>,
}

/// A stream waiting for its position. The greatest is the next to go out: the
/// one due first, and of those due at the same time the one queued first.
struct Seed {
    stream: Box<str>,
    lane: Arc<Lane>,
    due: Instant,
    /// Its place among the seeds queued ([`Shared::enqueue`]).
    turn: u64,
    /// The requests for it that failed.
    failed: u32,
    /// Its answer was a position past messages while its mark of drops was
    /// not settled ([`Shared::settled`]): it is asked again only once the
    /// mark is, and until then each due time only checks it.
    unsettled: bool,
}

impl Ord for Seed {
    fn cmp(&self, other: &Self) -> Order {
        (other.due, other.turn).cmp(&(self.due, self.turn))
    }
}

impl PartialOrd for Seed {
    fn partial_cmp(&self, other: &Self) -> Option<Order> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Seed {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Order::Equal
    }
}

impl Eq for Seed {}

/// Streams left out (or let go of), counted, and logged at most once in a
/// while.
#[derive(Default)]
struct LeftOut {
    count: u64,
    logged: u64,
    logged_at: Option<Instant>,
}

impl LeftOut {
    /// How many were left out since the last log, when one is due.
    fn unlogged(&mut self, every: Duration) -> Option<u64> {
        if self.count == self.logged || self.logged_at.is_some_and(|at| at.elapsed() < every) {
            return None;
        }
        let n = self.count - self.logged;
        self.logged = self.count;
        self.logged_at = Some(Instant::now());
        Some(n)
    }
}

/// Holds let go of because they held too many messages.
#[derive(Default)]
struct Overflowed {
    releases: LeftOut,
    /// The stream of the last one, for the log.
    stream: Box<str>,
}

#[derive(Default)]
struct Queue {
    reads: VecDeque<Read>,
    stopped: bool,
    /// Streams that dropped messages, held for the next catch-up of dropped
    /// messages.
    dropped: Vec<(Box<str>, Arc<Lane>)>,
    /// When the last one started.
    dropped_read_at: Option<Instant>,
}

#[derive(Default)]
struct Seeds {
    waiting: BinaryHeap<Seed>,
    /// How many seeds were queued so far.
    queued: u64,
    /// When each recently asked-for stream was asked for.
    asked: HashMap<Box<str>, Instant>,
    /// Streams not queued because the queue was full.
    turned_away: LeftOut,
    /// Streams no longer asked for after [`SEED_TRIES`] failed requests.
    given_up: LeftOut,
    stopped: bool,
}

/// What [`Shared::scan`] found when the connection came back.
#[derive(Default)]
struct Scan {
    held: Vec<(Box<str>, Arc<Lane>)>,
    /// Streams without a position and not waiting for one.
    unknown: Vec<(Box<str>, Arc<Lane>)>,
    /// Every stream without a position: not caught up.
    without_position: Tally,
}

/// The epochs of a read's messages, each with its first offset, oldest
/// first, and the epoch the stream was in before the read.
struct ReadEpochs {
    firsts: Vec<(String, u64)>,
    before: Option<String>,
}

impl ReadEpochs {
    fn of(missed: &[StreamMessage], position: &StreamPosition) -> Self {
        let mut firsts: Vec<(String, u64)> = Vec::new();
        for (e, o) in missed.iter().filter_map(place) {
            if firsts.last().is_none_or(|(last, _)| last != e) {
                firsts.push((e.to_owned(), o));
            }
        }
        let before = match position {
            StreamPosition::At { epoch, .. } => Some(epoch.clone()),
            _ => None,
        };
        Self { firsts, before }
    }

    /// Whether held `msg` comes before the read's messages: earlier in the
    /// epoch the read starts in, or in the epoch the stream was in when the
    /// read has none of it (it found a new epoch).
    fn goes_first(&self, msg: &StreamMessage) -> bool {
        let (Some((e, o)), Some((first_epoch, first))) = (place(msg), self.firsts.first()) else { return false };
        if e == first_epoch {
            return o < *first;
        }
        self.before.as_deref() == Some(e) && !self.firsts.iter().any(|(fe, _)| fe == e)
    }

    /// Whether `msg` is of an epoch the read went past: one it read before a
    /// newer one, or the stream's own when the read has none of it.
    fn passed(&self, msg: &StreamMessage) -> bool {
        let (Some((e, _)), Some((last, _))) = (place(msg), self.firsts.last()) else { return false };
        e != last && (self.before.as_deref() == Some(e) || self.firsts.iter().any(|(fe, _)| fe == e))
    }
}

/// What a stream's clients missed, oldest first.
#[derive(Debug, Default, PartialEq, Eq)]
struct Missed {
    messages: Vec<StreamMessage>,
    gap: Option<Gap>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Gap {
    /// Some missed messages are no longer in the history.
    Trimmed,
    /// The stream has a new epoch: the messages kept in it are handed over.
    NewEpoch,
}

struct Shared {
    node: Arc<dyn Handler>,
    log: Logger,
    broker: OnceLock<Arc<dyn Broker>>,
    /// Started with a broker to read from, and not stopped.
    enabled: AtomicBool,
    lanes: Lanes,
    queue: Mutex<Queue>,
    work: Condvar,
    /// Lane locks are taken under it (see [`Lane::state`]), so it is taken
    /// with [`blocking::lock`] too.
    seeds: Mutex<Seeds>,
    seeding: Condvar,
    /// Held by [`CatchUp::lost`] and [`CatchUp::restored`]: one change of
    /// the connection at a time. They take lane locks under it, which a
    /// hand-off may hold while it waits for a full hub gate, so it is taken
    /// with [`blocking::lock`] too.
    changes: Mutex<()>,
    /// Counts the losses of the connection: a position read before one is
    /// not used after it, and a restore taken before one is ignored.
    generation: AtomicU64,
    /// Lost and not restored since.
    down: AtomicBool,
    rounds: AtomicU64,
    /// Holds let go of because they held too many messages (logged at most
    /// every [`HOLD_WARN_EVERY`], and with the next catch-up's line).
    overflowed: Mutex<Overflowed>,
    hold_bytes: Arc<Semaphore>,
    /// [`CATCH_UP_DEADLINE`], [`SEED_DELAY`] and [`DROP_ROUND_SPACING`]
    /// (shorter in tests).
    deadline: Duration,
    seed_delay: Duration,
    drop_spacing: Duration,
    /// How far the subscriber is with what it received, if it queues it.
    backlog: OnceLock<Arc<dyn Backlog>>,
    /// Runs as the seeder is about to wait without a deadline, under the
    /// seeds' lock (tests stop it there).
    #[cfg(test)]
    before_park: OnceLock<ParkHook>,
}

#[cfg(test)]
type ParkHook = Box<dyn Fn(&Seeds) + Send + Sync>;

/// The streams a subscriber dropped messages of ([`CatchUp::dropped`]).
#[derive(Clone, Copy)]
pub enum Dropped<'a> {
    /// Any stream: the subscriber cannot tell which.
    All,
    /// The streams for which `matches` holds.
    Matching(&'a dyn Fn(&str) -> bool),
    /// These streams.
    Streams(&'a [&'a str]),
}

/// How far a subscriber that queues what it receives is with handing it
/// over (D-229): a read waits until what was received before it was handed
/// over, so that the stream's held messages include it.
pub trait Backlog: Send + Sync {
    /// Messages received so far (and not dropped).
    fn received(&self) -> u64;
    /// Messages handed over (or let go of) so far, in the order received.
    fn handed(&self) -> u64;
}

/// A connection that came up, for [`CatchUp::restored`]: taken with
/// [`CatchUp::generation`] when it comes up, it no longer counts once that
/// connection is lost.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Generation(u64);

/// Remembers what a subscriber handed over and delivers what was missed
/// while its connection was down (see the module docs). Hands everything to
/// the node it wraps; it is the subscriber's [`Handler`].
pub struct CatchUp {
    shared: Arc<Shared>,
}

impl CatchUp {
    /// Hands messages to `node`; nothing is tracked until [`CatchUp::start`].
    pub fn new(node: Arc<dyn Handler>, log: Logger) -> Arc<Self> {
        Self::with_spacing(node, log, CATCH_UP_DEADLINE, SEED_DELAY, DROP_ROUND_SPACING)
    }

    #[cfg(test)]
    fn with_timing(node: Arc<dyn Handler>, log: Logger, deadline: Duration, seed_delay: Duration) -> Arc<Self> {
        Self::with_spacing(node, log, deadline, seed_delay, DROP_ROUND_SPACING)
    }

    fn with_spacing(
        node: Arc<dyn Handler>,
        log: Logger,
        deadline: Duration,
        seed_delay: Duration,
        drop_spacing: Duration,
    ) -> Arc<Self> {
        Arc::new(Self {
            shared: Arc::new(Shared {
                node,
                log,
                broker: OnceLock::new(),
                enabled: AtomicBool::new(false),
                lanes: Lanes::new(),
                queue: Mutex::default(),
                work: Condvar::new(),
                seeds: Mutex::default(),
                seeding: Condvar::new(),
                changes: Mutex::default(),
                generation: AtomicU64::new(0),
                down: AtomicBool::new(false),
                rounds: AtomicU64::new(0),
                overflowed: Mutex::default(),
                hold_bytes: Arc::new(Semaphore::new(HOLD_BYTES)),
                deadline,
                seed_delay,
                drop_spacing,
                backlog: OnceLock::new(),
                #[cfg(test)]
                before_park: OnceLock::new(),
            }),
        })
    }

    /// Starts tracking when the node's broker keeps a history all servers
    /// share (once; the subscriber calls it when it starts).
    pub fn start(&self) {
        let shared = &self.shared;
        let Some(broker) = shared.node.shared_history() else { return };
        if shared.broker.set(broker).is_err() || lock(&shared.queue).stopped {
            return;
        }
        for _ in 0..READERS {
            let shared = Arc::clone(shared);
            std::thread::Builder::new()
                .name("cabby-catch-up".to_owned())
                .spawn(move || shared.work())
                .expect("failed to spawn a catch-up thread");
        }
        let seeder = Arc::clone(shared);
        std::thread::Builder::new()
            .name("cabby-catch-up-seed".to_owned())
            .spawn(move || seeder.seed_loop())
            .expect("failed to spawn a catch-up thread");
        // Under the queue's lock, as `stop` turns tracking off: a stop made
        // meanwhile keeps it off.
        let queue = lock(&shared.queue);
        shared.enabled.store(!queue.stopped, Ordering::Release);
    }

    /// Whether streams are tracked.
    pub fn is_enabled(&self) -> bool {
        self.shared.enabled.load(Ordering::Acquire)
    }

    /// `stream` got its first subscriber on this server.
    pub fn subscribed(&self, stream: &str) {
        let shared = &self.shared;
        if !self.is_enabled() {
            return;
        }
        let Some(lane) = shared.lanes.add(stream) else { return };
        shared.queue_seed(stream.into(), lane, Instant::now() + shared.seed_delay);
    }

    /// `stream` has no subscribers on this server any more.
    pub fn unsubscribed(&self, stream: &str) {
        if let Some(lane) = self.shared.lanes.remove(stream) {
            let mut st = lane.state();
            st.removed = true;
            st.hold = None;
        }
    }

    /// The connection is lost: the streams with a position hold their live
    /// messages until they are caught up, those still being caught up
    /// included.
    pub fn lost(&self) {
        let _change = blocking::lock(&self.shared.changes);
        if !self.is_enabled() {
            return;
        }
        self.shared.lose();
    }

    /// The current connection, for [`CatchUp::restored`]: taken when the
    /// connection comes up.
    pub fn generation(&self) -> Generation {
        Generation(self.shared.generation.load(Ordering::Acquire))
    }

    /// The connection taken as `connection` is back and every stream is
    /// subscribed again: the held streams are read from their positions
    /// (nothing happens unless the connection was lost, or when it was lost
    /// again since `connection` was taken).
    pub fn restored(&self, connection: Generation) {
        let shared = &self.shared;
        let _change = blocking::lock(&shared.changes);
        if !self.is_enabled() {
            return;
        }
        if self.generation() != connection || !shared.down.swap(false, Ordering::AcqRel) {
            return;
        }
        shared.read_back();
    }

    /// The subscriber dropped messages of `streams` on their way here while
    /// its connection stayed up (they came faster than the node took them):
    /// those with a position hold from now on and are read from it by the
    /// next catch-up of dropped messages (see the module docs). What was
    /// handed over before the call counts as arriving before the drops, what
    /// comes after it as arriving after them. Costs a lookup per stream
    /// named. While the connection is down nothing happens: the catch-up
    /// once it is back reads the dropped messages too.
    pub fn dropped(&self, streams: Dropped<'_>) {
        let shared = &self.shared;
        let _change = blocking::lock(&shared.changes);
        if !self.is_enabled() || shared.down.load(Ordering::Acquire) {
            return;
        }
        let lanes = match streams {
            Dropped::All => shared.lanes.all(),
            Dropped::Matching(matches) => shared.lanes.matching(matches),
            Dropped::Streams(streams) => streams.iter().filter_map(|s| Some(((*s).into(), shared.lane(s)?))).collect(),
        };
        shared.queue_dropped(lanes);
    }

    /// Lets reads wait for `backlog` (once; the subscriber calls it before it
    /// starts receiving).
    pub fn set_backlog(&self, backlog: Arc<dyn Backlog>) {
        let _ = self.shared.backlog.set(backlog);
    }

    /// Stops tracking and reading; held messages are handed over.
    pub fn shutdown(&self) {
        self.shared.stop();
    }

    #[cfg(test)]
    fn streams(&self) -> usize {
        self.shared.lanes.all().len()
    }
}

impl Drop for CatchUp {
    fn drop(&mut self) {
        self.shared.stop();
    }
}

impl Handler for CatchUp {
    /// The live path: a tracked stream's message is held while the stream
    /// is caught up, and otherwise handed over under the stream's lock.
    fn broadcast(&self, msg: &StreamMessage) {
        let shared = &self.shared;
        let lane = self.is_enabled().then(|| shared.lane(&msg.stream)).flatten();
        let Some(lane) = lane else {
            shared.node.broadcast(msg);
            return;
        };
        let mut st = lane.state();
        if let Some(hold) = &mut st.hold {
            if hold.push(msg, &shared.hold_bytes) {
                return;
            }
            shared.warn_overflowed(Some(&msg.stream), HOLD_WARN_EVERY);
            let hold = st.hold.take().expect("holding live messages");
            shared.hand_over(&mut st, hold.held);
        }
        shared.deliver(&mut st, msg);
        if st.position != StreamPosition::Unknown
            && let Some(unseen) = st.dropped_unseen.take()
            && !shared.expired(&unseen)
        {
            drop(st);
            shared.join_dropped(&msg.stream, lane);
        }
    }

    /// Commands go to the node. (A whisper, which travels as a command on
    /// its stream's channel, D-155, reaches [`CatchUp::broadcast`] decoded,
    /// [`super::Received`], and keeps its place among the stream's messages.)
    fn execute_remote_command(&self, cmd: &RemoteCommandMessage) {
        self.shared.node.execute_remote_command(cmd);
    }

    fn activations(&self) -> Option<Arc<Activations>> {
        self.shared.node.activations()
    }

    fn shared_history(&self) -> Option<Arc<dyn Broker>> {
        self.shared.node.shared_history()
    }

    fn misrouted(&self) {
        self.shared.node.misrouted();
    }
}

impl Shared {
    fn lane(&self, stream: &str) -> Option<Arc<Lane>> {
        self.lanes.get(stream)
    }

    /// Holds those of `lanes` that dropped messages for the next catch-up
    /// of dropped messages, under the changes' lock.
    fn queue_dropped(&self, lanes: Vec<(Box<str>, Arc<Lane>)>) {
        let unseen = Unseen { received: self.backlog.get().map_or(0, |b| b.received()), at: Instant::now() };
        let waiting: Vec<_> = lanes.into_iter().filter(|(_, lane)| lane.state().hold_dropped(unseen)).collect();
        if waiting.is_empty() {
            return;
        }
        let mut queue = lock(&self.queue);
        if queue.stopped {
            return;
        }
        let first = queue.dropped.is_empty();
        queue.dropped.extend(waiting);
        drop(queue);
        if first {
            self.work.notify_all();
        }
    }

    /// Whether `unseen` is older than the catch-up's deadline: it no longer
    /// counts.
    fn expired(&self, unseen: &Unseen) -> bool {
        unseen.at.elapsed() >= self.deadline
    }

    /// Whether `unseen` no longer keeps a seed's position from its stream:
    /// the messages received before its drop were handed over, or it
    /// expired. Like [`Shared::wait_handed`], it compares totals: a
    /// subscriber that hands messages over out of order (the Postgres
    /// dispatcher hands later notifications of other shards over while one
    /// waits behind an overflow read) can reach the mark before all of those
    /// were handed over, and an answer in that window (milliseconds, at most
    /// a read's) settles early.
    fn settled(&self, unseen: &Unseen) -> bool {
        self.expired(unseen) || self.backlog.get().is_none_or(|b| b.handed() >= unseen.received)
    }

    /// `lane` dropped messages before it had a position and has one now: it
    /// holds and joins the next catch-up of dropped messages, or while the
    /// connection is down the catch-up once it is back. Its lane lock was let
    /// go of before this takes the changes' lock: no message of the stream
    /// is handed over meanwhile, as each subscriber hands a stream's messages
    /// over from one task (the one calling [`CatchUp::broadcast`], which
    /// returns only once the stream holds).
    fn join_dropped(&self, stream: &str, lane: Arc<Lane>) {
        let _change = blocking::lock(&self.changes);
        if !self.enabled.load(Ordering::Acquire) {
            return;
        }
        if self.down.load(Ordering::Acquire) {
            let mut st = lane.state();
            if st.hold.is_none() && !st.removed {
                st.hold = Some(Hold::default());
            }
            return;
        }
        self.queue_dropped(vec![(stream.into(), lane)]);
    }

    /// [`CatchUp::lost`], under the changes' lock.
    fn lose(&self) {
        self.generation.fetch_add(1, Ordering::AcqRel);
        self.down.store(true, Ordering::Release);
        // The catch-up once the connection is back reads these too.
        lock(&self.queue).dropped.clear();
        for (_, lane) in self.lanes.all() {
            let mut st = lane.state();
            if let Some(hold) = &mut st.hold {
                // A read already made may lack what is published from now on:
                // it no longer counts, and the stream is read once the
                // connection is back.
                (hold.round, hold.reading, hold.reset_by) = (0, false, Some(Cause::Outage));
            } else if st.position != StreamPosition::Unknown {
                st.hold = Some(Hold::default());
            }
        }
    }

    /// Reads the held streams from their positions, under the changes'
    /// lock, once the connection is back.
    fn read_back(&self) {
        let id = self.rounds.fetch_add(1, Ordering::AcqRel) + 1;
        let Scan { held, unknown, without_position } = self.scan(id);
        // The reads still queued are for earlier catch-ups, which the
        // connection was lost again before: they end now, as superseded, so
        // the queue keeps one read per stream however often the connection
        // comes back while the readers are busy.
        let superseded = std::mem::take(&mut lock(&self.queue).reads);
        for read in superseded {
            self.end(read, None);
        }
        if without_position.count > 0 {
            log_warn!(self.log, "streams without a known position were not caught up after pub/sub was disconnected, the messages they missed meanwhile were not delivered",
                "streams" => without_position.count, "stream" => without_position.example());
        }
        // Streams whose position was not read before the loss (or was read
        // across it) are asked for now.
        let now = Instant::now();
        for (stream, lane) in unknown {
            self.queue_seed(stream, lane, now);
        }
        self.wake_seeder();
        self.start_round(id, Cause::Outage, held);
    }

    /// Starts catch-up `id`, for `cause`: queues a read of each of the
    /// `held` streams, which wait for it.
    fn start_round(&self, id: u64, cause: Cause, held: Vec<(Box<str>, Arc<Lane>)>) {
        if held.is_empty() {
            return;
        }
        if let Some(reading) = cause.lines().reading {
            log_info!(self.log, reading, "streams" => held.len());
        }
        let started = Instant::now();
        let round = Arc::new(Round {
            id,
            cause,
            started,
            deadline: started + self.deadline,
            left: AtomicUsize::new(held.len()),
            failing: AtomicBool::new(false),
            report: Mutex::default(),
        });
        let mut queue = lock(&self.queue);
        if queue.stopped {
            return;
        }
        let reads = held.into_iter().map(|(stream, lane)| Read { stream, lane, round: Arc::clone(&round) });
        queue.reads.extend(reads);
        drop(queue);
        self.work.notify_all();
    }

    /// Starts a catch-up of the streams that dropped messages, unless none
    /// still waits for one (another reader started it, or they were let go
    /// of): only one that reads counts for the spacing. Drops wait for the
    /// changes' lock, so none is added meanwhile.
    fn read_dropped(&self) {
        let _change = blocking::lock(&self.changes);
        let waiting = std::mem::take(&mut lock(&self.queue).dropped);
        if waiting.is_empty() {
            return;
        }
        let id = self.rounds.fetch_add(1, Ordering::AcqRel) + 1;
        let held = waiting
            .into_iter()
            .filter(|(_, lane)| {
                let mut st = lane.state();
                let removed = st.removed;
                match &mut st.hold {
                    Some(hold) if !removed && hold.round == 0 => {
                        hold.round = id;
                        true
                    }
                    _ => false,
                }
            })
            .collect::<Vec<_>>();
        if !held.is_empty() {
            lock(&self.queue).dropped_read_at = Some(Instant::now());
        }
        self.start_round(id, Cause::Dropped, held);
    }

    /// The streams to read for catch-up `id` (their holds now wait for it),
    /// and those without a position.
    fn scan(&self, id: u64) -> Scan {
        let mut scan = Scan::default();
        for (stream, lane) in self.lanes.all() {
            let mut st = lane.state();
            let unknown_position = st.position == StreamPosition::Unknown;
            let ask = unknown_position && !st.seed_queued;
            match &mut st.hold {
                Some(hold) => {
                    (hold.round, hold.reading) = (id, false);
                    drop(st);
                    scan.held.push((stream, lane));
                }
                None if unknown_position => {
                    drop(st);
                    scan.without_position.add(&stream);
                    if ask {
                        scan.unknown.push((stream, lane));
                    }
                }
                None => {}
            }
        }
        scan
    }

    /// Queues `stream` to have its position read once `due`, unless it was
    /// asked for within [`SEED_COOLDOWN`] or the queue is full.
    fn queue_seed(&self, stream: Box<str>, lane: Arc<Lane>, due: Instant) {
        let mut seeds = blocking::lock(&self.seeds);
        if seeds.stopped || seeds.asked.get(&stream).is_some_and(|at| at.elapsed() < SEED_COOLDOWN) {
            return;
        }
        let first = Self::enqueue(&mut seeds, Seed { stream, lane, due, turn: 0, failed: 0, unsettled: false });
        drop(seeds);
        if first {
            self.seeding.notify_all();
        }
    }

    /// Wakes the seeder for a change it checks under the seeds' lock but that
    /// is made without it (the connection coming back): once the lock is
    /// taken here, the seeder has either seen the change or is waiting, so the
    /// wake-up is not lost.
    fn wake_seeder(&self) {
        drop(blocking::lock(&self.seeds));
        self.seeding.notify_all();
    }

    /// Puts `seed` in the queue, behind those due no later, unless its stream
    /// waits there already (queued again by a restore while a request for it
    /// was out) or the queue is full; true when it is the first one due.
    fn enqueue(seeds: &mut Seeds, mut seed: Seed) -> bool {
        {
            let mut st = seed.lane.state();
            if st.seed_queued {
                return false;
            }
            if seeds.waiting.len() >= SEED_QUEUE_LIMIT {
                seeds.turned_away.count += 1;
                return false;
            }
            st.seed_queued = true;
        }
        seeds.queued += 1;
        seed.turn = seeds.queued;
        let first = seeds.waiting.peek().is_none_or(|next| seed.due < next.due);
        seeds.waiting.push(seed);
        first
    }

    /// Hands `msg` over unless a read delivered it already (a late copy).
    fn deliver(&self, st: &mut LaneState, msg: &StreamMessage) {
        if !st.recovered(msg) {
            st.position.advance(msg);
            self.node.broadcast(msg);
        }
    }

    /// Hands held `messages` over in the order they arrived, but the copies
    /// of messages a read delivered.
    fn hand_over(&self, st: &mut LaneState, messages: Vec<StreamMessage>) {
        for msg in &messages {
            self.deliver(st, msg);
        }
    }

    /// Ends the stream's hold for `round`: the held messages older than the
    /// first missed one (the history no longer had them when it was read, or
    /// they were received before the read and handed over after it), the
    /// missed messages, then the other held ones the read did not contain;
    /// how many missed ones it handed over. A held message of an epoch the
    /// read went past does not move the stream's position back to it.
    fn finish(&self, lane: &Lane, round: u64, missed: Vec<StreamMessage>) -> Result<usize, Unread> {
        let mut st = lane.state();
        st.waits_for(round)?;
        let hold = st.hold.take().expect("waiting for this round");
        let read = ReadEpochs::of(&missed, &st.position);
        let (older, held): (Vec<_>, Vec<_>) = hold.held.into_iter().partition(|m| read.goes_first(m));
        self.hand_over(&mut st, older);
        let this_read = st.recovered.len();
        let mut delivered = 0;
        for msg in missed {
            if st.position.precedes(&msg) {
                st.note_recovered(&msg, this_read);
                st.position.advance(&msg);
                self.node.broadcast(&msg);
                delivered += 1;
            }
        }
        st.forget_old_recoveries();
        for msg in &held {
            if read.passed(msg) {
                if !st.recovered(msg) {
                    self.node.broadcast(msg);
                }
            } else {
                self.deliver(&mut st, msg);
            }
        }
        Ok(delivered)
    }

    /// A reader: reads the queued streams; once none is left, starts the
    /// next catch-up of dropped messages when it is due. It waits with a
    /// timeout only while one is due later.
    fn work(&self) {
        loop {
            let job = {
                let mut queue = lock(&self.queue);
                loop {
                    if queue.stopped {
                        return;
                    }
                    if let Some(read) = queue.reads.pop_front() {
                        break Some(read);
                    }
                    let now = Instant::now();
                    let due = queue.dropped_read_at.map_or(now, |at| at + self.drop_spacing);
                    queue = if queue.dropped.is_empty() {
                        self.work.wait(queue).unwrap_or_else(PoisonError::into_inner)
                    } else if due <= now {
                        break None;
                    } else {
                        self.work.wait_timeout(queue, due - now).unwrap_or_else(PoisonError::into_inner).0
                    };
                }
            };
            match job {
                Some(read) => self.catch_up(read),
                None => self.read_dropped(),
            }
        }
    }

    /// Waits `delay`, or less if stopped; false when stopped.
    fn pause(&self, delay: Duration) -> bool {
        let queue = lock(&self.queue);
        let (queue, _) =
            self.work.wait_timeout_while(queue, delay, |q| !q.stopped).unwrap_or_else(PoisonError::into_inner);
        !queue.stopped
    }

    fn generation_is(&self, generation: u64) -> bool {
        self.generation.load(Ordering::Acquire) == generation && !self.down.load(Ordering::Acquire)
    }

    /// The seeder: asks the broker for the positions of the streams that are
    /// due, a batch at a time, while the connection is up.
    fn seed_loop(&self) {
        let Some(broker) = self.broker.get() else { return };
        loop {
            let Some(batch) = self.due_seeds() else { return };
            let generation = self.generation.load(Ordering::Acquire);
            let (batch, unsettled): (Vec<Seed>, Vec<Seed>) = batch
                .into_iter()
                .filter(|seed| {
                    let mut st = seed.lane.state();
                    st.seed_queued = false;
                    // A stream that got a message has a position for free.
                    !st.removed && st.position == StreamPosition::Unknown
                })
                .partition(|seed| {
                    !seed.unsettled || seed.lane.state().dropped_unseen.is_none_or(|unseen| self.settled(&unseen))
                });
            if !unsettled.is_empty() {
                self.wait_settled(&mut blocking::lock(&self.seeds), unsettled, Instant::now());
            }
            if batch.is_empty() {
                continue;
            }
            let streams: Vec<&str> = batch.iter().map(|s| &*s.stream).collect();
            let (positions, error) = match broker.stream_positions(&streams) {
                Ok(positions) => (positions, None),
                Err(e) => {
                    log_debug!(self.log, "failed to read streams' positions for pub/sub catch-up", "streams" => batch.len(), "error" => e.message.clone());
                    (Vec::new(), Some(e.message))
                }
            };
            let mut positions = positions.into_iter();
            let (mut answered, mut unanswered, mut unsettled) =
                (Vec::with_capacity(batch.len()), Vec::new(), Vec::new());
            for seed in batch {
                let Some(position) = positions.next() else {
                    unanswered.push(seed);
                    continue;
                };
                let mut st = seed.lane.state();
                // A position read across a loss of the connection may be past messages
                // missed since: it is read again once the connection is back.
                if st.removed || st.position != StreamPosition::Unknown || !self.generation_is(generation) {
                    continue;
                }
                // A stream that dropped messages before it had a position may
                // get one from a message received before the drop: it waits
                // for those (an empty stream has none).
                let waits = matches!(position, StreamPosition::At { .. })
                    && st.dropped_unseen.is_some_and(|unseen| !self.settled(&unseen));
                if waits {
                    drop(st);
                    unsettled.push(seed);
                    continue;
                }
                // One that tells nothing (the broker could not say) keeps the
                // mark.
                if position != StreamPosition::Unknown {
                    (st.position, st.dropped_unseen) = (position, None);
                }
                drop(st);
                answered.push(seed.stream);
            }
            let now = Instant::now();
            let mut seeds = blocking::lock(&self.seeds);
            seeds.asked.retain(|_, at| now.duration_since(*at) < SEED_COOLDOWN);
            seeds.asked.extend(answered.into_iter().map(|s| (s, now)));
            self.wait_settled(&mut seeds, unsettled, now);
            self.ask_again(&mut seeds, unanswered, now, error.as_deref());
        }
    }

    /// Queues the streams whose marks of drops are not settled to be checked
    /// again a seed delay from `now`.
    fn wait_settled(&self, seeds: &mut Seeds, unsettled: Vec<Seed>, now: Instant) {
        if seeds.stopped {
            return;
        }
        for mut seed in unsettled {
            (seed.due, seed.unsettled) = (now + self.seed_delay, true);
            Self::enqueue(seeds, seed);
        }
    }

    /// Queues the streams a failed request did not answer again, after twice
    /// the wait of the time before, or gives up on them after [`SEED_TRIES`]
    /// requests. Streams due at the same time go out together again.
    fn ask_again(&self, seeds: &mut Seeds, unanswered: Vec<Seed>, now: Instant, error: Option<&str>) {
        if seeds.stopped {
            return;
        }
        let mut given_up = 0;
        for mut seed in unanswered {
            {
                let st = seed.lane.state();
                if st.removed || st.position != StreamPosition::Unknown {
                    continue;
                }
            }
            seed.failed += 1;
            if seed.failed >= SEED_TRIES {
                given_up += 1;
                continue;
            }
            seed.due = now + self.seed_delay * 2u32.pow(seed.failed - 1);
            Self::enqueue(seeds, seed);
        }
        seeds.given_up.count += given_up;
        if let Some(n) = seeds.given_up.unlogged(SEED_COOLDOWN) {
            log_warn!(self.log, "failed to read streams' positions for pub/sub catch-up, no longer asking; they are caught up only once they get a message",
                "streams" => n, "tries" => SEED_TRIES, "error" => error.unwrap_or("no answer"));
        }
    }

    /// Waits for seeds that are due while the connection is up and returns up
    /// to [`SEED_BATCH`] of them; `None` once stopped.
    fn due_seeds(&self) -> Option<Vec<Seed>> {
        let mut seeds = blocking::lock(&self.seeds);
        loop {
            if seeds.stopped {
                return None;
            }
            let now = Instant::now();
            let wait = match seeds.waiting.peek() {
                _ if self.down.load(Ordering::Acquire) => None,
                Some(seed) if seed.due <= now => break,
                Some(seed) => Some(seed.due - now),
                None => None,
            };
            seeds = match wait {
                Some(wait) => self.seeding.wait_timeout(seeds, wait).unwrap_or_else(PoisonError::into_inner).0,
                None => {
                    #[cfg(test)]
                    if let Some(hook) = self.before_park.get() {
                        hook(&seeds);
                    }
                    self.seeding.wait(seeds).unwrap_or_else(PoisonError::into_inner)
                }
            };
        }
        if let Some(n) = seeds.turned_away.unlogged(SEED_COOLDOWN) {
            log_warn!(self.log, "too many new streams to read their positions for pub/sub catch-up; those left out are caught up only once they get a message",
                "streams" => n, "queue" => SEED_QUEUE_LIMIT);
        }
        let soon = Instant::now() + SEED_SLACK;
        let next = || seeds.waiting.peek_mut().filter(|seed| seed.due <= soon).map(PeekMut::pop);
        Some(std::iter::from_fn(next).take(SEED_BATCH).collect())
    }

    fn catch_up(&self, read: Read) {
        let outcome = self.read_missed(&read);
        self.end(read, outcome);
    }

    /// Reads what the stream missed, trying again until the round's deadline;
    /// `None` when the stream no longer waits for this round.
    fn read_missed(&self, Read { stream, lane, round }: &Read) -> Option<Result<Missed, BrokerError>> {
        let broker = self.broker.get()?;
        let mut delay = RETRY_FIRST;
        loop {
            let from = {
                let mut st = lane.state();
                st.waits_for(round.id).ok()?;
                if let Some(hold) = &mut st.hold {
                    hold.reading = true;
                }
                st.position.clone()
            };
            if round.failing.load(Ordering::Acquire) && round.past_deadline() {
                return Some(Err(BrokerError { message: "gave up after the deadline".to_owned() }));
            }
            match read(broker.as_ref(), stream, &from) {
                Ok(missed) => {
                    // A read with a gap may start past messages received
                    // (before it, or while it was made) and not handed over
                    // yet: they go first, so the stream waits for them. One
                    // without a gap continues the stream: those messages are
                    // in it, or come after it.
                    if missed.gap.is_some() {
                        self.wait_handed(lane, round);
                    }
                    return Some(Ok(missed));
                }
                Err(e) => {
                    round.failing.store(true, Ordering::Release);
                    if Instant::now() + delay >= round.deadline || !self.pause(delay) {
                        return Some(Err(e));
                    }
                    delay = (delay * 2).min(RETRY_MAX);
                }
            }
        }
    }

    /// Waits until the subscriber handed over the messages it has received
    /// so far (the stream holds those it has not handed over yet), while the
    /// stream waits for `round` and until the round's deadline. It compares
    /// totals ([`Backlog`]), which a subscriber that hands messages over out
    /// of order can reach a little early ([`Shared::settled`]).
    fn wait_handed(&self, lane: &Lane, round: &Round) {
        let Some(backlog) = self.backlog.get() else { return };
        let received = backlog.received();
        let mut delay = BACKLOG_WAIT_FIRST;
        while backlog.handed() < received && !round.past_deadline() && lane.state().waits_for(round.id).is_ok() {
            if !self.pause(delay) {
                return;
            }
            delay = (delay * 2).min(BACKLOG_WAIT_MAX);
        }
    }

    /// Ends the stream's read with what it read (`outcome`, see
    /// [`Shared::read_missed`]), notes it in the round's report, and logs the
    /// report when it was the round's last read.
    fn end(&self, Read { stream, lane, round }: Read, outcome: Option<Result<Missed, BrokerError>>) {
        let (missed, result) = match outcome {
            None => (Vec::new(), None),
            Some(Ok(Missed { messages, gap })) => (messages, Some(Ok(gap))),
            Some(Err(e)) => (Vec::new(), Some(Err(e))),
        };
        let delivered = self.finish(&lane, round.id, missed);
        {
            let mut report = lock(&round.report);
            match (delivered, result) {
                (Ok(n), Some(Ok(gap))) => {
                    report.streams += 1;
                    report.messages += n;
                    match gap {
                        Some(Gap::Trimmed) => report.trimmed.add(&stream),
                        Some(Gap::NewEpoch) => report.new_epoch.add(&stream),
                        None => {}
                    }
                }
                (Ok(_), Some(Err(e))) => {
                    report.failed.add(&stream);
                    report.error.get_or_insert(e.message);
                }
                (Err(Unread::Superseded(Cause::Outage)), _) => report.superseded.add(&stream),
                (Err(Unread::Superseded(Cause::Dropped)), _) => report.read_again.add(&stream),
                _ => {}
            }
        }
        if round.left.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.report(&round);
        }
    }

    /// Logs what a catch-up did, once it is done.
    fn report(&self, round: &Round) {
        let r = lock(&round.report);
        let lines = round.cause.lines();
        let took = i64::try_from(round.started.elapsed().as_millis()).unwrap_or(i64::MAX);
        if r.streams > 0 || r.superseded.count + r.read_again.count == 0 {
            log_info!(self.log, lines.delivered,
                "streams" => r.streams, "messages" => r.messages, "took_ms" => took);
        }
        for (line, tally) in [(lines.superseded, &r.superseded), (lines.read_again, &r.read_again)] {
            if let Some(line) = line.filter(|_| tally.count > 0) {
                log_info!(self.log, line, "streams" => tally.count, "stream" => tally.example());
            }
        }
        if r.trimmed.count > 0 {
            log_warn!(self.log, lines.trimmed,
                "streams" => r.trimmed.count, "stream" => r.trimmed.example());
        }
        if r.new_epoch.count > 0 {
            log_warn!(self.log, lines.new_epoch,
                "streams" => r.new_epoch.count, "stream" => r.new_epoch.example());
        }
        if r.failed.count > 0 {
            log_error!(self.log, lines.failed,
                "streams" => r.failed.count, "stream" => r.failed.example(), "error" => r.error.clone().unwrap_or_default());
        }
        self.warn_overflowed(None, Duration::ZERO);
    }

    /// Counts a hold let go of on `stream` (if any), and logs those not
    /// logged yet when the last line is at least `every` old.
    fn warn_overflowed(&self, stream: Option<&str>, every: Duration) {
        let due = {
            let mut overflowed = lock(&self.overflowed);
            if let Some(stream) = stream {
                overflowed.releases.count += 1;
                if *overflowed.stream != *stream {
                    overflowed.stream = stream.into();
                }
            }
            overflowed.releases.unlogged(every).map(|n| (n, overflowed.stream.clone()))
        };
        if let Some((releases, stream)) = due {
            log_warn!(self.log, "too many live messages held while reading missed ones; delivering them without the missed messages",
                "stream" => &*stream, "message_limit" => HOLD_LIMIT, "byte_limit" => HOLD_BYTES, "releases" => releases);
        }
    }

    /// Stops the readers and hands every held message over. Under the
    /// changes' lock, so that no stream starts holding once it is done.
    fn stop(&self) {
        let _change = blocking::lock(&self.changes);
        {
            let mut queue = lock(&self.queue);
            self.enabled.store(false, Ordering::Release);
            if queue.stopped {
                return;
            }
            queue.stopped = true;
            queue.reads.clear();
            queue.dropped.clear();
        }
        self.work.notify_all();
        {
            let mut seeds = blocking::lock(&self.seeds);
            seeds.stopped = true;
            seeds.waiting.clear();
        }
        self.seeding.notify_all();
        for (_, lane) in self.lanes.all() {
            let mut st = lane.state();
            if let Some(hold) = st.hold.take() {
                self.hand_over(&mut st, hold.held);
            }
        }
        self.warn_overflowed(None, Duration::ZERO);
    }
}

/// Reads what came after `from` in `stream`.
fn read(broker: &dyn Broker, stream: &str, from: &StreamPosition) -> Result<Missed, BrokerError> {
    let kept = || broker.history_since(stream, 0).map(Option::unwrap_or_default);
    match from {
        StreamPosition::Unknown => Ok(Missed::default()),
        // The stream had no message, so its first one has offset 1: when
        // the history starts later, the first ones are gone. (One that keeps
        // nothing is not asked whether it has messages: an empty stream
        // would cost a second request.)
        StreamPosition::Empty => {
            let messages = kept()?;
            let trimmed = messages.first().is_some_and(|first| first.offset > 1);
            Ok(Missed { messages, gap: trimmed.then_some(Gap::Trimmed) })
        }
        StreamPosition::At { epoch, offset } => match broker.history_from(stream, epoch, *offset) {
            Ok(messages) => Ok(Missed { messages, gap: None }),
            // The position is no longer in the history (trimmed, expired, or
            // another epoch): what is left.
            Err(_) => left_after(kept()?, epoch, *offset, || {
                Ok(broker.stream_positions(&[stream])?.pop().unwrap_or_default())
            }),
        },
    }
}

/// The messages of `kept` (every kept message, oldest first, each with its
/// epoch) after (`epoch`, `offset`): the later ones of that epoch, then every
/// message after the last one of it (a newer epoch). `now` tells, when
/// nothing of the epoch is kept, whether messages after the position existed.
fn left_after(
    mut kept: Vec<StreamMessage>,
    epoch: &str,
    offset: u64,
    now: impl FnOnce() -> Result<StreamPosition, BrokerError>,
) -> Result<Missed, BrokerError> {
    let last_of_epoch = kept.iter().rposition(|m| m.epoch == epoch);
    let newer = kept.split_off(last_of_epoch.map_or(0, |i| i + 1));
    let mut messages: Vec<StreamMessage> = kept.into_iter().filter(|m| m.epoch == epoch && m.offset > offset).collect();
    let trimmed = messages.first().is_some_and(|m| m.offset > offset + 1);
    let gap = if !newer.is_empty() {
        Some(Gap::NewEpoch)
    } else if trimmed {
        Some(Gap::Trimmed)
    } else if last_of_epoch.is_none() {
        match now()? {
            StreamPosition::At { epoch: e, offset: o } if e == epoch && o > offset => Some(Gap::Trimmed),
            StreamPosition::At { epoch: e, .. } if e != epoch => Some(Gap::NewEpoch),
            _ => None,
        }
    } else {
        None
    };
    messages.extend(newer);
    Ok(Missed { messages, gap })
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::mpsc;
    use std::thread::JoinHandle;

    use serde_json::Value;

    use super::*;
    use crate::broker::{Cacheable, Config, Memory, PresenceInfoOptions, SystemClock};
    use crate::common::{PresenceEvent, PresenceInfo, PubSubMessage, StreamMessageMetadata};
    use crate::pubsub::Received;

    fn msg(epoch: &str, offset: u64) -> StreamMessage {
        StreamMessage { stream: "s".into(), epoch: epoch.into(), offset, ..Default::default() }
    }

    fn places(missed: &Missed) -> Vec<(String, u64)> {
        missed.messages.iter().map(|m| (m.epoch.clone(), m.offset)).collect()
    }

    fn not_read() -> Result<StreamPosition, BrokerError> {
        panic!("not read")
    }

    #[test]
    fn a_position_follows_the_highest_offset_of_its_epoch() {
        let mut p = StreamPosition::Unknown;
        assert!(p.precedes(&msg("e", 1)));
        p.advance(&msg("e", 3));
        assert_eq!(StreamPosition::At { epoch: "e".into(), offset: 3 }, p);
        p.advance(&msg("e", 2));
        assert_eq!(StreamPosition::At { epoch: "e".into(), offset: 3 }, p, "a lower offset does not move it back");
        assert!(!p.precedes(&msg("e", 3)) && p.precedes(&msg("e", 4)) && p.precedes(&msg("f", 1)));
        p.advance(&msg("f", 1));
        assert_eq!(StreamPosition::At { epoch: "f".into(), offset: 1 }, p, "another epoch replaces it");
        p.advance(&StreamMessage::default());
        assert_eq!(StreamPosition::At { epoch: "f".into(), offset: 1 }, p, "a message without a place leaves it");
        assert!(p.precedes(&StreamMessage::default()));
    }

    /// A hold that drops started is read again for them: a read that finds
    /// it (one whose hold was let go of meanwhile) does not count it as
    /// disconnected again. A stream without a position does not hold; it
    /// joins once it has one.
    #[test]
    fn a_hold_started_by_drops_is_read_again_for_them() {
        let mut st =
            LaneState { position: StreamPosition::At { epoch: "e".into(), offset: 1 }, ..LaneState::default() };
        let unseen = Unseen { received: 0, at: Instant::now() };
        assert!(st.hold_dropped(unseen));
        assert!(matches!(st.waits_for(5), Err(Unread::Superseded(Cause::Dropped))));
        let mut without = LaneState::default();
        assert!(!without.hold_dropped(unseen));
        assert!(without.hold.is_none() && without.dropped_unseen.is_some());
    }

    #[test]
    fn what_is_left_of_the_epoch_after_the_position() {
        let kept = vec![msg("e", 5), msg("e", 6), msg("e", 7)];
        let missed = left_after(kept, "e", 5, not_read).unwrap();
        assert_eq!(vec![("e".to_owned(), 6), ("e".to_owned(), 7)], places(&missed));
        assert_eq!(None, missed.gap);
    }

    #[test]
    fn missed_messages_no_longer_kept_are_a_gap() {
        let missed = left_after(vec![msg("e", 8), msg("e", 9)], "e", 5, not_read).unwrap();
        assert_eq!(vec![("e".to_owned(), 8), ("e".to_owned(), 9)], places(&missed));
        assert_eq!(Some(Gap::Trimmed), missed.gap);

        let now = || Ok(StreamPosition::At { epoch: "e".into(), offset: 9 });
        let missed = left_after(Vec::new(), "e", 5, now).unwrap();
        assert_eq!(
            (Vec::new(), Some(Gap::Trimmed)),
            (places(&missed), missed.gap),
            "nothing kept, but offset 9 existed"
        );
        let missed = left_after(Vec::new(), "e", 5, || Ok(StreamPosition::Empty)).unwrap();
        assert_eq!(Missed::default(), missed, "nothing kept, nothing known");
    }

    #[test]
    fn a_new_epoch_follows_the_rest_of_the_old_one() {
        let kept = vec![msg("old", 9), msg("e", 5), msg("e", 6), msg("f", 7), msg("f", 8)];
        let missed = left_after(kept, "e", 5, not_read).unwrap();
        let expected: Vec<(String, u64)> = [("e", 6), ("f", 7), ("f", 8)].map(|(e, o)| (e.to_owned(), o)).into();
        assert_eq!(expected, places(&missed));
        assert_eq!(Some(Gap::NewEpoch), missed.gap);

        let missed = left_after(vec![msg("f", 1), msg("f", 2)], "e", 5, not_read).unwrap();
        assert_eq!(vec![("f".to_owned(), 1), ("f".to_owned(), 2)], places(&missed), "nothing of the old epoch is kept");
        assert_eq!(Some(Gap::NewEpoch), missed.gap);
    }

    // --- A catch-up against a memory broker standing in for a shared one ---

    /// The memory broker, with reads that can fail, or wait for the test,
    /// and are counted.
    struct SharedBroker {
        memory: Memory,
        failures: AtomicUsize,
        blocked: Mutex<HashSet<String>>,
        unblocked: Condvar,
        reads: Mutex<Vec<String>>,
        /// The size of each `stream_positions` request.
        position_requests: Mutex<Vec<usize>>,
        reading: AtomicUsize,
        most_reading: AtomicUsize,
        /// How long each read takes, in milliseconds (slow reads).
        read_ms: AtomicU64,
        /// `stream_positions` tells nothing ([`StreamPosition::Unknown`]).
        unknown_positions: AtomicBool,
        /// Where each read reports that it waits for the test ([`Fixture::manual`]).
        gate: Mutex<Option<mpsc::Sender<ReadEvent>>>,
    }

    /// What a read run by the test did last.
    enum ReadEvent {
        Stopped(Gated),
        Ended,
    }

    /// Reports the end of a read run by the test, when it returns or panics.
    struct Ended(mpsc::Sender<ReadEvent>);

    impl Drop for Ended {
        fn drop(&mut self) {
            let _ = self.0.send(ReadEvent::Ended);
        }
    }

    /// A read stopped in the broker: it reads the history once let go, then
    /// returns (or fails, when let go with `false`) once let go again.
    struct Gated {
        go: mpsc::Sender<bool>,
        read: mpsc::Receiver<()>,
    }

    impl SharedBroker {
        fn new(history_limit: usize) -> Arc<Self> {
            let mut config = Config::new();
            config.history_limit = history_limit;
            Arc::new(Self {
                memory: Memory::new(None, None, &config, Arc::new(SystemClock)),
                failures: AtomicUsize::new(0),
                blocked: Mutex::default(),
                unblocked: Condvar::new(),
                reads: Mutex::default(),
                position_requests: Mutex::default(),
                reading: AtomicUsize::new(0),
                most_reading: AtomicUsize::new(0),
                read_ms: AtomicU64::new(0),
                unknown_positions: AtomicBool::new(false),
                gate: Mutex::default(),
            })
        }

        /// Stores a message, as another server would, and returns it as
        /// pub/sub delivers it.
        fn store(&self, stream: &str, data: &str) -> StreamMessage {
            let offset = self.memory.add(stream, data);
            StreamMessage {
                stream: stream.into(),
                data: data.into(),
                offset,
                epoch: self.memory.epoch(),
                ..Default::default()
            }
        }

        fn block(&self, stream: &str) {
            lock(&self.blocked).insert(stream.to_owned());
        }

        fn unblock(&self, stream: &str) {
            lock(&self.blocked).remove(stream);
            self.unblocked.notify_all();
        }

        fn position_requests(&self) -> Vec<usize> {
            lock(&self.position_requests).clone()
        }

        fn reads_of(&self, stream: &str) -> usize {
            lock(&self.reads).iter().filter(|s| *s == stream).count()
        }

        fn read<T>(&self, stream: &str, f: impl FnOnce() -> Result<T, BrokerError>) -> Result<T, BrokerError> {
            let now = self.reading.fetch_add(1, Ordering::SeqCst) + 1;
            self.most_reading.fetch_max(now, Ordering::SeqCst);
            lock(&self.reads).push(stream.to_owned());
            std::thread::sleep(Duration::from_millis(self.read_ms.load(Ordering::SeqCst)));
            let blocked = lock(&self.blocked);
            drop(self.unblocked.wait_while(blocked, |b| b.contains(stream)).unwrap_or_else(PoisonError::into_inner));
            let failed = self.failures.try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1)).is_ok();
            let result = if failed { Err(refused()) } else { self.gated(f) };
            self.reading.fetch_sub(1, Ordering::SeqCst);
            result
        }

        /// Runs `f` when the test lets the read go, if it gates reads.
        fn gated<T>(&self, f: impl FnOnce() -> Result<T, BrokerError>) -> Result<T, BrokerError> {
            let Some(gate) = lock(&self.gate).clone() else { return f() };
            let (go, wait) = mpsc::channel();
            let (done, read) = mpsc::channel();
            gate.send(ReadEvent::Stopped(Gated { go, read })).expect("the test takes the read");
            let _ = wait.recv();
            let result = f();
            let _ = done.send(());
            match wait.recv() {
                Ok(false) => {
                    // Unreachable: the read's next request fails too.
                    self.failures.fetch_add(1, Ordering::SeqCst);
                    Err(refused())
                }
                _ => result,
            }
        }
    }

    fn refused() -> BrokerError {
        BrokerError { message: "connection refused".into() }
    }

    impl Broker for SharedBroker {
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
        fn history_from(&self, stream: &str, epoch: &str, offset: u64) -> Result<Vec<StreamMessage>, BrokerError> {
            self.read(stream, || self.memory.history_from(stream, epoch, offset))
        }
        fn history_since(&self, stream: &str, ts: i64) -> Result<Option<Vec<StreamMessage>>, BrokerError> {
            self.read(stream, || self.memory.history_since(stream, ts))
        }
        fn commit_session(&self, _sid: &str, _session: &dyn Cacheable) -> Result<(), BrokerError> {
            Ok(())
        }
        fn restore_session(&self, _sid: &str) -> Result<Option<Vec<u8>>, BrokerError> {
            Ok(None)
        }
        fn take_session(&self, _: &str, _: &mut dyn FnMut(&[u8]) -> bool) -> Result<Option<Vec<u8>>, BrokerError> {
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
        fn presence_add(&self, _: &str, _: &str, _: &str, _: Value) -> Result<Option<PresenceEvent>, BrokerError> {
            Ok(None)
        }
        fn presence_remove(&self, _: &str, _: &str) -> Result<Option<PresenceEvent>, BrokerError> {
            Ok(None)
        }
        fn presence_replace(&self, _: &str, _: &str, _: &str, _: Value) -> Result<Option<PresenceEvent>, BrokerError> {
            Ok(None)
        }
        fn presence_info(&self, _: &str, _: Option<&PresenceInfoOptions>) -> Result<PresenceInfo, BrokerError> {
            Ok(PresenceInfo::default())
        }
        fn touch_presence(&self, _sid: &str) -> Result<(), BrokerError> {
            Ok(())
        }
        fn peak(&self, stream: &str) -> Result<Option<StreamMessage>, BrokerError> {
            self.read(stream, || self.memory.peak(stream))
        }
        fn shares_history(&self) -> bool {
            true
        }
        fn stream_positions(&self, streams: &[&str]) -> Result<Vec<StreamPosition>, BrokerError> {
            lock(&self.position_requests).push(streams.len());
            if self.unknown_positions.load(Ordering::SeqCst) {
                return Ok(vec![StreamPosition::Unknown; streams.len()]);
            }
            self.read(streams[0], || {
                streams
                    .iter()
                    .map(|s| {
                        Ok(match self.memory.peak(s)? {
                            Some(m) => StreamPosition::At { epoch: m.epoch, offset: m.offset },
                            None => StreamPosition::Empty,
                        })
                    })
                    .collect()
            })
        }
    }

    /// The node: records what it is handed, as (stream, data), a whisper's
    /// data marked as such.
    struct Node {
        broker: Option<Arc<SharedBroker>>,
        handed: Mutex<Vec<(String, String)>>,
    }

    impl Handler for Node {
        fn broadcast(&self, msg: &StreamMessage) {
            let whisper = msg.meta.as_ref().is_some_and(|m| m.whisper);
            let data = if whisper { format!("{} (whisper)", msg.data) } else { msg.data.clone() };
            lock(&self.handed).push((msg.stream.clone(), data));
        }
        fn execute_remote_command(&self, _: &RemoteCommandMessage) {}
        fn shared_history(&self) -> Option<Arc<dyn Broker>> {
            self.broker.clone().map(|b| b as Arc<dyn Broker>)
        }
    }

    struct Fixture {
        broker: Arc<SharedBroker>,
        node: Arc<Node>,
        catch_up: Arc<CatchUp>,
        /// The reads stopped in the broker ([`Fixture::manual`]).
        gated: Option<mpsc::Receiver<ReadEvent>>,
    }

    /// A read the test runs in place of the reader threads, stopped in the
    /// broker before it reads the history, or after.
    struct Reader {
        thread: JoinHandle<()>,
        gated: Gated,
        has_read: bool,
    }

    impl Reader {
        /// Lets the read take what the history holds now.
        fn read_history(&mut self) {
            if !self.has_read {
                self.gated.go.send(true).expect("the read waits");
                self.gated.read.recv().expect("the read reads");
                self.has_read = true;
            }
        }
    }

    const WAIT: Duration = Duration::from_secs(10);
    const SEED_DELAY_IN_TESTS: Duration = Duration::from_millis(30);

    fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
        let deadline = Instant::now() + WAIT;
        while !done() {
            assert!(Instant::now() < deadline, "timed out waiting until {what}");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    impl Fixture {
        fn new() -> Self {
            Self::with(100, CATCH_UP_DEADLINE)
        }

        fn with(history_limit: usize, deadline: Duration) -> Self {
            Self::logging(history_limit, deadline, Logger::default())
        }

        fn logging(history_limit: usize, deadline: Duration, log: Logger) -> Self {
            let broker = SharedBroker::new(history_limit);
            let node = Arc::new(Node { broker: Some(broker.clone()), handed: Mutex::default() });
            let catch_up = CatchUp::with_timing(node.clone(), log, deadline, SEED_DELAY_IN_TESTS);
            catch_up.start();
            assert!(catch_up.is_enabled());
            Self { broker, node, catch_up, gated: None }
        }

        /// A catch-up without reader or seed threads: the test runs each read
        /// itself ([`Fixture::start_read`]), and decides when it reads the
        /// history and when it returns.
        fn manual() -> Self {
            Self::manual_logging(Logger::default())
        }

        fn manual_logging(log: Logger) -> Self {
            let broker = SharedBroker::new(100);
            let (gate, gated) = mpsc::channel();
            *lock(&broker.gate) = Some(gate);
            let node = Arc::new(Node { broker: Some(broker.clone()), handed: Mutex::default() });
            let catch_up = CatchUp::new(node.clone(), log);
            assert!(catch_up.shared.broker.set(broker.clone()).is_ok());
            catch_up.shared.enabled.store(true, Ordering::Release);
            Self { broker, node, catch_up, gated: Some(gated) }
        }

        /// Starts the next queued read; `None` when it ended without reading
        /// (its stream no longer waits for it).
        fn start_read(&self) -> Option<Reader> {
            let read = lock(&self.catch_up.shared.queue).reads.pop_front().expect("a queued read");
            let shared = Arc::clone(&self.catch_up.shared);
            let ended = Ended(lock(&self.broker.gate).clone().expect("a manual fixture"));
            self.settle(std::thread::spawn(move || {
                let _ended = ended;
                shared.catch_up(read);
            }))
        }

        /// Subscribes to `stream` and hands its first message, "1", over live,
        /// which gives it a position without a seed.
        fn follow(&self, stream: &str) {
            self.catch_up.subscribed(stream);
            self.live(stream, "1");
        }

        fn queued_reads(&self) -> usize {
            lock(&self.catch_up.shared.queue).reads.len()
        }

        /// Lets `reader` return, after reading the history if it has not, and
        /// waits until its stream has what it read; `Some` when it failed and
        /// reads again.
        fn finish_read(&self, mut reader: Reader, succeeds: bool) -> Option<Reader> {
            reader.read_history();
            reader.gated.go.send(succeeds).expect("the read waits");
            self.settle(reader.thread)
        }

        /// Runs every queued read to its end.
        fn read_all(&self) {
            while self.queued_reads() > 0 {
                let mut reader = self.start_read();
                while let Some(r) = reader {
                    reader = self.finish_read(r, true);
                }
            }
        }

        /// Waits until `thread`, the only read let go, stops in the broker or
        /// ends.
        fn settle(&self, thread: JoinHandle<()>) -> Option<Reader> {
            let events = self.gated.as_ref().expect("a manual fixture");
            match events.recv_timeout(WAIT).expect("the read stops or ends") {
                ReadEvent::Stopped(gated) => Some(Reader { thread, gated, has_read: false }),
                ReadEvent::Ended => {
                    thread.join().expect("the read ends");
                    None
                }
            }
        }

        /// Subscribes to `stream` and waits until its position is known.
        fn subscribe(&self, stream: &str) {
            self.catch_up.subscribed(stream);
            let lane = self.catch_up.shared.lane(stream).expect("a lane");
            wait_until("the position is known", || lock(&lane.0).position != StreamPosition::Unknown);
        }

        /// The connection is back, with every stream subscribed.
        fn restore(&self) {
            self.catch_up.restored(self.catch_up.generation());
        }

        /// A message stored and delivered live.
        fn live(&self, stream: &str, data: &str) -> StreamMessage {
            let m = self.broker.store(stream, data);
            self.catch_up.broadcast(&m);
            m
        }

        fn handed(&self, stream: &str) -> Vec<String> {
            lock(&self.node.handed).iter().filter(|(s, _)| s == stream).map(|(_, d)| d.clone()).collect()
        }

        fn wait_handed(&self, stream: &str, expected: &[&str]) {
            wait_until(&format!("{stream} gets {expected:?}"), || self.handed(stream).len() >= expected.len());
            assert_eq!(expected, self.handed(stream), "{stream}");
        }

        fn held(&self, stream: &str) -> Option<usize> {
            let lane = self.catch_up.shared.lane(stream)?;
            lock(&lane.0).hold.as_ref().map(|h| h.held.len())
        }
    }

    #[test]
    fn deviation_d146_missed_messages_are_delivered_once_in_order_before_later_ones() {
        let f = Fixture::new();
        f.subscribe("s");
        f.live("s", "1");
        f.catch_up.lost();
        f.broker.block("s");
        let missed: Vec<StreamMessage> = (2..=4).map(|n| f.broker.store("s", &n.to_string())).collect();
        f.restore();
        wait_until("the read starts", || f.broker.reads_of("s") > 0);
        // Live again: the last missed message arrives live too, then later ones.
        f.catch_up.broadcast(&missed[2]);
        f.live("s", "5");
        f.live("s", "6");
        assert_eq!(vec!["1"], f.handed("s"), "held while the read is in flight");
        assert_eq!(Some(3), f.held("s"));
        f.broker.unblock("s");
        f.wait_handed("s", &["1", "2", "3", "4", "5", "6"]);
        f.live("s", "7");
        f.wait_handed("s", &["1", "2", "3", "4", "5", "6", "7"]);
        assert_eq!(None, f.held("s"));
    }

    /// Pins D-229: messages a subscriber dropped while its connection
    /// stayed up are read from the history and handed over once, in order,
    /// before the later ones, which wait meanwhile.
    #[test]
    fn deviation_d229_dropped_messages_are_delivered_once_in_order_before_later_ones() {
        let f = Fixture::new();
        f.subscribe("s");
        f.live("s", "1");
        f.broker.block("s");
        // Dropped on their way here.
        let _: Vec<StreamMessage> = (2..=3).map(|n| f.broker.store("s", &n.to_string())).collect();
        f.catch_up.dropped(Dropped::Streams(&["s"]));
        wait_until("the read starts", || f.broker.reads_of("s") > 0);
        f.live("s", "4");
        assert_eq!(vec!["1"], f.handed("s"), "held while the read is in flight");
        f.broker.unblock("s");
        f.wait_handed("s", &["1", "2", "3", "4"]);
        f.live("s", "5");
        f.wait_handed("s", &["1", "2", "3", "4", "5"]);
        assert_eq!(None, f.held("s"));
    }

    /// Pins D-229: drops reported while the connection is down change
    /// nothing: the streams keep holding, and the catch-up once the
    /// connection is back reads the dropped messages with the missed ones.
    #[test]
    fn deviation_d229_drops_while_disconnected_wait_for_the_connection() {
        let f = Fixture::new();
        f.subscribe("s");
        f.live("s", "1");
        f.catch_up.lost();
        let (connection, reads) = (f.catch_up.generation(), f.broker.reads_of("s"));
        f.broker.store("s", "2");
        f.catch_up.dropped(Dropped::All);
        assert_eq!(connection, f.catch_up.generation(), "no loss of its own");
        f.live("s", "3");
        assert_eq!(Some(1), f.held("s"), "still held");
        assert_eq!(reads, f.broker.reads_of("s"), "not read before the connection is back");
        f.catch_up.restored(connection);
        f.wait_handed("s", &["1", "2", "3"]);
    }

    /// Pins D-229: only the streams that dropped messages hold; the others
    /// go on live.
    #[test]
    fn deviation_d229_only_the_streams_that_dropped_messages_hold() {
        let f = Fixture::manual();
        for s in ["s", "t", "u"] {
            f.follow(s);
        }
        f.catch_up.dropped(Dropped::Streams(&["s", "gone"]));
        f.catch_up.dropped(Dropped::Matching(&|s: &str| s == "t"));
        f.live("u", "2");
        assert_eq!((Some(0), Some(0), None), (f.held("s"), f.held("t"), f.held("u")));
        assert_eq!(vec!["1", "2"], f.handed("u"));
        assert_eq!(2, lock(&f.catch_up.shared.queue).dropped.len());
    }

    /// Pins D-229: a stream whose read is queued keeps its place when more
    /// messages are dropped (the read covers them); one whose read started
    /// is read again by the next catch-up, and only it.
    #[test]
    fn deviation_d229_a_queued_read_keeps_its_place_and_a_started_one_is_read_again() {
        let f = Fixture::manual();
        f.follow("s");
        f.follow("t");
        f.catch_up.dropped(Dropped::All);
        f.catch_up.shared.read_dropped();
        assert_eq!(2, f.queued_reads());
        let reader = f.start_read().expect("the stream is read");
        f.broker.store("s", "2");
        f.broker.store("t", "2");
        f.catch_up.dropped(Dropped::All);
        assert_eq!(1, f.queued_reads(), "the queued read stays");
        assert_eq!(1, lock(&f.catch_up.shared.queue).dropped.len(), "the started one waits for the next");
        assert!(f.finish_read(reader, true).is_none());
        f.read_all();
        f.catch_up.shared.read_dropped();
        f.read_all();
        f.live("s", "3");
        f.live("t", "3");
        assert_eq!(vec!["1", "2", "3"], f.handed("s"));
        assert_eq!(vec!["1", "2", "3"], f.handed("t"));
        assert_eq!(3, f.broker.reads_of("s") + f.broker.reads_of("t"), "one read again");
    }

    /// Pins D-229: a stream whose catch-up after an outage is under way when
    /// its messages are dropped is read again with the drops; the outage's
    /// catch-up does not log it as disconnected again.
    #[test]
    fn deviation_d229_a_stream_read_again_for_drops_is_not_logged_as_disconnected() {
        crate::logger::captured::install();
        let f = Fixture::manual_logging(Logger::root().with("test", "read-again-for-drops"));
        f.follow("s");
        f.catch_up.lost();
        f.restore();
        let reader = f.start_read().expect("the stream is read");
        f.catch_up.dropped(Dropped::Streams(&["s"]));
        assert!(f.finish_read(reader, true).is_none());
        f.catch_up.shared.read_dropped();
        f.read_all();
        let lines: Vec<String> =
            crate::logger::captured::records(|r| r.attrs.first().is_some_and(|a| a == "test=read-again-for-drops"))
                .into_iter()
                .map(|r| r.msg)
                .collect();
        assert!(!lines.iter().any(|l| l.contains("disconnected again")), "{lines:?}");
        assert!(lines.iter().any(|l| l.starts_with("delivered the pub/sub messages dropped")), "{lines:?}");
    }

    /// A drop that waits for the changes' lock while the catch-up stops
    /// leaves no stream holding: its messages are not kept back once the
    /// catch-up has stopped.
    #[test]
    fn a_drop_during_the_stop_leaves_no_stream_holding() {
        let f = Fixture::manual();
        f.follow("s");
        let change = lock(&f.catch_up.shared.changes);
        let drop_thread = {
            let catch_up = Arc::clone(&f.catch_up);
            std::thread::spawn(move || catch_up.dropped(Dropped::Streams(&["s"])))
        };
        std::thread::sleep(Duration::from_millis(50));
        let stop_thread = {
            let shared = Arc::clone(&f.catch_up.shared);
            std::thread::spawn(move || shared.stop())
        };
        std::thread::sleep(Duration::from_millis(50));
        drop(change);
        drop_thread.join().unwrap();
        stop_thread.join().unwrap();
        assert_eq!(None, f.held("s"), "nothing held after the stop");
    }

    /// The position of the stream at `f`'s lane for `stream`.
    fn position_of(f: &Fixture, stream: &str) -> StreamPosition {
        lock(&f.catch_up.shared.lane(stream).expect("a lane").0).position.clone()
    }

    /// Pins D-229: a stream whose messages were dropped before it had a
    /// position, and that is empty, takes the empty position its seed reads
    /// at once: an outage later is caught up as for any other stream.
    #[test]
    fn deviation_d229_an_empty_stream_dropped_before_its_seed_is_caught_up_after_an_outage() {
        let f = Fixture::new();
        f.catch_up.subscribed("s");
        f.catch_up.dropped(Dropped::Streams(&["s"]));
        wait_until("the seed is taken", || position_of(&f, "s") == StreamPosition::Empty);
        f.catch_up.lost();
        f.broker.store("s", "1");
        f.restore();
        f.wait_handed("s", &["1"]);
    }

    /// Pins D-229: a stream whose messages were dropped before it had a
    /// position takes the position its seed reads once the messages received
    /// before the drop were handed over (one of them may be its own), or once
    /// the mark is older than the catch-up's deadline. Until then it is not
    /// asked again; once settled, it is asked once more.
    #[test]
    fn deviation_d229_a_stream_dropped_before_its_seed_takes_it_once_the_earlier_messages_are_handed_over() {
        let at_two = |f: &Fixture| StreamPosition::At { epoch: f.broker.memory.epoch(), offset: 2 };
        for (deadline, handed) in [(Duration::from_secs(60), true), (Duration::from_secs(2), false)] {
            let f = Fixture::with(100, deadline);
            let queued = Arc::new(Queued::default());
            f.catch_up.set_backlog(queued.clone());
            f.broker.store("s", "1");
            f.broker.store("s", "2");
            queued.received.store(1, Ordering::SeqCst);
            f.catch_up.subscribed("s");
            f.catch_up.dropped(Dropped::Streams(&["s"]));
            wait_until("the seed is answered", || f.broker.position_requests().len() == 1);
            // Several seed delays: no request while the mark is not settled.
            std::thread::sleep(SEED_DELAY_IN_TESTS * 4);
            assert_eq!(StreamPosition::Unknown, position_of(&f, "s"), "waits");
            assert_eq!(1, f.broker.position_requests().len(), "not asked again yet");
            if handed {
                queued.handed.store(1, Ordering::SeqCst);
            }
            wait_until("the seed is taken", || position_of(&f, "s") == at_two(&f));
            assert_eq!(2, f.broker.position_requests().len(), "asked once more");
        }
    }

    /// A seed answer that tells nothing (the broker could not say where the
    /// stream is) keeps the mark of drops before the stream had a position.
    #[test]
    fn a_seed_that_tells_nothing_keeps_the_mark() {
        let f = Fixture::new();
        f.broker.unknown_positions.store(true, Ordering::SeqCst);
        f.catch_up.subscribed("s");
        f.catch_up.dropped(Dropped::Streams(&["s"]));
        wait_until("the seed is answered", || lock(&f.catch_up.shared.seeds).asked.contains_key("s"));
        let lane = f.catch_up.shared.lane("s").expect("a lane");
        let st = lock(&lane.0);
        assert_eq!(StreamPosition::Unknown, st.position);
        assert!(st.dropped_unseen.is_some(), "the mark stays");
    }

    /// A mark older than the catch-up's deadline is cleared by the stream's
    /// first message, which starts no hold and no catch-up.
    #[test]
    fn a_stale_mark_is_cleared_not_acted_on() {
        let f = Fixture::with(100, Duration::from_millis(100));
        f.broker.failures.store(usize::MAX, Ordering::SeqCst);
        f.catch_up.subscribed("s");
        f.catch_up.dropped(Dropped::Streams(&["s"]));
        std::thread::sleep(Duration::from_millis(200));
        f.live("s", "1");
        assert_eq!(None, f.held("s"), "no hold");
        assert!(lock(&f.catch_up.shared.queue).dropped.is_empty(), "no catch-up");
        assert!(lock(&f.catch_up.shared.lane("s").expect("a lane").0).dropped_unseen.is_none(), "cleared");
    }

    /// Pins D-229: drops that keep coming are read together, at most one
    /// catch-up starting every [`DROP_ROUND_SPACING`], each stream read once
    /// per catch-up; every stream gets every message once, in order, soon
    /// after the drops stop, and streams subscribed meanwhile get their
    /// position.
    #[test]
    fn deviation_d229_drops_that_keep_coming_are_read_together() {
        const STREAMS: usize = 400;
        const STORM: Duration = Duration::from_secs(2);
        let f = Fixture::with(10_000, CATCH_UP_DEADLINE);
        let streams: Vec<String> = (0..STREAMS).map(|i| format!("s{i}")).collect();
        for s in &streams {
            f.follow(s);
        }
        // A pass over every stream takes about half the spacing.
        f.broker.read_ms.store(5, Ordering::SeqCst);
        let rounds = f.catch_up.shared.rounds.load(Ordering::SeqCst);
        let storm = {
            let (broker, catch_up, streams) = (Arc::clone(&f.broker), Arc::clone(&f.catch_up), streams.clone());
            std::thread::spawn(move || {
                let names: Vec<&str> = streams.iter().map(String::as_str).collect();
                let started = Instant::now();
                let mut n = 2;
                while started.elapsed() < STORM {
                    for s in &names {
                        broker.store(s, &n.to_string());
                    }
                    catch_up.dropped(Dropped::Streams(&names));
                    for s in &names {
                        catch_up.broadcast(&broker.store(s, &(n + 1).to_string()));
                    }
                    n += 2;
                    std::thread::sleep(Duration::from_millis(20));
                }
                (n, started.elapsed(), Instant::now())
            })
        };
        f.subscribe("seeded");
        assert!(!storm.is_finished(), "a stream subscribed meanwhile gets its position");
        let (end, storm_took, stopped) = storm.join().expect("the drops");
        let expected: Vec<String> = (1..end).map(|n| n.to_string()).collect();
        let expected: Vec<&str> = expected.iter().map(String::as_str).collect();
        for s in &streams {
            f.wait_handed(s, &expected);
        }
        let took = stopped.elapsed();
        let reads = streams.iter().map(|s| f.broker.reads_of(s)).max().unwrap_or_default();
        let rounds = f.catch_up.shared.rounds.load(Ordering::SeqCst) - rounds;
        assert!(streams.iter().all(|s| f.held(s).is_none()), "nothing held");
        // One catch-up starts per spacing while the drops last, plus the one
        // after them (and one for a drop landing as it starts); each reads a
        // stream once. Times are bounded loosely: a loaded machine is slow.
        let most_rounds = storm_took.as_millis().div_ceil(DROP_ROUND_SPACING.as_millis()) as u64 + 2;
        assert!(rounds <= most_rounds, "{rounds} catch-ups in {storm_took:?} of drops");
        assert!(reads as u64 <= rounds, "a stream read {reads} times in {rounds} catch-ups");
        assert!(took < DROP_ROUND_SPACING + Duration::from_secs(10), "held {took:?} after the drops stopped");
    }

    /// A subscriber that queues what it receives: how far it is.
    #[derive(Default)]
    struct Queued {
        received: AtomicU64,
        handed: AtomicU64,
    }

    impl Backlog for Queued {
        fn received(&self) -> u64 {
            self.received.load(Ordering::SeqCst)
        }
        fn handed(&self) -> u64 {
            self.handed.load(Ordering::SeqCst)
        }
    }

    /// Pins D-229: when the history keeps fewer messages than were dropped
    /// and more wait behind the drops, the read waits for those received
    /// before it: they go first, then what was read, in offset order.
    #[test]
    fn deviation_d229_messages_queued_behind_the_drops_go_before_what_is_read() {
        let f = Fixture::with(100, CATCH_UP_DEADLINE);
        let queued = Arc::new(Queued::default());
        f.catch_up.set_backlog(queued.clone());
        f.follow("s");
        let stored: Vec<StreamMessage> = (2..=1000).map(|n| f.broker.store("s", &n.to_string())).collect();
        // 2..=300 dropped, the rest received behind the drops.
        let behind = &stored[299..];
        queued.received.store(behind.len() as u64, Ordering::SeqCst);
        f.catch_up.dropped(Dropped::Streams(&["s"]));
        wait_until("the read starts", || f.broker.reads_of("s") > 0);
        for m in behind {
            f.catch_up.broadcast(m);
            queued.handed.fetch_add(1, Ordering::SeqCst);
        }
        let expected: Vec<String> = std::iter::once(1).chain(301..=1000).map(|n| n.to_string()).collect();
        let expected: Vec<&str> = expected.iter().map(String::as_str).collect();
        f.wait_handed("s", &expected);
        assert_eq!(None, f.held("s"));
    }

    /// Pins D-229: a stream known to be empty whose history no longer has
    /// its first messages when it is read has a gap too: the messages
    /// received behind the drops go first, then what was read.
    #[test]
    fn deviation_d229_an_empty_stream_read_past_its_first_messages_waits_for_those_received() {
        let f = Fixture::manual();
        let queued = Arc::new(Queued::default());
        f.catch_up.set_backlog(queued.clone());
        f.catch_up.subscribed("s");
        lock(&f.catch_up.shared.lane("s").expect("a lane").0).position = StreamPosition::Empty;
        let stored: Vec<StreamMessage> = (1..=1000).map(|n| f.broker.store("s", &n.to_string())).collect();
        f.catch_up.dropped(Dropped::Streams(&["s"]));
        f.catch_up.shared.read_dropped();
        let mut reader = f.start_read().expect("the stream is read");
        reader.read_history();
        // 1..=300 dropped, the rest received behind the drops, handed over
        // once the read has had time to end.
        let behind = &stored[300..];
        queued.received.store(behind.len() as u64, Ordering::SeqCst);
        reader.gated.go.send(true).expect("the read waits");
        std::thread::sleep(Duration::from_millis(200));
        for m in behind {
            f.catch_up.broadcast(m);
            queued.handed.fetch_add(1, Ordering::SeqCst);
        }
        assert!(f.settle(reader.thread).is_none());
        let expected: Vec<String> = (301..=1000).map(|n| n.to_string()).collect();
        let handed = f.handed("s");
        let first_difference = handed.iter().zip(&expected).position(|(got, want)| got != want);
        assert!(
            handed == expected,
            "{} of {} handed, first difference at {first_difference:?}",
            handed.len(),
            expected.len()
        );
    }

    /// Pins D-146: when a read finds the stream in a new epoch, the held
    /// messages of the epoch it was in go before what was read, and the
    /// stream's position ends in the new epoch.
    #[test]
    fn deviation_d146_held_messages_of_the_old_epoch_go_before_a_new_one() {
        let f = Fixture::manual();
        f.follow("s");
        f.catch_up.lost();
        f.restore();
        f.live("s", "old 2");
        let new = |offset: u64| StreamMessage {
            stream: "s".into(),
            data: format!("new {offset}"),
            offset,
            epoch: "newer".into(),
            ..Default::default()
        };
        let read = lock(&f.catch_up.shared.queue).reads.pop_front().expect("a queued read");
        let lane = Arc::clone(&read.lane);
        let missed = Missed { messages: vec![new(1), new(2)], gap: Some(Gap::NewEpoch) };
        f.catch_up.shared.end(read, Some(Ok(missed)));
        assert_eq!(vec!["1", "old 2", "new 1", "new 2"], f.handed("s"));
        assert_eq!(StreamPosition::At { epoch: "newer".into(), offset: 2 }, lane.state().position);
    }

    /// Pins D-229: the messages a read waits for include those received
    /// while it was made.
    #[test]
    fn deviation_d229_messages_received_during_the_read_go_before_what_is_read() {
        let f = Fixture::manual();
        let queued = Arc::new(Queued::default());
        f.catch_up.set_backlog(queued.clone());
        f.follow("s");
        let stored: Vec<StreamMessage> = (2..=1000).map(|n| f.broker.store("s", &n.to_string())).collect();
        f.catch_up.dropped(Dropped::Streams(&["s"]));
        f.catch_up.shared.read_dropped();
        // The position is no longer in the history: what is kept is read.
        let mut reader = f.start_read().expect("the stream is read");
        reader.read_history();
        reader.gated.go.send(true).expect("the read waits");
        let mut reader = f.settle(reader.thread).expect("what is kept is read");
        reader.read_history();
        // 2..=300 dropped, the rest received while the read is made.
        let behind = &stored[299..];
        queued.received.store(behind.len() as u64, Ordering::SeqCst);
        reader.gated.go.send(true).expect("the read waits");
        for m in behind {
            f.catch_up.broadcast(m);
            queued.handed.fetch_add(1, Ordering::SeqCst);
        }
        assert!(f.settle(reader.thread).is_none());
        let expected: Vec<String> = std::iter::once(1).chain(301..=1000).map(|n| n.to_string()).collect();
        let handed = f.handed("s");
        let first_difference = handed.iter().zip(&expected).position(|(got, want)| got != want);
        assert!(
            handed == expected,
            "{} of {} handed, first difference at {first_difference:?}",
            handed.len(),
            expected.len()
        );
    }

    /// Pins D-229: a read without a gap waits for nothing, however far
    /// behind the subscriber is.
    #[test]
    fn deviation_d229_a_read_without_a_gap_does_not_wait_for_the_subscriber() {
        let f = Fixture::with(100, Duration::from_secs(60));
        let queued = Arc::new(Queued::default());
        f.catch_up.set_backlog(queued.clone());
        queued.received.store(1000, Ordering::SeqCst);
        f.follow("s");
        f.broker.store("s", "2");
        f.catch_up.dropped(Dropped::Streams(&["s"]));
        f.wait_handed("s", &["1", "2"]);
        assert_eq!(None, f.held("s"));
    }

    #[test]
    fn deviation_d146_a_stream_quiet_since_it_was_subscribed_is_caught_up() {
        let f = Fixture::new();
        f.broker.store("s", "before");
        f.subscribe("s");
        f.broker.store("t", "before");
        f.subscribe("empty");
        f.catch_up.lost();
        f.broker.store("s", "missed");
        f.broker.store("empty", "missed");
        f.restore();
        f.wait_handed("s", &["missed"]);
        f.wait_handed("empty", &["missed"]);
    }

    #[test]
    fn deviation_d146_a_quiet_stream_gets_nothing_and_goes_on_live() {
        let f = Fixture::new();
        f.subscribe("s");
        f.live("s", "1");
        let reads = f.broker.reads_of("s");
        f.catch_up.lost();
        f.restore();
        wait_until("the hold ends", || f.held("s").is_none());
        f.live("s", "2");
        f.wait_handed("s", &["1", "2"]);
        assert_eq!(reads + 1, f.broker.reads_of("s"), "one read from the known position");
    }

    #[test]
    fn deviation_d146_streams_without_subscribers_are_not_read() {
        let f = Fixture::new();
        f.subscribe("gone");
        f.live("gone", "1");
        f.catch_up.unsubscribed("gone");
        let reads = f.broker.reads_of("gone");
        f.catch_up.lost();
        f.broker.store("gone", "2");
        f.broker.store("never", "1");
        f.restore();
        let other = f.broker.store("never", "2");
        f.catch_up.broadcast(&other);
        f.wait_handed("never", &["2"]);
        assert_eq!((reads, 0), (f.broker.reads_of("gone"), f.broker.reads_of("never")));
        assert_eq!(0, f.catch_up.streams());
        assert_eq!(vec!["1"], f.handed("gone"));
    }

    #[test]
    fn deviation_d146_what_is_left_is_delivered_when_the_history_lost_some() {
        let f = Fixture::with(3, CATCH_UP_DEADLINE);
        f.subscribe("s");
        f.live("s", "1");
        f.catch_up.lost();
        for n in 2..=8 {
            f.broker.store("s", &n.to_string());
        }
        f.restore();
        f.wait_handed("s", &["1", "6", "7", "8"]);
    }

    #[test]
    fn deviation_d146_a_new_epoch_is_delivered_from_what_is_kept() {
        let f = Fixture::new();
        f.subscribe("s");
        f.live("s", "1");
        f.catch_up.lost();
        f.broker.memory.set_epoch("new");
        f.broker.store("s", "2");
        f.restore();
        // The memory broker reports every kept message in its current epoch.
        f.wait_handed("s", &["1", "1", "2"]);
        f.live("s", "3");
        f.wait_handed("s", &["1", "1", "2", "3"]);
    }

    /// A whisper from another server arrives as the `whisper` command on its
    /// stream's channel (D-155): while the stream is caught up it is held
    /// with the stream's messages and handed over in the order they arrived,
    /// still a whisper; afterwards it goes straight on. It used to reach the
    /// node at once, ahead of the messages held before it. (A whisper has no
    /// offset: messages the read delivers come before every held one.)
    #[test]
    fn a_whisper_command_keeps_its_place_among_the_held_messages() {
        let f = Fixture::manual();
        f.follow("s");
        f.catch_up.lost();
        f.restore();
        let mut reader = f.start_read().expect("the stream is read");
        reader.read_history();
        // As a subscriber hands on the whisper command it receives.
        let whisper = |data: &str| {
            let meta = StreamMessageMetadata { exclude_socket: "sender".into(), transient: true, ..Default::default() };
            let msg = StreamMessage { stream: "s".into(), data: data.into(), meta: Some(meta), ..Default::default() };
            match Received::from(PubSubMessage::RemoteCommand(RemoteCommandMessage::whisper(&msg))) {
                Received::Whisper(whisper) => whisper,
                other => panic!("not a whisper: {other:?}"),
            }
        };
        f.live("s", "2");
        f.catch_up.broadcast(&whisper("w"));
        f.live("s", "3");
        assert_eq!(vec!["1"], f.handed("s"), "held while the read is in flight");
        assert_eq!(Some(3), f.held("s"));
        assert!(f.finish_read(reader, true).is_none());
        assert_eq!(vec!["1", "2", "w (whisper)", "3"], f.handed("s"));
        f.catch_up.broadcast(&whisper("later"));
        assert_eq!(vec!["1", "2", "w (whisper)", "3", "later (whisper)"], f.handed("s"));
    }

    #[test]
    fn deviation_d146_a_stream_subscribed_during_a_catch_up_is_delivered_at_once() {
        let f = Fixture::new();
        f.subscribe("s");
        f.live("s", "1");
        f.catch_up.lost();
        f.broker.block("s");
        f.restore();
        wait_until("the read starts", || f.broker.reads_of("s") > 0);
        f.subscribe("new");
        f.live("new", "1");
        f.live("s", "2");
        f.wait_handed("new", &["1"]);
        assert_eq!(vec!["1"], f.handed("s"));
        f.catch_up.subscribed("s");
        assert_eq!(Some(1), f.held("s"), "a further subscriber leaves the catch-up as it is");
        f.broker.unblock("s");
        f.wait_handed("s", &["1", "2"]);
    }

    #[test]
    fn deviation_d146_shutting_down_mid_catch_up_hands_the_held_messages_over() {
        let f = Fixture::new();
        f.subscribe("s");
        f.live("s", "1");
        f.catch_up.lost();
        f.broker.block("s");
        f.broker.store("s", "2");
        f.restore();
        wait_until("the read starts", || f.broker.reads_of("s") > 0);
        f.live("s", "3");
        f.catch_up.shutdown();
        assert_eq!(vec!["1", "3"], f.handed("s"), "the held message, without the read");
        f.live("s", "4");
        f.broker.unblock("s");
        f.wait_handed("s", &["1", "3", "4"]);
        std::thread::sleep(Duration::from_millis(50));
        assert_eq!(vec!["1", "3", "4"], f.handed("s"), "the read that ends after shutdown delivers nothing");
        assert!(!f.catch_up.is_enabled());
    }

    #[test]
    fn deviation_d146_reads_are_bounded_and_a_slow_one_holds_back_its_stream_only() {
        let f = Fixture::new();
        let streams: Vec<String> = (0..40).map(|i| format!("s{i}")).collect();
        for s in &streams {
            f.subscribe(s);
            f.live(s, "1");
        }
        f.broker.most_reading.store(0, Ordering::SeqCst);
        f.catch_up.lost();
        f.broker.block("s0");
        for s in &streams {
            f.broker.store(s, "2");
        }
        f.restore();
        for s in &streams[1..] {
            f.wait_handed(s, &["1", "2"]);
            f.live(s, "3");
            f.wait_handed(s, &["1", "2", "3"]);
        }
        f.live("s0", "3");
        assert_eq!(vec!["1"], f.handed("s0"));
        f.broker.unblock("s0");
        f.wait_handed("s0", &["1", "2", "3"]);
        let most = f.broker.most_reading.load(Ordering::SeqCst);
        assert!((1..=READERS).contains(&most), "{most} reads at once");
    }

    #[test]
    fn deviation_d146_a_failed_read_is_tried_again() {
        let f = Fixture::new();
        f.subscribe("s");
        f.live("s", "1");
        f.catch_up.lost();
        f.broker.store("s", "2");
        f.broker.failures.store(5, Ordering::SeqCst);
        f.restore();
        f.live("s", "3");
        f.wait_handed("s", &["1", "2", "3"]);
    }

    #[test]
    fn deviation_d146_after_the_deadline_the_held_messages_go_without_the_missed_ones() {
        let f = Fixture::with(100, Duration::from_millis(500));
        f.subscribe("s");
        f.live("s", "1");
        f.catch_up.lost();
        f.broker.store("s", "2");
        f.broker.failures.store(usize::MAX, Ordering::SeqCst);
        f.restore();
        f.live("s", "3");
        f.wait_handed("s", &["1", "3"]);
        f.live("s", "4");
        f.wait_handed("s", &["1", "3", "4"]);
    }

    #[test]
    fn catch_up_shares_its_byte_limit_across_streams_and_releases_it_on_overflow_and_unsubscribe() {
        let f = Fixture::manual();
        f.follow("s");
        f.follow("t");
        f.catch_up.lost();
        let shared = &f.catch_up.shared;
        let msg = StreamMessage { stream: "s".into(), data: "x".repeat(512 << 10), ..Default::default() };
        let size = msg.queued_bytes();
        // Leave room for exactly two copies, well below the message limit.
        let _reserved = shared.hold_bytes.try_acquire_many((HOLD_BYTES - size * 2) as u32).unwrap();
        f.catch_up.broadcast(&msg);
        let other = StreamMessage { stream: "t".into(), ..msg.clone() };
        f.catch_up.broadcast(&other);
        assert_eq!(0, shared.hold_bytes.available_permits());
        assert_eq!((Some(1), Some(1)), (f.held("s"), f.held("t")));

        f.catch_up.broadcast(&msg);
        assert_eq!((None, Some(1)), (f.held("s"), f.held("t")));
        assert_eq!(vec!["1", &msg.data, &msg.data], f.handed("s"));
        assert_eq!(1, lock(&shared.overflowed).releases.count);
        assert_eq!(size, shared.hold_bytes.available_permits());
        f.catch_up.unsubscribed("t");
        assert_eq!(2 * size, shared.hold_bytes.available_permits());
    }

    #[test]
    fn deviation_d146_a_stream_holding_too_much_goes_on_live() {
        let f = Fixture::new();
        f.subscribe("s");
        f.live("s", "0");
        f.catch_up.lost();
        f.broker.block("s");
        f.restore();
        wait_until("the read starts", || f.broker.reads_of("s") > 0);
        for n in 1..=HOLD_LIMIT {
            f.live("s", &n.to_string());
        }
        assert_eq!(1, f.handed("s").len());
        f.live("s", "last");
        assert_eq!(HOLD_LIMIT + 2, f.handed("s").len(), "everything held, then the new one");
        f.broker.unblock("s");
        std::thread::sleep(Duration::from_millis(50));
        assert_eq!(HOLD_LIMIT + 2, f.handed("s").len(), "the read delivers nothing more");
    }

    /// The holds let go of within a second of a warning are counted in a
    /// later one, at the latest with the catch-up's line.
    #[test]
    fn holds_let_go_of_within_a_second_are_logged_later() {
        crate::logger::captured::install();
        let log = Logger::root().with("test", "holds-let-go-of");
        let f = Fixture::logging(100, CATCH_UP_DEADLINE, log);
        for stream in ["s", "t"] {
            f.subscribe(stream);
            f.live(stream, "0");
            f.broker.block(stream);
        }
        f.catch_up.lost();
        f.restore();
        wait_until("the reads start", || f.broker.reads_of("s") > 0 && f.broker.reads_of("t") > 0);
        for stream in ["s", "t"] {
            for n in 0..=HOLD_LIMIT {
                f.live(stream, &n.to_string());
            }
        }
        let warnings = || {
            crate::logger::captured::records(|r| {
                r.attrs.first().is_some_and(|a| a == "test=holds-let-go-of") && r.level == crate::logger::Level::Warn
            })
        };
        f.broker.unblock("s");
        f.broker.unblock("t");
        wait_until("both are logged", || {
            warnings().iter().filter(|r| r.attrs.iter().any(|a| a == "releases=1")).count() == 2
        });
        let last = warnings().pop().expect("a warning");
        assert!(last.msg.starts_with("too many live messages held"), "{last:?}");
        assert!(last.attrs.iter().any(|a| a == "stream=t"), "{last:?}");
    }

    #[test]
    fn deviation_d146_a_position_read_across_a_loss_is_not_used() {
        let f = Fixture::new();
        f.broker.block("s");
        f.catch_up.subscribed("s");
        wait_until("the position is read", || f.broker.reads_of("s") > 0);
        f.catch_up.lost();
        f.broker.store("s", "missed");
        f.broker.unblock("s");
        std::thread::sleep(Duration::from_millis(50));
        let lane = f.catch_up.shared.lane("s").expect("a lane");
        assert_eq!(StreamPosition::Unknown, lock(&lane.0).position);
        f.restore();
        wait_until("the position is read again", || lock(&lane.0).position != StreamPosition::Unknown);
        f.live("s", "later");
        f.wait_handed("s", &["later"]);
    }

    #[test]
    fn deviation_d146_without_a_shared_history_nothing_is_tracked() {
        let node = Arc::new(Node { broker: None, handed: Mutex::default() });
        let catch_up = CatchUp::new(node.clone(), Logger::default());
        catch_up.start();
        assert!(!catch_up.is_enabled());
        catch_up.subscribed("s");
        catch_up.lost();
        catch_up.restored(catch_up.generation());
        catch_up.broadcast(&msg("e", 1));
        assert_eq!(0, catch_up.streams());
        assert_eq!(1, lock(&node.handed).len());
    }

    // --- What learning the streams' positions costs ---

    #[test]
    fn deviation_d146_a_stream_left_within_the_delay_costs_no_request() {
        let f = Fixture::new();
        f.catch_up.subscribed("s");
        f.catch_up.unsubscribed("s");
        std::thread::sleep(SEED_DELAY_IN_TESTS * 5);
        assert_eq!(Vec::<usize>::new(), f.broker.position_requests());
    }

    #[test]
    fn deviation_d146_a_stream_kept_costs_one_small_request_and_no_read() {
        let f = Fixture::new();
        f.broker.store("s", "1");
        f.subscribe("s");
        assert_eq!(vec![1], f.broker.position_requests());
        assert_eq!(1, f.broker.reads_of("s"), "the position request only, no history read");
    }

    #[test]
    fn deviation_d146_a_stream_with_a_message_before_the_delay_costs_no_request() {
        let f = Fixture::new();
        f.catch_up.subscribed("s");
        f.live("s", "1");
        std::thread::sleep(SEED_DELAY_IN_TESTS * 5);
        assert_eq!(Vec::<usize>::new(), f.broker.position_requests());
        f.catch_up.lost();
        f.broker.store("s", "missed");
        f.restore();
        f.wait_handed("s", &["1", "missed"]);
    }

    #[test]
    fn deviation_d146_streams_subscribed_together_are_asked_for_in_batches() {
        let f = Fixture::new();
        let streams: Vec<String> = (0..250).map(|i| format!("s{i}")).collect();
        for s in &streams {
            f.catch_up.subscribed(s);
        }
        wait_until("every position is known", || f.broker.position_requests().iter().sum::<usize>() == 250);
        assert_eq!(vec![SEED_BATCH, SEED_BATCH, 50], f.broker.position_requests());
        assert_eq!(1, f.broker.most_reading.load(Ordering::SeqCst), "one request at a time");
    }

    #[test]
    fn deviation_d146_a_stream_asked_for_is_not_asked_for_again_soon() {
        let f = Fixture::new();
        f.subscribe("s");
        f.catch_up.unsubscribed("s");
        f.catch_up.subscribed("s");
        std::thread::sleep(SEED_DELAY_IN_TESTS * 5);
        assert_eq!(vec![1], f.broker.position_requests());
        let lane = f.catch_up.shared.lane("s").expect("a lane");
        assert_eq!(StreamPosition::Unknown, lock(&lane.0).position, "not caught up unless it gets a message");
    }

    #[test]
    fn deviation_d146_the_seed_queue_is_bounded_and_counts_what_it_turns_away() {
        let f = Fixture::new();
        f.broker.block("s0");
        f.catch_up.subscribed("s0");
        wait_until("the first request waits", || f.broker.position_requests().len() == 1);
        for i in 1..=SEED_QUEUE_LIMIT + 5 {
            f.catch_up.subscribed(&format!("s{i}"));
        }
        assert_eq!(5, lock(&f.catch_up.shared.seeds).turned_away.count);
        f.broker.unblock("s0");
        wait_until("the queue drains", || f.broker.position_requests().iter().sum::<usize>() == 1 + SEED_QUEUE_LIMIT);
    }

    #[test]
    fn deviation_d146_seeds_wait_while_the_connection_is_down() {
        let f = Fixture::new();
        f.subscribe("known");
        f.catch_up.lost();
        f.catch_up.subscribed("s");
        std::thread::sleep(SEED_DELAY_IN_TESTS * 5);
        assert_eq!(vec![1], f.broker.position_requests(), "nothing asked while down");
        f.restore();
        wait_until("the new stream is asked for", || f.broker.position_requests().len() == 2);
    }

    /// The connection comes back as the seeder, which saw it down, goes to
    /// wait, with a stream queued already (so the restore queues none): the
    /// seeder still wakes and asks for the stream.
    #[test]
    fn the_seeder_wakes_for_a_restore_made_as_it_goes_to_wait() {
        let f = Fixture::new();
        let (parked_tx, parked) = mpsc::channel();
        let (restored, restored_rx) = mpsc::channel::<()>();
        let restored_rx = Mutex::new(restored_rx);
        let armed = AtomicBool::new(true);
        let hook = move |seeds: &Seeds| {
            if !seeds.waiting.is_empty() && armed.swap(false, Ordering::SeqCst) {
                parked_tx.send(()).expect("the test waits");
                // The restore runs meanwhile, unless it waits for the seeds'
                // lock, held here.
                let _ = lock(&restored_rx).recv_timeout(Duration::from_millis(200));
            }
        };
        assert!(f.catch_up.shared.before_park.set(Box::new(hook)).is_ok());
        f.catch_up.lost();
        f.catch_up.subscribed("s");
        parked.recv_timeout(WAIT).expect("the seeder waits while the connection is down");
        f.restore();
        let _ = restored.send(());
        let lane = f.catch_up.shared.lane("s").expect("a lane");
        wait_until("the position is known", || lock(&lane.0).position != StreamPosition::Unknown);
    }

    #[test]
    fn deviation_d146_a_late_live_copy_of_a_recovered_message_is_dropped() {
        let f = Fixture::new();
        f.subscribe("s");
        f.live("s", "1");
        f.catch_up.lost();
        let late = f.broker.store("s", "2");
        f.restore();
        f.wait_handed("s", &["1", "2"]);
        wait_until("the hold ends", || f.held("s").is_none());
        // A publication queued while the connection was down arrives now.
        f.catch_up.broadcast(&late);
        f.live("s", "3");
        f.wait_handed("s", &["1", "2", "3"]);
    }

    // --- The connection is lost again before a catch-up is done ---

    #[test]
    fn deviation_d146_a_second_loss_while_a_stream_is_read_is_caught_up_too() {
        let f = Fixture::manual();
        f.follow("s");
        f.catch_up.lost();
        f.broker.store("s", "2");
        f.restore();
        let mut reader = f.start_read().expect("the stream is read");
        reader.read_history();
        f.catch_up.lost();
        f.broker.store("s", "3");
        assert!(f.finish_read(reader, true).is_none());
        assert_eq!(vec!["1"], f.handed("s"), "a read made before the loss delivers nothing after it");
        f.restore();
        f.read_all();
        f.live("s", "4");
        assert_eq!(vec!["1", "2", "3", "4"], f.handed("s"));
    }

    #[test]
    fn deviation_d146_a_restore_reported_after_a_later_loss_is_ignored() {
        let f = Fixture::manual();
        f.follow("s");
        f.catch_up.lost();
        f.broker.store("s", "2");
        // The connection comes back, and is lost again before its restore is
        // reported.
        let back = f.catch_up.generation();
        f.catch_up.lost();
        f.catch_up.restored(back);
        assert_eq!(0, f.queued_reads(), "nothing is read while the connection is down");
        f.broker.store("s", "3");
        f.restore();
        f.read_all();
        f.live("s", "4");
        assert_eq!(vec!["1", "2", "3", "4"], f.handed("s"));
    }

    #[test]
    fn deviation_d146_reads_of_two_connections_in_flight_deliver_once_in_order() {
        // The read made for the first connection returns before the second
        // one's starts, between its reading and its return, or after it.
        for old_returns in 0..3 {
            let f = Fixture::manual();
            f.follow("s");
            f.catch_up.lost();
            f.broker.store("s", "2");
            f.restore();
            let mut old = f.start_read().expect("the stream is read");
            old.read_history();
            f.live("s", "3");
            f.catch_up.lost();
            f.broker.store("s", "4");
            f.restore();
            f.live("s", "5");
            assert_eq!(Some(2), f.held("s"));
            let mut old = Some(old);
            if old_returns == 0 {
                assert!(f.finish_read(old.take().expect("the old read"), true).is_none());
            }
            let mut new = f.start_read().expect("the stream is read again");
            new.read_history();
            if old_returns == 1 {
                assert!(f.finish_read(old.take().expect("the old read"), true).is_none());
            }
            assert!(f.finish_read(new, true).is_none());
            if let Some(old) = old {
                assert!(f.finish_read(old, true).is_none());
            }
            assert_eq!(vec!["1", "2", "3", "4", "5"], f.handed("s"), "the old read returns {old_returns}");
            assert_eq!(None, f.held("s"));
        }
    }

    #[test]
    fn deviation_d146_a_read_failing_across_a_loss_stops_and_the_stream_is_read_again() {
        let f = Fixture::manual();
        f.follow("s");
        f.catch_up.lost();
        f.broker.store("s", "2");
        f.restore();
        let reader = f.start_read().expect("the stream is read");
        f.catch_up.lost();
        assert!(f.finish_read(reader, false).is_none(), "not tried again once the connection is lost");
        assert_eq!(vec!["1"], f.handed("s"));
        assert_eq!(Some(0), f.held("s"), "the stream still waits");
        f.broker.store("s", "3");
        f.restore();
        let reader = f.start_read().expect("the stream is read again");
        let reader = f.finish_read(reader, false).expect("tried again");
        assert!(f.finish_read(reader, true).is_none());
        assert_eq!(vec!["1", "2", "3"], f.handed("s"));
    }

    /// Reads still queued when the connection is lost and comes back end at
    /// that restore, as superseded: the queue keeps one read per stream
    /// however often the connection comes back while the readers are busy.
    #[test]
    fn a_restore_ends_the_reads_still_queued_for_an_earlier_one() {
        let f = Fixture::manual();
        f.follow("s");
        f.follow("t");
        f.catch_up.lost();
        f.restore();
        let first = Arc::clone(&lock(&f.catch_up.shared.queue).reads.front().expect("a read").round);
        for n in 2..=4 {
            f.catch_up.lost();
            f.broker.store("s", &n.to_string());
            f.restore();
        }
        assert_eq!(2, f.queued_reads(), "one read per stream");
        {
            let report = lock(&first.report);
            assert_eq!((0, 2, 0), (report.streams, report.superseded.count, first.left.load(Ordering::SeqCst)));
        }
        f.read_all();
        f.live("s", "5");
        assert_eq!(vec!["1", "2", "3", "4", "5"], f.handed("s"));
    }

    #[test]
    fn deviation_d146_three_losses_in_a_row_are_caught_up() {
        let f = Fixture::manual();
        f.follow("s");
        let mut readers = Vec::new();
        for n in 2..=4 {
            f.catch_up.lost();
            f.broker.store("s", &n.to_string());
            f.restore();
            readers.push(f.start_read().expect("the stream is read"));
            readers.last_mut().expect("a read").read_history();
        }
        f.catch_up.lost();
        f.catch_up.lost();
        f.broker.store("s", "5");
        f.catch_up.lost();
        for reader in readers {
            assert!(f.finish_read(reader, true).is_none());
        }
        assert_eq!(vec!["1"], f.handed("s"), "nothing while the connection is down");
        f.restore();
        assert_eq!(1, f.queued_reads(), "one read for the stream");
        f.read_all();
        f.live("s", "6");
        assert_eq!(vec!["1", "2", "3", "4", "5", "6"], f.handed("s"));
    }

    #[test]
    fn deviation_d146_a_position_asked_for_across_each_loss_is_asked_for_again() {
        let f = Fixture::new();
        f.subscribe("known");
        f.live("known", "1");
        f.broker.block("s");
        f.catch_up.subscribed("s");
        let lane = f.catch_up.shared.lane("s").expect("a lane");
        for asked in 1..=2 {
            wait_until("the position is asked for", || f.broker.reads_of("s") == asked);
            f.catch_up.lost();
            f.broker.store("known", &format!("missed {asked}"));
            f.broker.unblock("s");
            std::thread::sleep(Duration::from_millis(50));
            assert_eq!(StreamPosition::Unknown, lock(&lane.0).position, "read across a loss");
            f.broker.block("s");
            f.restore();
        }
        f.broker.unblock("s");
        wait_until("the position is known", || lock(&lane.0).position != StreamPosition::Unknown);
        f.wait_handed("known", &["1", "missed 1", "missed 2"]);
        f.catch_up.lost();
        f.broker.store("s", "missed");
        f.restore();
        f.wait_handed("s", &["missed"]);
    }

    /// SplitMix64: the same numbers for the same seed.
    struct Rng(u64);

    impl Rng {
        fn below(&mut self, n: usize) -> usize {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            ((z ^ (z >> 31)) % n as u64) as usize
        }
    }

    /// A step of [`losses_restores_and_reads`].
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Step {
        /// A server stores a message and publishes it.
        Publish(usize),
        /// The next message a server published reaches this one.
        Deliver(usize),
        Lose,
        Connect,
        Restore,
        StartRead,
        ReadHistory,
        Return,
        Fail,
    }

    /// One stream through a random run of publications by `servers` servers,
    /// deliveries, losses, connections, restores (some reported late, after a
    /// later loss), and reads that start, read the history, fail or return in
    /// any order. Each server's messages reach this one in the order they
    /// were stored; the servers' messages interleave in any order. A message
    /// on its way when the connection breaks is lost on it, and one with a
    /// lower offset than a message already handed over is not read back (the
    /// documented limit of pairs that order each server's messages only).
    ///
    /// What has been handed over is always each message once at most, each
    /// server's in order (with one server: every message up to some offset,
    /// in order); once the connection is back, every read is done and every
    /// publication has arrived, it is every message but those of the limit.
    fn losses_restores_and_reads(seed: u64, servers: usize) {
        const STEPS: usize = 60;
        let mut rng = Rng(seed);
        let may_fail = rng.below(4) == 0;
        let f = Fixture::manual();
        let (mut up, mut pending, mut readers) = (true, Vec::new(), Vec::<Reader>::new());
        let mut in_flight: Vec<VecDeque<StreamMessage>> = vec![VecDeque::new(); servers];
        // The server of each message, by its number (its data).
        let mut origin: Vec<usize> = Vec::new();
        let mut not_read_back: HashSet<usize> = HashSet::new();
        let mut trace = Vec::new();
        let handed = || -> Vec<usize> { f.handed("s").iter().map(|d| d.parse().expect("a number")).collect() };
        let check = |origin: &[usize], trace: &[Step]| {
            let handed = handed();
            let once = handed.iter().collect::<HashSet<_>>().len() == handed.len();
            let in_order = (0..servers).all(|server| {
                let own: Vec<usize> = handed.iter().copied().filter(|&n| origin[n] == server).collect();
                own.is_sorted()
            });
            let prefix = servers > 1 || handed.iter().copied().eq(0..handed.len());
            assert!(once && in_order && prefix, "seed {seed}: {handed:?} of {} after {trace:?}", origin.len());
        };
        let publish = |server: usize, up: bool, origin: &mut Vec<usize>, in_flight: &mut [VecDeque<StreamMessage>]| {
            let m = f.broker.store("s", &origin.len().to_string());
            origin.push(server);
            if up {
                in_flight[server].push_back(m);
            }
        };
        f.catch_up.subscribed("s");
        publish(0, up, &mut origin, &mut in_flight);
        f.catch_up.broadcast(&in_flight[0].pop_front().expect("the first message"));
        for _ in 0..STEPS {
            let mut steps: Vec<Step> = (0..servers).map(Step::Publish).collect();
            steps.extend((0..servers).filter(|&s| !in_flight[s].is_empty()).flat_map(|s| [Step::Deliver(s); 2]));
            steps.push(if up { Step::Lose } else { Step::Connect });
            if !pending.is_empty() {
                steps.push(Step::Restore);
            }
            if f.queued_reads() > 0 {
                steps.push(Step::StartRead);
            }
            if readers.iter().any(|r| !r.has_read) {
                steps.push(Step::ReadHistory);
            }
            if !readers.is_empty() {
                steps.extend([Step::Return, Step::Return]);
                // A failed read is tried again after a pause: one in a run, in
                // some runs.
                if may_fail && !trace.contains(&Step::Fail) {
                    steps.push(Step::Fail);
                }
            }
            let step = steps[rng.below(steps.len())];
            match step {
                Step::Publish(server) => publish(server, up, &mut origin, &mut in_flight),
                Step::Deliver(server) => {
                    f.catch_up.broadcast(&in_flight[server].pop_front().expect("a message on its way"));
                }
                Step::Lose => {
                    up = false;
                    let last = handed().into_iter().max().unwrap_or_default();
                    for m in in_flight.iter_mut().flat_map(std::mem::take) {
                        let n: usize = m.data.parse().expect("a number");
                        if n < last {
                            not_read_back.insert(n);
                        }
                    }
                    f.catch_up.lost();
                }
                Step::Connect => {
                    up = true;
                    pending.push(f.catch_up.generation());
                }
                Step::Restore => f.catch_up.restored(pending.remove(rng.below(pending.len()))),
                Step::StartRead => readers.extend(f.start_read()),
                Step::ReadHistory => {
                    let unread: Vec<usize> = (0..readers.len()).filter(|&i| !readers[i].has_read).collect();
                    readers[unread[rng.below(unread.len())]].read_history();
                }
                Step::Return | Step::Fail => {
                    let reader = readers.swap_remove(rng.below(readers.len()));
                    readers.extend(f.finish_read(reader, step == Step::Return));
                }
            }
            trace.push(step);
            check(&origin, &trace);
        }
        // The connection comes back and every restore is reported; every
        // read returns and every publication arrives, in any order.
        if !up {
            pending.push(f.catch_up.generation());
        }
        while !pending.is_empty() {
            f.catch_up.restored(pending.remove(rng.below(pending.len())));
        }
        loop {
            let mut steps = Vec::new();
            if f.queued_reads() > 0 {
                steps.push(Step::StartRead);
            }
            if !readers.is_empty() {
                steps.push(Step::Return);
            }
            steps.extend((0..servers).filter(|&s| !in_flight[s].is_empty()).map(Step::Deliver));
            if steps.is_empty() {
                break;
            }
            match steps[rng.below(steps.len())] {
                Step::StartRead => readers.extend(f.start_read()),
                Step::Deliver(server) => {
                    f.catch_up.broadcast(&in_flight[server].pop_front().expect("a message on its way"));
                }
                _ => {
                    let reader = readers.swap_remove(rng.below(readers.len()));
                    readers.extend(f.finish_read(reader, true));
                }
            }
        }
        for server in 0..servers {
            publish(server, true, &mut origin, &mut in_flight);
            f.catch_up.broadcast(&in_flight[server].pop_front().expect("the last message"));
        }
        check(&origin, &trace);
        let handed: HashSet<usize> = handed().into_iter().collect();
        let missing: Vec<usize> =
            (0..origin.len()).filter(|n| !handed.contains(n) && !not_read_back.contains(n)).collect();
        assert!(missing.is_empty(), "seed {seed}: {missing:?} never handed over after {trace:?}");
        assert_eq!(None, f.held("s"), "seed {seed}");
    }

    /// Runs [`losses_restores_and_reads`] for 512 fixed seeds, 8 at a time.
    fn random_runs(servers: usize) {
        const SEEDS: u64 = 512;
        const THREADS: u64 = 8;
        std::thread::scope(|scope| {
            for first in 0..THREADS {
                scope.spawn(move || {
                    (first..SEEDS).step_by(THREADS as usize).for_each(|seed| losses_restores_and_reads(seed, servers));
                });
            }
        });
    }

    #[test]
    fn deviation_d146_every_message_once_in_order_whatever_the_losses_restores_and_reads() {
        random_runs(1);
    }

    #[test]
    fn deviation_d146_two_servers_messages_once_each_servers_in_order_whatever_the_losses_restores_and_reads() {
        random_runs(2);
    }

    // --- Held messages that arrive out of offset order (two servers) ---

    /// Two servers' messages stored after the read took the history, the
    /// higher offset arriving first.
    fn stored_after_the_read_arriving_in_reverse(f: &Fixture) -> Reader {
        f.follow("s");
        f.catch_up.lost();
        f.restore();
        let mut reader = f.start_read().expect("the stream is read");
        reader.read_history();
        let (two, three) = (f.broker.store("s", "2"), f.broker.store("s", "3"));
        f.catch_up.broadcast(&three);
        f.catch_up.broadcast(&two);
        assert_eq!(Some(2), f.held("s"));
        reader
    }

    #[test]
    fn deviation_d146_held_messages_out_of_offset_order_are_all_delivered() {
        let f = Fixture::manual();
        let reader = stored_after_the_read_arriving_in_reverse(&f);
        assert!(f.finish_read(reader, true).is_none());
        assert_eq!(vec!["1", "3", "2"], f.handed("s"), "as without a catch-up");
    }

    #[test]
    fn deviation_d146_shutting_down_hands_held_messages_out_of_offset_order_over() {
        let f = Fixture::manual();
        let reader = stored_after_the_read_arriving_in_reverse(&f);
        f.catch_up.shutdown();
        assert_eq!(vec!["1", "3", "2"], f.handed("s"));
        assert!(f.finish_read(reader, true).is_none());
        assert_eq!(vec!["1", "3", "2"], f.handed("s"), "the read delivers nothing after shutdown");
    }

    #[test]
    fn deviation_d146_held_copies_of_what_the_read_delivered_are_dropped_in_any_order() {
        let f = Fixture::manual();
        f.follow("s");
        f.catch_up.lost();
        let (two, three) = (f.broker.store("s", "2"), f.broker.store("s", "3"));
        f.restore();
        let mut reader = f.start_read().expect("the stream is read");
        reader.read_history();
        let four = f.broker.store("s", "4");
        // Late copies of what the read has, around a message it lacks.
        for m in [&three, &four, &two] {
            f.catch_up.broadcast(m);
        }
        assert!(f.finish_read(reader, true).is_none());
        assert_eq!(vec!["1", "2", "3", "4"], f.handed("s"));
    }

    #[test]
    fn deviation_d146_a_copy_of_what_an_earlier_catch_up_delivered_is_dropped() {
        let f = Fixture::manual();
        f.follow("s");
        f.catch_up.lost();
        let two = f.broker.store("s", "2");
        f.restore();
        f.read_all();
        f.catch_up.lost();
        f.restore();
        let reader = f.start_read().expect("the stream is read");
        f.catch_up.broadcast(&two);
        f.live("s", "3");
        assert!(f.finish_read(reader, true).is_none());
        f.catch_up.broadcast(&two);
        assert_eq!(vec!["1", "2", "3"], f.handed("s"));
    }

    // --- Streams without a position ---

    #[test]
    fn deviation_d146_a_failed_position_request_is_tried_again() {
        let f = Fixture::new();
        f.broker.store("s", "1");
        f.broker.failures.store(1, Ordering::SeqCst);
        f.subscribe("s");
        assert_eq!(vec![1, 1], f.broker.position_requests());
        f.catch_up.lost();
        f.broker.store("s", "missed");
        f.restore();
        f.wait_handed("s", &["missed"]);
        f.live("s", "later");
        f.wait_handed("s", &["missed", "later"]);
    }

    /// A stream queued again by a restore while its request was out is not
    /// queued a second time when that request fails.
    #[test]
    fn a_stream_queued_again_while_its_request_failed_waits_once() {
        let f = Fixture::new();
        f.broker.block("s");
        f.broker.failures.store(1, Ordering::SeqCst);
        f.catch_up.subscribed("s");
        wait_until("the position is asked for", || f.broker.position_requests().len() == 1);
        f.catch_up.lost();
        f.restore();
        f.broker.unblock("s");
        let lane = f.catch_up.shared.lane("s").expect("a lane");
        wait_until("the position is known", || lock(&lane.0).position != StreamPosition::Unknown);
        assert_eq!(vec![1, 1], f.broker.position_requests());
    }

    #[test]
    fn deviation_d146_streams_asked_for_again_after_a_failure_go_in_full_requests() {
        let f = Fixture::new();
        f.broker.failures.store(1, Ordering::SeqCst);
        for i in 0..SEED_BATCH + 50 {
            f.catch_up.subscribed(&format!("s{i}"));
        }
        wait_until("every stream is asked for", || f.broker.position_requests().len() == 3);
        // The 100 of the failed request are due right after the other 50, so
        // they fill the next request up.
        assert_eq!(vec![SEED_BATCH, SEED_BATCH, 50], f.broker.position_requests());
        let lane = f.catch_up.shared.lane("s0").expect("a lane");
        wait_until("the position is known", || lock(&lane.0).position != StreamPosition::Unknown);
    }

    /// Streams go out in the order they are due, those due at the same time in
    /// the order they were queued, in full batches; those due soon go along,
    /// the later ones stay.
    #[test]
    fn deviation_d146_streams_due_at_the_same_time_go_out_in_the_order_they_came() {
        let f = Fixture::manual();
        let shared = &f.catch_up.shared;
        let past = Instant::now() - Duration::from_secs(10);
        let n = 2 * SEED_BATCH + 30;
        // Three due times, the latest queued first.
        let due = |i: usize| past + Duration::from_secs(2 - i as u64 % 3);
        for i in 0..n {
            shared.queue_seed(i.to_string().into(), Arc::default(), due(i));
        }
        shared.queue_seed("later".into(), Arc::default(), Instant::now() + Duration::from_secs(60));
        shared.queue_seed("soon".into(), Arc::default(), Instant::now() + SEED_SLACK / 2);
        let batches: Vec<Vec<String>> =
            (0..3).map(|_| shared.due_seeds().unwrap().iter().map(|seed| seed.stream.to_string()).collect()).collect();

        assert_eq!(vec![SEED_BATCH, SEED_BATCH, 31], batches.iter().map(Vec::len).collect::<Vec<_>>());
        let mut expected: Vec<usize> = (0..n).collect();
        expected.sort_by_key(|i| (due(*i), *i));
        let expected = expected.iter().map(ToString::to_string).chain(["soon".to_owned()]);
        assert_eq!(expected.collect::<Vec<_>>(), batches.concat());
        assert_eq!(Some("later"), lock(&shared.seeds).waiting.peek().map(|seed| &*seed.stream));
    }

    #[test]
    fn deviation_d146_position_requests_that_keep_failing_stop_after_a_few_tries() {
        let f = Fixture::new();
        f.broker.failures.store(usize::MAX, Ordering::SeqCst);
        f.catch_up.subscribed("s");
        wait_until("every try is made", || f.broker.position_requests().len() == SEED_TRIES as usize);
        // The waits double from the seed delay: 1, 2, 4, 8 times it.
        std::thread::sleep(SEED_DELAY_IN_TESTS * 20);
        assert_eq!(SEED_TRIES as usize, f.broker.position_requests().len());
        assert_eq!(1, lock(&f.catch_up.shared.seeds).given_up.count);
        let lane = f.catch_up.shared.lane("s").expect("a lane");
        assert_eq!(StreamPosition::Unknown, lock(&lane.0).position);
    }

    #[test]
    fn deviation_d146_streams_without_a_position_are_counted_when_the_connection_is_back() {
        let f = Fixture::manual();
        f.follow("known");
        f.catch_up.subscribed("new");
        f.catch_up.subscribed("left");
        f.catch_up.unsubscribed("left");
        f.catch_up.lost();
        let scan = f.catch_up.shared.scan(1);
        let held: Vec<&str> = scan.held.iter().map(|(s, _)| &**s).collect();
        assert_eq!((vec!["known"], 1, "new"), (held, scan.without_position.count, scan.without_position.example()));
    }

    #[test]
    fn deviation_d146_a_catch_up_the_connection_was_lost_again_before_reports_no_delivery() {
        let f = Fixture::manual();
        f.follow("s");
        f.catch_up.lost();
        f.broker.store("s", "2");
        f.restore();
        let round = Arc::clone(&lock(&f.catch_up.shared.queue).reads.front().expect("a read").round);
        let reader = f.start_read().expect("the stream is read");
        f.catch_up.lost();
        assert!(f.finish_read(reader, true).is_none());
        {
            let report = lock(&round.report);
            assert_eq!((0, 0, 1), (report.streams, report.failed.count, report.superseded.count));
        }
        f.restore();
        f.read_all();
        assert_eq!(vec!["1", "2"], f.handed("s"));
    }

    /// A node that hands live messages to a hub.
    struct HubNode {
        broker: Arc<SharedBroker>,
        hub: Arc<crate::hub::Hub>,
    }

    impl Handler for HubNode {
        fn broadcast(&self, msg: &StreamMessage) {
            self.hub.broadcast_message(msg.clone());
        }
        fn execute_remote_command(&self, _cmd: &RemoteCommandMessage) {}
        fn shared_history(&self) -> Option<Arc<dyn Broker>> {
            Some(self.broker.clone())
        }
    }

    /// Live messages of a tracked stream that wait for a full hub gate (one
    /// handed over under the stream's lane lock, the others waiting for it)
    /// leave a multi-threaded runtime to its other tasks.
    #[test]
    fn live_messages_waiting_for_the_gate_leave_the_runtime_to_other_tasks() {
        use crate::hub::test_doubles::{assert_waiting_publishers_leave_the_runtime, held_hub};
        let held = held_hub();
        let node = Arc::new(HubNode { broker: SharedBroker::new(100), hub: Arc::clone(&held.0) });
        let catch_up = CatchUp::with_timing(node, Logger::default(), CATCH_UP_DEADLINE, SEED_DELAY_IN_TESTS);
        catch_up.start();
        catch_up.subscribed("s");
        let lane = catch_up.shared.lane("s").expect("a lane");
        wait_until("the position is known", || lock(&lane.0).position != StreamPosition::Unknown);
        assert_waiting_publishers_leave_the_runtime(3, held, move |msg| Handler::broadcast(catch_up.as_ref(), &msg));
    }
}
