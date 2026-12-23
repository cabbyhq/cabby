//! Channel occupancy shared by several nodes (D-250). Every node reports how
//! many Pusher subscriptions it has per channel to one [`Store`], which keeps
//! the totals and tells exactly one node about each change of a total from 0
//! or to 0.
//!
//! The hub's observer only puts a channel's new count in a bounded queue: it
//! takes no lock and never waits. A thread of the node
//! (`cabby-pusher-cluster`) takes the counts from the queue and sends them. It
//! holds no reference to the node. When the queue is full, the thread reads
//! the hub's counts again ([`SubscriptionCounts`]).
//!
//! Every change of a count from 0 or to 0 is sent, in order; other changes of
//! a channel are combined. Only when more than [`MAX_STEPS`] wait, or the
//! queue was full, changes from and to 0 are combined too, and counted
//! ([`Events::combined`]).
//!
//! A node registers under a new name, its generation, and holds a lease that
//! every call renews, at least every [`Timing::beat`]. Once the lease of a
//! generation has run out, the others take its counts back, at most
//! [`SWEEP_LIMIT`] channels at a time. The first of these calls ends the
//! generation: a node that was only cut off registers its channels again under
//! another name, whatever is left of the old one.
//!
//! A generation numbers its calls, and sends one again under its number until
//! it is answered. The store applies it once and repeats its answer, so a lost
//! answer loses no change. Each call also names the last one answered: a store
//! that does not know it went back to older data.
//!
//! The totals belong to an epoch, which the store starts when it has none (at
//! first use, or once it lost its data). The nodes then register again and
//! report what they had reported before ([`Batch::restore`]), which changes no
//! occupancy, and only then what changed since. Whatever node starts an
//! epoch, the store counts every report at once, but tells about no change
//! before [`Timing::hold`] has passed: it keeps the changes in order, and
//! applies them to the restored totals afterwards. A node remembers its own
//! changes that are kept back ([`Held`]), and reports them again when they are
//! lost with the epoch.
//!
//! A node takes part from [`Cluster::start`] on, once whoever is told about
//! the changes is known: what the store hands out to a node is gone.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError};
use std::thread::Thread;
use std::time::{Duration, Instant};

use cabby_core::broker::BrokerError;
use cabby_core::hub::{Hub, HubSession, SubscriptionCounts, Transition};
use cabby_core::logger::Logger;
use cabby_core::utils::{blocking, nanoid};
use cabby_core::{log_info, log_warn};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::{ChannelQuery, PusherIdentifierMatcher, QueryError, is_pusher_identifier};

/// The most counts one [`Batch`] reports, and the most changes kept back that
/// one answer hands out. An answer to a full batch can name both.
pub(crate) const BATCH_LIMIT: usize = 250;
/// The most channels one [`Sweep`] takes back.
pub(crate) const SWEEP_LIMIT: usize = 250;
/// Counts waiting for the thread.
const QUEUE: usize = 16_384;
/// Counts waiting for the store before changes from and to 0 are combined.
const MAX_STEPS: usize = 100_000;
/// How long a query waits for this node's own latest changes to be stored.
const SETTLE_WAIT: Duration = Duration::from_secs(1);
/// The first wait after a failed call. It doubles up to [`Timing::beat`].
const RETRY_WAIT: Duration = Duration::from_secs(1);

fn log() -> &'static Logger {
    static LOG: OnceLock<Logger> = OnceLock::new();
    LOG.get_or_init(|| Logger::default().with("context", "pusher"))
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// How long the counts of a node outlive it, and the times that follow.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Timing {
    /// How long a node counts after its last call.
    pub lease: Duration,
    /// How often a node without changes renews its lease and looks for
    /// nodes whose lease ran out.
    pub beat: Duration,
    /// When no node renewed its lease for this long, the store was out of
    /// reach for all of them: no lease runs out for one more lease.
    pub gap: Duration,
    /// How long after the start of an epoch the store tells about no change.
    pub hold: Duration,
}

impl Timing {
    /// The lease is the presence TTL, so the members and the subscriptions of
    /// a node that stopped go at about the same time, but long enough for an
    /// operation that times out to be sent again. The hold lasts until a node
    /// that was in such an operation when the store came back has registered.
    pub(crate) fn new(presence_ttl: i64, timeout: Duration) -> Self {
        let ttl = Duration::from_secs(u64::try_from(presence_ttl).unwrap_or(0));
        let lease = ttl.max(timeout + Duration::from_secs(3));
        let beat = (lease / 5).min(Duration::from_secs(5));
        Self { lease, beat, gap: beat * 2, hold: timeout + beat + Duration::from_secs(1) }
    }
}

/// Who makes a call, and which.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Caller {
    /// The epoch it registered in.
    pub epoch: Arc<str>,
    /// The generation of the node.
    pub node: Arc<str>,
    /// The call's number, from 1, and the last one answered (0: none).
    pub call: u64,
    pub last: u64,
}

/// New counts of some of the node's channels.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Batch {
    pub from: Caller,
    /// The counts are those from before a loss of data.
    pub restore: bool,
    /// Look for nodes whose lease ran out.
    pub beat: bool,
    /// Channels and their counts, in order. A channel can be named again.
    pub updates: Vec<(Arc<str>, usize)>,
}

/// Takes back the counts of a generation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Sweep {
    pub from: Caller,
    /// The generation whose lease ran out; `None` for the caller, which stops.
    pub dead: Option<String>,
}

/// What became of a call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Answer<T> {
    Done(T),
    /// Not applied: the store lost its data since the node's last call.
    Lost,
    /// Not applied: the generation's lease ran out.
    Expired,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct Synced {
    /// Those kept back until now, then those of the batch.
    pub changes: Vec<(String, Transition)>,
    /// Generations whose lease ran out.
    pub expired: Vec<String>,
    /// When the changes that are kept back can be asked for, if there are any.
    pub kept: Option<Duration>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct Swept {
    pub changes: Vec<(String, Transition)>,
    pub kept: Option<Duration>,
    /// Something is left of the generation.
    pub more: bool,
}

/// Where the nodes keep their counts. Each call is atomic; a numbered one is
/// applied once.
pub(crate) trait Store: Send + Sync {
    /// The current epoch; `proposed` once it starts one.
    fn register(&self, proposed: &str) -> Result<String, BrokerError>;
    fn sync(&self, batch: &Batch) -> Result<Answer<Synced>, BrokerError>;
    fn sweep(&self, sweep: &Sweep) -> Result<Answer<Swept>, BrokerError>;
    /// Deletes part of what is left of a former epoch and of the generation
    /// `node` in it. True when there is more.
    fn clean(&self, epoch: &str, node: &str) -> Result<bool, BrokerError>;
    /// The occupied channels that start with `prefix`; `None` once `epoch` is
    /// not the current one.
    fn occupied(
        &self,
        epoch: &str,
        prefix: &str,
        closed: Option<&CancellationToken>,
    ) -> Result<Option<Vec<(String, usize)>>, QueryError>;
    /// The totals of `channels`; `None` as for [`Store::occupied`].
    fn counts(
        &self,
        epoch: &str,
        channels: &[&str],
        closed: Option<&CancellationToken>,
    ) -> Result<Option<Vec<usize>>, QueryError>;
    /// The number of present users per channel, each read on its own.
    fn user_counts(
        &self,
        channels: &[&str],
        closed: Option<&CancellationToken>,
    ) -> Result<Vec<Result<usize, BrokerError>>, QueryError>;
}

/// Told about the changes this node has to report.
pub(crate) trait Events: Send + Sync {
    fn occupancy(&self, channel: &str, change: Transition);
    fn member(&self, channel: &str, user: &str, added: bool);
    /// So many times a channel was vacated and occupied again, or the
    /// reverse, without a report.
    fn combined(&self, times: u64);
}

/// Changed channels, first changed first. Each has the counts to report in
/// order: every 0, and the latest count between two of them.
#[derive(Debug, Default)]
struct Changes {
    order: VecDeque<Arc<str>>,
    channels: HashMap<Arc<str>, Vec<usize>>,
    /// The counts of all channels.
    steps: usize,
    /// When to combine more ([`Changes::combine`]); 0 for [`MAX_STEPS`].
    limit: usize,
}

/// How often `counts` go from 0 or to 0, starting from `count`.
fn crossings(mut count: usize, counts: &[usize]) -> u64 {
    let mut n = 0;
    for &next in counts {
        n += u64::from((count == 0) != (next == 0));
        count = next;
    }
    n
}

impl Changes {
    fn is_empty(&self) -> bool {
        self.order.is_empty()
    }

    fn note(&mut self, channel: &str, count: usize) {
        if let Some(counts) = self.channels.get_mut(channel) {
            match counts.last_mut() {
                Some(last) if (*last == 0) == (count == 0) => *last = count,
                _ => {
                    counts.push(count);
                    self.steps += 1;
                }
            }
        } else {
            let channel: Arc<str> = channel.into();
            self.order.push_back(channel.clone());
            self.channels.insert(channel, vec![count]);
            self.steps += 1;
        }
    }

    /// Adds `later` changes.
    fn merge(&mut self, mut later: Self) {
        for channel in later.order {
            for count in later.channels.remove(&channel).unwrap_or_default() {
                self.note(&channel, count);
            }
        }
    }

    fn full(&self) -> bool {
        self.steps >= self.limit.max(MAX_STEPS)
    }

    /// Keeps each channel's latest count only, and none that is the one
    /// `reported`, except for the channels of a call without an answer
    /// (`open`). Returns how many reports of a channel that was vacated and
    /// occupied again, or the reverse, this saves.
    fn combine(&mut self, reported: &HashMap<Arc<str>, usize>, open: &HashSet<&str>) -> u64 {
        let mut saved = 0;
        self.channels.retain(|channel, counts| {
            let before = reported.get(channel).copied().unwrap_or(0);
            let latest = counts.last().copied().unwrap_or(before);
            saved += crossings(before, counts) - crossings(before, &[latest]);
            *counts = vec![latest];
            latest != before || open.contains(&**channel)
        });
        self.order.retain(|channel| self.channels.contains_key(channel));
        self.steps = self.channels.len();
        self.limit = self.steps * 2;
        saved / 2
    }

    /// Takes at most [`BATCH_LIMIT`] counts that differ from what was
    /// `reported`.
    fn take(&mut self, reported: &HashMap<Arc<str>, usize>) -> Vec<(Arc<str>, usize)> {
        let mut updates = Vec::new();
        while updates.len() < BATCH_LIMIT
            && let Some(channel) = self.order.front()
            && let Some(counts) = self.channels.get_mut(channel)
        {
            let mut known = reported.get(channel).copied().unwrap_or(0);
            let mut used = 0;
            for &count in counts.iter() {
                if updates.len() == BATCH_LIMIT {
                    break;
                }
                used += 1;
                if count != known {
                    updates.push((channel.clone(), count));
                    known = count;
                }
            }
            self.steps -= used;
            if used < counts.len() {
                counts.drain(..used);
                break;
            }
            self.channels.remove(channel);
            self.order.pop_front();
        }
        if self.is_empty() {
            *self = Self::default();
        }
        updates
    }
}

/// The node's changes that the store counts, but keeps back: they are lost
/// with its data.
#[derive(Debug, Default)]
struct Held {
    /// The count each channel had before its changes.
    before: HashMap<Arc<str>, usize>,
    changes: Changes,
    /// The reports that are missing from `changes` ([`Events::combined`]).
    combined: u64,
}

impl Held {
    /// Adds the `updates` of a batch, before `reported` has them.
    fn note(&mut self, reported: &HashMap<Arc<str>, usize>, updates: &[(Arc<str>, usize)]) {
        for (channel, count) in updates {
            self.before.entry(channel.clone()).or_insert_with(|| reported.get(channel).copied().unwrap_or(0));
            self.changes.note(channel, *count);
        }
        if self.changes.full() {
            self.combined += self.changes.combine(&self.before, &HashSet::new());
            self.before.retain(|channel, _| self.changes.channels.contains_key(channel));
        }
    }
}

/// What the thread tells the queries.
#[derive(Default)]
struct Progress {
    /// Every change up to this number ([`Cluster::noted`]) is stored.
    stored: u64,
    /// The store fails: queries do not wait for it.
    stuck: bool,
    epoch: Option<Arc<str>>,
    /// Until when the thread may report before it ends.
    stop: Option<Instant>,
    finished: bool,
}

/// A channel's new count, from the hub's observer to the thread.
type Count = (Box<str>, usize);

/// This node's part in the shared occupancy.
pub(crate) struct Cluster {
    store: Arc<dyn Store>,
    timing: Timing,
    /// The counts for the thread, from the hub's observer.
    queue: mpsc::Sender<Count>,
    /// The other end of the queue, until the thread starts.
    queued: Mutex<Option<mpsc::Receiver<Count>>>,
    /// Numbers the counts queued, and the requests for a call.
    noted: AtomicU64,
    /// The queue was full: the hub's counts have to be read.
    missed: AtomicBool,
    /// How often a count of 0 was missed.
    missed_zeros: AtomicU64,
    /// A call was asked for ([`Cluster::renew`]).
    wanted: AtomicBool,
    counts: OnceLock<SubscriptionCounts>,
    thread: OnceLock<Thread>,
    /// Never taken by the hub's observer.
    progress: Mutex<Progress>,
    /// Signals progress of the thread.
    progressed: Condvar,
    events: OnceLock<Arc<dyn Events>>,
}

impl Cluster {
    /// A node that is to share `store` with others, from
    /// [`Cluster::start`] on.
    pub(crate) fn new(store: Arc<dyn Store>, timing: Timing) -> Arc<Self> {
        let (queue, queued) = mpsc::channel(QUEUE);
        Arc::new(Self {
            store,
            timing,
            queue,
            queued: Mutex::new(Some(queued)),
            noted: AtomicU64::new(0),
            missed: AtomicBool::new(false),
            missed_zeros: AtomicU64::new(0),
            wanted: AtomicBool::new(false),
            counts: OnceLock::new(),
            thread: OnceLock::new(),
            progress: Mutex::default(),
            progressed: Condvar::new(),
            events: OnceLock::new(),
        })
    }

    /// Joins the other nodes, once: from now on this node takes changes to
    /// report from the store. Nothing happens when the node was stopped.
    pub(crate) fn start(self: &Arc<Self>) -> std::io::Result<()> {
        let Some(queued) = lock(&self.queued).take() else { return Ok(()) };
        let reporter = Reporter::new(self.clone(), queued);
        let thread = std::thread::Builder::new()
            .name("cabby-pusher-cluster".into())
            .spawn(move || reporter.run())
            .inspect_err(|_| lock(&self.progress).finished = true)?;
        let _ = self.thread.set(thread.thread().clone());
        Ok(())
    }

    /// Whether this node has joined the others, so that it may take members
    /// to report.
    pub(crate) fn started(&self) -> bool {
        self.thread.get().is_some()
    }

    /// Follows the Pusher subscriptions of `hub`, before it has any.
    pub(crate) fn observe<S: HubSession + ?Sized + 'static>(self: &Arc<Self>, hub: &Hub<S>) {
        let cluster = self.clone();
        let counts = hub.observe_subscription_counts(move |stream, id, count| {
            if is_channel(stream, id) {
                cluster.note(stream, count);
            }
        });
        assert!(self.counts.set(counts).is_ok(), "a hub is observed already");
    }

    /// Queues the node's new number of subscriptions to `channel`. Called
    /// under a lock of the hub: it takes no other lock and never waits.
    fn note(&self, channel: &str, count: usize) {
        if self.queue.try_send((channel.into(), count)).is_err() {
            self.missed_zeros.fetch_add(u64::from(count == 0), Ordering::Relaxed);
            self.missed.store(true, Ordering::Release);
        }
        self.noted.fetch_add(1, Ordering::Release);
        self.wake();
    }

    fn wake(&self) {
        if let Some(thread) = self.thread.get() {
            thread.unpark();
        }
    }

    /// Reports the changes this node is told about to `events`. Comes before
    /// [`Cluster::start`]; without it, they are dropped.
    pub(crate) fn set_events(&self, events: Arc<dyn Events>) {
        assert!(!self.started(), "the node reports changes already");
        assert!(self.events.set(events).is_ok(), "events already installed");
    }

    /// A user joined or left a presence channel, as this node has to report.
    pub(crate) fn member(&self, channel: &str, user: &str, added: bool) {
        if let Some(events) = self.events.get() {
            events.member(channel, user, added);
        }
    }

    fn report(&self, changes: Vec<(String, Transition)>) {
        if let Some(events) = self.events.get() {
            for (channel, change) in changes {
                events.occupancy(&channel, change);
            }
        }
    }

    fn combined(&self, times: u64) {
        if let Some(events) = self.events.get().filter(|_| times > 0) {
            events.combined(times);
        }
    }

    /// Ends the thread without a report: the node's counts stay until its
    /// lease runs out.
    pub(crate) fn stop(&self) {
        self.stop_at(Instant::now());
    }

    fn stop_at(&self, deadline: Instant) {
        let never_started = lock(&self.queued).take().is_some();
        let mut progress = lock(&self.progress);
        progress.stop.get_or_insert(deadline);
        progress.finished |= never_started;
        drop(progress);
        self.wake();
        self.progressed.notify_all();
    }

    /// Reports the latest changes, takes back the node's counts and ends the
    /// thread, waiting at most `within`.
    pub(crate) fn finish(&self, within: Duration) {
        self.stop_at(Instant::now() + within);
        blocking::wait(|| {
            let _ = self.progressed.wait_timeout_while(lock(&self.progress), within, |p| !p.finished);
        });
    }

    /// Waits until the changes noted so far are stored, for at most
    /// [`SETTLE_WAIT`], and not while the store fails.
    fn settle(&self) {
        let noted = self.noted.load(Ordering::Acquire);
        blocking::wait(|| {
            let _ = self.progressed.wait_timeout_while(lock(&self.progress), SETTLE_WAIT, |p| {
                (p.stored < noted || p.epoch.is_none()) && !p.stuck && p.stop.is_none()
            });
        });
    }

    /// Has the thread call the store now, and waits as [`Cluster::settle`].
    fn renew(&self) {
        self.wanted.store(true, Ordering::Release);
        self.noted.fetch_add(1, Ordering::Release);
        self.wake();
        self.settle();
    }

    /// Runs `read` once this node's changes are stored, and again when the
    /// epoch is not the one this node registered in.
    fn read<T>(&self, read: impl Fn(&str) -> Result<Option<T>, QueryError>) -> Result<T, QueryError> {
        self.settle();
        for renewed in [false, true] {
            let epoch = lock(&self.progress).epoch.clone();
            if let Some(epoch) = epoch
                && let Some(found) = read(&epoch)?
            {
                return Ok(found);
            }
            if !renewed {
                self.renew();
            }
        }
        Err(BrokerError { message: "the shared Pusher channel counts are not ready".into() }.into())
    }
}

/// Whether a subscription of the hub is to a Pusher channel. The store has its
/// own use for the empty name.
fn is_channel(stream: &str, id: &str) -> bool {
    !stream.is_empty() && is_pusher_identifier(id) && PusherIdentifierMatcher::new(stream).matches(id)
}

impl ChannelQuery for Cluster {
    fn occupied_channels(
        &self,
        prefix: &str,
        closed: Option<&CancellationToken>,
    ) -> Result<Vec<(String, usize)>, QueryError> {
        self.read(|epoch| self.store.occupied(epoch, prefix, closed))
    }

    fn channel_subscription_count(&self, channel: &str) -> Result<usize, QueryError> {
        self.channel_subscription_counts(&[channel], None).map(|counts| counts.first().copied().unwrap_or(0))
    }

    fn channel_subscription_counts(
        &self,
        channels: &[&str],
        closed: Option<&CancellationToken>,
    ) -> Result<Vec<usize>, QueryError> {
        self.read(|epoch| self.store.counts(epoch, channels, closed))
    }

    fn user_counts(
        &self,
        channels: &[&str],
        closed: Option<&CancellationToken>,
    ) -> Option<Result<Vec<Result<usize, BrokerError>>, QueryError>> {
        Some(self.store.user_counts(channels, closed))
    }

    fn may_wait(&self) -> bool {
        true
    }
}

/// A call to the store, kept until it is answered.
enum Call {
    Register(Arc<str>),
    Sync(Batch),
    Sweep(Sweep),
}

/// The node's name in an epoch, and its calls.
struct Registration {
    epoch: Arc<str>,
    node: Arc<str>,
    /// The number of the latest call, and of the last one answered.
    calls: u64,
    answered: u64,
}

impl Registration {
    fn call(&mut self) -> Caller {
        self.calls += 1;
        Caller { epoch: self.epoch.clone(), node: self.node.clone(), call: self.calls, last: self.answered }
    }
}

/// The thread's state.
struct Reporter {
    cluster: Arc<Cluster>,
    queued: mpsc::Receiver<Count>,
    registration: Option<Registration>,
    /// The counts the store has from this node (none that is 0), or had
    /// before it lost its data.
    reported: HashMap<Arc<str>, usize>,
    pending: Changes,
    /// What of `reported` the store has told nobody about yet.
    held: Held,
    /// What `pending` holds goes up to this number.
    taken: u64,
    /// Channels in `reported` to report again after a loss of data.
    restore: Vec<Arc<str>>,
    /// A call without an answer yet.
    unanswered: Option<Call>,
    /// Generations whose lease ran out.
    dead: Vec<String>,
    /// Former epochs, and this node's generation in each, to delete.
    former: Vec<(Arc<str>, Arc<str>)>,
    next_beat: Instant,
    /// When the store tells about the changes it keeps back.
    next_kept: Option<Instant>,
    /// No call before then: the store failed.
    wait_until: Option<Instant>,
    failures: u32,
}

impl Reporter {
    fn new(cluster: Arc<Cluster>, queued: mpsc::Receiver<Count>) -> Self {
        Self {
            cluster,
            queued,
            registration: None,
            reported: HashMap::new(),
            pending: Changes::default(),
            held: Held::default(),
            taken: 0,
            restore: Vec::new(),
            unanswered: None,
            dead: Vec::new(),
            former: Vec::new(),
            next_beat: Instant::now(),
            next_kept: None,
            wait_until: None,
            failures: 0,
        }
    }

    fn run(mut self) {
        let deadline = loop {
            if let Some(deadline) = self.wait_for_work() {
                break deadline;
            }
            if let Some(call) = self.next_call() {
                self.send(call);
            } else if let Some((epoch, node)) = self.former.pop() {
                // What a failure leaves expires.
                if self.cluster.store.clean(&epoch, &node).unwrap_or(false) {
                    self.former.push((epoch, node));
                }
            }
            self.publish();
        };
        self.leave(deadline);
        lock(&self.cluster.progress).finished = true;
        self.cluster.progressed.notify_all();
    }

    /// Whether counts are not stored yet.
    fn reports(&self) -> bool {
        self.unanswered.is_some() || !self.restore.is_empty() || !self.pending.is_empty()
    }

    /// Waits for something to send, and takes the counts queued meanwhile.
    /// Returns the deadline of a stop.
    fn wait_for_work(&mut self) -> Option<Instant> {
        loop {
            let stop = lock(&self.cluster.progress).stop;
            if stop.is_some() {
                return stop;
            }
            self.take();
            if self.cluster.wanted.swap(false, Ordering::AcqRel) {
                self.next_beat = Instant::now();
            }
            let now = Instant::now();
            let next = self.next_kept.map_or(self.next_beat, |at| at.min(self.next_beat));
            let until = match self.wait_until {
                Some(at) if now < at => at,
                _ if self.reports() || !self.dead.is_empty() || !self.former.is_empty() || now >= next => {
                    self.wait_until = None;
                    return None;
                }
                _ => next,
            };
            std::thread::park_timeout(until - now);
        }
    }

    /// Takes what the queue has, at most as much as it holds, so everything
    /// noted before.
    fn take(&mut self) {
        let noted = self.cluster.noted.load(Ordering::Acquire);
        for _ in 0..QUEUE {
            let Ok((channel, count)) = self.queued.try_recv() else { break };
            self.note(&channel, count);
        }
        if self.cluster.missed.swap(false, Ordering::AcqRel) {
            self.count_again();
        }
        self.taken = noted;
    }

    fn note(&mut self, channel: &str, count: usize) {
        self.pending.note(channel, count);
        if self.pending.full() {
            // Whether a channel's sent count is stored is not known: it stays.
            let open: HashSet<&str> = match &self.unanswered {
                Some(Call::Sync(batch)) => batch.updates.iter().map(|(channel, _)| &**channel).collect(),
                _ => HashSet::new(),
            };
            let times = self.pending.combine(&self.reported, &open);
            self.cluster.combined(times);
        }
    }

    /// Reads the hub's counts, gate by gate: the queue was full, and changes
    /// were missed.
    fn count_again(&mut self) {
        let cluster = self.cluster.clone();
        cluster.combined(cluster.missed_zeros.swap(0, Ordering::Relaxed));
        let Some(source) = cluster.counts.get() else { return };
        let mut counted: HashSet<Arc<str>> = HashSet::new();
        for gate in 0..source.gates() {
            let mut queued = Vec::new();
            let mut counts: Vec<(Arc<str>, usize)> = Vec::new();
            source.read_gate(gate, |current| {
                // The gate changes nothing meanwhile: all it queued is older
                // than its counts, and all it queues later is newer.
                queued.extend((0..QUEUE).map_while(|_| self.queued.try_recv().ok()));
                let channels = current.iter().filter(|(stream, id, _)| is_channel(stream, id));
                counts.extend(channels.map(|(stream, _, count)| (stream.clone(), count)));
            });
            for (channel, count) in queued {
                if source.gate_of(&channel) < gate {
                    counted.insert((&*channel).into());
                }
                self.note(&channel, count);
            }
            for (channel, count) in counts {
                self.note(&channel, count);
                counted.insert(channel);
            }
        }
        // The channels no gate has any more, also those of a call without an
        // answer, which the store may have.
        let sent = match &self.unanswered {
            Some(Call::Sync(batch)) => &batch.updates[..],
            _ => &[],
        };
        let pending = self.pending.channels.iter().filter(|(_, counts)| counts.last().is_some_and(|&n| n > 0));
        let known = self.reported.keys().chain(sent.iter().map(|(channel, _)| channel));
        let known = known.filter(|channel| !self.pending.channels.contains_key(*channel));
        let gone: Vec<_> =
            pending.map(|(channel, _)| channel).chain(known).filter(|ch| !counted.contains(*ch)).cloned().collect();
        for channel in gone {
            self.note(&channel, 0);
        }
    }

    /// Tells the queries how far this node's changes are stored.
    fn publish(&self) {
        let mut progress = lock(&self.cluster.progress);
        progress.stuck = self.wait_until.is_some();
        progress.epoch = self.registration.as_ref().filter(|r| r.answered > 0).map(|r| r.epoch.clone());
        if !self.reports() && progress.epoch.is_some() {
            progress.stored = self.taken;
        }
        drop(progress);
        self.cluster.progressed.notify_all();
    }

    /// The next call: the one without an answer, the registration, what a
    /// loss of data left to restore, the lease when it is due, the
    /// generations that ended, and the changes.
    fn next_call(&mut self) -> Option<Call> {
        if let Some(call) = self.unanswered.take() {
            return Some(call);
        }
        let Some(registration) = &mut self.registration else {
            return Some(Call::Register(nanoid(21).into()));
        };
        if !self.restore.is_empty() {
            let rest = self.restore.len().saturating_sub(BATCH_LIMIT);
            let channels = self.restore.split_off(rest);
            let counts = channels.into_iter().filter_map(|channel| {
                let count = *self.reported.get(&channel)?;
                Some((channel, count))
            });
            let updates = counts.collect();
            return Some(Call::Sync(Batch { from: registration.call(), restore: true, beat: false, updates }));
        }
        let now = Instant::now();
        let beat = now >= self.next_beat;
        if !beat && let Some(dead) = self.dead.last().cloned() {
            return Some(Call::Sweep(Sweep { from: registration.call(), dead: Some(dead) }));
        }
        let updates = self.pending.take(&self.reported);
        let kept = self.next_kept.is_some_and(|at| now >= at);
        (beat || kept || !updates.is_empty())
            .then(|| Call::Sync(Batch { from: registration.call(), restore: false, beat, updates }))
    }

    /// Sends `call`. False when it failed.
    fn send(&mut self, call: Call) -> bool {
        let store = self.cluster.store.clone();
        // The store logs its failures.
        let sent = match &call {
            Call::Register(proposed) => store.register(proposed).map(|epoch| self.registered(epoch.into())),
            Call::Sync(batch) => store.sync(batch).map(|answer| self.synced(batch, answer)),
            Call::Sweep(sweep) => store.sweep(sweep).map(|answer| {
                self.swept(sweep, answer);
            }),
        };
        if sent.is_ok() {
            self.failures = 0;
            return true;
        }
        let wait = RETRY_WAIT.saturating_mul(1 << self.failures.min(8)).min(self.cluster.timing.beat.max(RETRY_WAIT));
        self.failures += 1;
        self.wait_until = Some(Instant::now() + wait);
        self.unanswered = Some(call);
        false
    }

    fn registered(&mut self, epoch: Arc<str>) {
        self.registration = Some(Registration { epoch, node: nanoid(21).into(), calls: 0, answered: 0 });
        self.next_beat = Instant::now();
    }

    fn answered(&mut self, from: &Caller, kept: Option<Duration>) {
        if let Some(registration) = &mut self.registration {
            registration.answered = from.call;
        }
        self.next_kept = kept.map(|wait| Instant::now() + wait);
        if kept.is_none() {
            // All changes were handed out to some node.
            self.held = Held::default();
        }
    }

    /// The store has `count` of `channel`.
    fn stored(&mut self, channel: Arc<str>, count: usize) {
        if count == 0 {
            self.reported.remove(&channel);
        } else {
            self.reported.insert(channel, count);
        }
    }

    fn synced(&mut self, batch: &Batch, answer: Answer<Synced>) {
        match answer {
            Answer::Done(synced) => {
                self.answered(&batch.from, synced.kept);
                // While any change is kept back, all later ones are. Those of
                // a restore were told before.
                if synced.kept.is_some() && !batch.restore {
                    self.held.note(&self.reported, &batch.updates);
                }
                for (channel, count) in &batch.updates {
                    self.stored(channel.clone(), *count);
                }
                if batch.beat {
                    self.next_beat = Instant::now() + self.cluster.timing.beat;
                    self.dead = synced.expired;
                }
                self.cluster.report(synced.changes);
            }
            Answer::Lost => {
                self.put_back(batch);
                self.lost();
            }
            Answer::Expired => {
                self.put_back(batch);
                self.expired();
            }
        }
    }

    /// Returns whether something is left of the generation.
    fn swept(&mut self, sweep: &Sweep, answer: Answer<Swept>) -> bool {
        match answer {
            Answer::Done(swept) => {
                self.answered(&sweep.from, swept.kept);
                self.cluster.report(swept.changes);
                if !swept.more {
                    self.dead.pop();
                }
                return swept.more;
            }
            Answer::Lost => self.lost(),
            Answer::Expired => self.expired(),
        }
        false
    }

    /// The store lost its data: everything reported before is reported again,
    /// a restore that was cut short from its start. Changes nobody was told
    /// about are changes again.
    fn lost(&mut self) {
        let held = std::mem::take(&mut self.held);
        for (channel, count) in held.before {
            self.stored(channel, count);
        }
        self.put_before(held.changes);
        self.cluster.combined(held.combined);
        log_warn!(log(), "the shared Pusher channel counts were lost; reporting this node's again",
            "channels" => self.reported.len());
        self.restore = self.reported.keys().cloned().collect();
        if let Some(former) = self.forget() {
            self.former.push((former.epoch, former.node));
        }
    }

    /// The others take this generation's counts back and report what that
    /// vacates: the channels are new for the next generation.
    fn expired(&mut self) {
        log_info!(log(), "this node's Pusher channel counts had expired; reporting them again",
            "channels" => self.reported.len());
        for (channel, count) in std::mem::take(&mut self.reported) {
            if !self.pending.channels.contains_key(&channel) {
                self.pending.note(&channel, count);
            }
        }
        self.restore.clear();
        self.forget();
    }

    fn forget(&mut self) -> Option<Registration> {
        self.dead.clear();
        self.held = Held::default();
        self.next_kept = None;
        self.next_beat = Instant::now();
        self.registration.take()
    }

    /// Makes the counts of a batch that was not applied pending again. Those
    /// of a restore are still in `reported`.
    fn put_back(&mut self, batch: &Batch) {
        if !batch.restore {
            let mut sent = Changes::default();
            for (channel, count) in &batch.updates {
                sent.note(channel, *count);
            }
            self.put_before(sent);
        }
        // The queue has later counts, and may have missed some.
        self.take();
    }

    /// Makes `earlier` changes pending before the others.
    fn put_before(&mut self, mut earlier: Changes) {
        earlier.merge(std::mem::take(&mut self.pending));
        self.pending = earlier;
    }

    /// Reports the last changes, then takes back this node's counts, until
    /// `deadline` or the first call that fails.
    fn leave(&mut self, deadline: Instant) {
        self.take();
        self.dead.clear();
        // Everything goes with the node: its lease needs no more calls.
        self.next_beat = deadline;
        self.next_kept = None;
        while self.reports() && Instant::now() < deadline {
            let Some(call) = self.next_call() else { break };
            if !self.send(call) {
                return;
            }
            self.next_beat = deadline;
            self.next_kept = None;
        }
        while Instant::now() < deadline
            && let Some(registration) = self.registration.as_mut().filter(|r| r.answered > 0)
        {
            let sweep = Sweep { from: registration.call(), dead: None };
            let Ok(answer) = self.cluster.store.sweep(&sweep) else { return };
            if !self.swept(&sweep, answer) {
                return;
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
