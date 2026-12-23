//! Channel occupancy shared by several nodes (D-250). Every node reports how
//! many Pusher subscriptions it has per channel to one [`Store`], which keeps
//! the totals and tells exactly one node about each change of a total from 0
//! or to 0.
//!
//! The hub's observer only notes a channel's new count in memory: it never
//! waits for the store. A thread of the node (`cabby-pusher-cluster`) takes
//! the noted counts, several changes of one channel as one, and sends them.
//! It holds no reference to the node.
//!
//! A node renews its lease with every call, and at least every
//! [`Timing::beat`]. Once the lease of a node that stopped has run out, the
//! others take its counts back, [`SWEEP_LIMIT`] channels at a time.
//!
//! A node numbers its calls, and sends one again under its number until it is
//! answered. The store applies it once and repeats its answer, so a lost
//! answer loses no change. Each call also names the last one answered: a
//! store that does not know it went back to older data.
//!
//! The totals belong to an epoch, which the store starts when it has none (at
//! first use, or once it lost its data). A node that knew another epoch
//! reports again what it had reported before ([`Batch::restore`]), which
//! changes no occupancy, and only then what changed since. The store holds
//! other reports back for [`Timing::hold`], until every node has done so. A
//! node whose lease ran out while it was cut off reports its channels as new,
//! since the others reported them as vacated.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use cabby_core::broker::BrokerError;
use cabby_core::hub::{Hub, HubSession, Transition};
use cabby_core::logger::Logger;
use cabby_core::utils::blocking;
use cabby_core::{log_info, log_warn};

use super::{ChannelQuery, PusherIdentifierMatcher, is_pusher_identifier};

/// The most channels one [`Batch`] reports.
const BATCH_LIMIT: usize = 250;
/// The most channels one [`Sweep`] takes back.
pub(crate) const SWEEP_LIMIT: usize = 250;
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
    /// reach for all of them: every lease then starts again.
    pub gap: Duration,
    /// How long the nodes have to report again after a loss of data.
    pub hold: Duration,
}

impl Timing {
    /// The lease is the presence TTL, so the members and the subscriptions of
    /// a node that stopped go at about the same time, but long enough for an
    /// operation that times out to be sent again.
    pub(crate) fn new(presence_ttl: i64, timeout: Duration) -> Self {
        let ttl = Duration::from_secs(u64::try_from(presence_ttl).unwrap_or(0));
        let lease = ttl.max(timeout + Duration::from_secs(3));
        let beat = (lease / 5).min(Duration::from_secs(5));
        Self { lease, beat, gap: beat * 2, hold: beat + Duration::from_secs(1) }
    }
}

/// The new counts of some of the node's channels.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Batch {
    /// The call's number, and the last one answered.
    pub call: u64,
    pub last: u64,
    /// The epoch the node knows; empty when it has to register.
    pub epoch: String,
    /// The counts are those from before a loss of data.
    pub restore: bool,
    /// Look for nodes whose lease ran out.
    pub beat: bool,
    /// Channels and their counts, in order. A channel can be named twice.
    pub updates: Vec<(Arc<str>, usize)>,
}

/// What became of a [`Batch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Synced {
    Applied {
        epoch: String,
        changes: Vec<(String, Transition)>,
        /// Nodes whose lease ran out.
        expired: Vec<String>,
    },
    /// Not applied: other nodes have this long to report again.
    Held { epoch: String, left: Duration },
    /// Not applied: the store lost its data since the node's last call.
    Lost { left: Duration },
    /// Not applied: the node's lease ran out and its counts were taken back.
    Expired,
}

/// Takes back the counts of a node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Sweep {
    /// The call's number, and the last one answered.
    pub call: u64,
    pub epoch: String,
    /// The node whose lease ran out; `None` for this node, which stops.
    pub dead: Option<String>,
}

/// What a [`Sweep`] changed, and whether channels of the node are left.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct Swept {
    pub changes: Vec<(String, Transition)>,
    pub more: bool,
}

/// What a query read, and the epoch of the totals (empty without any).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Read<T> {
    pub epoch: String,
    pub value: T,
}

/// Where the nodes keep their counts. Each call is atomic, and applied once
/// per node and number.
pub(crate) trait Store: Send + Sync {
    fn sync(&self, batch: &Batch) -> Result<Synced, BrokerError>;
    fn sweep(&self, sweep: &Sweep) -> Result<Swept, BrokerError>;
    /// The occupied channels that start with `prefix`.
    fn occupied(&self, prefix: &str) -> Result<Read<Vec<(String, usize)>>, BrokerError>;
    fn counts(&self, channels: &[&str]) -> Result<Read<Vec<usize>>, BrokerError>;
    /// The number of present users per channel.
    fn user_counts(&self, channels: &[&str]) -> Result<Vec<usize>, BrokerError>;
}

/// Told about the changes this node has to report.
pub(crate) trait Events: Send + Sync {
    fn occupancy(&self, channel: &str, change: Transition);
    fn member(&self, channel: &str, user: &str, added: bool);
}

/// The latest count of a channel, and whether it was 0 or above meanwhile.
#[derive(Debug, Clone, Copy, Default)]
struct Change {
    count: usize,
    was_empty: bool,
    was_occupied: bool,
}

impl Change {
    fn of(count: usize) -> Self {
        Self { count, was_empty: count == 0, was_occupied: count > 0 }
    }

    /// Whether the channel was vacated and occupied again, or the reverse,
    /// since its count was `reported`.
    fn returned(self, reported: usize) -> bool {
        (self.count > 0) == (reported > 0) && if reported > 0 { self.was_empty } else { self.was_occupied }
    }
}

/// Changed channels, first changed first, each once.
#[derive(Debug, Default)]
struct Changes {
    order: VecDeque<Arc<str>>,
    channels: HashMap<Arc<str>, Change>,
}

impl Changes {
    fn is_empty(&self) -> bool {
        self.order.is_empty()
    }

    fn note(&mut self, channel: &str, count: usize) {
        if let Some(change) = self.channels.get_mut(channel) {
            change.count = count;
            change.was_empty |= count == 0;
            change.was_occupied |= count > 0;
        } else {
            self.push(channel.into(), Change::of(count));
        }
    }

    fn push(&mut self, channel: Arc<str>, change: Change) {
        self.order.push_back(channel.clone());
        self.channels.insert(channel, change);
    }

    /// Adds `later` changes.
    fn merge(&mut self, mut later: Self) {
        for channel in later.order {
            let Some(change) = later.channels.remove(&channel) else { continue };
            if let Some(known) = self.channels.get_mut(&channel) {
                known.count = change.count;
                known.was_empty |= change.was_empty;
                known.was_occupied |= change.was_occupied;
            } else {
                self.push(channel, change);
            }
        }
    }

    fn pop(&mut self) -> Option<(Arc<str>, Change)> {
        let channel = self.order.pop_front()?;
        let change = self.channels.remove(&channel)?;
        Some((channel, change))
    }

    /// Keeps the latest counts only, of the channels `keep` picks.
    fn compact(&mut self, keep: impl Fn(&str, usize) -> bool) {
        self.channels.retain(|channel, change| {
            *change = Change::of(change.count);
            keep(channel, change.count)
        });
        self.order.retain(|channel| self.channels.contains_key(channel));
        self.channels.shrink_to_fit();
        self.order.shrink_to_fit();
    }
}

#[derive(Default)]
struct Shared {
    changes: Changes,
    /// Numbers the changes and the requests for a call.
    noted: u64,
    /// Everything up to this number is stored.
    stored: u64,
    /// A call was asked for ([`Cluster::renew`]).
    wanted: bool,
    /// The store fails or holds reports back: queries do not wait for it.
    stuck: bool,
    epoch: String,
    /// Until when the thread may report before it ends.
    stop: Option<Instant>,
    finished: bool,
}

/// This node's part in the shared occupancy.
pub(crate) struct Cluster {
    store: Arc<dyn Store>,
    timing: Timing,
    shared: Mutex<Shared>,
    /// Signals work, and the stop, to the thread.
    work: Condvar,
    /// Signals progress of the thread.
    progress: Condvar,
    events: OnceLock<Arc<dyn Events>>,
}

impl Cluster {
    /// Joins the nodes that share `store`.
    pub(crate) fn start(store: Arc<dyn Store>, timing: Timing) -> std::io::Result<Arc<Self>> {
        let cluster = Arc::new(Self {
            store,
            timing,
            shared: Mutex::default(),
            work: Condvar::new(),
            progress: Condvar::new(),
            events: OnceLock::new(),
        });
        let reporter = Reporter::new(cluster.clone());
        std::thread::Builder::new().name("cabby-pusher-cluster".into()).spawn(move || reporter.run())?;
        Ok(cluster)
    }

    /// Follows the Pusher subscriptions of `hub`, before it has any.
    pub(crate) fn observe<S: HubSession + ?Sized>(self: &Arc<Self>, hub: &Hub<S>) {
        let cluster = self.clone();
        hub.observe_subscription_counts(move |stream, id, count| {
            if is_pusher_identifier(id) && PusherIdentifierMatcher::new(stream).matches(id) {
                cluster.note(stream, count);
            }
        });
    }

    /// Notes the node's new number of subscriptions to `channel`. Called
    /// under a lock of the hub: it does not wait for the store.
    fn note(&self, channel: &str, count: usize) {
        // The store has its own use for the empty name.
        if channel.is_empty() {
            return;
        }
        let mut shared = lock(&self.shared);
        shared.changes.note(channel, count);
        shared.noted += 1;
        drop(shared);
        self.work.notify_one();
    }

    /// Reports the changes this node is told about to `events`.
    pub(crate) fn set_events(&self, events: Arc<dyn Events>) {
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

    /// Ends the thread without a report: the node's counts stay until its
    /// lease runs out.
    pub(crate) fn stop(&self) {
        self.stop_at(Instant::now());
    }

    fn stop_at(&self, deadline: Instant) {
        lock(&self.shared).stop.get_or_insert(deadline);
        self.work.notify_all();
        self.progress.notify_all();
    }

    /// Reports the latest changes, takes back the node's counts and ends the
    /// thread, waiting at most `within`.
    pub(crate) fn finish(&self, within: Duration) {
        self.stop_at(Instant::now() + within);
        blocking::wait(|| {
            let _ = self.progress.wait_timeout_while(lock(&self.shared), within, |s| !s.finished);
        });
    }

    /// Waits until the changes noted so far are stored, for at most
    /// [`SETTLE_WAIT`], and not while the store fails.
    fn settle(&self) {
        blocking::wait(|| {
            let shared = lock(&self.shared);
            let noted = shared.noted;
            let _ = self
                .progress
                .wait_timeout_while(shared, SETTLE_WAIT, |s| s.stored < noted && !s.stuck && s.stop.is_none());
        });
    }

    /// Has the thread call the store now, and waits as [`Cluster::settle`].
    fn renew(&self) {
        {
            let mut shared = lock(&self.shared);
            shared.wanted = true;
            shared.noted += 1;
        }
        self.work.notify_one();
        self.settle();
    }

    /// Runs `read` once this node's changes are stored, and again when the
    /// store has lost its data since this node's last call.
    fn read<T>(&self, read: impl Fn() -> Result<Read<T>, BrokerError>) -> Result<T, BrokerError> {
        self.settle();
        let found = read()?;
        let known = lock(&self.shared).epoch.clone();
        if known.is_empty() || known == found.epoch {
            return Ok(found.value);
        }
        self.renew();
        Ok(read()?.value)
    }
}

impl ChannelQuery for Cluster {
    fn occupied_channels(&self, prefix: &str) -> Result<Vec<(String, usize)>, BrokerError> {
        self.read(|| self.store.occupied(prefix))
    }

    fn channel_subscription_count(&self, channel: &str) -> Result<usize, BrokerError> {
        self.channel_subscription_counts(&[channel]).map(|counts| counts.first().copied().unwrap_or(0))
    }

    fn channel_subscription_counts(&self, channels: &[&str]) -> Result<Vec<usize>, BrokerError> {
        self.read(|| self.store.counts(channels))
    }

    fn user_counts(&self, channels: &[&str]) -> Option<Result<Vec<usize>, BrokerError>> {
        Some(self.store.user_counts(channels))
    }

    fn may_wait(&self) -> bool {
        true
    }
}

/// A call to the store, kept until it is answered.
enum Call {
    Sync(Batch),
    Sweep(Sweep),
}

enum Answer {
    Synced(Synced),
    Swept(Swept),
}

/// The thread's state.
struct Reporter {
    cluster: Arc<Cluster>,
    epoch: String,
    /// The counts the store has from this node (none that is 0).
    reported: HashMap<Arc<str>, usize>,
    pending: Changes,
    /// What `pending` holds goes up to this number.
    taken: u64,
    /// The number of the latest call, and of the last one answered.
    calls: u64,
    answered: u64,
    /// Counts to report again after a loss of data.
    restore: Vec<(Arc<str>, usize)>,
    /// A call without an answer yet.
    unanswered: Option<Call>,
    /// Nodes whose lease ran out.
    dead: Vec<String>,
    next_beat: Instant,
    /// No call before then: the store failed, or holds reports back.
    wait_until: Option<Instant>,
    failures: u32,
}

impl Reporter {
    fn new(cluster: Arc<Cluster>) -> Self {
        Self {
            cluster,
            epoch: String::new(),
            reported: HashMap::new(),
            pending: Changes::default(),
            taken: 0,
            calls: 0,
            answered: 0,
            restore: Vec::new(),
            unanswered: None,
            dead: Vec::new(),
            next_beat: Instant::now(),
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
            }
            self.publish();
        };
        self.leave(deadline);
        lock(&self.cluster.shared).finished = true;
        self.cluster.progress.notify_all();
    }

    fn has_work(&self) -> bool {
        self.unanswered.is_some() || !self.restore.is_empty() || !self.pending.is_empty() || !self.dead.is_empty()
    }

    /// Waits for something to send, and takes the changes noted once the
    /// earlier ones are sent. Returns the deadline of a stop.
    fn wait_for_work(&mut self) -> Option<Instant> {
        let cluster = self.cluster.clone();
        let mut shared = lock(&cluster.shared);
        loop {
            if shared.stop.is_some() {
                return shared.stop;
            }
            let now = Instant::now();
            let until = match self.wait_until {
                Some(at) if now < at => at,
                _ if self.has_work() || !shared.changes.is_empty() || shared.wanted || now >= self.next_beat => break,
                _ => self.next_beat,
            };
            shared = cluster.work.wait_timeout(shared, until - now).unwrap_or_else(PoisonError::into_inner).0;
        }
        self.wait_until = None;
        if std::mem::take(&mut shared.wanted) {
            self.next_beat = Instant::now();
        }
        if self.pending.is_empty() {
            self.pending = std::mem::take(&mut shared.changes);
            self.taken = shared.noted;
        }
        None
    }

    /// Adds the changes noted so far to those pending. The hub never waits
    /// for more than the hand-over.
    fn take(&mut self) {
        let later = {
            let mut shared = lock(&self.cluster.shared);
            self.taken = shared.noted;
            std::mem::take(&mut shared.changes)
        };
        self.pending.merge(later);
    }

    /// Tells the queries how far this node's changes are stored.
    fn publish(&self) {
        let mut shared = lock(&self.cluster.shared);
        shared.stuck = self.wait_until.is_some();
        if shared.epoch != self.epoch {
            shared.epoch.clone_from(&self.epoch);
        }
        if self.unanswered.is_none() && self.restore.is_empty() && self.pending.is_empty() {
            shared.stored = self.taken;
        }
        drop(shared);
        self.cluster.progress.notify_all();
    }

    fn batch(&mut self, restore: bool, beat: bool, updates: Vec<(Arc<str>, usize)>) -> Call {
        self.calls += 1;
        Call::Sync(Batch { call: self.calls, last: self.answered, epoch: self.epoch.clone(), restore, beat, updates })
    }

    fn sweep(&mut self, dead: Option<String>) -> Sweep {
        self.calls += 1;
        Sweep { call: self.calls, epoch: self.epoch.clone(), dead }
    }

    /// The next call: the one without an answer, then what a loss of data
    /// left to restore, the lease when it is due, the nodes that stopped, and
    /// the changes.
    fn next_call(&mut self) -> Option<Call> {
        if let Some(call) = self.unanswered.take() {
            return Some(call);
        }
        if !self.restore.is_empty() {
            let rest = self.restore.len().saturating_sub(BATCH_LIMIT);
            let updates = self.restore.split_off(rest);
            return Some(self.batch(true, false, updates));
        }
        let beat = Instant::now() >= self.next_beat;
        if !beat && let Some(dead) = self.dead.last().cloned() {
            return Some(Call::Sweep(self.sweep(Some(dead))));
        }
        let updates = self.updates();
        (beat || !updates.is_empty()).then(|| self.batch(false, beat, updates))
    }

    /// The next pending changes. A channel that was vacated and occupied
    /// again meanwhile, or the reverse, is reported with both.
    fn updates(&mut self) -> Vec<(Arc<str>, usize)> {
        let mut updates = Vec::new();
        while updates.len() < BATCH_LIMIT
            && let Some((channel, change)) = self.pending.pop()
        {
            let reported = self.reported.get(&channel).copied().unwrap_or(0);
            if change.returned(reported) {
                updates.push((channel.clone(), usize::from(reported == 0)));
            } else if change.count == reported {
                continue;
            }
            updates.push((channel, change.count));
        }
        updates
    }

    /// Sends `call`. False when it has to wait.
    fn send(&mut self, call: Call) -> bool {
        let answered = match &call {
            Call::Sync(batch) => self.cluster.store.sync(batch).map(Answer::Synced),
            Call::Sweep(sweep) => self.cluster.store.sweep(sweep).map(Answer::Swept),
        };
        // The store logs its failures.
        let Ok(answer) = answered else {
            self.unanswered = Some(call);
            self.failed();
            return false;
        };
        self.failures = 0;
        match (call, answer) {
            (Call::Sync(batch), Answer::Synced(synced)) => self.synced(batch, synced),
            (Call::Sweep(sweep), Answer::Swept(swept)) => {
                self.answered = sweep.call;
                self.cluster.report(swept.changes);
                if !swept.more {
                    self.dead.pop();
                }
            }
            _ => unreachable!("an answer belongs to its call"),
        }
        self.wait_until.is_none()
    }

    /// After a failed call, the changes are kept as the latest count of each
    /// channel, so that a long outage takes no more memory than the channels.
    fn failed(&mut self) {
        let wait = RETRY_WAIT.saturating_mul(1 << self.failures.min(8)).min(self.cluster.timing.beat.max(RETRY_WAIT));
        self.failures += 1;
        self.wait_until = Some(Instant::now() + wait);
        self.take();
        let sent = match &self.unanswered {
            Some(Call::Sync(batch)) => batch.updates.as_slice(),
            _ => &[],
        };
        let reported = &self.reported;
        // Whether a channel's sent count is stored is not known: it stays.
        let sent: HashSet<&str> = sent.iter().map(|(channel, _)| &**channel).collect();
        self.pending
            .compact(|channel, count| sent.contains(channel) || reported.get(channel).copied().unwrap_or(0) != count);
    }

    fn synced(&mut self, batch: Batch, synced: Synced) {
        match synced {
            Synced::Applied { epoch, changes, expired } => {
                self.epoch = epoch;
                self.answered = batch.call;
                for (channel, count) in batch.updates {
                    if count == 0 {
                        self.reported.remove(&channel);
                    } else {
                        self.reported.insert(channel, count);
                    }
                }
                if batch.beat {
                    self.next_beat = Instant::now() + self.cluster.timing.beat;
                    self.dead = expired;
                }
                self.cluster.report(changes);
            }
            Synced::Held { epoch, left } => {
                self.epoch = epoch;
                self.wait_until = Some(Instant::now() + left);
                self.unanswered = Some(Call::Sync(Batch { epoch: self.epoch.clone(), ..batch }));
            }
            Synced::Lost { left } => {
                log_warn!(log(), "the shared Pusher channel counts were lost; reporting this node's again",
                    "channels" => self.reported.len(), "hold_ms" => left.as_millis() as u64);
                // A restore that was cut short starts over with it.
                self.put_back(batch);
                self.restore = std::mem::take(&mut self.reported).into_iter().collect();
                self.forget();
            }
            Synced::Expired => {
                log_info!(log(), "this node's Pusher channel counts had expired; reporting them again",
                    "channels" => self.reported.len());
                self.put_back(batch);
                self.take();
                for (channel, count) in std::mem::take(&mut self.reported) {
                    if !self.pending.channels.contains_key(&channel) {
                        self.pending.push(channel, Change::of(count));
                    }
                }
                self.pending.compact(|_, count| count > 0);
                self.forget();
            }
        }
    }

    /// Registers afresh with the next call.
    fn forget(&mut self) {
        self.epoch.clear();
        self.dead.clear();
    }

    /// Makes the counts of a batch that was not applied pending again.
    fn put_back(&mut self, batch: Batch) {
        if batch.restore {
            // Those not restored yet are still counted as reported.
            self.reported.extend(batch.updates);
            self.reported.extend(std::mem::take(&mut self.restore));
            return;
        }
        let mut earlier = Changes::default();
        for (channel, count) in batch.updates {
            earlier.note(&channel, count);
        }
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
        while Instant::now() < deadline {
            let Some(call) = self.next_call() else { break };
            if !self.send(call) {
                // Held back: the store takes the counts back all the same.
                break;
            }
        }
        while self.failures == 0 && !self.epoch.is_empty() && Instant::now() < deadline {
            let sweep = self.sweep(None);
            let Ok(swept) = self.cluster.store.sweep(&sweep) else { return };
            self.cluster.report(swept.changes);
            if !swept.more {
                return;
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
