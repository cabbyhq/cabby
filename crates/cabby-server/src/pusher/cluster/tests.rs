//! The shared occupancy on a store in memory. The scenarios that take a
//! [`Backend`] also run on Redis (`broker::redis::pusher_cluster::tests`).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use cabby_core::encoders::CachedEncodedMessage;

use super::*;

const WAIT: Duration = Duration::from_secs(20);

pub(crate) const TIMING: Timing = Timing {
    lease: Duration::from_millis(1000),
    beat: Duration::from_millis(100),
    gap: Duration::from_millis(500),
    hold: Duration::from_millis(400),
};

/// Nodes that share one store.
pub(crate) trait Backend {
    /// The store, as the node `node` uses it.
    fn store(&self, node: &str) -> Arc<dyn Store>;
    /// Loses everything stored.
    fn lose_data(&self);
}

/// Whatever the nodes of a test report, as `<node> <change><channel>`.
#[derive(Default)]
pub(crate) struct Reports(Mutex<Vec<String>>);

impl Reports {
    fn all(&self) -> Vec<String> {
        lock(&self.0).clone()
    }

    fn take(&self) -> Vec<String> {
        std::mem::take(&mut lock(&self.0))
    }

    /// Waits for `n` reports and returns them.
    fn wait(&self, n: usize) -> Vec<String> {
        eventually(&format!("{n} reports"), || lock(&self.0).len() >= n);
        self.take()
    }
}

struct ReportsOf(&'static str, Arc<Reports>);

impl Events for ReportsOf {
    fn occupancy(&self, channel: &str, change: Transition) {
        let sign = if change == Transition::Occupied { '+' } else { '-' };
        lock(&self.1.0).push(format!("{} {sign}{channel}", self.0));
    }

    fn member(&self, channel: &str, user: &str, added: bool) {
        let sign = if added { '+' } else { '-' };
        lock(&self.1.0).push(format!("{} {sign}{channel}/{user}", self.0));
    }
}

fn eventually(what: &str, test: impl Fn() -> bool) {
    let start = Instant::now();
    while !test() {
        assert!(start.elapsed() < WAIT, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn node(backend: &dyn Backend, name: &'static str, reports: &Arc<Reports>) -> Arc<Cluster> {
    let cluster = Cluster::start(backend.store(name), TIMING).unwrap();
    cluster.set_events(Arc::new(ReportsOf(name, reports.clone())));
    cluster
}

fn count(cluster: &Cluster, channel: &str) -> usize {
    cluster.channel_subscription_count(channel).unwrap()
}

/// The first subscription of all nodes and the last departure are reported
/// once, by the node they are on, and every node reads the sum.
pub(crate) fn two_nodes_share_occupancy(backend: &dyn Backend) {
    let reports = Arc::default();
    let (a, b) = (node(backend, "a", &reports), node(backend, "b", &reports));
    a.note("room", 1);
    assert_eq!(1, count(&a, "room"));
    assert_eq!(1, count(&b, "room"));
    assert_eq!(["a +room"], *reports.wait(1));

    b.note("room", 1);
    b.note("room", 2);
    assert_eq!(3, count(&b, "room"));
    assert_eq!(3, count(&a, "room"));
    a.note("room", 0);
    assert_eq!(2, count(&a, "room"));
    assert!(reports.all().is_empty());

    b.note("room", 0);
    assert_eq!(0, count(&b, "room"));
    assert_eq!(["b -room"], *reports.wait(1));
    assert!(a.occupied_channels("").unwrap().is_empty());

    // More channels than one batch, one page and one sweep hold.
    let names: Vec<_> = (0..1100).map(|i| format!("many-{i:04}")).collect();
    for name in &names {
        a.note(name, 1);
    }
    for other in ["manx", "mana", "many", "*", "é\n\"{s:x}\"", "\u{10ffff}"] {
        b.note(other, 1);
    }
    b.note("many-0007", 4);
    assert_eq!(1, count(&b, "é\n\"{s:x}\""));
    assert_eq!(names.len() + 6, {
        count(&a, "");
        a.occupied_channels("").unwrap().len()
    });
    let listed = b.occupied_channels("many-").unwrap();
    let expected: Vec<_> = names.iter().map(|n| (n.clone(), if n == "many-0007" { 5 } else { 1 })).collect();
    assert_eq!(expected, listed);
    assert_eq!([("\u{10ffff}".to_owned(), 1)], *a.occupied_channels("\u{10ffff}").unwrap());
    assert_eq!([1, 0, 5], *a.channel_subscription_counts(&["many", "none", "many-0007"]).unwrap());
    assert_eq!(names.len() + 6, reports.wait(names.len() + 6).iter().collect::<BTreeSet<_>>().len());

    // A node that leaves takes its counts back at once, and reports what
    // nothing else occupies.
    a.finish(WAIT);
    assert_eq!([("many-0007".to_owned(), 4)], *b.occupied_channels("many-").unwrap());
    let left: BTreeSet<_> = reports.take().into_iter().collect();
    let expected: BTreeSet<_> = names.iter().filter(|n| *n != "many-0007").map(|n| format!("a -{n}")).collect();
    assert_eq!(expected, left);
    b.finish(WAIT);
}

/// The counts of a node that stopped without a word go once, whichever of
/// the others takes them back.
pub(crate) fn a_stopped_node_expires_once(backend: &dyn Backend) {
    let reports = Arc::default();
    let [a, b, c] = ["a", "b", "c"].map(|name| node(backend, name, &reports));
    let names: BTreeSet<_> = (0..600).map(|i| format!("gone-{i}")).collect();
    for name in &names {
        a.note(name, 1);
    }
    a.note("shared", 2);
    b.note("shared", 1);
    assert_eq!(601, {
        a.settle();
        a.occupied_channels("").unwrap().len()
    });
    assert_eq!(1, {
        b.settle();
        count(&b, "gone-1")
    });
    reports.wait(601);
    a.stop();
    let stopped = Instant::now();
    assert_eq!(3, count(&c, "shared"));
    let gone = reports.wait(names.len());
    assert!(stopped.elapsed() > TIMING.lease / 2, "the lease was cut short");
    eventually("the counts to go", || count(&c, "shared") == 1 && count(&b, "gone-1") == 0);
    assert!(gone.iter().all(|r| r.starts_with("b -") || r.starts_with("c -")));
    let vacated: BTreeSet<_> = gone.iter().map(|r| r[3..].to_owned()).collect();
    assert_eq!(names, vacated);
    // Both keep looking; neither finds anything else.
    std::thread::sleep(TIMING.beat * 3);
    assert!(reports.all().is_empty());
    b.finish(WAIT);
    assert_eq!(["b -shared"], *reports.take());
    c.finish(WAIT);
}

/// Every node reports again after a loss of data. Channels that stayed
/// occupied are not reported as such, and those left meanwhile are vacated.
pub(crate) fn lost_data_is_restored(backend: &dyn Backend) {
    let reports = Arc::default();
    let (a, b) = (node(backend, "a", &reports), node(backend, "b", &reports));
    a.note("room", 1);
    a.note("left", 1);
    a.settle();
    b.note("room", 2);
    b.settle();
    assert_eq!(3, count(&a, "room"));
    reports.wait(2);

    backend.lose_data();
    a.note("left", 0);
    a.note("new", 1);
    eventually("both to report again", || count(&a, "room") == 3 && count(&b, "room") == 3);
    let changes: BTreeSet<_> = reports.wait(2).into_iter().collect();
    assert_eq!(["a +new", "a -left"].map(str::to_owned), *changes.into_iter().collect::<Vec<_>>());
    a.note("room", 0);
    a.settle();
    b.note("room", 0);
    assert_eq!(["b -room"], *reports.wait(1));
    a.finish(WAIT);
    b.finish(WAIT);
    assert_eq!(["a -new"], *reports.take());
}

fn batch(call: u64, last: u64, epoch: &str, updates: &[(&str, usize)]) -> Batch {
    let updates = updates.iter().map(|&(channel, count)| (channel.into(), count)).collect();
    Batch { call, last, epoch: epoch.into(), restore: false, beat: false, updates }
}

fn applied(synced: Synced) -> (String, Vec<(String, Transition)>, Vec<String>) {
    match synced {
        Synced::Applied { epoch, changes, expired } => (epoch, changes, expired),
        other => panic!("not applied: {other:?}"),
    }
}

/// What a [`Store`] answers, call by call.
pub(crate) fn a_store_applies_each_call_once(backend: &dyn Backend) {
    let (a, b) = (backend.store("a"), backend.store("b"));
    let changed = |change, channel: &str| vec![(channel.to_owned(), change)];
    let (epoch, changes, expired) = applied(a.sync(&batch(1, 0, "", &[("room", 1)])).unwrap());
    assert_eq!((changed(Transition::Occupied, "room"), vec![]), (changes.clone(), expired));
    assert_eq!(epoch, a.occupied("").unwrap().epoch);

    // The same call again: the same answer, and no change.
    assert_eq!(changes, applied(a.sync(&batch(1, 0, "", &[("room", 1)])).unwrap()).1);
    assert_eq!([1], *a.counts(&["room"]).unwrap().value);

    // A channel named twice went through both counts.
    let (_, changes, _) = applied(b.sync(&batch(1, 0, "", &[("flap", 1), ("flap", 0)])).unwrap());
    let flap = [changed(Transition::Occupied, "flap"), changed(Transition::Vacated, "flap")].concat();
    assert_eq!(flap, changes);

    // A node whose lease is good is not swept.
    let sweep = |call, dead: Option<&str>| Sweep { call, epoch: epoch.clone(), dead: dead.map(str::to_owned) };
    assert_eq!(Swept::default(), b.sweep(&sweep(2, Some("a"))).unwrap());
    assert_eq!([1], *b.counts(&["room"]).unwrap().value);

    // Once it ran out, one sweep takes the counts back, also when repeated.
    let mut calls = 2;
    let start = Instant::now();
    loop {
        calls += 1;
        let beat = Batch { beat: true, ..batch(calls, calls - 1, &epoch, &[]) };
        if applied(b.sync(&beat).unwrap()).2 == ["a"] {
            break;
        }
        assert!(start.elapsed() < WAIT, "a's lease did not run out");
        std::thread::sleep(TIMING.beat);
    }
    let gone = Swept { changes: changed(Transition::Vacated, "room"), more: false };
    assert_eq!(gone, b.sweep(&sweep(calls + 1, Some("a"))).unwrap());
    assert_eq!(gone, b.sweep(&sweep(calls + 1, Some("a"))).unwrap());
    assert_eq!(Swept::default(), b.sweep(&sweep(calls + 2, Some("a"))).unwrap());
    let calls = calls + 2;

    // The node finds out, and starts over.
    assert_eq!(Synced::Expired, a.sync(&batch(2, 1, &epoch, &[])).unwrap());
    let (_, changes, _) = applied(a.sync(&batch(3, 1, "", &[("room", 1)])).unwrap());
    assert_eq!(changed(Transition::Occupied, "room"), changes);

    // A call the store does not know of was lost with later data.
    assert!(matches!(a.sync(&batch(5, 4, &epoch, &[])).unwrap(), Synced::Lost { .. }));
    let restore = Batch { restore: true, ..batch(6, 3, "", &[("room", 1)]) };
    let (new, changes, _) = applied(a.sync(&restore).unwrap());
    assert_ne!(epoch, new);
    assert!(changes.is_empty());
    assert!(matches!(a.sync(&batch(7, 6, &new, &[("room", 0)])).unwrap(), Synced::Held { .. }));
    assert_eq!([1], *a.counts(&["room"]).unwrap().value);
    assert!(matches!(b.sync(&batch(calls + 1, calls, &epoch, &[])).unwrap(), Synced::Lost { .. }));
    std::thread::sleep(TIMING.hold);
    let (_, changes, _) = applied(a.sync(&batch(7, 6, &new, &[("room", 0)])).unwrap());
    assert_eq!(changed(Transition::Vacated, "room"), changes);

    // A node that leaves.
    applied(a.sync(&batch(8, 7, &new, &[("room", 2)])).unwrap());
    let leave = Sweep { call: 9, epoch: new, dead: None };
    assert_eq!(gone, a.sweep(&leave).unwrap());
    assert!(a.occupied("").unwrap().value.is_empty());
}

/// A node's counts, and the epoch they belong to.
#[derive(Default)]
struct NodeCounts {
    epoch: u64,
    channels: BTreeMap<String, usize>,
}

/// What the scripts keep in Redis.
#[derive(Default)]
struct Data {
    epoch: Option<u64>,
    hold: Option<Instant>,
    leases: BTreeMap<String, Instant>,
    nodes: BTreeMap<String, NodeCounts>,
    /// A node's latest call, and its answer.
    calls: BTreeMap<String, (u64, Option<Kept>)>,
    expired: BTreeSet<String>,
}

#[derive(Clone)]
enum Kept {
    Synced(Synced),
    Swept(Swept),
}

impl Data {
    fn total(&self, channel: &str) -> usize {
        self.nodes
            .values()
            .filter(|node| Some(node.epoch) == self.epoch)
            .filter_map(|node| node.channels.get(channel))
            .sum()
    }

    fn start(&mut self, hold: Option<Instant>, epoch: u64) {
        *self = Self { epoch: Some(epoch), hold, calls: std::mem::take(&mut self.calls), ..Self::default() };
    }

    fn held(&self) -> Duration {
        self.hold.map_or(Duration::ZERO, |at| at.saturating_duration_since(Instant::now()))
    }

    fn set(&mut self, node: &str, channel: &str, count: usize) -> Option<(String, Transition)> {
        let before = self.total(channel);
        let channels = &mut self.nodes.get_mut(node).expect("a known node").channels;
        if count == 0 {
            channels.remove(channel);
        } else {
            channels.insert(channel.to_owned(), count);
        }
        let change = match (before, self.total(channel)) {
            (0, 1..) => Transition::Occupied,
            (1.., 0) => Transition::Vacated,
            _ => return None,
        };
        Some((channel.to_owned(), change))
    }
}

/// A store in memory, shared by nodes in one test.
#[derive(Default)]
pub(crate) struct Memory {
    data: Mutex<Data>,
    epochs: AtomicUsize,
    /// The users of presence channels, which a test sets.
    pub(crate) users: Mutex<BTreeMap<String, usize>>,
    /// The nodes whose calls wait until they are taken out.
    stalled: Mutex<BTreeSet<String>>,
    resumed: Condvar,
    /// Calls that wait, or did.
    waited: AtomicUsize,
    /// The next call is applied, but its answer lost.
    lose_answer: AtomicBool,
    /// Every call fails.
    pub(crate) down: AtomicBool,
}

impl Memory {
    pub(crate) fn stall(&self, node: &str) {
        lock(&self.stalled).insert(node.into());
    }

    pub(crate) fn resume(&self) {
        lock(&self.stalled).clear();
        self.resumed.notify_all();
    }
}

impl Backend for Arc<Memory> {
    fn store(&self, node: &str) -> Arc<dyn Store> {
        Arc::new(MemoryStore { memory: self.clone(), node: node.into() })
    }

    fn lose_data(&self) {
        *lock(&self.data) = Data::default();
    }
}

struct MemoryStore {
    memory: Arc<Memory>,
    node: String,
}

impl MemoryStore {
    fn call<T>(&self, run: impl FnOnce(&mut Data) -> T) -> Result<T, BrokerError> {
        let mut stalled = lock(&self.memory.stalled);
        if stalled.contains(&self.node) {
            self.memory.waited.fetch_add(1, Ordering::SeqCst);
            stalled = self
                .memory
                .resumed
                .wait_while(stalled, |s| s.contains(&self.node))
                .unwrap_or_else(PoisonError::into_inner);
        }
        drop(stalled);
        let failed = || BrokerError { message: "unavailable".into() };
        if self.memory.down.load(Ordering::SeqCst) {
            return Err(failed());
        }
        let answer = run(&mut lock(&self.memory.data));
        if self.memory.lose_answer.swap(false, Ordering::SeqCst) { Err(failed()) } else { Ok(answer) }
    }

    fn epoch(&self) -> u64 {
        self.memory.epochs.fetch_add(1, Ordering::SeqCst) as u64 + 1
    }

    fn apply(&self, data: &mut Data, batch: &Batch) -> Synced {
        let node = &self.node;
        let known: Option<u64> = batch.epoch.parse().ok();
        let listed = data.leases.contains_key(node);
        let last = data.calls.get(node).map_or(0, |(call, _)| *call);
        if data.epoch == known && known.is_some() && data.expired.contains(node) {
            return Synced::Expired;
        }
        if known.is_none() {
            if data.epoch.is_none() {
                data.start(batch.restore.then(|| Instant::now() + TIMING.hold), self.epoch());
            }
            data.nodes.remove(node);
            data.expired.remove(node);
        } else if data.epoch.is_none() || (data.epoch == known && (!listed || last != batch.last)) {
            data.start(Some(Instant::now() + TIMING.hold), self.epoch());
            return Synced::Lost { left: TIMING.hold };
        } else if data.epoch != known {
            return Synced::Lost { left: data.held() };
        }
        let epoch = data.epoch.expect("started");
        let now = Instant::now();
        if data.leases.values().max().is_some_and(|newest| now + TIMING.lease - *newest > TIMING.gap) {
            data.leases.values_mut().for_each(|lease| *lease = now + TIMING.lease);
        }
        data.leases.insert(node.clone(), now + TIMING.lease);
        data.nodes.entry(node.clone()).or_insert_with(|| NodeCounts { epoch, ..NodeCounts::default() });
        let left = data.held();
        if !batch.restore && !left.is_zero() && !batch.updates.is_empty() {
            data.calls.insert(node.clone(), (batch.last, None));
            return Synced::Held { epoch: epoch.to_string(), left };
        }
        let mut changes: Vec<_> =
            batch.updates.iter().filter_map(|(channel, count)| data.set(node, channel, *count)).collect();
        if batch.restore {
            changes.clear();
        }
        let expired = if batch.beat && left.is_zero() {
            data.leases.iter().filter(|(_, lease)| **lease < now).map(|(node, _)| node.clone()).collect()
        } else {
            Vec::new()
        };
        let answer = Synced::Applied { epoch: epoch.to_string(), changes, expired };
        data.calls.insert(node.clone(), (batch.call, Some(Kept::Synced(answer.clone()))));
        answer
    }

    fn take_back(&self, data: &mut Data, sweep: &Sweep) -> Swept {
        let node = sweep.dead.as_ref().unwrap_or(&self.node);
        let held = !data.held().is_zero();
        let mut swept = Swept::default();
        if data.epoch != sweep.epoch.parse().ok() {
            return swept;
        }
        let lease = data.leases.get(node).copied();
        if lease.is_some_and(|lease| sweep.dead.is_none() || (!held && lease < Instant::now())) {
            let channels: Vec<_> = data.nodes[node].channels.keys().take(SWEEP_LIMIT).cloned().collect();
            swept.changes = channels.iter().filter_map(|channel| data.set(node, channel, 0)).collect();
            if held {
                swept.changes.clear();
            }
            swept.more = !data.nodes[node].channels.is_empty();
            if !swept.more {
                data.nodes.remove(node);
                data.leases.remove(node);
                if sweep.dead.is_some() {
                    data.expired.insert(node.clone());
                }
            }
        }
        data.calls.insert(self.node.clone(), (sweep.call, Some(Kept::Swept(swept.clone()))));
        swept
    }

    fn kept(&self, data: &Data, call: u64) -> Option<Kept> {
        data.calls.get(&self.node).filter(|(latest, _)| *latest == call)?.1.clone()
    }

    fn read<T>(&self, run: impl FnOnce(&Data) -> T) -> Result<Read<T>, BrokerError> {
        self.call(|data| Read {
            epoch: data.epoch.map(|epoch| epoch.to_string()).unwrap_or_default(),
            value: run(data),
        })
    }
}

impl Store for MemoryStore {
    fn sync(&self, batch: &Batch) -> Result<Synced, BrokerError> {
        self.call(|data| match self.kept(data, batch.call) {
            Some(Kept::Synced(answer)) => answer,
            _ => self.apply(data, batch),
        })
    }

    fn sweep(&self, sweep: &Sweep) -> Result<Swept, BrokerError> {
        self.call(|data| match self.kept(data, sweep.call) {
            Some(Kept::Swept(answer)) => answer,
            _ => self.take_back(data, sweep),
        })
    }

    fn occupied(&self, prefix: &str) -> Result<Read<Vec<(String, usize)>>, BrokerError> {
        self.read(|data| {
            let names: BTreeSet<_> = data.nodes.values().flat_map(|node| node.channels.keys()).collect();
            names
                .into_iter()
                .filter(|name| name.starts_with(prefix))
                .map(|name| (name.clone(), data.total(name)))
                .filter(|(_, total)| *total > 0)
                .collect()
        })
    }

    fn counts(&self, channels: &[&str]) -> Result<Read<Vec<usize>>, BrokerError> {
        self.read(|data| channels.iter().map(|channel| data.total(channel)).collect())
    }

    fn user_counts(&self, channels: &[&str]) -> Result<Vec<usize>, BrokerError> {
        let users = lock(&self.memory.users);
        self.call(|_| channels.iter().map(|channel| users.get(*channel).copied().unwrap_or(0)).collect())
    }
}

#[test]
fn deviation_d250_two_nodes_share_occupancy() {
    two_nodes_share_occupancy(&Arc::<Memory>::default());
}

#[test]
fn deviation_d250_a_stopped_node_expires_once() {
    a_stopped_node_expires_once(&Arc::<Memory>::default());
}

#[test]
fn deviation_d250_lost_data_is_restored() {
    lost_data_is_restored(&Arc::<Memory>::default());
}

#[test]
fn deviation_d250_a_store_applies_each_call_once() {
    a_store_applies_each_call_once(&Arc::<Memory>::default());
}

/// A call that was applied, but whose answer was lost, is sent again: its
/// changes are reported, and only once.
#[test]
fn deviation_d250_a_lost_answer_loses_no_change() {
    let memory = Arc::<Memory>::default();
    let reports = Arc::default();
    let a = node(&memory, "a", &reports);
    a.settle();
    a.note("warm", 1);
    reports.wait(1);
    // No beat is due for a while: the answer lost is that of the change.
    a.note("room", 1);
    memory.lose_answer.store(true, Ordering::SeqCst);
    a.note("other", 1);
    assert_eq!(
        ["a +other", "a +room"],
        *reports.wait(2).into_iter().collect::<BTreeSet<_>>().into_iter().collect::<Vec<_>>()
    );
    eventually("the counts", || count(&a, "room") == 1 && count(&a, "other") == 1);
    a.finish(WAIT);
    assert_eq!(3, reports.take().len());
}

/// A node that was cut off for longer than its lease: the others report its
/// channels as vacated, and it reports them as occupied when it is back.
#[test]
fn deviation_d250_a_node_that_was_cut_off_reports_again() {
    let memory = Arc::<Memory>::default();
    let reports = Arc::default();
    let (a, b) = (node(&memory, "a", &reports), node(&memory, "b", &reports));
    a.note("room", 2);
    a.note("left", 1);
    reports.wait(2);
    assert_eq!(2, {
        a.settle();
        count(&b, "room")
    });
    memory.stall("a");
    let gone: BTreeSet<_> = reports.wait(2).into_iter().collect();
    assert_eq!(["b -left", "b -room"].map(str::to_owned), *gone.into_iter().collect::<Vec<_>>());
    a.note("left", 0);
    memory.resume();
    assert_eq!(["a +room"], *reports.wait(1));
    assert_eq!(2, count(&b, "room"));
    a.finish(WAIT);
    b.finish(WAIT);
    assert_eq!(["a -room"], *reports.take());
}

/// Several changes of a channel before one call: a channel that was vacated
/// and occupied again, or the reverse, is reported with both.
#[test]
fn deviation_d250_combined_changes_keep_a_return() {
    let memory = Arc::<Memory>::default();
    let reports = Arc::default();
    let a = node(&memory, "a", &reports);
    a.note("room", 1);
    reports.wait(1);
    a.settle();
    memory.stall("a");
    let waited = memory.waited.load(Ordering::SeqCst);
    a.note("busy", 1);
    eventually("a call to wait", || memory.waited.load(Ordering::SeqCst) > waited);
    for count in [0, 1, 0, 1, 2] {
        a.note("room", count);
    }
    for count in [1, 0] {
        a.note("short", count);
    }
    memory.resume();
    assert_eq!(["a +busy", "a -room", "a +room", "a +short", "a -short"], *reports.wait(5));
    assert_eq!(2, count(&a, "room"));
    a.finish(WAIT);
}

/// Subscriptions never wait for a store that does not answer, and a query
/// waits no longer than its limit while the store fails.
#[test]
fn deviation_d250_a_stalled_store_never_stalls_the_hub() {
    struct Client;
    impl HubSession for Client {
        fn get_id(&self) -> String {
            "1".into()
        }
        fn get_identifiers(&self) -> String {
            "1".into()
        }
        fn send(&self, _: &CachedEncodedMessage) {}
        fn disconnect_with_message(&self, _: &CachedEncodedMessage, _: &str) {}
    }

    let memory = Arc::<Memory>::default();
    memory.stall("a");
    let reports = Arc::default();
    let a = node(&memory, "a", &reports);
    let hub = Arc::new(Hub::new(1));
    a.observe(&hub);
    let (tx, rx) = std::sync::mpsc::channel();
    let subscribing = {
        let hub = hub.clone();
        std::thread::spawn(move || {
            let client = Arc::new(Client);
            hub.add_session(client.clone());
            for i in 0..2000 {
                let name = format!("room-{i}");
                hub.subscribe_session(&client, &name, &crate::pusher::channel_to_identifier(&name));
            }
            hub.subscribe_session(&client, "room-1", r#"{"channel":"Chat"}"#);
            hub.unsubscribe_session(&client, "room-0", &crate::pusher::channel_to_identifier("room-0"));
            tx.send(()).unwrap();
        })
    };
    rx.recv_timeout(WAIT).expect("the hub does not wait for the store");
    subscribing.join().unwrap();
    assert!(memory.waited.load(Ordering::SeqCst) > 0 || lock(&a.shared).noted > 0);

    memory.down.store(true, Ordering::SeqCst);
    memory.resume();
    eventually("the failure", || lock(&a.shared).stuck);
    assert!(a.occupied_channels("").is_err());
    memory.down.store(false, Ordering::SeqCst);
    eventually("the counts", || a.occupied_channels("room-").is_ok_and(|found| found.len() == 1999));
    assert_eq!([0, 1], *a.channel_subscription_counts(&["room-0", "room-1"]).unwrap());
    hub.shutdown();
    a.finish(WAIT);
}

/// When no node reached the store for longer than a lease, none is expired.
#[test]
fn deviation_d250_an_outage_for_all_nodes_expires_none() {
    let memory = Arc::<Memory>::default();
    let reports = Arc::default();
    let (a, b) = (node(&memory, "a", &reports), node(&memory, "b", &reports));
    a.note("one", 1);
    b.note("two", 1);
    reports.wait(2);
    memory.stall("a");
    memory.stall("b");
    std::thread::sleep(TIMING.lease + TIMING.beat);
    memory.resume();
    std::thread::sleep(TIMING.beat * 3);
    assert_eq!(2, a.occupied_channels("").unwrap().len());
    assert!(reports.all().is_empty());
    a.finish(WAIT);
    b.finish(WAIT);
}

/// The thread ends with the cluster, and keeps nothing alive.
#[test]
fn deviation_d250_a_finished_cluster_is_released() {
    for finish in [true, false] {
        let a = node(&Arc::<Memory>::default(), "a", &Arc::default());
        let weak = Arc::downgrade(&a);
        if finish {
            a.finish(WAIT)
        } else {
            a.stop()
        }
        drop(a);
        eventually("the thread to end", || weak.upgrade().is_none());
    }
}

#[test]
fn deviation_d250_timing_follows_the_presence_ttl() {
    let secs = Duration::from_secs;
    let default = Timing::new(15, secs(5));
    assert_eq!(Timing { lease: secs(15), beat: secs(3), gap: secs(6), hold: secs(4) }, default);
    // Long enough for an operation that times out to be sent again.
    assert_eq!(secs(8), Timing::new(0, secs(5)).lease);
    assert_eq!(secs(5), Timing::new(600, secs(5)).beat);
}
