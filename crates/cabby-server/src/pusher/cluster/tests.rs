//! The shared occupancy on a store in memory. The scenarios that take a
//! [`Backend`] also run on Redis (`broker::redis::pusher_cluster::tests`).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::AtomicUsize;

use cabby_core::encoders::CachedEncodedMessage;

use super::*;
use crate::pusher::channel_to_identifier;

const WAIT: Duration = Duration::from_secs(20);

pub(crate) const TIMING: Timing = Timing {
    lease: Duration::from_millis(1000),
    beat: Duration::from_millis(100),
    gap: Duration::from_millis(500),
    hold: Duration::from_millis(400),
};

/// Nodes that share one store.
pub(crate) trait Backend {
    /// The store, as the node `name` of the test uses it.
    fn store(&self, name: &str) -> Arc<dyn Store>;
    /// Loses everything stored.
    fn lose_data(&self);
    /// Keeps a copy of everything stored, which the result brings back.
    fn save(&self) -> Box<dyn Fn() + '_>;
}

/// Whatever the nodes of a test report, as `<node> <change><channel>`.
#[derive(Default)]
pub(crate) struct Reports {
    changes: Mutex<Vec<String>>,
    combined: AtomicU64,
}

impl Reports {
    fn all(&self) -> Vec<String> {
        lock(&self.changes).clone()
    }

    fn take(&self) -> Vec<String> {
        std::mem::take(&mut lock(&self.changes))
    }

    /// Waits for `n` reports and returns them.
    fn wait(&self, n: usize) -> Vec<String> {
        eventually(&format!("{n} reports"), || lock(&self.changes).len() >= n);
        self.take()
    }

    /// [`Reports::wait`], sorted and without the nodes: a change that was kept
    /// back is reported by any of them.
    fn wait_any(&self, n: usize) -> Vec<String> {
        let mut changes: Vec<_> =
            self.wait(n).iter().map(|r| r.split_once(' ').expect("a node").1.to_owned()).collect();
        changes.sort_unstable();
        changes
    }
}

struct ReportsOf(&'static str, Arc<Reports>);

impl Events for ReportsOf {
    fn occupancy(&self, channel: &str, change: Transition) {
        let sign = if change == Transition::Occupied { '+' } else { '-' };
        lock(&self.1.changes).push(format!("{} {sign}{channel}", self.0));
    }

    fn member(&self, channel: &str, user: &str, added: bool) {
        let sign = if added { '+' } else { '-' };
        lock(&self.1.changes).push(format!("{} {sign}{channel}/{user}", self.0));
    }

    fn combined(&self, times: u64) {
        self.1.combined.fetch_add(times, Ordering::SeqCst);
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
    let cluster = Cluster::new(backend.store(name), TIMING);
    cluster.set_events(Arc::new(ReportsOf(name, reports.clone())));
    cluster.start().unwrap();
    cluster
}

/// Nodes that have registered, once the store no longer keeps changes back.
fn nodes<const N: usize>(backend: &dyn Backend, names: [&'static str; N], reports: &Arc<Reports>) -> [Arc<Cluster>; N] {
    let nodes = names.map(|name| node(backend, name, reports));
    for node in &nodes {
        eventually("the node to register", || lock(&node.progress).epoch.is_some());
    }
    nodes[0].note("warm-up", 1);
    nodes[0].note("warm-up", 0);
    assert_eq!(["+warm-up", "-warm-up"], *reports.wait_any(2));
    nodes
}

impl Cluster {
    /// Waits until this node has registered and the store no longer keeps
    /// changes back.
    pub(crate) fn wait_for_the_hold(&self) {
        eventually("the node to register", || lock(&self.progress).epoch.is_some());
        std::thread::sleep(self.timing.hold);
    }
}

fn count(cluster: &Cluster, channel: &str) -> usize {
    cluster.channel_subscription_count(channel).unwrap()
}

fn occupied(cluster: &Cluster, prefix: &str) -> Vec<(String, usize)> {
    cluster.occupied_channels(prefix, None).unwrap()
}

/// The first subscription of all nodes and the last departure are reported
/// once, by the node they are on, and every node reads the sum.
pub(crate) fn two_nodes_share_occupancy(backend: &dyn Backend) {
    let reports = Arc::default();
    let [a, b] = nodes(backend, ["a", "b"], &reports);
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
    assert!(occupied(&a, "").is_empty());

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
    assert_eq!(names.len() + 6, occupied(&a, "").len());
    let listed = occupied(&b, "many-");
    let expected: Vec<_> = names.iter().map(|n| (n.clone(), if n == "many-0007" { 5 } else { 1 })).collect();
    assert_eq!(expected, listed);
    assert_eq!([("\u{10ffff}".to_owned(), 1)], *occupied(&a, "\u{10ffff}"));
    assert_eq!([1, 0, 5, 0], *a.channel_subscription_counts(&["many", "none", "many-0007", ""], None).unwrap());
    assert_eq!(names.len() + 6, reports.wait(names.len() + 6).iter().collect::<BTreeSet<_>>().len());

    // Nobody waits for an answer any more.
    let closed = CancellationToken::new();
    closed.cancel();
    assert!(matches!(a.occupied_channels("", Some(&closed)), Err(QueryError::Cancelled)));
    assert!(matches!(a.channel_subscription_counts(&["many"], Some(&closed)), Err(QueryError::Cancelled)));
    assert!(matches!(a.user_counts(&["presence-a"], Some(&closed)), Some(Err(QueryError::Cancelled))));

    // A node that leaves takes its counts back at once, and reports what
    // nothing else occupies.
    a.finish(WAIT);
    assert_eq!([("many-0007".to_owned(), 4)], *occupied(&b, "many-"));
    let left: BTreeSet<_> = reports.take().into_iter().collect();
    let expected: BTreeSet<_> = names.iter().filter(|n| *n != "many-0007").map(|n| format!("a -{n}")).collect();
    assert_eq!(expected, left);
    b.finish(WAIT);
}

/// The counts of a node that stopped without a word go once, whichever of
/// the others takes them back.
pub(crate) fn a_stopped_node_expires_once(backend: &dyn Backend) {
    let reports = Arc::default();
    let [a, b, c] = nodes(backend, ["a", "b", "c"], &reports);
    let names: BTreeSet<_> = (0..600).map(|i| format!("gone-{i}")).collect();
    for name in &names {
        a.note(name, 1);
    }
    a.note("shared", 2);
    b.note("shared", 1);
    assert_eq!(601, occupied(&a, "").len());
    b.settle();
    assert_eq!(1, count(&b, "gone-1"));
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
    let [a, b] = nodes(backend, ["a", "b"], &reports);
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
    assert_eq!(["+new", "-left"], *reports.wait_any(2));
    a.note("room", 0);
    a.settle();
    b.note("room", 0);
    assert_eq!(["b -room"], *reports.wait(1));
    a.finish(WAIT);
    b.finish(WAIT);
    assert_eq!(["a -new"], *reports.take());
}

/// The data is lost again, twice, while the changes since the first loss are
/// still kept back: all counts are right in the end. Of those changes, each
/// is reported once or not at all, and all later ones are.
pub(crate) fn counts_survive_repeated_losses(backend: &dyn Backend) {
    let reports = Arc::default();
    let [a, b] = nodes(backend, ["a", "b"], &reports);
    for channel in ["left", "back", "stays"] {
        a.note(channel, 1);
    }
    b.note("stays", 1);
    reports.wait(3);
    eventually("both to be counted", || count(&a, "stays") == 2);

    backend.lose_data();
    for (channel, count) in [("left", 0), ("back", 0), ("back", 1), ("short", 1), ("short", 0), ("new", 1)] {
        a.note(channel, count);
    }
    b.note("new", 1);
    let expected = [("left", 0), ("back", 1), ("short", 0), ("new", 2), ("stays", 2)];
    for losses_left in (0..3).rev() {
        for node in [&a, &b] {
            eventually("both to report again", || expected.iter().all(|(channel, n)| count(node, channel) == *n));
        }
        if losses_left > 0 {
            backend.lose_data();
        }
    }
    a.note("last", 1);
    eventually("the last change", || reports.all().iter().any(|report| report.ends_with("+last")));
    let mut possible = BTreeSet::from(["+back", "+last", "+new", "+short", "-back", "-left", "-short"]);
    for report in reports.take() {
        assert!(possible.remove(&report[2..]), "{report}, left: {possible:?}");
    }

    a.note("new", 0);
    a.settle();
    b.note("new", 0);
    assert_eq!(["b -new"], *reports.wait(1));
    a.finish(WAIT);
    b.finish(WAIT);
    assert_eq!(["-back", "-last", "-stays"], *reports.wait_any(3));
}

/// What was kept back for a node that is gone goes to one that starts, and
/// not before that one can report it.
pub(crate) fn a_starting_node_can_report(backend: &dyn Backend) {
    let reports = Arc::default();
    let a = node(backend, "a", &reports);
    a.note("room", 1);
    assert_eq!(1, count(&a, "room"));
    let b = Cluster::new(backend.store("b"), TIMING);
    a.stop();
    std::thread::sleep(TIMING.hold + TIMING.beat);
    b.set_events(Arc::new(ReportsOf("b", reports.clone())));
    b.start().unwrap();
    b.start().unwrap();
    assert_eq!("b +room", reports.wait(1)[0]);
    b.finish(WAIT);
}

/// One node of a [`Store`], call by call.
struct Direct {
    store: Arc<dyn Store>,
    epoch: Arc<str>,
    node: Arc<str>,
    calls: u64,
}

type Named = Vec<(String, Transition)>;

impl Direct {
    fn new(backend: &dyn Backend, node: &str) -> Self {
        let store = backend.store(node);
        let epoch = store.register(&format!("epoch-of-{node}")).unwrap().into();
        Self { store, epoch, node: node.into(), calls: 0 }
    }

    fn caller(&self, call: u64) -> Caller {
        Caller { epoch: self.epoch.clone(), node: self.node.clone(), call, last: call - 1 }
    }

    fn batch(&self, call: u64, updates: &[(&str, usize)]) -> Batch {
        let updates = updates.iter().map(|&(channel, count)| (channel.into(), count)).collect();
        Batch { from: self.caller(call), restore: false, beat: false, updates }
    }

    /// Sends the next call.
    fn send(&mut self, batch: impl FnOnce(Batch) -> Batch, updates: &[(&str, usize)]) -> Answer<Synced> {
        self.calls += 1;
        self.store.sync(&batch(self.batch(self.calls, updates))).unwrap()
    }

    fn sync(&mut self, updates: &[(&str, usize)]) -> Synced {
        done(self.send(|batch| batch, updates))
    }

    fn restore(&mut self, updates: &[(&str, usize)]) -> Synced {
        done(self.send(|batch| Batch { restore: true, ..batch }, updates))
    }

    fn sweep(&mut self, dead: Option<&str>) -> Answer<Swept> {
        self.calls += 1;
        self.store.sweep(&Sweep { from: self.caller(self.calls), dead: dead.map(str::to_owned) }).unwrap()
    }

    /// Beats until the lease of `node` has run out.
    fn wait_for_the_end_of(&mut self, node: &str) {
        let start = Instant::now();
        while done(self.send(|batch| Batch { beat: true, ..batch }, &[])).expired != [node] {
            assert!(start.elapsed() < WAIT, "{node}'s lease did not run out");
            std::thread::sleep(TIMING.beat);
        }
    }

    fn totals(&self, channels: &[&str]) -> Vec<usize> {
        self.store.counts(&self.epoch, channels, None).unwrap().expect("the current epoch")
    }
}

fn done<T: std::fmt::Debug>(answer: Answer<T>) -> T {
    match answer {
        Answer::Done(value) => value,
        other => panic!("not applied: {other:?}"),
    }
}

fn vacated(channels: &[&str]) -> Named {
    channels.iter().map(|&channel| (channel.to_owned(), Transition::Vacated)).collect()
}

fn as_occupied(channels: &[&str]) -> Named {
    channels.iter().map(|&channel| (channel.to_owned(), Transition::Occupied)).collect()
}

/// What a [`Store`] answers, call by call.
pub(crate) fn a_store_applies_each_call_once(backend: &dyn Backend) {
    let (mut a, mut b) = (Direct::new(backend, "a"), Direct::new(backend, "b"));
    assert_eq!(a.epoch, b.epoch);
    std::thread::sleep(TIMING.hold);
    let first = a.sync(&[("room", 1)]);
    assert_eq!(Synced { changes: as_occupied(&["room"]), ..Synced::default() }, first);

    // The same call again: the same answer, and no change.
    assert_eq!(first, done(a.store.sync(&a.batch(1, &[("room", 1)])).unwrap()));
    assert_eq!([1], *a.totals(&["room"]));
    // One held up until a later one was answered changes nothing.
    a.sync(&[("room", 2)]);
    assert!(a.store.sync(&a.batch(1, &[("room", 1)])).is_err());
    assert_eq!([2], *a.totals(&["room"]));

    // A channel named twice went through both counts.
    let flap = [as_occupied(&["flap"]), vacated(&["flap"])].concat();
    assert_eq!(flap, b.sync(&[("flap", 1), ("flap", 0)]).changes);

    // A node whose lease is good is not swept.
    assert_eq!(Answer::Done(Swept::default()), b.sweep(Some("a")));
    assert_eq!([2], *b.totals(&["room"]));

    // Once it ran out, one sweep takes the counts back, also when repeated.
    b.wait_for_the_end_of("a");
    let gone = Answer::Done(Swept { changes: vacated(&["room"]), ..Swept::default() });
    assert_eq!(gone, b.sweep(Some("a")));
    let again = Sweep { from: b.caller(b.calls), dead: Some("a".into()) };
    assert_eq!(gone, b.store.sweep(&again).unwrap());
    assert_eq!(Answer::Done(Swept::default()), b.sweep(Some("a")));

    // The node finds out, and starts over under another name.
    assert_eq!(Answer::Expired, a.send(|batch| batch, &[]));
    let mut a = Direct::new(backend, "a2");
    assert_eq!(b.epoch, a.epoch);
    assert_eq!(as_occupied(&["room"]), a.sync(&[("room", 1)]).changes);

    // A node that leaves.
    assert_eq!(gone, a.sweep(None));
    assert!(b.store.occupied(&b.epoch, "", None).unwrap().unwrap().is_empty());

    // A call the store does not know of was lost with later data: that ends
    // the epoch for all.
    b.calls += 1;
    assert_eq!(Answer::Lost, b.send(|batch| batch, &[("room", 1)]));
    assert_eq!(None, b.store.counts(&b.epoch, &["room"], None).unwrap());
    assert_eq!(None, b.store.occupied(&b.epoch, "", None).unwrap());
    assert_ne!(b.epoch, Direct::new(backend, "b2").epoch);
}

/// A node that comes back while its counts are being taken back, one page of
/// two: it is told to start over, and keeps all of its channels.
pub(crate) fn a_partly_swept_node_starts_over(backend: &dyn Backend) {
    let names: Vec<_> = (0..=SWEEP_LIMIT).map(|i| format!("room-{i:03}")).collect();
    let all: Vec<_> = names.iter().map(|name| (name.as_str(), 1)).collect();
    let (mut a, mut b) = (Direct::new(backend, "a"), Direct::new(backend, "b"));
    std::thread::sleep(TIMING.hold);
    for part in all.chunks(BATCH_LIMIT) {
        assert_eq!(part.len(), a.sync(part).changes.len());
    }
    b.wait_for_the_end_of("a");
    let first = done(b.sweep(Some("a")));
    assert_eq!((SWEEP_LIMIT, true), (first.changes.len(), first.more));

    // Between the pages: the lease can't be renewed.
    assert_eq!(Answer::Expired, a.send(|batch| batch, &[(names[0].as_str(), 2)]));
    assert_eq!(Answer::Expired, a.sweep(Some("b")));
    let mut a = Direct::new(backend, "a2");
    let changes: Vec<_> = all.chunks(BATCH_LIMIT).flat_map(|part| a.sync(part).changes).collect();
    assert_eq!(SWEEP_LIMIT, changes.len(), "one channel was not vacated yet");

    let second = done(b.sweep(Some("a")));
    assert_eq!((0, false), (second.changes.len(), second.more));
    let names: Vec<_> = names.iter().map(String::as_str).collect();
    assert_eq!(vec![1; names.len()], b.totals(&names));
}

/// Older data comes back, and the next call is a sweep that has nothing to
/// do: it does not hide that.
pub(crate) fn a_sweep_notices_older_data(backend: &dyn Backend) {
    let (mut a, mut b) = (Direct::new(backend, "a"), Direct::new(backend, "b"));
    std::thread::sleep(TIMING.hold);
    a.sync(&[("room", 1)]);
    b.sync(&[]);
    let bring_back = backend.save();
    b.sync(&[("room", 1)]);
    b.sync(&[("later", 1)]);
    bring_back();
    assert_eq!(Answer::Lost, b.sweep(Some("a")));
    assert_eq!(Answer::Lost, a.send(|batch| batch, &[]));

    // Both report again.
    let (mut a, mut b) = (Direct::new(backend, "a2"), Direct::new(backend, "b2"));
    a.restore(&[("room", 1)]);
    b.restore(&[("room", 1), ("later", 1)]);
    assert_eq!([2, 1], *a.totals(&["room", "later"]));
}

/// Changes are kept back from the start of an epoch, whichever node starts
/// it: a node without a history, or one that reports again.
pub(crate) fn a_new_epoch_waits_for_every_node(backend: &dyn Backend) {
    // Before the loss of data, a and b had "room" and "both".
    let (mut fresh, mut a, mut b) = (Direct::new(backend, "c"), Direct::new(backend, "a"), Direct::new(backend, "b"));
    let kept = fresh.sync(&[("room", 1), ("new", 1), ("short", 1), ("short", 0)]);
    assert!(kept.changes.is_empty() && kept.kept.is_some_and(|wait| wait > Duration::ZERO), "{kept:?}");
    assert!(a.restore(&[("room", 1), ("both", 1)]).changes.is_empty());
    // a leaves "both" before b is back.
    assert!(a.sync(&[("both", 0)]).changes.is_empty());
    assert!(b.restore(&[("both", 1), ("last", 1)]).changes.is_empty());
    assert!(b.sync(&[("last", 0)]).changes.is_empty());
    assert_eq!([2, 1, 1, 0, 0], *fresh.totals(&["room", "both", "new", "short", "last"]));

    std::thread::sleep(TIMING.hold);
    let changes = [as_occupied(&["new", "short"]), vacated(&["short", "last"])].concat();
    assert_eq!(Synced { changes, ..Synced::default() }, b.sync(&[]));
    assert_eq!(vacated(&["both"]), b.sync(&[("both", 0)]).changes);

    // A node that is back only now: what it had counts as new.
    let mut late = Direct::new(backend, "d");
    assert_eq!(as_occupied(&["both"]), late.restore(&[("room", 1), ("both", 1)]).changes);
}

/// More changes than one call reports are handed out in order.
pub(crate) fn kept_changes_are_reported_in_order(backend: &dyn Backend) {
    let names: Vec<_> = (0..BATCH_LIMIT).map(|i| format!("room-{i:03}")).collect();
    let set = |count| names.iter().map(|name| (name.as_str(), count)).collect::<Vec<_>>();
    let mut a = Direct::new(backend, "a");
    for count in [1, 0, 2] {
        a.sync(&set(count));
    }
    std::thread::sleep(TIMING.hold);
    let names: Vec<_> = names.iter().map(String::as_str).collect();
    let first = a.sync(&[(names[0], 0)]);
    assert_eq!((as_occupied(&names), Some(Duration::ZERO)), (first.changes, first.kept));
    assert_eq!(vacated(&names), a.sync(&[]).changes);
    let third = a.sync(&[]);
    assert_eq!((as_occupied(&names), Some(Duration::ZERO)), (third.changes, third.kept));
    assert_eq!(Synced { changes: vacated(&names[..1]), ..Synced::default() }, a.sync(&[]));
    assert_eq!(as_occupied(&names[..1]), a.sync(&[(names[0], 1)]).changes);
}

/// What the scripts keep in Redis.
#[derive(Clone, Default)]
struct Data {
    epoch: Option<Arc<str>>,
    hold: Option<Instant>,
    grace: Option<Instant>,
    /// `None` once a node's counts are being taken back.
    leases: BTreeMap<Arc<str>, Option<Instant>>,
    nodes: BTreeMap<Arc<str>, BTreeMap<Arc<str>, usize>>,
    /// The changes kept back.
    log: VecDeque<(Arc<str>, i64)>,
    /// A node's latest call, and its answer.
    calls: BTreeMap<Arc<str>, (u64, Kept)>,
    ended: BTreeSet<Arc<str>>,
}

#[derive(Clone)]
enum Kept {
    Synced(Synced),
    Swept(Swept),
}

fn left(until: Option<Instant>) -> Duration {
    until.map_or(Duration::ZERO, |at| at.saturating_duration_since(Instant::now()))
}

fn crossing(channel: &str, before: i64, after: i64) -> Option<(String, Transition)> {
    match (before > 0, after > 0) {
        (false, true) => Some((channel.to_owned(), Transition::Occupied)),
        (true, false) => Some((channel.to_owned(), Transition::Vacated)),
        _ => None,
    }
}

impl Data {
    fn total(&self, channel: &str) -> usize {
        self.nodes.values().filter_map(|channels| channels.get(channel)).sum()
    }

    /// The total without the changes that are kept back.
    fn reported(&self, channel: &str) -> i64 {
        let lag: i64 = self.log.iter().filter(|(name, _)| **name == *channel).map(|(_, by)| by).sum();
        self.total(channel) as i64 - lag
    }

    fn set(&mut self, changes: &mut Named, node: &str, channel: &Arc<str>, count: usize, keep: bool, restored: bool) {
        let before = self.total(channel);
        let channels = self.nodes.get_mut(node).expect("a known node");
        let own = channels.insert(channel.clone(), count).unwrap_or(0);
        if count == 0 {
            channels.remove(channel);
        }
        if own == count || restored {
            return;
        }
        if keep || !self.log.is_empty() {
            self.log.push_back((channel.clone(), count as i64 - own as i64));
        } else {
            changes.extend(crossing(channel, before as i64, self.total(channel) as i64));
        }
    }

    fn drain(&mut self, changes: &mut Named) {
        for _ in 0..BATCH_LIMIT {
            let Some((channel, by)) = self.log.front().cloned() else { return };
            let before = self.reported(&channel);
            self.log.pop_front();
            changes.extend(crossing(&channel, before, before + by));
        }
    }

    fn kept(&self) -> Option<Duration> {
        (!self.log.is_empty()).then(|| left(self.hold))
    }

    fn sync(&mut self, batch: &Batch) -> Synced {
        let node = &batch.from.node;
        let now = Instant::now();
        let held = !left(self.hold).is_zero();
        if self.leases.values().flatten().max().is_some_and(|newest| now + TIMING.lease - *newest > TIMING.gap) {
            self.grace = Some(now + TIMING.lease);
        }
        self.leases.insert(node.clone(), Some(now + TIMING.lease));
        self.nodes.entry(node.clone()).or_default();
        let mut changes = Vec::new();
        if !held {
            self.drain(&mut changes);
        }
        for (channel, count) in &batch.updates {
            self.set(&mut changes, node, channel, *count, held, batch.restore && held);
        }
        let look = batch.beat && !held && left(self.grace).is_zero();
        let expired = self.leases.iter().filter(|(_, lease)| look && lease.is_none_or(|lease| lease < now));
        Synced { changes, expired: expired.map(|(node, _)| node.to_string()).collect(), kept: self.kept() }
    }

    fn sweep(&mut self, sweep: &Sweep) -> Swept {
        let leaving = sweep.dead.is_none();
        let node: Arc<str> = sweep.dead.as_deref().map_or_else(|| sweep.from.node.clone(), Into::into);
        let held = !left(self.hold).is_zero();
        let over = |lease: &Option<Instant>| match lease {
            Some(lease) => leaving || (!held && left(self.grace).is_zero() && *lease < Instant::now()),
            None => true,
        };
        if !self.leases.get(&node).is_some_and(over) {
            return Swept { kept: self.kept(), ..Swept::default() };
        }
        if !leaving {
            self.leases.insert(node.clone(), None);
            self.ended.insert(node.clone());
        }
        let alone = leaving && self.leases.len() == 1;
        let mut changes = Vec::new();
        if alone || !held {
            self.drain(&mut changes);
        }
        let channels: Vec<_> = self.nodes[&node].keys().take(SWEEP_LIMIT).cloned().collect();
        for channel in &channels {
            self.set(&mut changes, &node, channel, 0, held && !alone, false);
        }
        let more = channels.len() == SWEEP_LIMIT || (alone && !self.log.is_empty());
        if !more {
            self.nodes.remove(&node);
            self.leases.remove(&node);
        }
        Swept { changes, kept: self.kept(), more }
    }
}

/// A store in memory, shared by nodes in one test.
#[derive(Default)]
pub(crate) struct Memory {
    data: Mutex<Data>,
    /// The users of presence channels, which a test sets.
    pub(crate) users: Mutex<BTreeMap<String, usize>>,
    /// The channels whose users can't be read, and those that were asked for.
    pub(crate) broken: Mutex<BTreeSet<String>>,
    pub(crate) users_read: Mutex<Vec<String>>,
    /// The nodes whose calls wait until they are taken out.
    stalled: Mutex<BTreeSet<String>>,
    resumed: Condvar,
    /// Calls that wait, or did.
    waited: AtomicUsize,
    /// The next call is applied, but its answer lost.
    lose_answer: AtomicBool,
    /// The data is lost before this many more restores (0: not at all).
    lose_at_restore: AtomicUsize,
    /// Every call fails.
    pub(crate) down: AtomicBool,
}

impl Memory {
    pub(crate) fn stall(&self, name: &str) {
        lock(&self.stalled).insert(name.into());
    }

    pub(crate) fn resume(&self) {
        lock(&self.stalled).clear();
        self.resumed.notify_all();
    }
}

impl Backend for Arc<Memory> {
    fn store(&self, name: &str) -> Arc<dyn Store> {
        Arc::new(MemoryStore { memory: self.clone(), name: name.into() })
    }

    fn lose_data(&self) {
        *lock(&self.data) = Data::default();
    }

    fn save(&self) -> Box<dyn Fn() + '_> {
        let saved = lock(&self.data).clone();
        Box::new(move || *lock(&self.data) = saved.clone())
    }
}

struct MemoryStore {
    memory: Arc<Memory>,
    name: String,
}

impl MemoryStore {
    fn call<T>(&self, run: impl FnOnce(&mut Data) -> T) -> Result<T, BrokerError> {
        let mut stalled = lock(&self.memory.stalled);
        if stalled.contains(&self.name) {
            self.memory.waited.fetch_add(1, Ordering::SeqCst);
            stalled = self
                .memory
                .resumed
                .wait_while(stalled, |s| s.contains(&self.name))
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

    /// Applies a numbered call, or answers it as before.
    fn numbered<T: Clone>(
        &self,
        from: &Caller,
        answered: impl FnOnce(Kept) -> Option<T>,
        keep: impl FnOnce(T) -> Kept,
        run: impl FnOnce(&mut Data) -> T,
    ) -> Result<Answer<T>, BrokerError> {
        let late = || BrokerError { message: "a later call was answered already".into() };
        self.call(|data| {
            let previous = data.calls.get(&from.node).cloned();
            let last = previous.as_ref().map_or(0, |(call, _)| *call);
            if last > from.call {
                return Err(late());
            }
            if let Some((_, kept)) = previous.filter(|_| last == from.call) {
                return answered(kept).map(Answer::Done).ok_or_else(late);
            }
            if data.epoch.as_ref() != Some(&from.epoch) {
                return Ok(Answer::Lost);
            }
            if data.ended.contains(&from.node) {
                return Ok(Answer::Expired);
            }
            if last != from.last || data.leases.contains_key(&from.node) != (last > 0) {
                data.epoch = None;
                return Ok(Answer::Lost);
            }
            let answer = run(data);
            data.calls.insert(from.node.clone(), (from.call, keep(answer.clone())));
            Ok(Answer::Done(answer))
        })?
    }

    fn read<T>(
        &self,
        epoch: &str,
        closed: Option<&CancellationToken>,
        run: impl FnOnce(&Data) -> T,
    ) -> Result<Option<T>, QueryError> {
        if closed.is_some_and(CancellationToken::is_cancelled) {
            return Err(QueryError::Cancelled);
        }
        Ok(self.call(|data| (data.epoch.as_deref() == Some(epoch)).then(|| run(data)))?)
    }
}

impl Store for MemoryStore {
    fn register(&self, proposed: &str) -> Result<String, BrokerError> {
        self.call(|data| {
            if data.epoch.is_none() {
                let hold = Some(Instant::now() + TIMING.hold);
                *data = Data { epoch: Some(proposed.into()), hold, ..Data::default() };
            }
            data.epoch.as_deref().unwrap_or(proposed).to_owned()
        })
    }

    fn sync(&self, batch: &Batch) -> Result<Answer<Synced>, BrokerError> {
        let restores = &self.memory.lose_at_restore;
        if batch.restore && restores.load(Ordering::SeqCst) > 0 && restores.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.memory.lose_data();
        }
        let answered = |kept| if let Kept::Synced(answer) = kept { Some(answer) } else { None };
        self.numbered(&batch.from, answered, Kept::Synced, |data| data.sync(batch))
    }

    fn sweep(&self, sweep: &Sweep) -> Result<Answer<Swept>, BrokerError> {
        let answered = |kept| if let Kept::Swept(answer) = kept { Some(answer) } else { None };
        self.numbered(&sweep.from, answered, Kept::Swept, |data| data.sweep(sweep))
    }

    fn clean(&self, _: &str, _: &str) -> Result<bool, BrokerError> {
        self.call(|_| false)
    }

    fn occupied(
        &self,
        epoch: &str,
        prefix: &str,
        closed: Option<&CancellationToken>,
    ) -> Result<Option<Vec<(String, usize)>>, QueryError> {
        self.read(epoch, closed, |data| {
            let names: BTreeSet<_> = data.nodes.values().flat_map(BTreeMap::keys).collect();
            let names = names.into_iter().filter(|name| name.starts_with(prefix));
            names.map(|name| (name.to_string(), data.total(name))).collect()
        })
    }

    fn counts(
        &self,
        epoch: &str,
        channels: &[&str],
        closed: Option<&CancellationToken>,
    ) -> Result<Option<Vec<usize>>, QueryError> {
        self.read(epoch, closed, |data| channels.iter().map(|channel| data.total(channel)).collect())
    }

    fn user_counts(
        &self,
        channels: &[&str],
        closed: Option<&CancellationToken>,
    ) -> Result<Vec<Result<usize, BrokerError>>, QueryError> {
        if closed.is_some_and(CancellationToken::is_cancelled) {
            return Err(QueryError::Cancelled);
        }
        lock(&self.memory.users_read).extend(channels.iter().map(|&channel| channel.to_owned()));
        let (users, broken) = (lock(&self.memory.users), lock(&self.memory.broken));
        let count = |channel: &&str| {
            let failed = || BrokerError { message: format!("{channel} is broken") };
            let count = users.get(*channel).copied().unwrap_or(0);
            if broken.contains(*channel) { Err(failed()) } else { Ok(count) }
        };
        Ok(self.call(|_| channels.iter().map(count).collect())?)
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

#[test]
fn deviation_d250_a_partly_swept_node_starts_over() {
    a_partly_swept_node_starts_over(&Arc::<Memory>::default());
}

#[test]
fn deviation_d250_a_sweep_notices_older_data() {
    a_sweep_notices_older_data(&Arc::<Memory>::default());
}

#[test]
fn deviation_d250_a_new_epoch_waits_for_every_node() {
    a_new_epoch_waits_for_every_node(&Arc::<Memory>::default());
}

#[test]
fn deviation_d250_kept_changes_are_reported_in_order() {
    kept_changes_are_reported_in_order(&Arc::<Memory>::default());
}

#[test]
fn deviation_d250_counts_survive_repeated_losses() {
    counts_survive_repeated_losses(&Arc::<Memory>::default());
}

/// The data is lost when a part of the changes kept back was handed out:
/// those are not reported again, the others never, and the counts are right.
#[test]
fn deviation_d250_a_loss_drops_the_changes_kept_back() {
    let memory = Arc::<Memory>::default();
    let reports = Arc::<Reports>::default();
    let (_cluster, mut reporter) = unthreaded(&memory, &reports);
    let names: Vec<_> = (0..=BATCH_LIMIT).map(|i| format!("room-{i:03}")).collect();
    for name in &names {
        reporter.note(name, 1);
    }
    send_all(&mut reporter);
    assert!(reports.all().is_empty());
    std::thread::sleep(TIMING.hold);
    let call = reporter.next_call().unwrap();
    assert!(reporter.send(call));
    let handed_out: Vec<_> = names[..BATCH_LIMIT].iter().map(|name| format!("a +{name}")).collect();
    assert_eq!(handed_out, reports.take());

    memory.lose_data();
    let call = reporter.next_call().unwrap();
    assert!(reporter.send(call));
    send_all(&mut reporter);
    std::thread::sleep(TIMING.hold);
    let last = &names[BATCH_LIMIT];
    assert!(names.iter().all(|name| lock(&memory.data).total(name) == 1));
    // The next change is reported, although the one before it was not.
    reporter.note(last, 0);
    send_all(&mut reporter);
    assert_eq!([format!("a -{last}")], *reports.take());
}

/// On a snapshot rollback after one node drained a kept-back batch, another
/// node contacting Redis first can emit those restored events again; once the
/// draining node detects the rollback and both nodes report, counts are right.
#[test]
fn deviation_d250_rollback_between_nodes_recovers_counts() {
    let memory = Arc::<Memory>::default();
    let reports = Arc::<Reports>::default();
    let (_cluster_a, mut a) = unthreaded_named(&memory, "a", &reports);
    let (_cluster_b, mut b) = unthreaded_named(&memory, "b", &reports);
    let names: Vec<_> = (0..=BATCH_LIMIT).map(|i| format!("room-{i:03}")).collect();
    for name in &names {
        a.note(name, 1);
    }
    send_all(&mut a);
    send_all(&mut b);
    assert!(reports.all().is_empty());

    let snapshot = lock(&memory.data).clone();
    let old_epoch = snapshot.epoch.clone().unwrap();
    std::thread::sleep(TIMING.hold);

    // Node B drains the first 250 kept-back events.
    let call_b = b.next_call().unwrap();
    assert!(b.send(call_b));
    let first_batch = reports.take();
    assert_eq!(BATCH_LIMIT, first_batch.len());

    // Redis rolls back to the snapshot before B's drain; A contacts Redis first.
    *lock(&memory.data) = snapshot;
    let call_a = a.next_call().unwrap();
    assert!(a.send(call_a));
    let replayed = reports.take();
    fn strip_node(events: &[String]) -> Vec<&str> {
        events.iter().map(|e| e.split_once(' ').expect("node prefix").1).collect()
    }
    assert_eq!(strip_node(&first_batch), strip_node(&replayed), "restored log events repeat when A runs before B");
    assert_eq!(Some(&old_epoch), lock(&memory.data).epoch.as_ref(), "A did not detect B's rolled-back drain");

    // B then contacts Redis, detects the rollback and ends the epoch; both re-register under a new epoch.
    std::thread::sleep(TIMING.beat);
    let call_b2 = b.next_call().unwrap();
    assert!(b.send(call_b2));
    assert!(lock(&memory.data).epoch.is_none(), "B ended the rolled-back epoch");
    send_all(&mut b);
    let new_epoch = lock(&memory.data).epoch.clone().unwrap();
    assert_ne!(old_epoch, new_epoch);
    // A learns the epoch ended on its next heartbeat and restores its counts.
    let call_a2 = a.next_call().unwrap();
    assert!(a.send(call_a2));
    send_all(&mut a);
    assert_eq!(Some(new_epoch.as_ref()), a.registration.as_ref().map(|r| r.epoch.as_ref()));
    assert_eq!(Some(new_epoch.as_ref()), b.registration.as_ref().map(|r| r.epoch.as_ref()));
    assert!(names.iter().all(|name| lock(&memory.data).total(name) == 1));
}

/// If Redis returns to a former epoch that a live node had already left, that
/// node registers under a new generation and temporarily overcounts until the
/// stale generation's lease expires and is swept, after which counts converge.
#[test]
fn deviation_d250_returning_to_a_former_epoch_converges_after_lease_expiry() {
    let memory = Arc::<Memory>::default();
    let reports = Arc::<Reports>::default();
    let (_cluster, mut a) = unthreaded_named(&memory, "a", &reports);
    a.note("room", 1);
    send_all(&mut a);
    assert_eq!(1, lock(&memory.data).total("room"));

    // Save the original epoch with A's first generation, then lose data and recover in a new epoch.
    let saved_epoch = lock(&memory.data).clone();
    memory.lose_data();
    std::thread::sleep(TIMING.beat);
    let lost = a.next_call().unwrap();
    assert!(a.send(lost));
    send_all(&mut a);
    assert_eq!(1, lock(&memory.data).total("room"));

    // Restore the original epoch: A detects epoch mismatch and registers a fresh generation.
    *lock(&memory.data) = saved_epoch;
    std::thread::sleep(TIMING.beat);
    let mismatch = a.next_call().unwrap();
    assert!(a.send(mismatch));
    send_all(&mut a);
    assert_eq!(2, lock(&memory.data).total("room"), "temporarily includes stale generation");

    // Keep A's new generation alive while the stale generation's lease expires and is swept.
    let deadline = Instant::now() + WAIT;
    while lock(&memory.data).total("room") != 1 {
        assert!(Instant::now() < deadline, "stale generation did not expire and sweep");
        std::thread::sleep(TIMING.beat);
        while let Some(call) = a.next_call() {
            assert!(a.send(call));
        }
    }
    assert_eq!(1, lock(&memory.data).total("room"));

    a.note("room", 0);
    send_all(&mut a);
    assert_eq!(0, lock(&memory.data).total("room"));
}

#[test]
fn deviation_d250_a_starting_node_can_report() {
    a_starting_node_can_report(&Arc::<Memory>::default());
}

/// A call that was applied, but whose answer was lost, is sent again: its
/// changes are reported, and only once.
#[test]
fn deviation_d250_a_lost_answer_loses_no_change() {
    let memory = Arc::<Memory>::default();
    let reports = Arc::default();
    let [a] = nodes(&memory, ["a"], &reports);
    memory.lose_answer.store(true, Ordering::SeqCst);
    a.note("room", 1);
    a.note("other", 1);
    assert_eq!(["+other", "+room"], *reports.wait_any(2));
    eventually("the counts", || count(&a, "room") == 1 && count(&a, "other") == 1);
    a.finish(WAIT);
    assert_eq!(2, reports.take().len());
}

/// A node that was cut off for longer than its lease: the others report its
/// channels as vacated, and it reports them as occupied when it is back.
#[test]
fn deviation_d250_a_node_that_was_cut_off_reports_again() {
    let memory = Arc::<Memory>::default();
    let reports = Arc::default();
    let [a, b] = nodes(&memory, ["a", "b"], &reports);
    let names: Vec<_> = (0..=SWEEP_LIMIT).map(|i| format!("room-{i}")).collect();
    for name in &names {
        a.note(name, 2);
    }
    a.note("left", 1);
    a.settle();
    assert_eq!(2, count(&b, "room-7"));
    reports.wait(names.len() + 1);
    memory.stall("a");
    let gone = reports.wait(names.len() + 1);
    assert!(gone.iter().all(|report| report.starts_with("b -")), "{gone:?}");
    a.note("left", 0);
    memory.resume();
    let back = reports.wait(names.len());
    assert!(back.iter().all(|report| report.starts_with("a +room-")), "{back:?}");
    assert_eq!(names.len(), occupied(&b, "").len());
    assert_eq!(2, count(&b, "room-7"));
    a.finish(WAIT);
    b.finish(WAIT);
    assert_eq!(names.len(), reports.take().len());
}

/// The data is lost again in the middle of a restore of several batches, and
/// channels are left meanwhile: all of those are reported, and nothing else.
#[test]
fn deviation_d250_an_interrupted_restore_keeps_the_changes() {
    let memory = Arc::<Memory>::default();
    let reports = Arc::default();
    let [a] = nodes(&memory, ["a"], &reports);
    let names: Vec<_> = (0..BATCH_LIMIT * 3).map(|i| format!("room-{i:03}")).collect();
    for name in &names {
        a.note(name, 1);
    }
    a.settle();
    reports.wait(names.len());
    for interrupted_at in [1, 2, 3] {
        memory.stall("a");
        memory.lose_data();
        memory.lose_at_restore.store(interrupted_at, Ordering::SeqCst);
        // Some of every batch, whatever their order.
        let left: Vec<_> = names.iter().step_by(5).collect();
        for name in &left {
            a.note(name, 0);
        }
        a.note("new", 1);
        memory.resume();
        let mut expected: Vec<_> = left.iter().map(|name| format!("-{name}")).collect();
        expected.insert(0, "+new".into());
        assert_eq!(expected, reports.wait_any(left.len() + 1), "lost before restore {interrupted_at}");
        assert_eq!(names.len() - left.len() + 1, occupied(&a, "").len());
        for name in &left {
            a.note(name, 1);
        }
        a.note("new", 0);
        reports.wait(left.len() + 1);
    }
    a.finish(WAIT);
}

/// Several changes of a channel before one call: every change from 0 and to 0
/// is reported, in order; counts between them are combined.
#[test]
fn deviation_d250_every_change_from_and_to_zero_is_reported() {
    let memory = Arc::<Memory>::default();
    let reports = Arc::<Reports>::default();
    let [a] = nodes(&memory, ["a"], &reports);
    a.note("room", 1);
    reports.wait(1);
    a.settle();
    memory.stall("a");
    let waited = memory.waited.load(Ordering::SeqCst);
    a.note("busy", 1);
    eventually("a call to wait", || memory.waited.load(Ordering::SeqCst) > waited);
    for count in [0, 1, 0, 1, 2, 3, 0, 1, 2] {
        a.note("room", count);
    }
    for count in [1, 0, 1, 0] {
        a.note("short", count);
    }
    memory.resume();
    let room = ["a -room", "a +room"].repeat(3);
    let short = ["a +short", "a -short"].repeat(2);
    assert_eq!([vec!["a +busy"], room, short].concat(), reports.wait(11));
    assert_eq!(2, count(&a, "room"));
    a.finish(WAIT);
    assert_eq!(0, reports.combined.load(Ordering::SeqCst));
}

fn paths(changes: &Changes) -> Vec<(&str, &[usize])> {
    changes.order.iter().map(|channel| (&**channel, &*changes.channels[channel])).collect()
}

#[test]
fn deviation_d250_changes_keep_their_order() {
    let mut changes = Changes::default();
    for (channel, count) in [("a", 1), ("b", 1), ("a", 2), ("a", 0), ("a", 0), ("a", 3), ("b", 0)] {
        changes.note(channel, count);
    }
    let mut later = Changes::default();
    for (channel, count) in [("c", 1), ("a", 4), ("b", 1)] {
        later.note(channel, count);
    }
    changes.merge(later);
    assert_eq!([("a", &[2, 0, 4][..]), ("b", &[1, 0, 1]), ("c", &[1])], *paths(&changes));
    assert_eq!(7, changes.steps);

    // More than the limit: only the latest counts are left, but for a channel
    // whose sent count may be stored or not.
    let reported = HashMap::from([("a".into(), 1), ("b".into(), 1), ("c".into(), 1)]);
    let mut combined = Changes::default();
    combined.merge(changes);
    assert_eq!(2, combined.combine(&reported, &HashSet::from(["b"])));
    assert_eq!([("a", &[4][..]), ("b", &[1])], *paths(&combined));
    assert!(!combined.full());

    // A batch ends in the middle of a channel's counts.
    let mut changes = Changes::default();
    for i in 0..BATCH_LIMIT + 1 {
        changes.note("flap", (i + 1) % 2);
    }
    changes.note("same", 1);
    let reported = HashMap::from([("same".into(), 1)]);
    let taken = changes.take(&reported);
    assert_eq!((BATCH_LIMIT, 0), (taken.len(), taken[BATCH_LIMIT - 1].1));
    assert_eq!([("flap", &[1][..]), ("same", &[1])], *paths(&changes));
    assert_eq!([(Arc::from("flap"), 1)], *changes.take(&reported));
    assert!(changes.is_empty() && changes.steps == 0);
}

/// A node whose calls the test runs, as its thread would.
fn unthreaded(memory: &Arc<Memory>, reports: &Arc<Reports>) -> (Arc<Cluster>, Reporter) {
    unthreaded_named(memory, "a", reports)
}

fn unthreaded_named(memory: &Arc<Memory>, name: &'static str, reports: &Arc<Reports>) -> (Arc<Cluster>, Reporter) {
    let cluster = Cluster::new(memory.store(name), TIMING);
    cluster.set_events(Arc::new(ReportsOf(name, reports.clone())));
    let queued = lock(&cluster.queued).take().unwrap();
    (cluster.clone(), Reporter::new(cluster, queued))
}

/// Sends calls until the store has all counts.
fn send_all(reporter: &mut Reporter) {
    while reporter.registration.is_none() || reporter.reports() {
        let call = reporter.next_call().unwrap();
        assert!(reporter.send(call));
    }
}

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

/// Runs `test` on another thread, which has to end while this one holds up
/// whatever the hub must not wait for.
fn without_waiting(test: impl FnOnce() + Send + 'static) {
    let (tx, rx) = std::sync::mpsc::channel();
    let running = std::thread::spawn(move || {
        test();
        tx.send(()).unwrap();
    });
    rx.recv_timeout(WAIT).expect("the hub waits for nothing");
    running.join().unwrap();
}

/// Subscriptions never wait: not for a store that does not answer, not for
/// the lock that the thread and the queries share, and not for the queue. What
/// the queue had no room for is read from the hub, and counted.
#[test]
fn deviation_d250_the_hub_waits_for_nothing() {
    let memory = Arc::<Memory>::default();
    let reports = Arc::<Reports>::default();
    let [a] = nodes(&memory, ["a"], &reports);
    let hub = Arc::new(Hub::new(1));
    a.observe(&hub);
    let client = Arc::new(Client);
    hub.add_session(client.clone());
    memory.stall("a");
    let waited = memory.waited.load(Ordering::SeqCst);
    eventually("a call to wait", || memory.waited.load(Ordering::SeqCst) > waited);

    let subscribe = {
        let (hub, client) = (hub.clone(), client.clone());
        move |name: &str| hub.subscribe_session(&client, name, &channel_to_identifier(name))
    };
    let unsubscribe = {
        let (hub, client) = (hub.clone(), client.clone());
        move |name: &str| hub.unsubscribe_session(&client, name, &channel_to_identifier(name))
    };
    let progress = lock(&a.progress);
    without_waiting({
        let (hub, client) = (hub.clone(), client.clone());
        move || {
            for i in 0..2000 {
                subscribe(&format!("room-{i}"));
            }
            unsubscribe("room-0");
            hub.subscribe_session(&client, "room-1", r#"{"channel":"Chat"}"#);
            for _ in 0..QUEUE {
                subscribe("flap");
                unsubscribe("flap");
            }
            unsubscribe("room-2");
            subscribe("room-late");
        }
    });
    drop(progress);
    assert!(a.missed.load(Ordering::SeqCst), "the queue was full");

    memory.down.store(true, Ordering::SeqCst);
    memory.resume();
    eventually("the failure", || lock(&a.progress).stuck);
    assert!(a.occupied_channels("", None).is_err());
    memory.down.store(false, Ordering::SeqCst);
    eventually("the counts", || a.occupied_channels("room-", None).is_ok_and(|found| found.len() == 1999));
    let some = ["room-0", "room-1", "room-2", "room-late", "flap"];
    assert_eq!([0, 1, 0, 1, 0], *a.channel_subscription_counts(&some, None).unwrap());
    assert!(reports.combined.load(Ordering::SeqCst) > 0);
    hub.shutdown();
    a.finish(WAIT);
}

/// The queue was full while a sync had no answer, and a channel of that sync
/// was left: it is counted no longer, whether the store had applied the sync,
/// had not, or had lost its data.
#[test]
fn deviation_d250_a_full_queue_forgets_no_channel_of_an_open_sync() {
    #[derive(Debug, PartialEq)]
    enum Outcome {
        Applied,
        Failed,
        Lost,
    }
    for outcome in [Outcome::Applied, Outcome::Failed, Outcome::Lost] {
        let memory = Arc::<Memory>::default();
        let (cluster, mut reporter) = unthreaded(&memory, &Arc::default());
        let hub = Hub::new(1);
        cluster.observe(&hub);
        let client = Arc::new(Client);
        hub.add_session(client.clone());
        let subscribe = |name: &str| hub.subscribe_session(&client, name, &channel_to_identifier(name));
        let unsubscribe = |name: &str| hub.unsubscribe_session(&client, name, &channel_to_identifier(name));

        send_all(&mut reporter);
        subscribe("room");
        subscribe("stays");
        reporter.take();
        let sync = reporter.next_call().unwrap();
        assert!(matches!(&sync, Call::Sync(batch) if batch.updates.len() == 2));

        for _ in 0..QUEUE {
            subscribe("flap");
            unsubscribe("flap");
        }
        unsubscribe("room");
        assert!(cluster.missed.load(Ordering::SeqCst), "the queue was full");
        match outcome {
            Outcome::Applied => memory.lose_answer.store(true, Ordering::SeqCst),
            Outcome::Failed => memory.down.store(true, Ordering::SeqCst),
            Outcome::Lost => memory.lose_data(),
        }
        assert_eq!(outcome == Outcome::Lost, reporter.send(sync));
        reporter.take();
        assert!(!cluster.missed.load(Ordering::SeqCst), "the hub was read");
        memory.down.store(false, Ordering::SeqCst);
        send_all(&mut reporter);
        let counts = ["room", "stays"].map(|channel| lock(&memory.data).total(channel));
        assert_eq!([0, 1], counts, "{outcome:?}");
        hub.shutdown();
    }
}

/// A node that is stopped before it started is not waited for, and does not
/// start any more.
#[test]
fn deviation_d250_a_node_can_stop_before_it_starts() {
    let memory = Arc::<Memory>::default();
    let cluster = Cluster::new(memory.store("a"), TIMING);
    let start = Instant::now();
    cluster.finish(WAIT);
    assert!(start.elapsed() < WAIT / 2);
    cluster.start().unwrap();
    assert!(!cluster.started() && lock(&memory.data).epoch.is_none());
}

/// When no node reached the store for longer than a lease, none is expired.
#[test]
fn deviation_d250_an_outage_for_all_nodes_expires_none() {
    let memory = Arc::<Memory>::default();
    let reports = Arc::default();
    let [a, b] = nodes(&memory, ["a", "b"], &reports);
    a.note("one", 1);
    b.note("two", 1);
    reports.wait(2);
    memory.stall("a");
    memory.stall("b");
    std::thread::sleep(TIMING.lease + TIMING.beat);
    memory.resume();
    std::thread::sleep(TIMING.beat * 3);
    assert_eq!(2, occupied(&a, "").len());
    assert!(reports.all().is_empty());
    a.finish(WAIT);
    b.finish(WAIT);
}

/// The only node leaves before the store tells about any change: it reports
/// them all.
#[test]
fn deviation_d250_the_only_node_reports_everything_when_it_leaves() {
    let memory = Arc::<Memory>::default();
    let reports = Arc::default();
    let a = node(&memory, "a", &reports);
    let names: Vec<_> = (0..SWEEP_LIMIT * 2).map(|i| format!("room-{i:03}")).collect();
    for name in &names {
        a.note(name, 1);
    }
    a.finish(WAIT);
    let changes = reports.take();
    for sign in ['+', '-'] {
        let expected: Vec<_> = names.iter().map(|name| format!("a {sign}{name}")).collect();
        let found: Vec<_> = changes.iter().filter(|change| change[2..].starts_with(sign)).cloned().collect();
        assert_eq!(expected, found);
    }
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
    assert_eq!(Timing { lease: secs(15), beat: secs(3), gap: secs(6), hold: secs(9) }, default);
    // Long enough for an operation that times out to be sent again.
    assert_eq!(secs(8), Timing::new(0, secs(5)).lease);
    assert_eq!(secs(5), Timing::new(600, secs(5)).beat);
}
