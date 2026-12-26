//! Monotonic counter with an interval delta (upstream `metrics/counter.go`).

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use arc_swap::{ArcSwap, Guard};

/// How many slots a contended counter spreads its additions over: the hub's
/// default 16 gate threads, which count every frame sent, get one each.
const SLOTS: usize = 16;

/// A part of a counter on cache lines of its own (128 bytes: the line of Apple
/// silicon, and the pair of lines x86-64 prefetches together).
#[derive(Debug, Default)]
#[repr(align(128))]
struct Slot(AtomicU64);

/// The slot of the calling thread: threads take them in turn.
#[inline]
fn slot() -> usize {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        static SLOT: usize = NEXT.fetch_add(1, Ordering::Relaxed) % SLOTS;
    }
    SLOT.with(|slot| *slot)
}

/// What a [`Counter`] has counted since it was registered, or registered again,
/// and how it was described then. Counting is one relaxed atomic operation. The
/// first time two threads count at once, there is a [`Slot`] for each of several
/// threads and they count there from then on, so that threads counting every
/// message do not wait for each other's cache line; the others stay one number.
/// The interval fields are only written by rotation.
#[derive(Debug)]
#[repr(align(128))]
pub(super) struct Counts {
    desc: Arc<str>,
    /// What was counted before there were slots.
    base: AtomicU64,
    slots: OnceLock<Box<[Slot; SLOTS]>>,
    last_interval_value: AtomicU64,
    last_interval_delta: AtomicU64,
}

impl Counts {
    fn new(desc: &str) -> Self {
        Self {
            desc: desc.into(),
            base: AtomicU64::new(0),
            slots: OnceLock::new(),
            last_interval_value: AtomicU64::new(0),
            last_interval_delta: AtomicU64::new(0),
        }
    }

    pub(super) fn desc(&self) -> &str {
        &self.desc
    }

    pub(super) fn value(&self) -> u64 {
        let slots = self.slots.get().into_iter().flat_map(|slots| slots.iter());
        slots.fold(self.base.load(Ordering::Relaxed), |sum, slot| sum.wrapping_add(slot.0.load(Ordering::Relaxed)))
    }

    #[inline]
    fn count(&self, n: u64) {
        if let Some(slots) = self.slots.get() {
            slots[slot()].0.fetch_add(n, Ordering::Relaxed);
            return;
        }
        let seen = self.base.load(Ordering::Relaxed);
        let counted = self.base.compare_exchange(seen, seen.wrapping_add(n), Ordering::Relaxed, Ordering::Relaxed);
        if counted.is_err() {
            self.count_contended(n);
        }
    }

    /// Another thread counted at the same moment.
    #[cold]
    fn count_contended(&self, n: u64) {
        self.slots.get_or_init(Box::default)[slot()].0.fetch_add(n, Ordering::Relaxed);
    }
}

/// A counter: a name, and what was counted under it ([`Counts`]). Registered
/// again, it starts from 0 with new [`Counts`], which take the place of the old
/// ones at once, help text and all: who counts, reads or rotates takes one of
/// them and stays with it, so none sees a counter that is partly reset, and a
/// handle to the counter stays good. What is still being added to the old ones
/// then was counted before the reset.
#[derive(Debug)]
pub struct Counter {
    name: String,
    current: ArcSwap<Counts>,
}

impl Counter {
    pub fn new(name: &str, desc: &str) -> Self {
        Self { name: name.to_owned(), current: ArcSwap::from_pointee(Counts::new(desc)) }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn desc(&self) -> Arc<str> {
        Arc::clone(&self.current().desc)
    }

    /// The counts to read the value and the help text that belong together from.
    #[inline]
    pub(super) fn current(&self) -> Guard<Arc<Counts>> {
        self.current.load()
    }

    /// Everything counted since the counter was registered, or registered
    /// again: the exact sum once no one counts any more (their threads were
    /// joined, say).
    ///
    /// While others count it is not a snapshot of one instant: a contended
    /// counter is several numbers, read one after the other, so the sum may
    /// have a later addition and lack an earlier one of another thread. It has
    /// every addition that happened before the call, and between two
    /// registrations it never goes back.
    pub fn value(&self) -> u64 {
        self.current().value()
    }

    /// The delta of the last completed interval (the raw value before the first rotation).
    pub fn interval_value(&self) -> u64 {
        let counts = self.current();
        if counts.last_interval_value.load(Ordering::Relaxed) == 0 {
            return counts.value();
        }
        counts.last_interval_delta.load(Ordering::Relaxed)
    }

    /// Adds one; returns what [`Counter::add`] does.
    pub fn inc(&self) -> u64 {
        self.add(1)
    }

    /// Adds `n`; returns the total as [`Counter::value`] reads it afterwards.
    ///
    /// That is the new value when no one else counts. Otherwise it is
    /// approximate: at least this addition and those that happened before it,
    /// with any number of those made meanwhile. Two threads may get the same
    /// total, and some totals no one gets, so it numbers nothing: do not use it
    /// as a sequence. A caller that does not need it uses [`Counter::count`].
    pub fn add(&self, n: u64) -> u64 {
        let counts = self.current();
        counts.count(n);
        counts.value()
    }

    /// Adds `n`.
    #[inline]
    pub fn count(&self, n: u64) {
        self.current().count(n);
    }

    /// Starts again from 0, described by `desc`, in one step.
    pub(super) fn restart(&self, desc: &str) {
        self.current.store(Arc::new(Counts::new(desc)));
    }

    /// Closes the current interval.
    pub fn update_delta(&self) {
        let counts = self.current();
        let now = counts.value();
        let last = counts.last_interval_value.load(Ordering::Relaxed);
        counts.last_interval_delta.store(now.wrapping_sub(last), Ordering::Relaxed);
        counts.last_interval_value.store(now, Ordering::Relaxed);
    }
}

/// A counter with one label whose values are fixed when it is registered:
/// one series per value, all present from the start, and no other series is
/// ever added.
#[derive(Debug)]
pub struct LabeledCounter {
    name: String,
    desc: String,
    label: &'static str,
    series: Box<[(&'static str, Counter)]>,
}

impl LabeledCounter {
    pub fn new(name: &str, desc: &str, label: &'static str, values: &[&'static str]) -> Self {
        Self {
            name: name.to_owned(),
            desc: desc.to_owned(),
            label,
            series: values.iter().map(|v| (*v, Counter::new(name, desc))).collect(),
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn desc(&self) -> &str {
        &self.desc
    }

    /// The label's name.
    pub fn label(&self) -> &'static str {
        self.label
    }

    /// The series, in the order of the values given at registration.
    pub fn series(&self) -> impl Iterator<Item = (&'static str, &Counter)> {
        self.series.iter().map(|(v, c)| (*v, c))
    }

    /// The series of the label value `value`.
    pub fn get(&self, value: &str) -> Option<&Counter> {
        self.series.iter().find(|(v, _)| *v == value).map(|(_, c)| c)
    }

    /// Closes the current interval of every series.
    pub fn update_delta(&self) {
        for (_, c) in self.series.iter() {
            c.update_delta();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Barrier, Mutex};

    use super::super::{Instrumenter, Metrics};
    use super::*;

    /// Threads that count at once lose nothing, and who reads the counter
    /// meanwhile never sees it go back.
    #[test]
    fn counts_of_several_threads_are_exact_and_never_go_back() {
        const COUNTS: u64 = 20_000;
        let counter = Counter::new("test", "");
        counter.add(7);
        counter.update_delta();
        std::thread::scope(|s| {
            let threads: Vec<_> = (0..4)
                .map(|thread| {
                    let counter = &counter;
                    s.spawn(move || {
                        for i in 0..COUNTS {
                            // Whatever the timing, half of them go to the slots.
                            if thread == 0 && i == COUNTS / 2 {
                                counter.current().count_contended(0);
                            }
                            counter.count(1 + i % 2);
                        }
                    })
                })
                .collect();
            let mut last = 7;
            while threads.iter().any(|thread| !thread.is_finished()) {
                let now = counter.value();
                assert!(now >= last, "{now} after {last}");
                last = now;
            }
        });
        assert!(counter.current().slots.get().is_some());
        let total = 7 + 4 * (COUNTS + COUNTS / 2);
        assert_eq!(total, counter.value());
        assert_eq!(total + 1, counter.inc(), "the new value");
        counter.update_delta();
        assert_eq!(total + 1 - 7, counter.interval_value());
    }

    #[test]
    fn a_restarted_counter_counts_from_0() {
        let counter = Counter::new("test", "before");
        counter.count(2);
        counter.current().count_contended(3);
        counter.update_delta();
        counter.restart("after");
        assert_eq!((0, 0), (counter.value(), counter.interval_value()));
        assert_eq!("after", &*counter.desc());
        assert_eq!(1, counter.inc());
        counter.update_delta();
        assert_eq!(1, counter.interval_value());
    }

    /// Adds `n` in the slot `slot`, as a thread that counts there does.
    fn count_in(counter: &Counter, slot: usize, n: u64) {
        counter.current().slots.get_or_init(Box::default)[slot].0.fetch_add(n, Ordering::Relaxed);
    }

    /// Runs `step(role, round)` on three threads, one for each role, which
    /// start every round together; `check(round)` after each round.
    fn race(rounds: usize, step: impl Fn(usize, usize) + Sync, check: impl Fn(usize)) {
        let line = Barrier::new(4);
        std::thread::scope(|s| {
            for role in 0..3 {
                let (step, line) = (&step, &line);
                s.spawn(move || {
                    for round in 0..rounds {
                        line.wait();
                        step(role, round);
                        line.wait();
                    }
                });
            }
            for round in 0..rounds {
                line.wait();
                line.wait();
                check(round);
            }
        });
    }

    /// One thread adds 1, then another adds 2, in slots of their own, while a
    /// third restarts the counter: the restart comes before both, between them
    /// or after both. It never keeps the first alone.
    #[test]
    fn a_restart_comes_at_one_point_of_ordered_additions() {
        const ROUNDS: usize = 20_000;
        let counter = Counter::new("test", "");
        let first_done = AtomicUsize::new(0);
        let left: [AtomicUsize; 4] = Default::default();
        race(
            ROUNDS,
            |role, round| match role {
                0 => {
                    count_in(&counter, 0, 1);
                    first_done.store(round + 1, Ordering::Release);
                }
                1 => {
                    while first_done.load(Ordering::Acquire) <= round {
                        std::hint::spin_loop();
                    }
                    count_in(&counter, SLOTS - 1, 2);
                }
                _ => counter.restart(""),
            },
            |_| {
                left[counter.value() as usize].fetch_add(1, Ordering::Relaxed);
                counter.restart("");
                // As a counter that threads have contended for.
                count_in(&counter, 0, 0);
            },
        );
        let left = left.map(AtomicUsize::into_inner);
        assert_eq!((0, ROUNDS), (left[1], left.iter().sum()), "how often each value was left: {left:?}");
    }

    /// Scrapes made while a counter is registered again have all of the old
    /// one or all of the new one: the value and the help text.
    #[test]
    fn scrapes_see_a_counter_before_or_after_its_reset() {
        let metrics = Metrics::new(Vec::new(), 0);
        metrics.register_counter("a_total", "0");
        let counter = metrics.counter("a_total").unwrap();
        let fill = || (0..SLOTS).for_each(|slot| count_in(&counter, slot, 1));
        let exposed = |help: usize, value: usize| {
            format!(
                "\n# HELP anycable_go_a_total {help}\n# TYPE anycable_go_a_total counter\nanycable_go_a_total {value}\n"
            )
        };
        fill();
        let (reset, torn) = (AtomicUsize::new(0), Mutex::new(Vec::new()));
        race(
            2000,
            |role, round| {
                if role == 0 {
                    metrics.register_counter("a_total", &(round + 1).to_string());
                    reset.store(round + 1, Ordering::Release);
                    return;
                }
                let (before, after) = (exposed(round, SLOTS), exposed(round + 1, 0));
                loop {
                    let done = reset.load(Ordering::Acquire) > round;
                    let scraped = metrics.prometheus();
                    if scraped != after && (done || scraped != before) {
                        torn.lock().unwrap().push(scraped);
                    }
                    if done {
                        return;
                    }
                }
            },
            |_| fill(),
        );
        assert_eq!(Vec::<String>::new(), *torn.lock().unwrap());
    }
}
