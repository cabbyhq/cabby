//! Monotonic counter with an interval delta (upstream `metrics/counter.go`).

use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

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

/// A counter. Counting is one relaxed atomic operation. The first time two
/// threads count at once, the counter gets a [`Slot`] for each of several
/// threads and counts there from then on, so that threads counting every
/// message do not wait for each other's cache line; the others stay one number.
/// The interval fields are only written by rotation.
#[derive(Debug)]
#[repr(align(128))]
pub struct Counter {
    name: String,
    desc: String,
    /// What was counted before there were slots.
    base: AtomicU64,
    slots: OnceLock<Box<[Slot; SLOTS]>>,
    last_interval_value: AtomicU64,
    last_interval_delta: AtomicU64,
}

impl Counter {
    pub fn new(name: &str, desc: &str) -> Self {
        Self {
            name: name.to_owned(),
            desc: desc.to_owned(),
            base: AtomicU64::new(0),
            slots: OnceLock::new(),
            last_interval_value: AtomicU64::new(0),
            last_interval_delta: AtomicU64::new(0),
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn desc(&self) -> &str {
        &self.desc
    }

    /// Everything counted since it was made or restarted.
    /// Between restarts it never goes back: each part only grows.
    pub fn value(&self) -> u64 {
        let slots = self.slots.get().into_iter().flat_map(|slots| slots.iter());
        slots.fold(self.base.load(Ordering::Relaxed), |sum, slot| sum.wrapping_add(slot.0.load(Ordering::Relaxed)))
    }

    /// The delta of the last completed interval (the raw value before the first rotation).
    pub fn interval_value(&self) -> u64 {
        if self.last_interval_value.load(Ordering::Relaxed) == 0 {
            return self.value();
        }
        self.last_interval_delta.load(Ordering::Relaxed)
    }

    /// Adds one; returns the new value.
    pub fn inc(&self) -> u64 {
        self.add(1)
    }

    /// Adds `n`; returns the new value, which may include what other threads
    /// added meanwhile. A caller that does not need it uses [`Counter::count`].
    pub fn add(&self, n: u64) -> u64 {
        self.count(n);
        self.value()
    }

    /// Adds `n`.
    #[inline]
    pub fn count(&self, n: u64) {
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

    /// Starts again from 0. A count made at the same moment may be lost.
    pub(super) fn restart(&self) {
        let slots = self.slots.get().into_iter().flat_map(|slots| slots.iter()).map(|slot| &slot.0);
        for part in slots.chain([&self.base, &self.last_interval_value, &self.last_interval_delta]) {
            part.store(0, Ordering::Relaxed);
        }
    }

    /// Closes the current interval.
    pub fn update_delta(&self) {
        let now = self.value();
        let last = self.last_interval_value.load(Ordering::Relaxed);
        self.last_interval_delta.store(now.wrapping_sub(last), Ordering::Relaxed);
        self.last_interval_value.store(now, Ordering::Relaxed);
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
                                counter.count_contended(0);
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
        assert!(counter.slots.get().is_some());
        let total = 7 + 4 * (COUNTS + COUNTS / 2);
        assert_eq!(total, counter.value());
        assert_eq!(total + 1, counter.inc(), "the new value");
        counter.update_delta();
        assert_eq!(total + 1 - 7, counter.interval_value());
    }

    #[test]
    fn a_restarted_counter_counts_from_0() {
        let counter = Counter::new("test", "");
        counter.count(2);
        counter.count_contended(3);
        counter.update_delta();
        counter.restart();
        assert_eq!((0, 0), (counter.value(), counter.interval_value()));
        assert_eq!(1, counter.inc());
        counter.update_delta();
        assert_eq!(1, counter.interval_value());
    }
}
