//! The operating system clock behind [`super::SystemClock`].
//!
//! Upstream uses `time.AfterFunc` (a runtime timer, the callback on a fresh
//! goroutine) and `time.NewTicker`. Here:
//!
//! * **Timers** live in a process-wide wheel served by a single thread. The
//!   wheel is a number of shards, each a map ordered by deadline behind its own
//!   lock: a timer is armed and stopped under the lock of its shard only, held
//!   for one insertion or removal, so sessions arming timers at the same time
//!   (each ping arms the next) seldom meet. A stopped timer is removed at
//!   once, so the wheel holds the timers that can still fire and no others,
//!   whatever the rate at which timers are armed and stopped. The thread
//!   takes the timers that are due from each shard and sleeps until the
//!   earliest deadline left; a timer armed for an earlier one wakes it.
//! * A due callback runs on the node's task pool (see `tasks`), so a slow
//!   callback does not delay other sessions' timers until the pool's
//!   `TASK_POOL_MAX_WORKERS` threads are all busy; past that, callbacks queue.
//!   A callback armed with [`after_inline`] runs on the wheel's thread
//!   instead: it must not block. The ping of a session over a non-blocking
//!   transport is one: it queues a frame and arms the next ping, so the
//!   pings of thousands of idle sessions cost no pool thread, and no thread
//!   hand-over each.
//! * **Tickers** get a thread each (the node uses one, for the disconnect queue)
//!   and follow Go's `time.Ticker`: one tick is buffered, further ticks are
//!   dropped while nobody receives, and a stopped ticker never ticks again.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use super::{Ticker, Timer};

type Callback = Box<dyn FnOnce() + Send>;

/// Where timers with unrepresentable deadlines go.
const FAR_FUTURE: Duration = Duration::from_secs(30 * 365 * 24 * 60 * 60);

/// The shards of a wheel. A power of two: a timer's shard is its ID's low bits.
const SHARDS: usize = 16;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A timer's deadline and its ID, which keeps timers with equal deadlines in the order
/// they were armed.
type Key = (Instant, u64);

/// A pending callback, and where it runs once due.
struct Entry {
    callback: Callback,
    /// On the wheel's thread, not on the task pool.
    inline: bool,
}

thread_local! {
    /// The thread runs an inline callback of a wheel.
    static INLINE: Cell<bool> = const { Cell::new(false) };
}

/// Whether the caller is a callback running on a wheel's thread
/// ([`after_inline`]): what may block goes to the task pool from there.
pub(super) fn on_timer_thread() -> bool {
    INLINE.get()
}

impl Entry {
    fn run(self) {
        if !self.inline {
            return super::tasks::spawn(self.callback);
        }
        INLINE.set(true);
        // A callback that panics takes neither the thread nor the timers after it.
        let _ = catch_unwind(AssertUnwindSafe(self.callback));
        INLINE.set(false);
    }
}

/// The serving thread is looking for due timers, or sleeps with no timer
/// left: every timer armed tells it.
const WAKE_FOR_ANY: u64 = u64::MAX;
/// The serving thread runs due callbacks and looks again afterwards: no timer
/// armed needs to tell it.
const WAKE_FOR_NONE: u64 = 0;

struct Wheel {
    shards: [Mutex<BTreeMap<Key, Entry>>; SHARDS],
    next_id: AtomicU64,
    /// What deadlines are measured from in `wake_at`.
    base: Instant,
    /// The deadline the serving thread sleeps until, in nanoseconds after
    /// `base`: a timer armed for an earlier one wakes the thread. Arming a
    /// later one takes no lock but its shard's.
    wake_at: AtomicU64,
    /// Whether a timer was armed that the serving thread may not have seen.
    rescan: Mutex<bool>,
    changed: Condvar,
}

fn wheel() -> &'static Arc<Wheel> {
    static WHEEL: OnceLock<Arc<Wheel>> = OnceLock::new();
    WHEEL.get_or_init(Wheel::start)
}

impl Wheel {
    fn new() -> Arc<Self> {
        Arc::new(Wheel {
            shards: std::array::from_fn(|_| Mutex::default()),
            next_id: AtomicU64::new(0),
            base: Instant::now(),
            wake_at: AtomicU64::new(WAKE_FOR_ANY),
            rescan: Mutex::new(false),
            changed: Condvar::new(),
        })
    }

    /// A wheel and the thread that serves it.
    fn start() -> Arc<Self> {
        let wheel = Self::new();
        let w = wheel.clone();
        std::thread::Builder::new()
            .name("cabby-timers".into())
            .spawn(move || w.serve())
            .expect("spawn the timer thread");
        wheel
    }

    fn shard(&self, id: u64) -> &Mutex<BTreeMap<Key, Entry>> {
        &self.shards[id as usize % SHARDS]
    }

    /// `at` in nanoseconds after `base`, between the two marks of `wake_at`.
    fn nanos(&self, at: Instant) -> u64 {
        let nanos = at.saturating_duration_since(self.base).as_nanos();
        u64::try_from(nanos).unwrap_or(WAKE_FOR_ANY).clamp(WAKE_FOR_NONE + 1, WAKE_FOR_ANY - 1)
    }

    /// Removes the timers due at `now`; returns them, earliest first (those
    /// with one deadline in the order they were armed), and the earliest
    /// deadline left.
    fn take_due(&self, now: Instant) -> (Vec<Entry>, Option<Instant>) {
        let mut due = Vec::new();
        let mut next: Option<Instant> = None;
        for shard in &self.shards {
            let mut pending = lock(shard);
            while let Some(first) = pending.first_entry()
                && first.key().0 <= now
            {
                let (key, entry) = first.remove_entry();
                due.push((key, entry));
            }
            if let Some(((at, _), _)) = pending.first_key_value() {
                next = Some(next.map_or(*at, |next| next.min(*at)));
            }
        }
        due.sort_unstable_by_key(|(key, _)| *key);
        (due.into_iter().map(|(_, entry)| entry).collect(), next)
    }

    #[cfg(test)]
    fn entries(&self) -> usize {
        self.shards.iter().map(|shard| lock(shard).len()).sum()
    }

    fn serve(&self) {
        loop {
            // From here on, a timer armed in a shard already looked at tells.
            {
                let mut rescan = lock(&self.rescan);
                *rescan = false;
                self.wake_at.store(WAKE_FOR_ANY, Ordering::SeqCst);
            }
            let now = Instant::now();
            let (due, next) = self.take_due(now);
            if !due.is_empty() {
                self.wake_at.store(WAKE_FOR_NONE, Ordering::SeqCst);
                due.into_iter().for_each(Entry::run);
                continue;
            }
            let rescan = lock(&self.rescan);
            if *rescan {
                continue;
            }
            match next {
                None => drop(self.changed.wait_while(rescan, |rescan| !*rescan)),
                Some(at) => {
                    self.wake_at.store(self.nanos(at), Ordering::SeqCst);
                    let wait = at.saturating_duration_since(now);
                    drop(self.changed.wait_timeout_while(rescan, wait, |rescan| !*rescan));
                }
            }
        }
    }

    fn add(self: &Arc<Self>, delay: Duration, callback: Callback, inline: bool) -> SystemTimer {
        // A delay past what `Instant` can represent fires "never" (in 30 years).
        let now = Instant::now();
        let at = now.checked_add(delay).or_else(|| now.checked_add(FAR_FUTURE)).unwrap_or(now);
        let key = (at, self.next_id.fetch_add(1, Ordering::Relaxed));
        lock(self.shard(key.1)).insert(key, Entry { callback, inline });
        // Read after the insertion: the serving thread either finds the timer
        // or has published, before looking, that it is to be told.
        if self.nanos(at) < self.wake_at.load(Ordering::SeqCst) {
            *lock(&self.rescan) = true;
            self.changed.notify_one();
        }
        SystemTimer { wheel: self.clone(), key }
    }
}

/// A pending callback of the system clock.
pub(super) struct SystemTimer {
    wheel: Arc<Wheel>,
    key: Key,
}

impl Timer for SystemTimer {
    fn stop(&self) -> bool {
        let entry = lock(self.wheel.shard(self.key.1)).remove(&self.key);
        // Dropped without the lock.
        entry.is_some()
    }
}

/// Upstream `time.AfterFunc(delay, f)`.
pub(super) fn after(delay: Duration, f: Callback) -> Box<dyn Timer> {
    Box::new(wheel().add(delay, f, false))
}

/// [`after`] for a callback that does not block: it runs on the wheel's
/// thread, which the other timers wait for meanwhile.
pub(super) fn after_inline(delay: Duration, f: Callback) -> Box<dyn Timer> {
    Box::new(wheel().add(delay, f, true))
}

#[derive(Default)]
struct TickerState {
    buffered: bool,
    stopped: bool,
}

#[derive(Default)]
struct SystemTickerInner {
    state: Mutex<TickerState>,
    /// A tick was buffered: receivers wait for one.
    ticked: Condvar,
    /// The buffered tick was taken: the ticker thread waits for that while a
    /// tick is buffered, and for the next tick otherwise.
    taken: Condvar,
}

/// Upstream `time.NewTicker(period)`.
pub(super) struct SystemTicker {
    inner: Arc<SystemTickerInner>,
}

pub(super) fn ticker(period: Duration) -> Arc<dyn Ticker> {
    assert!(!period.is_zero(), "non-positive interval for a ticker (Go panics too)");
    let inner = Arc::new(SystemTickerInner::default());
    let ticking = inner.clone();
    std::thread::Builder::new()
        .name("cabby-ticker".into())
        .spawn(move || ticking.run(period, Instant::now))
        .expect("spawn a ticker thread");
    Arc::new(SystemTicker { inner })
}

impl SystemTickerInner {
    /// The ticker thread: a tick every `period` of the clock `now` until the
    /// ticker stops. Each turn of its loop ends waiting, without the lock, so
    /// however short the period, receivers take ticks and the ticker stops.
    fn run(&self, period: Duration, now: impl Fn() -> Instant) {
        // The first tick due after `at`: `next`, or a whole number of periods
        // later, in one step (a period of a few nanoseconds, a disconnect rate
        // near its maximum, passes millions of ticks per millisecond).
        let after = |next: Instant, at: Instant| {
            if at < next {
                return next;
            }
            let passed = (at - next).as_nanos() / period.as_nanos() + 1;
            next + Duration::from_nanos(u64::try_from(passed * period.as_nanos()).unwrap_or(u64::MAX))
        };
        let mut next = now() + period;
        let mut state = lock(&self.state);
        loop {
            if state.stopped {
                return;
            }
            if state.buffered {
                // Nobody has taken the last tick: the ticks due until a receiver
                // takes it are dropped (Go adjusts too).
                state = self.taken.wait(state).unwrap_or_else(PoisonError::into_inner);
                next = after(next, now());
                continue;
            }
            let at = now();
            if at >= next {
                // One tick is buffered: one receiver takes it (the
                // others would wake to find nothing).
                state.buffered = true;
                self.ticked.notify_one();
                next = after(next, at);
                continue;
            }
            state = self.taken.wait_timeout(state, next - at).unwrap_or_else(PoisonError::into_inner).0;
        }
    }
}

impl Ticker for SystemTicker {
    fn recv(&self) {
        let mut state = lock(&self.inner.state);
        while !state.buffered && !state.stopped {
            state = self.inner.ticked.wait(state).unwrap_or_else(PoisonError::into_inner);
        }
        if std::mem::take(&mut state.buffered) {
            drop(state);
            self.inner.taken.notify_one();
        }
    }

    fn stop(&self) {
        lock(&self.inner.state).stopped = true;
        self.inner.ticked.notify_all();
        self.inner.taken.notify_all();
    }
}

impl Drop for SystemTicker {
    fn drop(&mut self) {
        // The thread holds the inner state only; stop it with the last handle.
        self.stop();
    }
}

/// A wheel of its own for a test, as a session's clock.
#[cfg(test)]
#[derive(Clone)]
pub(super) struct TestWheel(Arc<Wheel>);

#[cfg(test)]
impl TestWheel {
    pub(super) fn new() -> Self {
        Self(Wheel::start())
    }

    /// Entries the wheel keeps.
    pub(super) fn entries(&self) -> usize {
        self.0.entries()
    }
}

#[cfg(test)]
impl super::Clock for TestWheel {
    fn now(&self) -> Instant {
        Instant::now()
    }

    fn after(&self, delay: Duration, f: Callback) -> Box<dyn Timer> {
        Box::new(self.0.add(delay, f, false))
    }

    fn after_inline(&self, delay: Duration, f: Callback) -> Box<dyn Timer> {
        Box::new(self.0.add(delay, f, true))
    }

    fn ticker(&self, _period: Duration) -> Arc<dyn Ticker> {
        unimplemented!("not used by sessions")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    #[test]
    fn timers_fire_in_order_and_stop_cancels() {
        let (tx, rx) = mpsc::channel();
        let t1 = tx.clone();
        let t2 = tx.clone();
        let _a = after(Duration::from_millis(30), Box::new(move || t1.send(2).unwrap()));
        let _b = after(Duration::from_millis(5), Box::new(move || t2.send(1).unwrap()));
        let c = after(Duration::from_millis(10), Box::new(move || tx.send(3).unwrap()));
        assert!(c.stop());
        assert!(!c.stop());
        assert_eq!(1, rx.recv_timeout(Duration::from_secs(5)).unwrap());
        assert_eq!(2, rx.recv_timeout(Duration::from_secs(5)).unwrap());
        assert!(rx.recv_timeout(Duration::from_millis(50)).is_err());
    }

    #[test]
    fn ticker_buffers_one_tick() {
        let start = Instant::now();
        let t = ticker(Duration::from_millis(2));
        t.recv();
        t.recv();
        assert!(start.elapsed() >= Duration::from_millis(4));
        t.stop();
    }

    /// A receiver waiting for a tick returns once the ticker stops.
    #[test]
    fn a_stop_ends_the_wait_for_a_tick() {
        let t = ticker(Duration::from_secs(3600));
        let (tx, rx) = mpsc::channel();
        let receiver = t.clone();
        let waiting = std::thread::spawn(move || {
            receiver.recv();
            tx.send(()).unwrap();
        });
        std::thread::sleep(Duration::from_millis(20));
        t.stop();
        assert!(rx.recv_timeout(Duration::from_secs(2)).is_ok(), "the receiver still waits for a tick");
        waiting.join().unwrap();
    }

    /// A clock that is `step` later at each reading.
    fn stepping_clock(step: Duration) -> impl Fn() -> Instant + Send + 'static {
        let start = Instant::now();
        let readings = std::sync::atomic::AtomicU32::new(0);
        move || start + step * readings.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    }

    /// A period shorter than one turn of the ticker's loop (a disconnect rate
    /// near its maximum: here each reading of the clock comes a microsecond
    /// after the last, for a period of a nanosecond) leaves the ticker's lock
    /// free: receivers take ticks, and the ticker stops.
    #[test]
    fn a_period_shorter_than_the_tickers_loop_lets_receivers_take_ticks() {
        let inner = Arc::new(SystemTickerInner::default());
        let ticking = inner.clone();
        std::thread::spawn(move || ticking.run(Duration::from_nanos(1), stepping_clock(Duration::from_micros(1))));
        let t: Arc<dyn Ticker> = Arc::new(SystemTicker { inner });

        let (tx, rx) = mpsc::channel();
        let receiver = t.clone();
        std::thread::spawn(move || {
            for _ in 0..1000 {
                receiver.recv();
            }
            tx.send(()).unwrap();
        });
        assert!(rx.recv_timeout(Duration::from_secs(30)).is_ok(), "the receivers took no tick");

        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            t.stop();
            tx.send(()).unwrap();
        });
        assert!(rx.recv_timeout(Duration::from_secs(30)).is_ok(), "the ticker did not stop");
    }

    /// Ticks due while the buffered one waits for a receiver are dropped: the
    /// tick after it comes at the next period, not as soon as it is taken.
    /// The longest of a few waits counts: a busy machine may delay a receiver
    /// until the next tick.
    #[test]
    fn ticks_due_while_one_waits_are_dropped() {
        const PERIOD: Duration = Duration::from_millis(50);
        let longest = (0..3)
            .map(|_| {
                let t = ticker(PERIOD);
                // Five ticks come due: the first is buffered, the others are dropped.
                std::thread::sleep(PERIOD * 11 / 2);
                t.recv();
                let taken = Instant::now();
                t.recv();
                let waited = taken.elapsed();
                t.stop();
                waited
            })
            .max()
            .unwrap();
        assert!(longest >= PERIOD / 10, "the next tick came {longest:?} after the buffered one was taken");
    }

    const HOUR: Duration = Duration::from_secs(3600);

    /// A wheel keeps the timers that can still fire, and nothing of the others.
    #[test]
    fn stopped_timers_leave_nothing_behind() {
        let wheel = Wheel::new();
        let kept = wheel.add(HOUR, Box::new(|| {}), false);
        for i in 0..10_000 {
            assert!(wheel.add(HOUR, Box::new(|| {}), i % 2 == 0).stop());
        }
        assert_eq!(1, wheel.entries());
        assert!(kept.stop());
        assert!(!kept.stop());
        assert_eq!(0, wheel.entries());
    }

    /// Timers that come due together are taken in order; later ones stay.
    #[test]
    fn due_timers_are_taken_in_order() {
        const TIMERS: usize = 10_000;
        let wheel = Wheel::new();
        let fired = Arc::new(Mutex::new(Vec::new()));
        let later = wheel.add(HOUR, Box::new(|| {}), false);
        for i in 0..TIMERS {
            let fired = fired.clone();
            wheel.add(Duration::ZERO, Box::new(move || lock(&fired).push(i)), true);
        }
        let (due, next) = wheel.take_due(Instant::now());
        due.into_iter().for_each(|entry| (entry.callback)());
        assert!(lock(&fired).iter().copied().eq(0..TIMERS), "in order, each once");
        assert_eq!(1, wheel.entries());
        assert_eq!(Some(later.key.0), next, "the earliest deadline left");
    }

    /// How long the lock is held when timers come due does not depend on how many were
    /// stopped. The shortest of several holds: a busy machine stretches some of them.
    #[test]
    fn stopped_timers_do_not_lengthen_the_hold_of_the_lock() {
        let shortest = (0..5)
            .map(|_| {
                let wheel = Wheel::new();
                for _ in 0..5000 {
                    wheel.add(Duration::ZERO, Box::new(|| {}), false);
                    for _ in 0..10 {
                        wheel.add(Duration::ZERO, Box::new(|| {}), false).stop();
                    }
                }
                assert_eq!(5000, wheel.entries(), "stopped timers are already removed");
                let started = Instant::now();
                let (due, _) = wheel.take_due(started);
                let held = started.elapsed();
                assert_eq!(5000, due.len());
                held
            })
            .min()
            .unwrap();
        assert!(shortest < Duration::from_millis(25), "{shortest:?}");
    }

    /// The serving thread wakes up for a timer earlier than the one it waits for.
    #[test]
    fn a_timer_earlier_than_the_next_one_fires() {
        let wheel = Wheel::start();
        wheel.add(HOUR, Box::new(|| {}), false);
        std::thread::sleep(Duration::from_millis(20));
        let (tx, rx) = mpsc::channel();
        wheel.add(Duration::from_millis(1), Box::new(move || tx.send(()).unwrap()), false);
        assert!(rx.recv_timeout(Duration::from_secs(60)).is_ok());
    }

    /// Timers armed while many others come due fire, and not early.
    #[test]
    fn timers_armed_while_others_come_due_fire() {
        const TIMERS: usize = 20_000;
        let wheel = Wheel::start();
        let (tx, rx) = mpsc::channel();
        let soon = Instant::now() + Duration::from_millis(100);
        for _ in 0..TIMERS {
            let tx = tx.clone();
            wheel.add(soon.saturating_duration_since(Instant::now()), Box::new(move || tx.send(None).unwrap()), false);
        }
        std::thread::sleep(soon.saturating_duration_since(Instant::now()));
        for i in 0..100 {
            let tx = tx.clone();
            let at = Instant::now() + Duration::from_millis(i % 20);
            let inline = i % 2 == 0;
            wheel.add(at - Instant::now(), Box::new(move || tx.send(Some(Instant::now() >= at)).unwrap()), inline);
        }
        for _ in 0..TIMERS + 100 {
            let fired = rx.recv_timeout(Duration::from_secs(60)).expect("every timer fires");
            assert_ne!(Some(false), fired, "early");
        }
        assert_eq!(0, wheel.entries());
    }

    /// An inline callback runs on the wheel's thread, another on the task
    /// pool; a callback of either kind may arm and stop timers.
    #[test]
    fn inline_callbacks_run_on_the_wheels_thread() {
        let wheel = Wheel::start();
        let (tx, rx) = mpsc::channel();
        let thread = || (std::thread::current().name().map(str::to_owned), on_timer_thread());
        for inline in [true, false] {
            let (tx, again) = (tx.clone(), wheel.clone());
            let first = move || {
                let tx2 = tx.clone();
                let stopped = again.add(HOUR, Box::new(|| {}), inline).stop();
                again.add(Duration::from_millis(1), Box::new(move || tx2.send((thread(), true)).unwrap()), inline);
                tx.send((thread(), stopped)).unwrap();
            };
            wheel.add(Duration::from_millis(1), Box::new(first), inline);
            for _ in 0..2 {
                let ((name, on_timer), stopped) = rx.recv_timeout(Duration::from_secs(60)).expect("the timer fires");
                assert!(stopped);
                assert_eq!(inline, on_timer);
                assert_eq!(inline, name.as_deref() == Some("cabby-timers"), "{name:?}");
            }
        }
        assert!(!on_timer_thread());
        assert_eq!(0, wheel.entries());
    }

    /// A panic in an inline callback leaves the wheel serving.
    #[test]
    fn an_inline_callback_that_panics_does_not_stop_the_wheel() {
        let wheel = Wheel::start();
        let (tx, rx) = mpsc::channel();
        wheel.add(Duration::ZERO, Box::new(|| panic!("an inline callback panics (expected in this test)")), true);
        wheel.add(Duration::from_millis(5), Box::new(move || tx.send(on_timer_thread()).unwrap()), true);
        assert_eq!(Ok(true), rx.recv_timeout(Duration::from_secs(60)));
    }

    /// Timers armed from many threads at once, most of them stopped, into
    /// every shard: each one left fires once, none early, and the thread
    /// wakes for each earlier deadline.
    #[test]
    fn timers_armed_from_many_threads_fire_once() {
        const THREADS: usize = 8;
        const TIMERS: usize = 2000;
        let wheel = Wheel::start();
        let (tx, rx) = mpsc::channel();
        let arming: Vec<_> = (0..THREADS)
            .map(|t| {
                let (wheel, tx) = (wheel.clone(), tx.clone());
                std::thread::spawn(move || {
                    for i in 0..TIMERS {
                        let delay = Duration::from_micros(((i * 37 + t * 11) % 40_000) as u64);
                        let at = Instant::now() + delay;
                        let tx = tx.clone();
                        let timer =
                            wheel.add(delay, Box::new(move || tx.send(Instant::now() >= at).unwrap()), i % 2 == 0);
                        if i % 4 == 3 {
                            // Stopped, unless it fired already: it then counts as fired.
                            if timer.stop() {
                                wheel.add(Duration::ZERO, Box::new(|| {}), true).stop();
                                continue;
                            }
                        }
                        if i % 4 != 3 && i % 64 == 0 {
                            std::thread::yield_now();
                        }
                    }
                })
            })
            .collect();
        arming.into_iter().for_each(|t| t.join().unwrap());
        drop(tx);
        let mut fired = 0;
        while let Ok(on_time) = rx.recv_timeout(Duration::from_secs(60)) {
            assert!(on_time, "early");
            fired += 1;
        }
        assert!((THREADS * TIMERS * 3 / 4..=THREADS * TIMERS).contains(&fired), "{fired}");
        assert_eq!(0, wheel.entries());
    }
}
