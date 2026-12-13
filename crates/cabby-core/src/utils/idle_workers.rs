//! The idle workers of a thread pool, woken most recently idle first.
//!
//! Workers that all wait on one condition variable are woken in turns (the
//! longest waiter first), so a pool whose tasks come in more often than once
//! per idle timeout divided by its idle workers keeps every worker it ever
//! started: each gets a task before its idle timeout. Waking the worker that
//! went idle last leaves the others idle, so after a burst they reach their
//! idle timeout and exit while tasks keep coming.
//!
//! A woken worker counts as coming for a queued task until it has the pool's
//! lock again: a task queued meanwhile wakes another worker, or starts one,
//! only when the queued tasks outnumber the workers already woken. On busy
//! cores a woken worker waits to be scheduled, and the workers already running
//! often take the queued tasks first; were it no longer counted once woken,
//! each task of a burst could find no worker idle and start a thread. The
//! worker is unparked once the lock is released ([`unlock_and_send`]), so it
//! does not wake up only to wait for the lock.

use std::sync::{Mutex, MutexGuard, PoisonError};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

/// The idle workers of a pool, kept in the pool's mutex-guarded state. A
/// worker becomes idle with [`IdleWorkers::wait`]; the pool hands it work by
/// queueing a task and calling [`wake_for`](IdleWorkers::wake_for) under the
/// same lock, then [`unlock_and_send`].
#[derive(Debug, Default)]
pub struct IdleWorkers {
    idle: Vec<Thread>,
    /// Workers woken that have not had the lock since.
    waking: usize,
}

/// A woken worker, unparked when this is sent or dropped: send it once the
/// pool's lock is released ([`unlock_and_send`]). One dropped under the lock
/// still wakes its worker, which then waits for the lock.
#[derive(Debug)]
pub struct Wakeup(Thread);

impl Wakeup {
    /// Unparks the woken worker. A worker that took a task in the meantime
    /// (its wait ended on its own) and went idle again keeps waiting.
    pub fn send(self) {
        drop(self);
    }
}

impl Drop for Wakeup {
    fn drop(&mut self) {
        self.0.unpark();
    }
}

/// Releases the pool's lock, then sends the wakeups.
pub fn unlock_and_send<S>(guard: MutexGuard<'_, S>, wakeups: impl IntoIterator<Item = Wakeup>) {
    drop(guard);
    wakeups.into_iter().for_each(Wakeup::send);
}

/// What [`IdleWorkers::wake_for`] did for the queued tasks.
#[derive(Debug)]
#[must_use = "a woken worker is sent its wakeup once the lock is released"]
pub enum Wake {
    /// The workers already woken come for the queued tasks.
    Covered,
    /// It woke the worker that went idle last.
    Woken(Wakeup),
    /// No worker is idle: the pool may start one.
    NoneIdle,
}

impl IdleWorkers {
    /// The number of idle workers (the woken ones not included).
    pub fn len(&self) -> usize {
        self.idle.len()
    }

    pub fn is_empty(&self) -> bool {
        self.idle.is_empty()
    }

    /// The number of woken workers that have not had the pool's lock since.
    pub fn waking(&self) -> usize {
        self.waking
    }

    /// Makes sure that a worker comes for each of `queued` tasks: when the
    /// woken workers are fewer, wakes the worker that went idle last.
    pub fn wake_for(&mut self, queued: usize) -> Wake {
        if queued <= self.waking {
            return Wake::Covered;
        }
        match self.idle.pop() {
            Some(worker) => {
                self.waking += 1;
                Wake::Woken(Wakeup(worker))
            }
            None => Wake::NoneIdle,
        }
    }

    /// Wakes every idle worker.
    #[must_use = "the woken workers are sent their wakeups once the lock is released"]
    pub fn wake_all(&mut self) -> Vec<Wakeup> {
        self.waking += self.idle.len();
        self.idle.drain(..).map(Wakeup).collect()
    }

    /// Makes the calling worker idle (`idle` finds the pool's [`IdleWorkers`]
    /// in its state) until [`wake_for`](Self::wake_for) or
    /// [`wake_all`](Self::wake_all) wakes it, or for at most `timeout`. The
    /// state's lock is released meanwhile. Returns the state, locked again, and
    /// whether the worker was woken; when it was not, it is no longer idle.
    pub fn wait<'a, S>(
        state: &'a Mutex<S>,
        mut guard: MutexGuard<'a, S>,
        idle: fn(&mut S) -> &mut IdleWorkers,
        timeout: Duration,
    ) -> (MutexGuard<'a, S>, bool) {
        let me = thread::current();
        let id = me.id();
        idle(&mut guard).idle.push(me);
        let deadline = Instant::now() + timeout;
        loop {
            drop(guard);
            thread::park_timeout(deadline.saturating_duration_since(Instant::now()));
            guard = state.lock().unwrap_or_else(PoisonError::into_inner);
            // A park may end without a wake-up, and a wake-up may come late (or
            // be sent to a worker that was woken before and is idle again): the
            // worker was woken only once it is no longer idle, whether or not
            // its unpark arrived, and even when its timeout has passed.
            let workers = idle(&mut guard);
            match workers.idle.iter().rposition(|worker| worker.id() == id) {
                None => {
                    debug_assert!(workers.waking > 0, "a woken worker is counted");
                    workers.waking = workers.waking.saturating_sub(1);
                    return (guard, true);
                }
                Some(at) if Instant::now() >= deadline => {
                    workers.idle.remove(at);
                    return (guard, false);
                }
                Some(_) => {}
            }
        }
    }
}

/// Bursts of short tasks while every core is busy, to measure how many
/// workers a pool starts (ignored tests, run by hand). A woken worker then
/// waits to be scheduled, as on a server whose CPU is capped, while the
/// workers already running take the queued tasks.
#[cfg(any(test, feature = "test-support"))]
pub mod contention {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::thread;
    use std::time::{Duration, Instant};

    /// Pools, each given the same bursts, whose workers make the median.
    const TRIALS: usize = 7;
    /// Threads that keep each core busy, started afresh for each pool: on
    /// macOS a thread that has spun for a while loses priority, and a woken
    /// worker would run at once. They yield now and then, so that a woken
    /// worker waits behind them rather than preempting one.
    const BUSY_PER_CORE: usize = 4;
    const BUSY_SLICE: Duration = Duration::from_micros(200);
    const BURSTS: usize = 200;
    const BURST: usize = 50;
    /// Between two tasks of a burst.
    const SPACING: Duration = Duration::from_micros(10);
    /// Between two bursts.
    const GAP: Duration = Duration::from_millis(1);
    /// How long one task keeps its worker busy.
    const TASK: Duration = Duration::from_micros(10);

    fn spin(d: Duration) {
        let until = Instant::now() + d;
        while Instant::now() < until {
            std::hint::spin_loop();
        }
    }

    /// Sets the flag when dropped, so that the busy threads stop even when
    /// a trial panics.
    struct StopOnDrop<'a>(&'a AtomicBool);

    impl Drop for StopOnDrop<'_> {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Relaxed);
        }
    }

    /// Prints the median of what `trial` returns (the workers of a pool it
    /// made and gave [`bursts`]), over [`TRIALS`] pools, each while every
    /// core is busy.
    pub fn print_median_on_busy_cores(mut trial: impl FnMut() -> usize) {
        let cores = thread::available_parallelism().map_or(4, |n| n.get()).min(24);
        let mut workers: Vec<usize> = (0..TRIALS)
            .map(|_| {
                let stop = AtomicBool::new(false);
                thread::scope(|s| {
                    for _ in 0..cores * BUSY_PER_CORE {
                        s.spawn(|| {
                            while !stop.load(Ordering::Relaxed) {
                                spin(BUSY_SLICE);
                                thread::yield_now();
                            }
                        });
                    }
                    let _stop = StopOnDrop(&stop);
                    trial()
                })
            })
            .collect();
        workers.sort_unstable();
        eprintln!("workers of {TRIALS} pools after bursts on busy cores: {workers:?}, median {}", workers[TRIALS / 2]);
    }

    /// Submits, with `submit`, bursts of short tasks, one task every few
    /// microseconds; returns once every task ran.
    pub fn bursts(submit: impl Fn(Box<dyn FnOnce() + Send>)) {
        let done = Arc::new(AtomicUsize::new(0));
        for _ in 0..BURSTS {
            for _ in 0..BURST {
                let done = done.clone();
                submit(Box::new(move || {
                    spin(TASK);
                    done.fetch_add(1, Ordering::Relaxed);
                }));
                spin(SPACING);
            }
            thread::sleep(GAP);
        }
        let deadline = Instant::now() + Duration::from_secs(30);
        while done.load(Ordering::Relaxed) < BURSTS * BURST {
            assert!(Instant::now() < deadline, "{} of {} tasks ran", done.load(Ordering::Relaxed), BURSTS * BURST);
            thread::sleep(Duration::from_millis(1));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, mpsc};

    #[derive(Default)]
    struct State {
        idle: IdleWorkers,
        woken: Vec<usize>,
    }

    fn idle(state: &mut State) -> &mut IdleWorkers {
        &mut state.idle
    }

    /// Wakes a worker for one queued task, as a pool does; `false` when none
    /// is idle.
    fn wake(state: &Mutex<State>) -> bool {
        let wake = state.lock().unwrap().idle.wake_for(1);
        matches!(wake, Wake::Woken(_))
    }

    fn woken(wake: Wake) -> Wakeup {
        match wake {
            Wake::Woken(wakeup) => wakeup,
            other => panic!("no worker woken: {other:?}"),
        }
    }

    fn wait_until_idle(state: &Mutex<State>, n: usize) {
        drop(lock_when_idle(state, n));
    }

    /// The state, locked once `n` workers are idle.
    fn lock_when_idle(state: &Mutex<State>, n: usize) -> MutexGuard<'_, State> {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let guard = state.lock().unwrap();
            if guard.idle.len() == n {
                return guard;
            }
            drop(guard);
            assert!(Instant::now() < deadline, "{n} idle workers");
            thread::yield_now();
        }
    }

    /// Workers are woken most recently idle first; one never woken times out
    /// and is no longer idle.
    #[test]
    fn wakes_the_worker_that_went_idle_last() {
        let state = Arc::new(Mutex::new(State::default()));
        let workers: Vec<_> = (0..3)
            .map(|i| {
                let shared = state.clone();
                let worker = thread::spawn(move || {
                    let guard = shared.lock().unwrap();
                    let timeout = if i == 0 { Duration::from_millis(500) } else { Duration::from_secs(30) };
                    let (mut guard, woken) = IdleWorkers::wait(&shared, guard, idle, timeout);
                    if woken {
                        guard.woken.push(i);
                    }
                    woken
                });
                wait_until_idle(&state, i + 1);
                worker
            })
            .collect();
        assert!(wake(&state));
        while state.lock().unwrap().woken.is_empty() {
            thread::yield_now();
        }
        assert!(wake(&state));
        let woken: Vec<bool> = workers.into_iter().map(|w| w.join().unwrap()).collect();
        assert_eq!(vec![false, true, true], woken, "the first worker timed out");
        let state = state.lock().unwrap();
        assert_eq!(vec![2, 1], state.woken, "the last idle first");
        assert!(state.idle.is_empty());
        assert_eq!(0, state.idle.waking());
    }

    #[test]
    fn wake_all_wakes_every_idle_worker() {
        let state = Arc::new(Mutex::new(State::default()));
        let workers: Vec<_> = (0..3)
            .map(|_| {
                let state = state.clone();
                thread::spawn(move || {
                    let guard = state.lock().unwrap();
                    IdleWorkers::wait(&state, guard, idle, Duration::from_secs(30)).1
                })
            })
            .collect();
        let mut guard = lock_when_idle(&state, 3);
        let wakeups = guard.idle.wake_all();
        assert_eq!(3, wakeups.len());
        unlock_and_send(guard, wakeups);
        assert!(workers.into_iter().all(|w| w.join().unwrap()));
        assert!(!wake(&state), "none idle");
        assert_eq!(0, state.lock().unwrap().idle.waking());
    }

    /// A task queued while a woken worker has not had the lock yet wakes no
    /// other worker: the woken one comes for it. A second task does.
    #[test]
    fn a_woken_worker_counts_until_it_has_the_lock() {
        let state = Arc::new(Mutex::new(State::default()));
        let workers: Vec<_> = (0..2)
            .map(|i| {
                let shared = state.clone();
                let worker = thread::spawn(move || {
                    let guard = shared.lock().unwrap();
                    IdleWorkers::wait(&shared, guard, idle, Duration::from_secs(30)).1
                });
                wait_until_idle(&state, i + 1);
                worker
            })
            .collect();
        let mut guard = state.lock().unwrap();
        let first = woken(guard.idle.wake_for(1));
        // The task was taken by a busy worker; the next one finds the woken
        // worker coming.
        assert!(matches!(guard.idle.wake_for(1), Wake::Covered), "the woken worker comes");
        assert_eq!((1, 1), (guard.idle.len(), guard.idle.waking()), "one woken, one still idle");
        let second = woken(guard.idle.wake_for(2));
        assert_eq!((0, 2), (guard.idle.len(), guard.idle.waking()));
        assert!(matches!(guard.idle.wake_for(3), Wake::NoneIdle), "none left to wake");
        unlock_and_send(guard, [first, second]);
        assert!(workers.into_iter().all(|w| w.join().unwrap()));
        assert_eq!(0, state.lock().unwrap().idle.waking());
    }

    /// A worker woken after its timeout passed, before its unpark was sent,
    /// was woken: the task queued for it is not left without a worker. The
    /// unpark that comes after the worker went idle again leaves it idle.
    #[test]
    fn a_wakeup_after_the_timeout_and_a_late_unpark_wake_the_worker_once() {
        const TIMEOUT: Duration = Duration::from_millis(50);
        let state = Arc::new(Mutex::new(State::default()));
        let (first_tx, first) = mpsc::channel();
        let worker = {
            let shared = state.clone();
            thread::spawn(move || {
                let guard = shared.lock().unwrap();
                let (guard, woken) = IdleWorkers::wait(&shared, guard, idle, TIMEOUT);
                first_tx.send(woken).unwrap();
                IdleWorkers::wait(&shared, guard, idle, Duration::from_secs(30)).1
            })
        };
        // Locked from when the worker is idle, so it cannot stop being idle
        // before it is woken, and its timeout passes while it waits for the
        // lock.
        let late = {
            let mut guard = lock_when_idle(&state, 1);
            thread::sleep(TIMEOUT * 2);
            woken(guard.idle.wake_for(1))
        };
        assert_eq!(Ok(true), first.recv_timeout(Duration::from_secs(5)), "woken although its timeout passed");
        wait_until_idle(&state, 1);
        assert_eq!(0, state.lock().unwrap().idle.waking());
        late.send();
        thread::sleep(Duration::from_millis(100));
        assert!(!worker.is_finished(), "the late unpark woke the idle worker");
        assert_eq!(1, state.lock().unwrap().idle.len());
        assert!(wake(&state));
        assert!(worker.join().unwrap());
        assert_eq!(0, state.lock().unwrap().idle.waking());
    }

    /// A wakeup dropped without being sent still unparks its worker.
    #[test]
    fn a_dropped_wakeup_wakes_its_worker() {
        let state = Arc::new(Mutex::new(State::default()));
        let worker = {
            let shared = state.clone();
            thread::spawn(move || {
                let guard = shared.lock().unwrap();
                IdleWorkers::wait(&shared, guard, idle, Duration::from_secs(30)).1
            })
        };
        let mut guard = lock_when_idle(&state, 1);
        let wake = guard.idle.wake_for(1);
        drop(guard);
        drop(wake);
        let deadline = Instant::now() + Duration::from_secs(5);
        while !worker.is_finished() {
            assert!(Instant::now() < deadline, "the worker waits for its 30 s timeout");
            thread::yield_now();
        }
        assert!(worker.join().unwrap());
    }
}
