//! The idle workers of a thread pool, woken most recently idle first.
//!
//! Workers that all wait on one condition variable are woken in turns (the
//! longest waiter first), so a pool whose tasks come in more often than once
//! per idle timeout divided by its idle workers keeps every worker it ever
//! started: each gets a task before its idle timeout. Waking the worker that
//! went idle last leaves the others idle, so after a burst they reach their
//! idle timeout and exit while tasks keep coming.

use std::sync::{Mutex, MutexGuard, PoisonError};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

/// The idle workers of a pool, kept in the pool's mutex-guarded state. A
/// worker becomes idle with [`IdleWorkers::wait`]; the pool hands it work by
/// queueing a task and calling [`wake_one`](IdleWorkers::wake_one) under the
/// same lock.
#[derive(Debug, Default)]
pub struct IdleWorkers(Vec<Thread>);

impl IdleWorkers {
    /// The number of idle workers.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Wakes the worker that went idle last; `false` when none is idle.
    pub fn wake_one(&mut self) -> bool {
        self.0.pop().map(|worker| worker.unpark()).is_some()
    }

    /// Wakes every idle worker.
    pub fn wake_all(&mut self) {
        self.0.drain(..).for_each(|worker| worker.unpark());
    }

    /// Makes the calling worker idle (`idle` finds the pool's [`IdleWorkers`]
    /// in its state) until [`wake_one`](Self::wake_one) or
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
        idle(&mut guard).0.push(me);
        let deadline = Instant::now() + timeout;
        loop {
            drop(guard);
            thread::park_timeout(deadline.saturating_duration_since(Instant::now()));
            guard = state.lock().unwrap_or_else(PoisonError::into_inner);
            // A park may end without a wake-up: the worker was woken only once
            // it is no longer idle.
            let workers = &mut idle(&mut guard).0;
            match workers.iter().rposition(|worker| worker.id() == id) {
                None => return (guard, true),
                Some(at) if Instant::now() >= deadline => {
                    workers.remove(at);
                    return (guard, false);
                }
                Some(_) => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[derive(Default)]
    struct State {
        idle: IdleWorkers,
        woken: Vec<usize>,
    }

    fn idle(state: &mut State) -> &mut IdleWorkers {
        &mut state.idle
    }

    fn wait_until_idle(state: &Mutex<State>, n: usize) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while state.lock().unwrap().idle.len() != n {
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
        assert!(state.lock().unwrap().idle.wake_one());
        while state.lock().unwrap().woken.is_empty() {
            thread::yield_now();
        }
        assert!(state.lock().unwrap().idle.wake_one());
        let woken: Vec<bool> = workers.into_iter().map(|w| w.join().unwrap()).collect();
        assert_eq!(vec![false, true, true], woken, "the first worker timed out");
        let state = state.lock().unwrap();
        assert_eq!(vec![2, 1], state.woken, "the last idle first");
        assert!(state.idle.is_empty());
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
        wait_until_idle(&state, 3);
        state.lock().unwrap().idle.wake_all();
        assert!(workers.into_iter().all(|w| w.join().unwrap()));
        assert!(!state.lock().unwrap().idle.wake_one(), "none idle");
    }
}
