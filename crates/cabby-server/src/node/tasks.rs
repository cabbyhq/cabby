//! Thread pools for node work that may block.
//!
//! * The **task pool** ([`spawn`]) runs short-lived work: session write drains
//!   (close frames, failed writes, transports that are not non-blocking) and
//!   fired timer callbacks (upstream runs both on fresh goroutines). It never
//!   blocks the caller: a task goes to an idle worker when one is waiting,
//!   otherwise a new worker thread starts, up to [`TASK_POOL_MAX_WORKERS`]. So
//!   the number of threads follows the number of tasks running at the same time,
//!   not the number of sessions, and a task waits behind others only when that
//!   many are running: past the cap, tasks queue in submission order. The cap
//!   is a safety net. WebSocket, SSE and Durable Streams sessions write without
//!   waiting for their clients (D-141), so tasks do not wait for a client that
//!   reads nothing; a few dozen threads serve bursts of thousands. Up to Cabby
//!   0.5.6 a write to a stalled SSE client waited on this pool for the write
//!   timeout, which, with a cap, delayed every other session's writes.
//! * The **command pool** ([`execute`]) runs client commands and session setup
//!   (authentication). Upstream runs them on each session's reader goroutine;
//!   here transports hand messages over (push model), and a session with nothing
//!   to execute holds no thread.
//!
//! # Command pool: seats and blocking calls
//!
//! The command pool has a bounded number of *seats*
//! ([`set_command_concurrency`]): a task needs a seat to start, and tasks
//! waiting for one start in FIFO order. A seat stands for a thread doing work,
//! not for a thread waiting: a call that may block runs inside [`blocking`],
//! which gives the seat up for the duration of the call, as Go's scheduler
//! hands a blocked goroutine's processor over. Such calls are the controller's
//! (an RPC) and every wait that goes through
//! [`cabby_core::utils::blocking::wait`], which command pool workers route to
//! [`blocking`]: a broker request over the network (a session commit, restore
//! or touch, a history read, a presence call), a pub/sub publish waiting for
//! room, a full hub gate. The next queued task starts right away, on an idle
//! worker or a new thread. So a command waits only for its own session's
//! earlier commands and for what it calls itself: an RPC slot (bounded by
//! `rpc_wait_timeout`, as upstream), the broker (bounded by its timeout).
//! Other sessions' RPC backlog, or a broker that stopped answering, never
//! delays it. Otherwise every seat could be held by sessions queued at the RPC
//! barrier or waiting for the broker, and commands that need neither (a public
//! stream subscription, a welcome on the plain protocol) would wait behind
//! them.
//!
//! When the call returns, the thread takes its seat back, even if that puts the
//! pool over its limit for a moment; the session's reader then hands the rest of
//! its messages back to the queue ([`should_yield`]) and the surplus thread
//! retires, so work outside blocking calls stays bounded by the seats.
//!
//! The trade-off: one thread per session that is *inside* such a call (waiting
//! for an RPC slot or response, or for the broker), where upstream has a
//! goroutine. Their number is the RPC backlog plus the sessions waiting for the
//! broker: at most the RPC concurrency in flight plus the callers queued for a
//! slot, each for at most the wait timeout, and the sessions whose command
//! waits for the broker, each for at most its timeout. Idle sessions, and
//! sessions running commands that call neither, hold no thread of their own. A
//! parked thread costs the touched pages of its stack (a few KiB), but threads
//! are a process-wide resource: past [`MAX_BLOCKED`] blocked threads (RPC and
//! broker waits together), callers keep their seat (the pool then queues
//! commands like a plain bounded pool) rather than exhaust the OS thread limit
//! the rest of the server relies on.
//! The alternatives were an asynchronous controller interface (every node
//! command path, the controllers and their test facades would become async) or
//! taking the RPC slot before a command is scheduled (which needs to know
//! whether a command will call the controller before running it).
//!
//! Workers of both pools that stay idle for [`IDLE_TIMEOUT`] exit. A task goes
//! to the worker that went idle last ([`IdleWorkers`]), so after a burst the
//! other workers stay idle and exit while tasks keep coming. A worker woken for
//! a task counts until it runs: a task queued meanwhile starts a thread only
//! when the queued tasks outnumber the workers woken and idle.

use cabby_core::utils::{IdleWorkers, Wake, Wakeup, unlock_and_send};
use std::cell::Cell;
use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

type Task = Box<dyn FnOnce() + Send>;

/// How long an idle worker waits for work before it exits.
const IDLE_TIMEOUT: Duration = Duration::from_secs(30);

/// Default number of command pool seats.
pub const DEFAULT_COMMAND_CONCURRENCY: usize = 64;

/// At most this many command pool threads give their seat up while blocked in
/// a controller call or a broker request (see the module docs).
pub const MAX_BLOCKED: usize = 8192;

/// At most this many task pool threads. Short tasks (writes to WebSocket
/// connections, timer callbacks) keep a few dozen busy even in bursts of
/// thousands; the cap matters when this many tasks wait at once.
pub const TASK_POOL_MAX_WORKERS: usize = 512;

#[derive(Default)]
struct State {
    tasks: VecDeque<Task>,
    idle: IdleWorkers,
    /// Threads holding a seat (busy or idle).
    workers: usize,
    /// Threads that gave their seat up inside [`blocking`].
    blocked: usize,
}

struct Pool {
    name: &'static str,
    /// Maximum number of seats (`usize::MAX`: unbounded).
    max: AtomicUsize,
    /// Maximum number of threads without a seat inside [`blocking`].
    max_blocked: usize,
    /// How long an idle worker waits for work before it exits ([`IDLE_TIMEOUT`]).
    idle_timeout: Duration,
    state: Mutex<State>,
}

impl Pool {
    fn new(name: &'static str, max: usize, max_blocked: usize) -> Self {
        Self { name, max: AtomicUsize::new(max), max_blocked, idle_timeout: IDLE_TIMEOUT, state: Mutex::default() }
    }

    fn bounded(&self) -> bool {
        self.max.load(Ordering::Relaxed) != usize::MAX
    }
}

thread_local! {
    /// The pool the current thread is a worker of.
    static WORKER_OF: Cell<Option<&'static Pool>> = const { Cell::new(None) };
    /// Set when a [`blocking`] call returned with the pool over its seat limit.
    static OVER_LIMIT: Cell<bool> = const { Cell::new(false) };
}

fn lock(pool: &Pool) -> MutexGuard<'_, State> {
    pool.state.lock().unwrap_or_else(PoisonError::into_inner)
}

fn task_pool() -> &'static Pool {
    static POOL: OnceLock<Pool> = OnceLock::new();
    POOL.get_or_init(|| Pool::new("cabby-node-task", TASK_POOL_MAX_WORKERS, 0))
}

fn command_pool() -> &'static Pool {
    static POOL: OnceLock<Pool> = OnceLock::new();
    POOL.get_or_init(|| Pool::new("cabby-command", DEFAULT_COMMAND_CONCURRENCY, MAX_BLOCKED))
}

/// Runs `task` on a task pool thread; it waits for a busy worker only when
/// [`TASK_POOL_MAX_WORKERS`] are busy.
pub(super) fn spawn(task: Task) {
    submit(task_pool(), task);
}

/// Whether the current thread is a task pool worker, which keeps its thread
/// while it waits (see [`blocking`]).
pub(super) fn on_task_pool() -> bool {
    WORKER_OF.with(Cell::get).is_some_and(|pool| std::ptr::eq(pool, task_pool()))
}

/// Runs a node task that may block on the controller (authentication, a client
/// command) on the command pool. Tasks start in submission order.
pub fn execute(task: Task) {
    #[cfg(test)]
    let task = submitted_here::track(task);
    submit(command_pool(), task);
}

/// Command pool tasks submitted from the current thread that have not
/// finished, for tests that check what such tasks did (or did not do).
#[cfg(test)]
pub(crate) mod submitted_here {
    use super::Task;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    thread_local! {
        static UNFINISHED: Arc<AtomicUsize> = Arc::default();
    }

    /// Counted until it has run, or been dropped without running.
    pub(super) fn track(task: Task) -> Task {
        struct Finished(Arc<AtomicUsize>);
        impl Drop for Finished {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }
        let unfinished = UNFINISHED.with(Arc::clone);
        unfinished.fetch_add(1, Ordering::SeqCst);
        let finished = Finished(unfinished);
        Box::new(move || {
            let _finished = finished;
            task();
        })
    }

    /// Whether every command pool task submitted from this thread has finished.
    pub(crate) fn finished() -> bool {
        UNFINISHED.with(|n| n.load(Ordering::SeqCst) == 0)
    }
}

/// Sets the number of command pool seats (at least one). Running workers above
/// a lowered limit finish their current task first.
pub fn set_command_concurrency(size: usize) {
    command_pool().max.store(size.max(1), Ordering::Relaxed);
}

/// The number of command pool seats.
pub fn command_concurrency() -> usize {
    command_pool().max.load(Ordering::Relaxed)
}

/// Runs `call`, a call that may wait for a long time (an RPC, a broker
/// request), with the current command pool seat given up meanwhile, so queued
/// commands of other sessions start without waiting for it (see the module
/// docs). On any other thread (or nested in another `blocking` call) it just
/// runs `call`.
pub fn blocking<R>(call: impl FnOnce() -> R) -> R {
    /// Takes the seat back when the call returns (or panics: the worker loop
    /// catches panics and must find its seat).
    struct Retake(&'static Pool);
    impl Drop for Retake {
        fn drop(&mut self) {
            WORKER_OF.with(|w| w.set(Some(self.0)));
            let mut state = lock(self.0);
            state.blocked -= 1;
            state.workers += 1;
            if state.workers > self.0.max.load(Ordering::Relaxed) {
                OVER_LIMIT.with(|o| o.set(true));
            }
        }
    }

    // Only the command pool gives seats up (the task pool's workers keep theirs).
    let pool = WORKER_OF.with(Cell::get).filter(|p| p.bounded() && p.max_blocked > 0);
    let _retake = pool.filter(|p| release_seat(p)).map(|p| {
        // Without a seat until the call returns (a nested call has none to give up).
        WORKER_OF.with(|w| w.set(None));
        Retake(p)
    });
    call()
}

/// [`blocking`] as a [`cabby_core::utils::blocking::WaitHook`].
fn give_seat_up(wait: &mut dyn FnMut()) {
    blocking(wait);
}

/// Whether the current command pool task should hand the rest of its work back
/// to the queue: the pool was over its seat limit when the thread came back
/// from a [`blocking`] call (its seat had been taken over). Reading clears it.
pub(super) fn should_yield() -> bool {
    OVER_LIMIT.with(|o| o.replace(false))
}

/// Gives the current worker's seat up and lets a queued task have it. `false`
/// when the seat is kept (too many blocked threads already).
fn release_seat(pool: &'static Pool) -> bool {
    let mut state = lock(pool);
    if state.blocked >= pool.max_blocked {
        return false;
    }
    state.workers -= 1;
    state.blocked += 1;
    dispatch(pool, state);
    true
}

fn submit(pool: &'static Pool, task: Task) {
    let mut state = lock(pool);
    state.tasks.push_back(task);
    dispatch(pool, state);
}

/// What [`dispatch`] does for the queued tasks once the lock is released.
enum Dispatch {
    /// Nothing: no task is queued, the workers woken before come for them,
    /// or every seat is taken (the tasks wait their turn).
    Nothing,
    /// Send the worker woken for them its wakeup.
    Wake(Wakeup),
    /// Start the new worker counted in `State::workers`.
    Spawn,
}

/// Decides, under the lock, how the queued tasks get a worker: the workers
/// woken for them and idle workers first, a new worker when there are more
/// tasks than those and a seat is free.
fn plan(pool: &Pool, state: &mut State) -> Dispatch {
    let queued = state.tasks.len();
    if queued == 0 {
        return Dispatch::Nothing;
    }
    match state.idle.wake_for(queued) {
        Wake::Covered => Dispatch::Nothing,
        Wake::Woken(wakeup) => Dispatch::Wake(wakeup),
        Wake::NoneIdle if state.workers >= pool.max.load(Ordering::Relaxed) => Dispatch::Nothing,
        Wake::NoneIdle => {
            state.workers += 1;
            Dispatch::Spawn
        }
    }
}

/// Hands queued tasks to a worker ([`plan`]), waking or starting it once the
/// lock is released.
fn dispatch(pool: &'static Pool, mut state: MutexGuard<'_, State>) {
    match plan(pool, &mut state) {
        Dispatch::Nothing => {}
        Dispatch::Wake(wakeup) => unlock_and_send(state, [wakeup]),
        Dispatch::Spawn => {
            drop(state);
            let spawned = std::thread::Builder::new().name(pool.name.into()).spawn(move || worker(pool));
            if spawned.is_err() {
                // Out of threads: the existing workers (if any) take the task later.
                lock(pool).workers -= 1;
            }
        }
    }
}

fn worker(pool: &'static Pool) {
    WORKER_OF.with(|w| w.set(Some(pool)));
    if pool.max_blocked > 0 {
        // Every wait on the network (a broker, a pub/sub publish, a full hub
        // gate) gives the seat up, as the controller's RPC calls do.
        cabby_core::utils::blocking::set_thread_hook(Some(give_seat_up));
    }
    loop {
        let task = {
            let mut state = lock(pool);
            loop {
                if state.workers > pool.max.load(Ordering::Relaxed) {
                    state.workers -= 1;
                    // This worker may have been woken for a queued task: hand
                    // the wakeup on to another idle worker (unless the workers
                    // woken already come for the queued tasks), start a worker
                    // if the seats were raised meanwhile, or the task waits
                    // for a busy one.
                    dispatch(pool, state);
                    return;
                }
                if let Some(task) = state.tasks.pop_front() {
                    break task;
                }
                let woken;
                (state, woken) = IdleWorkers::wait(&pool.state, state, |s| &mut s.idle, pool.idle_timeout);
                if !woken && state.tasks.is_empty() {
                    state.workers -= 1;
                    return;
                }
            }
        };
        OVER_LIMIT.with(|o| o.set(false));
        // A panicking task must not take the worker with it (as the hub's pool).
        let _ = catch_unwind(AssertUnwindSafe(task));
    }
}

/// A command pool of its own for a test, with `seats` seats.
#[cfg(test)]
pub(super) struct TestPool(&'static Pool);

#[cfg(test)]
impl TestPool {
    pub(super) fn new(name: &'static str, seats: usize) -> Self {
        Self(Box::leak(Box::new(Pool::new(name, seats, MAX_BLOCKED))))
    }

    pub(super) fn execute(&self, task: Task) {
        submit(self.0, task);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Barrier, mpsc};
    use std::time::Instant;

    fn bounded_pool(name: &'static str, max: usize) -> &'static Pool {
        TestPool::new(name, max).0
    }

    fn leaked(pool: Pool) -> &'static Pool {
        Box::leak(Box::new(pool))
    }

    /// Runs `n` tasks at the same time on `pool`, so it has `n` workers, idle
    /// once this returns.
    fn burst(pool: &'static Pool, n: usize) {
        let all = Arc::new(Barrier::new(n + 1));
        for _ in 0..n {
            let all = all.clone();
            submit(
                pool,
                Box::new(move || {
                    all.wait();
                }),
            );
        }
        all.wait();
    }

    /// After a burst, a steady trickle of tasks (one every 10 ms, more often
    /// than the idle timeout) runs on the worker that went idle last, and the
    /// other workers reach their idle timeout and exit. Before, idle workers
    /// took turns, so none stayed idle long enough to exit while tasks kept
    /// coming. Pinned on pools of the task pool's and the command pool's shape.
    #[test]
    fn idle_workers_exit_after_a_burst_while_tasks_keep_coming() {
        const BURST: usize = 16;
        const IDLE: Duration = Duration::from_millis(300);
        let shapes = [
            ("test-shrink-task", TASK_POOL_MAX_WORKERS, 0),
            ("test-shrink-command", DEFAULT_COMMAND_CONCURRENCY, MAX_BLOCKED),
        ];
        for (name, max, max_blocked) in shapes {
            let pool = leaked(Pool { idle_timeout: IDLE, ..Pool::new(name, max, max_blocked) });
            burst(pool, BURST);
            assert_eq!(BURST, lock(pool).workers, "{name}: one worker per task of the burst");
            let deadline = Instant::now() + IDLE * 10;
            let (tx, rx) = mpsc::channel();
            loop {
                let tx = tx.clone();
                submit(pool, Box::new(move || tx.send(()).unwrap()));
                rx.recv_timeout(Duration::from_secs(5)).expect("the task runs");
                let workers = lock(pool).workers;
                if workers <= 2 {
                    break;
                }
                assert!(Instant::now() < deadline, "{name}: {workers} workers left {:?} after the burst", IDLE * 10);
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    }

    /// A task submitted while the worker woken for an earlier one has not
    /// had the lock yet, that earlier task taken by a busy worker, is left to
    /// the woken worker: the other idle worker stays idle and no worker
    /// starts. Before, the task woke the other idle worker (or, with none
    /// left, started one). Pinned on pools of the task pool's and the command
    /// pool's shape.
    #[test]
    fn a_task_submitted_while_a_woken_worker_comes_wakes_no_other() {
        let shapes = [("test-woken-task", TASK_POOL_MAX_WORKERS, 0), ("test-woken-command", 4, MAX_BLOCKED)];
        for (name, max, max_blocked) in shapes {
            let pool = leaked(Pool::new(name, max, max_blocked));
            burst(pool, 2);
            let deadline = Instant::now() + Duration::from_secs(5);
            let mut state = loop {
                let state = lock(pool);
                if state.idle.len() == 2 {
                    break state;
                }
                drop(state);
                assert!(Instant::now() < deadline, "{name}: two idle workers");
                std::thread::yield_now();
            };
            state.tasks.push_back(Box::new(|| {}));
            let Dispatch::Wake(first) = plan(pool, &mut state) else {
                panic!("{name}: an idle worker is woken for the first task");
            };
            // A busy worker takes the first task.
            drop(state.tasks.pop_front());
            let (tx, rx) = mpsc::channel();
            state.tasks.push_back(Box::new(move || tx.send(()).unwrap()));
            assert!(matches!(plan(pool, &mut state), Dispatch::Nothing), "{name}: left to the woken worker");
            assert_eq!((2, 1), (state.workers, state.idle.len()), "{name}: (workers, idle workers)");
            unlock_and_send(state, [first]);
            rx.recv_timeout(Duration::from_secs(5)).expect("the second task runs");
        }
    }

    /// Measures how many workers bursts of short tasks on busy cores start
    /// on a pool of the command pool's shape (not a check: the numbers depend
    /// on the machine). Run it with
    /// `cargo test -p cabby-server --lib node::tasks::tests::bursts_on_busy_cores -- --ignored --nocapture`.
    #[test]
    #[ignore = "a measurement, run by hand"]
    fn bursts_on_busy_cores() {
        cabby_core::utils::contention::print_median_on_busy_cores(|| {
            let pool = leaked(Pool::new("test-busy-cores", DEFAULT_COMMAND_CONCURRENCY, MAX_BLOCKED));
            cabby_core::utils::contention::bursts(|task| submit(pool, task));
            let workers = lock(pool).workers;
            // No seat left: the idle workers retire once woken.
            pool.max.store(0, Ordering::Relaxed);
            let mut state = lock(pool);
            let wakeups = state.idle.wake_all();
            unlock_and_send(state, wakeups);
            workers
        });
    }

    /// Tasks submitted from several threads at once to a pool with idle
    /// workers each run once, on no more workers than its seats.
    #[test]
    fn tasks_submitted_at_once_to_idle_workers_each_run_once() {
        const SEATS: usize = 8;
        const THREADS: usize = 4;
        const TASKS: usize = 500;
        let pool = leaked(Pool::new("test-wakeups", SEATS, MAX_BLOCKED));
        burst(pool, SEATS);
        let (tx, rx) = mpsc::channel();
        let submitters: Vec<_> = (0..THREADS)
            .map(|t| {
                let tx = tx.clone();
                std::thread::spawn(move || {
                    for i in 0..TASKS {
                        let tx = tx.clone();
                        submit(pool, Box::new(move || tx.send(t * TASKS + i).unwrap()));
                    }
                })
            })
            .collect();
        for submitter in submitters {
            submitter.join().expect("no panic");
        }
        let mut ran: Vec<usize> =
            (0..THREADS * TASKS).map(|_| rx.recv_timeout(Duration::from_secs(5)).expect("every task runs")).collect();
        ran.sort_unstable();
        assert!(ran.iter().copied().eq(0..THREADS * TASKS), "each task ran once");
        assert!(lock(pool).workers <= SEATS);
    }

    #[test]
    fn a_blocked_task_does_not_delay_the_next_one() {
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let (done_tx, done_rx) = mpsc::channel();
        spawn(Box::new(move || {
            let _ = release_rx.recv();
        }));
        spawn(Box::new(move || done_tx.send(()).unwrap()));
        assert!(done_rx.recv_timeout(Duration::from_secs(5)).is_ok());
        release_tx.send(()).unwrap();
    }

    /// The task pool is bounded: a burst of tasks that all wait, five times
    /// the cap, runs on at most the cap's threads; the rest queue and run once
    /// workers are free, each task once. Pinned on a pool of the task pool's
    /// shape with a small cap, so the test starts few threads.
    #[test]
    fn a_burst_of_waiting_tasks_runs_on_at_most_the_cap() {
        const CAP: usize = 16;
        const TASKS: usize = CAP * 5;
        assert_eq!(TASK_POOL_MAX_WORKERS, task_pool().max.load(Ordering::Relaxed));
        assert_eq!(0, task_pool().max_blocked, "task pool workers never give their thread up");
        let pool = leaked(Pool::new("test-task-cap", CAP, 0));
        let running = std::sync::Arc::new(AtomicUsize::new(0));
        let peak = std::sync::Arc::new(AtomicUsize::new(0));
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let release_rx = std::sync::Arc::new(Mutex::new(release_rx));
        let (done_tx, done_rx) = mpsc::channel();
        for i in 0..TASKS {
            let (running, peak, rx, tx) = (running.clone(), peak.clone(), release_rx.clone(), done_tx.clone());
            submit(
                pool,
                Box::new(move || {
                    let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(now, Ordering::SeqCst);
                    let _ = rx.lock().unwrap().recv_timeout(Duration::from_secs(10));
                    running.fetch_sub(1, Ordering::SeqCst);
                    tx.send(i).unwrap();
                }),
            );
        }
        let (workers, queued) = {
            let s = lock(pool);
            (s.workers, s.tasks.len())
        };
        assert_eq!(CAP, workers, "no more threads than the cap");
        assert!(queued >= TASKS - CAP, "{queued} queued");
        for _ in 0..TASKS {
            release_tx.send(()).unwrap();
        }
        let mut done: Vec<usize> = (0..TASKS).map(|_| done_rx.recv_timeout(Duration::from_secs(10)).unwrap()).collect();
        done.sort_unstable();
        assert!(done.iter().copied().eq(0..TASKS), "each task ran once");
        assert!(peak.load(Ordering::SeqCst) <= CAP, "{} ran at once", peak.load(Ordering::SeqCst));
        assert!(lock(pool).workers <= CAP);
    }

    #[test]
    fn commands_run_in_order_on_a_bounded_pool() {
        let pool = bounded_pool("test-bounded", 2);
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let release_rx = std::sync::Arc::new(Mutex::new(release_rx));
        let (done_tx, done_rx) = mpsc::channel();
        for i in 0..6 {
            let (rx, tx) = (release_rx.clone(), done_tx.clone());
            submit(
                pool,
                Box::new(move || {
                    let _ = rx.lock().unwrap().recv();
                    tx.send(i).unwrap();
                }),
            );
        }
        assert_eq!(2, lock(pool).workers, "no more workers than the limit");
        for _ in 0..6 {
            release_tx.send(()).unwrap();
        }
        let mut done: Vec<i32> = (0..6).map(|_| done_rx.recv_timeout(Duration::from_secs(5)).unwrap()).collect();
        done.sort_unstable();
        assert_eq!(vec![0, 1, 2, 3, 4, 5], done);
    }

    /// H4 (review 2026-11): tasks blocked in a controller call do not hold the
    /// seats other tasks need.
    #[test]
    fn tasks_blocked_in_a_call_give_their_seat_up() {
        let pool = bounded_pool("test-blocking", 1);
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let release_rx = std::sync::Arc::new(Mutex::new(release_rx));
        let (done_tx, done_rx) = mpsc::channel();
        // Five tasks block "in RPC", one after another on the single seat (a
        // nested blocking call has no seat to give up).
        for _ in 0..5 {
            let rx = release_rx.clone();
            submit(
                pool,
                Box::new(move || {
                    blocking(|| {
                        blocking(|| {
                            let _ = rx.lock().unwrap().recv();
                        })
                    });
                }),
            );
        }
        // A task that needs no RPC still starts.
        let tx = done_tx.clone();
        submit(pool, Box::new(move || tx.send(should_yield()).unwrap()));
        assert_eq!(Ok(false), done_rx.recv_timeout(Duration::from_secs(5)));

        // The blocked tasks come back: the pool shrinks to its seat limit again.
        for _ in 0..5 {
            release_tx.send(()).unwrap();
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            let (workers, blocked) = {
                let s = lock(pool);
                (s.workers, s.blocked)
            };
            if blocked == 0 && workers <= 1 {
                break;
            }
            assert!(std::time::Instant::now() < deadline, "{workers} workers, {blocked} blocked");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// D-036: past the cap, a blocked task keeps its seat, and queued tasks wait
    /// for it as on a plain bounded pool.
    #[test]
    fn deviation_d036_blocked_tasks_past_the_cap_keep_their_seat() {
        let pool = leaked(Pool::new("test-blocked-cap", 1, 1));
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let release_rx = std::sync::Arc::new(Mutex::new(release_rx));
        let (done_tx, done_rx) = mpsc::channel();
        for _ in 0..2 {
            let rx = release_rx.clone();
            submit(
                pool,
                Box::new(move || {
                    blocking(|| {
                        let _ = rx.lock().unwrap().recv();
                    });
                }),
            );
        }
        let tx = done_tx.clone();
        submit(pool, Box::new(move || tx.send(()).unwrap()));
        // One blocked task gave its seat up; the second kept it: the third waits.
        assert!(done_rx.recv_timeout(Duration::from_millis(300)).is_err(), "ran past the cap");
        assert_eq!((1, 1), {
            let s = lock(pool);
            (s.workers, s.blocked)
        });
        release_tx.send(()).unwrap();
        release_tx.send(()).unwrap();
        assert!(done_rx.recv_timeout(Duration::from_secs(5)).is_ok());
    }

    /// A worker woken for a task while the pool is over its seat limit (a
    /// thread came back from a blocking call) retires; the task goes to another
    /// idle worker. Before, the retiring worker took the wakeup with it: the
    /// task waited for a busy worker to finish, or for an idle worker's
    /// 30 s timeout.
    #[test]
    fn a_task_is_run_when_the_worker_woken_for_it_retires() {
        let pool = bounded_pool("test-retire", 2);
        let (back_tx, back) = mpsc::channel::<()>();
        let (unblock, unblocked) = mpsc::channel::<()>();
        let (finish, finished) = mpsc::channel::<()>();

        // A command blocked in a call (its seat given up), which then keeps
        // working on its seat after the call returned.
        submit(
            pool,
            Box::new(move || {
                blocking(|| {
                    let _ = unblocked.recv();
                });
                back_tx.send(()).unwrap();
                let _ = finished.recv();
            }),
        );
        // Two commands that run at the same time start two more workers, which
        // then wait idle.
        let both = std::sync::Arc::new(std::sync::Barrier::new(2));
        for _ in 0..2 {
            let both = both.clone();
            submit(
                pool,
                Box::new(move || {
                    both.wait();
                }),
            );
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            let (idle, workers) = {
                let s = lock(pool);
                (s.idle.len(), s.workers)
            };
            if (idle, workers) == (2, 2) {
                break;
            }
            assert!(std::time::Instant::now() < deadline, "two idle workers: {idle} idle, {workers} workers");
            std::thread::yield_now();
        }

        // The call returns: three threads hold seats for two.
        unblock.send(()).unwrap();
        back.recv_timeout(Duration::from_secs(5)).expect("the call returned");
        assert_eq!(3, lock(pool).workers);

        let (done_tx, done) = mpsc::channel();
        submit(pool, Box::new(move || done_tx.send(()).unwrap()));
        assert_eq!(Ok(()), done.recv_timeout(Duration::from_secs(5)), "the task ran while the command still works");
        finish.send(()).unwrap();
    }

    #[test]
    fn blocking_outside_a_command_worker_just_runs_the_call() {
        assert_eq!(7, blocking(|| 7));
        assert!(!should_yield());
    }

    /// D-036: a command waiting for a broker over the network (the Redis
    /// broker's wait for an operation, the NATS client's wait for a request)
    /// gives its seat up as an RPC call does.
    #[test]
    fn deviation_d036_a_command_waiting_for_a_broker_gives_its_seat_up() {
        let waits: [(&str, Task); 2] = [
            (
                "Redis",
                Box::new(|| {
                    let _ = crate::redis::connect::wait_on(Duration::from_secs(3), std::future::pending::<()>());
                }),
            ),
            ("NATS", Box::new(|| cabby_core::nats::client::block_on(tokio::time::sleep(Duration::from_secs(3))))),
        ];
        for (broker, wait) in waits {
            let pool = TestPool::new("test-broker-wait", 1);
            pool.execute(wait);
            let (tx, rx) = mpsc::channel();
            pool.execute(Box::new(move || tx.send(()).unwrap()));
            assert_eq!(Ok(()), rx.recv_timeout(Duration::from_secs(1)), "a command waited for {broker}");
        }
    }
}
