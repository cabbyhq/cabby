//! Worker pool (upstream `utils.GoPool`).
//!
//! # Design
//!
//! Upstream bounds the number of goroutines running scheduled tasks with a semaphore
//! channel (`size` slots) and buffers tasks for busy workers in a channel of
//! `size / 2` slots; `size / 5` workers (at most 1024) are started eagerly.
//! `Schedule` picks at random between handing the task to the buffer and spawning
//! a worker, and blocks while both are full.
//!
//! Cabby's pool runs at most `size` workers and buffers at most `size / 2` tasks, and
//! its `schedule` waits while both are full; it keeps one mutex-guarded state and three
//! condition variables:
//!
//! * Workers start **on demand** and an idle worker exits after [`WORKER_IDLE_TIMEOUT`].
//!   Upstream starts `size / 5` goroutines eagerly, which costs nothing in Go; as OS
//!   threads that would be dozens of idle threads per pool (51 for the hub's
//!   remote-commands pool), so Cabby keeps only the workers recent load needed.
//! * Workers are **OS threads**, not Tokio tasks. Scheduled tasks are synchronous
//!   closures that may block (for example a session disconnect that waits for its
//!   writer), and running them on dedicated threads keeps them off the async runtime's
//!   worker threads. The pool is `Send + Sync`; the hub can share it behind an `Arc`.
//! * Dispatch is deterministic and FIFO: an idle worker gets the task first; otherwise
//!   a new worker is spawned while fewer than `size` exist; otherwise the task is
//!   buffered while the buffer has room; otherwise [`GoPool::schedule`] blocks.
//!   Upstream may buffer a task behind busy workers while spawn slots are free;
//!   Cabby never does, so a burst starts parallel workers sooner.
//! * A schedule wakes the worker that went idle last ([`IdleWorkers`]), and nothing is
//!   signalled when no one waits. The other idle workers stay idle, so after a burst
//!   they reach their idle timeout and exit while tasks keep coming. A worker woken for
//!   a task counts until it runs: a schedule meanwhile wakes or starts another only
//!   when the queued tasks outnumber the woken workers. Wakeups and thread spawns
//!   happen outside the lock.
//! * After [`WORKER_RESPAWN_THRESHOLD`] tasks a worker hands over to a fresh thread
//!   (new [`WorkerId`]) and exits, like upstream's goroutine restart; this releases
//!   whatever per-thread state the tasks accumulated.
//! * A worker thread the system cannot start (no thread to give) is logged. A new
//!   worker's slot is given back, and its task stays queued for a running worker or
//!   the one a later task starts; a worker due for replacement keeps working. The
//!   queue holds the tasks of workers still starting and up to `size / 2` more:
//!   past that, a schedule tries a worker for the queued tasks first and keeps its
//!   own task, so the pool refuses it or blocks as when saturated, and a blocked
//!   scheduler tries again every [`SPAWN_RETRY`] while no worker can start.
//!   [`GoPool::ensure_worker`] starts a worker for tasks left without one,
//!   [`SPAWN_RETRY`] after the last failed start.
//! * [`GoPool::schedule`] blocks the calling thread while the pool is saturated, so a
//!   caller that schedules faster than the tasks run slows down. On an async runtime's
//!   worker it waits through [`blocking::wait`], so the runtime's other tasks move to
//!   another thread meanwhile; [`GoPool::try_schedule`] never blocks.
//! * A panicking task is caught and its worker keeps going (a Go panic would end the
//!   process). Dropping the pool lets workers finish the buffered tasks, then exit.

use std::cell::Cell;
use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant};

use super::{IdleWorkers, Wake, Wakeup, blocking, unlock_and_send};
use crate::log_error;
use crate::logger::Logger;

/// Tasks a worker runs before it is replaced by a fresh one (upstream
/// `workerRespawnThreshold`).
pub const WORKER_RESPAWN_THRESHOLD: usize = 1 << 16;

/// How long a parked worker waits for a task before it exits.
pub const WORKER_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

/// How often a scheduler blocked while no worker thread can be started tries
/// to start one.
pub const SPAWN_RETRY: Duration = Duration::from_millis(100);

/// Identity of a pool worker (upstream tests compare goroutine IDs).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct WorkerId(pub u64);

pub type Task = Box<dyn FnOnce() + Send + 'static>;

/// Returned by [`GoPool::schedule_timeout`] (upstream `ErrScheduleTimeout`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("schedule error: timed out")]
pub struct ScheduleTimeoutError;

/// Name and size of a live pool (upstream `AllPools()` entries).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PoolInfo {
    pub name: String,
    pub size: usize,
}

static NEXT_WORKER_ID: AtomicU64 = AtomicU64::new(1);
static POOLS: Mutex<Vec<Weak<Shared>>> = Mutex::new(Vec::new());

thread_local! {
    static CURRENT_WORKER: Cell<Option<WorkerId>> = const { Cell::new(None) };
}

/// The pools that are still alive, in creation order (upstream `AllPools`).
pub fn all_pools() -> Vec<PoolInfo> {
    let mut pools = lock(&POOLS);
    pools.retain(|p| p.strong_count() > 0);
    pools
        .iter()
        .filter_map(Weak::upgrade)
        .filter(|p| !lock(&p.state).closed)
        .map(|p| PoolInfo { name: p.name.clone(), size: p.size })
        .collect()
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    // Tasks never run under the lock, so poisoning cannot leave the state inconsistent.
    m.lock().unwrap_or_else(|e| e.into_inner())
}

struct State {
    /// Tasks waiting for a worker.
    queue: VecDeque<Task>,
    /// Live workers (bounded by `size`), the ones still starting included.
    workers: usize,
    /// Worker starts under way.
    starting: usize,
    /// When a worker start last failed.
    failed_start: Option<Instant>,
    /// Workers waiting for a task.
    idle: IdleWorkers,
    /// Schedulers blocked on a saturated pool.
    blocked: usize,
    /// The pool was dropped: workers drain the queue and exit.
    closed: bool,
}

impl State {
    /// Whether a running worker takes the queued tasks, or none are queued.
    fn runs_queue(&self) -> bool {
        self.workers > self.starting || self.queue.is_empty()
    }

    /// When a worker start may be tried again: [`SPAWN_RETRY`] after the
    /// last failed start, or `now`.
    fn retry_at(&self, now: Instant) -> Instant {
        self.failed_start.map_or(now, |at| at + SPAWN_RETRY)
    }

    /// Counts a worker about to be started with [`start_worker`].
    fn count_start(&mut self) {
        self.workers += 1;
        self.starting += 1;
    }
}

struct Shared {
    name: String,
    size: usize,
    queue_cap: usize,
    idle_timeout: Duration,
    state: Mutex<State>,
    /// Blocked schedulers wait here.
    space: Condvar,
    /// [`GoPool::ensure_worker`] waits here for a worker start under way.
    start_ended: Condvar,
    /// Thread starts that fail, as the system's do when it has no thread to
    /// give (tests set it).
    #[cfg(any(test, feature = "test-support"))]
    failing_spawns: std::sync::atomic::AtomicUsize,
    /// Holds the next thread start until the test passes it twice: once to
    /// know the start is under way, once to let it go on (tests set it).
    #[cfg(test)]
    held_spawn: Mutex<Option<Arc<std::sync::Barrier>>>,
}

impl Shared {
    /// Starts a thread running `f`.
    fn spawn(&self, name: String, f: impl FnOnce() + Send + 'static) -> std::io::Result<()> {
        #[cfg(test)]
        {
            let held = lock(&self.held_spawn).take();
            if let Some(held) = held {
                held.wait();
                held.wait();
            }
        }
        #[cfg(any(test, feature = "test-support"))]
        if self.failing_spawns.try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1)).is_ok() {
            return Err(std::io::ErrorKind::WouldBlock.into());
        }
        std::thread::Builder::new().name(name).spawn(f).map(drop)
    }

    /// Called by a scheduler that gives up after its own worker failed to
    /// start: one scheduler waiting for room tries in its place. One that
    /// found the pool full while that start held the last worker slot would
    /// otherwise wait with no worker left to wake it.
    fn give_up_after_failed_start(&self) {
        self.space.notify_one();
    }
}

/// A bounded pool of reusable workers (upstream `utils.GoPool`). See the module docs.
pub struct GoPool {
    shared: Arc<Shared>,
}

/// What a scheduling attempt did with the task.
enum Placement {
    /// Queued: [`finish`](Placed::finish) it once the lock is released.
    Placed(Placed),
    /// Not queued: the queue is full of tasks whose workers could not start.
    /// A new worker is counted for them: start it, then place the task again.
    SpawnFirst(Task),
    Full(Task),
}

/// A task queued by [`GoPool::place`], and what is left to do once the lock
/// is released.
enum Placed {
    /// Nothing: a worker woken before comes for it, or it is buffered for a
    /// busy worker.
    Queued,
    /// Send the worker woken for it its wakeup.
    Woken(Wakeup),
    /// Start the new worker counted in `State::workers` for it.
    Spawn,
}

impl Placed {
    /// Releases the lock, then wakes or starts the worker for the task.
    fn finish(self, shared: &Arc<Shared>, st: MutexGuard<'_, State>) {
        match self {
            Placed::Queued => drop(st),
            Placed::Woken(wakeup) => unlock_and_send(st, [wakeup]),
            Placed::Spawn => {
                drop(st);
                start_new_worker(shared);
            }
        }
    }
}

impl GoPool {
    /// Creates a pool with up to `size` workers (at least one) that buffers up to
    /// `size / 2` tasks (at least one), like upstream `NewGoPool`. No worker is
    /// started until a task is scheduled (see the module docs).
    pub fn new(name: &str, size: usize) -> Self {
        Self::with_idle_timeout(name, size, WORKER_IDLE_TIMEOUT)
    }

    /// Like [`new`](Self::new), with a custom [`WORKER_IDLE_TIMEOUT`].
    pub fn with_idle_timeout(name: &str, size: usize, idle_timeout: Duration) -> Self {
        let size = size.max(1);
        let queue_cap = (size / 2).max(1);

        let shared = Arc::new(Shared {
            name: name.to_owned(),
            size,
            queue_cap,
            idle_timeout,
            state: Mutex::new(State {
                queue: VecDeque::with_capacity(queue_cap),
                workers: 0,
                starting: 0,
                failed_start: None,
                idle: IdleWorkers::default(),
                blocked: 0,
                closed: false,
            }),
            space: Condvar::new(),
            start_ended: Condvar::new(),
            #[cfg(any(test, feature = "test-support"))]
            failing_spawns: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            held_spawn: Mutex::new(None),
        });

        lock(&POOLS).push(Arc::downgrade(&shared));

        GoPool { shared }
    }

    pub fn name(&self) -> String {
        self.shared.name.clone()
    }

    pub fn size(&self) -> usize {
        self.shared.size
    }

    /// Makes sure that queued tasks have a worker to run them: when every
    /// worker start failed and none is left, starts one, [`SPAWN_RETRY`]
    /// after the last failed start, and again after each failure until
    /// `within` has passed (waiting through [`blocking::wait`]). A start
    /// under way is waited for. Whether the pool has a worker or nothing
    /// queued.
    pub fn ensure_worker(&self, within: Duration) -> bool {
        {
            let st = lock(&self.shared.state);
            if st.runs_queue() {
                return true;
            }
            // Nothing to start now and no time to wait: the thread is not
            // handed over to the runtime for nothing.
            if within.is_zero() {
                let now = Instant::now();
                if st.starting > 0 || st.retry_at(now) > now {
                    return false;
                }
            }
        }
        let deadline = Instant::now() + within;
        blocking::wait(|| self.ensure_worker_until(deadline))
    }

    /// [`ensure_worker`](Self::ensure_worker): starts a worker whenever a
    /// retry is due, waits for a start under way until `deadline`, and for a
    /// retry only if it is due by `deadline`.
    fn ensure_worker_until(&self, deadline: Instant) -> bool {
        let mut failed = false;
        let mut st = lock(&self.shared.state);
        loop {
            if st.runs_queue() {
                return true;
            }
            let now = Instant::now();
            let retry_at = st.retry_at(now);
            if st.starting == 0 && retry_at <= now {
                st.count_start();
                drop(st);
                if start_worker(&self.shared) {
                    return true;
                }
                failed = true;
                st = lock(&self.shared.state);
                continue;
            }
            // Wait for the end of the start under way, or for the retry.
            let until = if st.starting > 0 { deadline } else { retry_at };
            if until <= now || until > deadline {
                drop(st);
                if failed {
                    self.shared.give_up_after_failed_start();
                }
                return false;
            }
            st = self.shared.start_ended.wait_timeout(st, until - now).unwrap_or_else(|e| e.into_inner()).0;
        }
    }

    /// Whether a worker start failed within the last `window`.
    pub fn start_failed_within(&self, window: Duration) -> bool {
        lock(&self.shared.state).failed_start.is_some_and(|at| at.elapsed() < window)
    }

    /// Makes the next `n` thread starts fail (tests of callers).
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn fail_spawns(&self, n: usize) {
        self.shared.failing_spawns.store(n, Ordering::SeqCst);
    }

    /// Schedules a task on the pool's workers, blocking while the pool is
    /// saturated, without holding a thread an async runtime needs for its
    /// other tasks ([`blocking::wait`]).
    pub fn schedule(&self, task: Task) {
        if let Err(task) = self.try_schedule(task) {
            let _ = blocking::wait(|| self.schedule_until(None, task));
        }
    }

    /// Like [`schedule`](Self::schedule), but gives up after `timeout` (upstream
    /// `ScheduleTimeout`). The task is dropped on timeout.
    pub fn schedule_timeout(&self, timeout: Duration, task: Task) -> Result<(), ScheduleTimeoutError> {
        let deadline = Instant::now() + timeout;
        match self.try_schedule(task) {
            Ok(()) => Ok(()),
            Err(task) => blocking::wait(|| self.schedule_until(Some(deadline), task)),
        }
    }

    /// Schedules `task`, waiting while the pool is saturated (until `deadline`, if any).
    fn schedule_until(&self, deadline: Option<Instant>, mut task: Task) -> Result<(), ScheduleTimeoutError> {
        let mut st = lock(&self.shared.state);
        loop {
            // The longest wait for room: a worker that could not be started
            // is tried again after `SPAWN_RETRY`.
            let retry = match self.place(&mut st, task) {
                Placement::Placed(placed) => {
                    placed.finish(&self.shared, st);
                    return Ok(());
                }
                Placement::SpawnFirst(t) => {
                    task = t;
                    drop(st);
                    let started = start_worker(&self.shared);
                    st = lock(&self.shared.state);
                    if started {
                        continue;
                    }
                    Some(SPAWN_RETRY)
                }
                Placement::Full(t) => {
                    task = t;
                    None
                }
            };
            let wait = match deadline {
                Some(deadline) => {
                    let now = Instant::now();
                    if now >= deadline {
                        if retry.is_some() {
                            self.shared.give_up_after_failed_start();
                        }
                        return Err(ScheduleTimeoutError);
                    }
                    Some(retry.map_or(deadline - now, |retry| retry.min(deadline - now)))
                }
                None => retry,
            };
            st.blocked += 1;
            st = match wait {
                None => self.shared.space.wait(st).unwrap_or_else(|e| e.into_inner()),
                Some(wait) => self.shared.space.wait_timeout(st, wait).unwrap_or_else(|e| e.into_inner()).0,
            };
            st.blocked -= 1;
        }
    }

    /// Schedules a task without blocking; gives the task back if the pool is saturated.
    pub fn try_schedule(&self, mut task: Task) -> Result<(), Task> {
        let mut st = lock(&self.shared.state);
        loop {
            match self.place(&mut st, task) {
                Placement::Placed(placed) => {
                    placed.finish(&self.shared, st);
                    return Ok(());
                }
                Placement::SpawnFirst(t) => {
                    drop(st);
                    if !start_worker(&self.shared) {
                        self.shared.give_up_after_failed_start();
                        return Err(t);
                    }
                    task = t;
                    st = lock(&self.shared.state);
                }
                Placement::Full(t) => return Err(t),
            }
        }
    }

    fn place(&self, st: &mut State, task: Task) -> Placement {
        let placed = match st.idle.wake_for(st.queue.len() + 1) {
            Wake::Covered => Some(Placed::Queued),
            Wake::Woken(wakeup) => Some(Placed::Woken(wakeup)),
            Wake::NoneIdle => None,
        };
        if let Some(placed) = placed {
            // A woken worker takes the task once the lock is released.
            st.queue.push_back(task);
            return Placement::Placed(placed);
        }
        if st.workers < self.shared.size {
            // Without failed starts, the queue holds at most the tasks of
            // the workers still starting while workers can be added (the
            // buffer fills only once they all run).
            let room = st.queue.len() < st.workers + self.shared.queue_cap;
            st.count_start();
            if !room {
                return Placement::SpawnFirst(task);
            }
            // Keep FIFO order: the new worker starts from the front of the
            // queue (and the task stays there if no worker can be started).
            st.queue.push_back(task);
            return Placement::Placed(Placed::Spawn);
        }
        if st.queue.len() < self.shared.queue_cap {
            st.queue.push_back(task);
            return Placement::Placed(Placed::Queued);
        }
        Placement::Full(task)
    }

    /// The worker executing the calling task (`None` outside pool workers). This is
    /// Cabby's equivalent of the goroutine ID upstream tests observe.
    pub fn current_worker_id() -> Option<WorkerId> {
        CURRENT_WORKER.with(Cell::get)
    }
}

impl Drop for GoPool {
    fn drop(&mut self) {
        let mut st = lock(&self.shared.state);
        st.closed = true;
        let wakeups = st.idle.wake_all();
        unlock_and_send(st, wakeups);
        self.shared.space.notify_all();
    }
}

impl std::fmt::Debug for GoPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GoPool").field("name", &self.shared.name).field("size", &self.shared.size).finish()
    }
}

/// Starts a worker counted by [`State::count_start`]; false when the system
/// has no thread to give: the slot is given back, and the queued tasks stay
/// queued for a running worker or one started later.
fn start_worker(shared: &Arc<Shared>) -> bool {
    let started = spawn_worker(shared);
    let mut st = lock(&shared.state);
    st.starting -= 1;
    if !started {
        st.workers -= 1;
        st.failed_start = Some(Instant::now());
    }
    drop(st);
    shared.start_ended.notify_all();
    started
}

/// [`start_worker`] for the worker of a task just queued. When it cannot
/// start, schedulers waiting for room are woken: one may start a worker in
/// its place (a scheduler whose own attempt failed does not wake the others,
/// which then try again only after [`SPAWN_RETRY`]; if it gives up, it wakes
/// one of them).
fn start_new_worker(shared: &Arc<Shared>) {
    if !start_worker(shared) {
        shared.space.notify_all();
    }
}

/// Starts a worker thread; false (and logged) when the system has no thread
/// to give.
fn spawn_worker(shared: &Arc<Shared>) -> bool {
    let id = WorkerId(NEXT_WORKER_ID.fetch_add(1, Ordering::Relaxed));
    let worker_shared = Arc::clone(shared);
    match shared.spawn(format!("pool-{}", id.0), move || worker(worker_shared, id)) {
        Ok(()) => true,
        Err(e) => {
            log_error!(Logger::default(), "failed to start a pool worker thread",
                "pool" => shared.name.as_str(), "error" => e.to_string());
            false
        }
    }
}

fn run(task: Task) {
    // A panicking task must not take the worker (and its pool slot) with it.
    let _ = catch_unwind(AssertUnwindSafe(task));
}

fn worker(shared: Arc<Shared>, id: WorkerId) {
    CURRENT_WORKER.with(|c| c.set(Some(id)));

    let mut counter = 0;
    loop {
        if counter >= WORKER_RESPAWN_THRESHOLD {
            // Hand the pool slot over to a fresh worker, or keep it when none
            // can be started.
            if spawn_worker(&shared) {
                return;
            }
            counter = 0;
        }

        let mut st = lock(&shared.state);
        let task = loop {
            if let Some(task) = st.queue.pop_front() {
                if st.blocked > 0 {
                    shared.space.notify_one();
                }
                break task;
            }
            if st.closed {
                st.workers -= 1;
                return;
            }
            let woken;
            (st, woken) = IdleWorkers::wait(&shared.state, st, |s| &mut s.idle, shared.idle_timeout);
            if !woken {
                // Nobody handed this worker a task: give the slot back and exit.
                st.workers -= 1;
                return;
            }
        };
        drop(st);

        run(task);
        counter += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use std::sync::mpsc;

    #[test]
    fn runs_every_task_with_bounded_parallelism() {
        let pool = GoPool::new("t", 4);
        let running = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let (tx, rx) = mpsc::channel();
        for _ in 0..200 {
            let (running, peak, tx) = (running.clone(), peak.clone(), tx.clone());
            pool.schedule(Box::new(move || {
                let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(now, Ordering::SeqCst);
                std::thread::sleep(Duration::from_micros(200));
                running.fetch_sub(1, Ordering::SeqCst);
                tx.send(()).unwrap();
            }));
        }
        for _ in 0..200 {
            rx.recv_timeout(Duration::from_secs(10)).unwrap();
        }
        assert!(peak.load(Ordering::SeqCst) <= 4);
        assert!(GoPool::current_worker_id().is_none());
    }

    #[test]
    fn schedule_timeout_and_try_schedule_report_saturation() {
        let pool = GoPool::new("t", 1);
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let (started_tx, started_rx) = mpsc::channel::<()>();
        pool.schedule(Box::new(move || {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        }));
        started_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        // One buffer slot.
        assert!(pool.try_schedule(Box::new(|| {})).is_ok());
        assert!(pool.try_schedule(Box::new(|| {})).is_err());
        let err = pool.schedule_timeout(Duration::from_millis(20), Box::new(|| {})).unwrap_err();
        assert_eq!("schedule error: timed out", err.to_string());
        release_tx.send(()).unwrap();
    }

    #[test]
    fn starts_workers_on_demand_and_retires_idle_ones() {
        let pool = GoPool::with_idle_timeout("t", 8, Duration::from_millis(100));
        assert_eq!(lock(&pool.shared.state).workers, 0);

        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let release_rx = Arc::new(Mutex::new(release_rx));
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        for _ in 0..4 {
            let (rx, tx) = (release_rx.clone(), done_tx.clone());
            pool.schedule(Box::new(move || {
                let _ = lock(&rx).recv();
                tx.send(()).unwrap();
            }));
        }
        assert_eq!(lock(&pool.shared.state).workers, 4);
        for _ in 0..4 {
            release_tx.send(()).unwrap();
            done_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        }

        let deadline = Instant::now() + Duration::from_secs(5);
        while lock(&pool.shared.state).workers > 0 {
            assert!(Instant::now() < deadline, "idle workers did not exit");
            std::thread::sleep(Duration::from_millis(20));
        }

        // A retired pool still runs new work.
        let (tx, rx) = std::sync::mpsc::channel();
        pool.schedule(Box::new(move || tx.send(()).unwrap()));
        rx.recv_timeout(Duration::from_secs(5)).unwrap();
    }

    /// Runs `n` tasks at the same time on `pool`, so it has `n` workers, idle
    /// once this returns.
    fn burst(pool: &GoPool, n: usize) {
        let all = Arc::new(std::sync::Barrier::new(n + 1));
        for _ in 0..n {
            let all = all.clone();
            pool.schedule(Box::new(move || {
                all.wait();
            }));
        }
        all.wait();
    }

    fn wait_for_workers(shared: &Shared, workers: usize, what: &str) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while lock(&shared.state).workers != workers {
            assert!(Instant::now() < deadline, "{what}: {} workers left", lock(&shared.state).workers);
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// After a burst, a steady trickle of tasks (one every 10 ms, more often
    /// than the idle timeout) runs on the worker that went idle last, and the
    /// other workers reach their idle timeout and exit. Before, idle workers
    /// took turns, so none stayed idle long enough to exit while tasks kept
    /// coming.
    #[test]
    fn idle_workers_exit_after_a_burst_while_tasks_keep_coming() {
        const BURST: usize = 16;
        const IDLE: Duration = Duration::from_millis(300);
        let pool = GoPool::with_idle_timeout("t", 64, IDLE);
        burst(&pool, BURST);
        assert_eq!(BURST, lock(&pool.shared.state).workers, "one worker per task of the burst");
        let deadline = Instant::now() + IDLE * 10;
        let (tx, rx) = mpsc::channel();
        loop {
            let tx = tx.clone();
            pool.schedule(Box::new(move || tx.send(()).unwrap()));
            rx.recv_timeout(Duration::from_secs(5)).expect("the task runs");
            let workers = lock(&pool.shared.state).workers;
            if workers <= 2 {
                break;
            }
            assert!(Instant::now() < deadline, "{workers} workers left {:?} after the burst", IDLE * 10);
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// A pool with `n` idle workers.
    fn idle_pool(n: usize) -> GoPool {
        let pool = GoPool::new("t", 4);
        burst(&pool, n);
        let deadline = Instant::now() + Duration::from_secs(5);
        while lock(&pool.shared.state).idle.len() < n {
            assert!(Instant::now() < deadline, "{n} idle workers");
            std::thread::yield_now();
        }
        pool
    }

    /// A task scheduled while the worker woken for an earlier one has not
    /// had the lock yet, that earlier task taken by a busy worker, is left to
    /// the woken worker: the other idle worker stays idle and no worker
    /// starts. Before, the task woke the other idle worker (or, with none
    /// left, started one).
    #[test]
    fn a_task_scheduled_while_a_woken_worker_comes_wakes_no_other() {
        let pool = idle_pool(2);
        let (tx, rx) = mpsc::channel();
        let mut st = lock(&pool.shared.state);
        let Placement::Placed(first @ Placed::Woken(_)) = pool.place(&mut st, Box::new(|| {})) else {
            panic!("an idle worker is woken for the first task");
        };
        // A busy worker takes the first task.
        drop(st.queue.pop_front());
        let second = pool.place(&mut st, Box::new(move || tx.send(()).unwrap()));
        assert!(matches!(second, Placement::Placed(Placed::Queued)), "left to the woken worker");
        assert_eq!((2, 1), (st.workers, st.idle.len()), "(workers, idle workers)");
        first.finish(&pool.shared, st);
        rx.recv_timeout(Duration::from_secs(5)).expect("the second task runs");
    }

    /// Measures how many workers bursts of short tasks on busy cores start
    /// (not a check: the numbers depend on the machine). Run it with
    /// `cargo test -p cabby-core --lib gopool::tests::bursts_on_busy_cores -- --ignored --nocapture`.
    #[test]
    #[ignore = "a measurement, run by hand"]
    fn bursts_on_busy_cores() {
        crate::utils::contention::print_median_on_busy_cores(|| {
            let pool = GoPool::new("t", 64);
            crate::utils::contention::bursts(|task| pool.schedule(task));
            lock(&pool.shared.state).workers
        });
    }

    /// Tasks scheduled from several threads at once on a pool with idle
    /// workers each run once.
    #[test]
    fn tasks_scheduled_at_once_on_idle_workers_each_run_once() {
        const THREADS: usize = 4;
        const TASKS: usize = 500;
        let pool = Arc::new(GoPool::new("t", 8));
        burst(&pool, 8);
        let (tx, rx) = mpsc::channel();
        let schedulers: Vec<_> = (0..THREADS)
            .map(|t| {
                let (pool, tx) = (pool.clone(), tx.clone());
                std::thread::spawn(move || {
                    for i in 0..TASKS {
                        let tx = tx.clone();
                        pool.schedule(Box::new(move || tx.send(t * TASKS + i).unwrap()));
                    }
                })
            })
            .collect();
        for scheduler in schedulers {
            scheduler.join().expect("no panic");
        }
        let mut ran: Vec<usize> =
            (0..THREADS * TASKS).map(|_| rx.recv_timeout(Duration::from_secs(5)).expect("every task runs")).collect();
        ran.sort_unstable();
        assert!(ran.iter().copied().eq(0..THREADS * TASKS), "each task ran once");
    }

    /// Dropping the pool ends its idle workers at once (not after the idle
    /// timeout), and its busy workers once they ran the queued tasks.
    #[test]
    fn dropping_the_pool_ends_its_workers() {
        let pool = GoPool::new("t", 4);
        let shared = Arc::clone(&pool.shared);
        burst(&pool, 4);
        drop(pool);
        wait_for_workers(&shared, 0, "idle workers");

        let pool = GoPool::new("t", 1);
        let shared = Arc::clone(&pool.shared);
        let (release, released) = mpsc::channel::<()>();
        let (tx, rx) = mpsc::channel();
        let started = tx.clone();
        pool.schedule(Box::new(move || {
            started.send(()).unwrap();
            let _ = released.recv();
        }));
        rx.recv_timeout(Duration::from_secs(5)).expect("the first task runs");
        assert!(pool.try_schedule(Box::new(move || tx.send(()).unwrap())).is_ok(), "queued");
        drop(pool);
        release.send(()).unwrap();
        rx.recv_timeout(Duration::from_secs(5)).expect("the queued task runs");
        wait_for_workers(&shared, 0, "busy workers");
    }

    /// A worker woken for a task as the pool is dropped, whose unpark is sent
    /// only after the drop, runs the task (or leaves it to a worker the drop
    /// woke) and exits, as the pool's other workers do.
    #[test]
    fn a_worker_woken_as_the_pool_is_dropped_runs_its_task_and_exits() {
        let pool = idle_pool(2);
        let shared = Arc::clone(&pool.shared);
        let (tx, rx) = mpsc::channel();
        let Placement::Placed(Placed::Woken(wakeup)) =
            pool.place(&mut lock(&shared.state), Box::new(move || tx.send(()).unwrap()))
        else {
            panic!("an idle worker takes the task");
        };
        drop(pool);
        wakeup.send();
        rx.recv_timeout(Duration::from_secs(5)).expect("the task runs");
        wait_for_workers(&shared, 0, "workers");
        assert_eq!(0, lock(&shared.state).idle.waking());
    }

    /// A pool of one worker, busy until `release` gets a message, with its
    /// buffer full.
    fn saturated_pool() -> (Arc<GoPool>, mpsc::Sender<()>) {
        let pool = Arc::new(GoPool::new("t", 1));
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let (started_tx, started_rx) = mpsc::channel::<()>();
        pool.schedule(Box::new(move || {
            started_tx.send(()).unwrap();
            let _ = release_rx.recv();
        }));
        started_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        assert!(pool.try_schedule(Box::new(|| {})).is_ok(), "one buffer slot");
        (pool, release_tx)
    }

    /// As many schedulers as a multi-threaded runtime has workers wait on a
    /// saturated pool: other tasks of the runtime still run meanwhile.
    #[test]
    fn schedulers_waiting_on_a_saturated_pool_leave_the_runtime_to_other_tasks() {
        let (pool, release) = saturated_pool();
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).build().unwrap();
        let started = Arc::new(AtomicUsize::new(0));
        let (done_tx, done_rx) = mpsc::channel();
        let waiting: Vec<_> = (0..2)
            .map(|_| {
                let (pool, started, done) = (pool.clone(), started.clone(), done_tx.clone());
                rt.spawn(async move {
                    started.fetch_add(1, Ordering::SeqCst);
                    pool.schedule(Box::new(move || done.send(()).unwrap()));
                })
            })
            .collect();
        let deadline = Instant::now() + Duration::from_secs(5);
        while started.load(Ordering::SeqCst) < 2 {
            assert!(Instant::now() < deadline, "the schedulers did not start");
            std::thread::yield_now();
        }

        let (tx, rx) = mpsc::channel();
        rt.spawn(async move { tx.send(()).unwrap() });
        let ran = rx.recv_timeout(Duration::from_secs(2));

        release.send(()).unwrap();
        for task in waiting {
            rt.block_on(task).unwrap();
        }
        assert!(ran.is_ok(), "an unrelated task waited for the pool");
        for _ in 0..2 {
            done_rx.recv_timeout(Duration::from_secs(5)).expect("the scheduled task runs");
        }
    }

    /// A current-thread runtime waits on a saturated pool as a plain thread
    /// does.
    #[test]
    fn a_current_thread_runtime_waits_on_a_saturated_pool() {
        let (pool, release) = saturated_pool();
        let (done_tx, done_rx) = mpsc::channel();
        let scheduler = std::thread::spawn({
            let pool = pool.clone();
            move || {
                let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
                rt.block_on(async { pool.schedule(Box::new(move || done_tx.send(()).unwrap())) });
            }
        });
        std::thread::sleep(Duration::from_millis(100));
        assert!(!scheduler.is_finished(), "scheduled past a saturated pool");
        release.send(()).unwrap();
        scheduler.join().expect("no panic");
        done_rx.recv_timeout(Duration::from_secs(5)).expect("the scheduled task runs");
    }

    #[test]
    fn survives_a_panicking_task() {
        let pool = GoPool::new("t", 1);
        pool.schedule(Box::new(|| panic!("boom")));
        let (tx, rx) = mpsc::channel();
        pool.schedule(Box::new(move || tx.send(GoPool::current_worker_id()).unwrap()));
        assert!(rx.recv_timeout(Duration::from_secs(10)).unwrap().is_some());
    }

    /// A caller of `ensure_worker` that finds another worker start under
    /// way waits for its end: when it fails, the caller starts one itself
    /// (within its time), and the queued task runs.
    #[test]
    fn ensure_worker_waits_for_a_start_under_way() {
        thread_local! {
            /// Run by the test thread's wait hook before its next wait.
            static BEFORE_WAIT: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = Default::default();
        }
        fn before_wait() {
            if let Some(f) = BEFORE_WAIT.with(|f| f.borrow_mut().take()) {
                f();
            }
        }
        fn hook(wait: &mut dyn FnMut()) {
            before_wait();
            wait();
        }
        let pool = Arc::new(GoPool::new("t", 2));
        let held = Arc::new(std::sync::Barrier::new(2));
        *lock(&pool.shared.held_spawn) = Some(Arc::clone(&held));
        let (tx, rx) = mpsc::channel();
        let other = std::thread::spawn({
            let pool = Arc::clone(&pool);
            move || pool.try_schedule(Box::new(move || tx.send(()).unwrap())).is_ok()
        });
        held.wait();
        // The start under way fails once this caller waits for it.
        pool.fail_spawns(1);
        BEFORE_WAIT.with(|f| {
            *f.borrow_mut() = Some(Box::new(move || {
                held.wait();
            }))
        });
        blocking::set_thread_hook(Some(hook));
        assert!(pool.ensure_worker(Duration::from_secs(5)));
        blocking::set_thread_hook(None);
        // A start this caller did not wait for goes on now.
        before_wait();
        assert!(other.join().unwrap(), "queued");
        rx.recv_timeout(Duration::from_secs(5)).expect("the queued task runs");
    }

    /// `ensure_worker` starts a worker for tasks queued while no worker
    /// could start, trying again after `SPAWN_RETRY`; it gives up once its
    /// time has passed, and does nothing for a pool with a worker or an
    /// empty queue.
    #[test]
    fn ensure_worker_starts_one_for_tasks_left_without_a_worker() {
        let pool = GoPool::new("t", 1);
        assert!(pool.ensure_worker(Duration::ZERO), "nothing queued");
        assert!(!pool.start_failed_within(Duration::MAX), "no start failed yet");
        pool.fail_spawns(usize::MAX);
        let (tx, rx) = mpsc::channel();
        assert!(pool.try_schedule(Box::new(move || tx.send(()).unwrap())).is_ok(), "queued");
        assert!(pool.start_failed_within(Duration::MAX), "the start failed");
        assert!(!pool.start_failed_within(Duration::ZERO));
        assert!(!pool.ensure_worker(Duration::ZERO), "no thread starts");
        pool.fail_spawns(1);
        assert!(pool.ensure_worker(Duration::from_secs(5)), "the start after one retry");
        rx.recv_timeout(Duration::from_secs(5)).expect("the queued task runs");
        assert!(pool.ensure_worker(Duration::ZERO), "a worker is left");
    }

    /// A worker thread that cannot be started gives its slot back, and its
    /// task waits for the worker a later task starts.
    #[test]
    fn a_worker_that_cannot_start_gives_its_slot_back() {
        let pool = GoPool::new("t", 1);
        pool.fail_spawns(1);
        let (tx, rx) = mpsc::channel();
        let first = tx.clone();
        pool.schedule(Box::new(move || first.send(1).unwrap()));
        assert_eq!(0, lock(&pool.shared.state).workers, "the slot is given back");
        pool.schedule(Box::new(move || tx.send(2).unwrap()));
        let ran: Vec<i32> = (0..2).map(|_| rx.recv_timeout(Duration::from_secs(5)).expect("a task runs")).collect();
        assert_eq!(vec![1, 2], ran);
    }

    /// While no worker thread can be started, the pool queues no more tasks
    /// than its buffer holds: a task past that is refused (`try_schedule`)
    /// once a worker has been tried for the queued ones. Once a worker
    /// starts, the queued task and the next one run (on two workers, in no
    /// fixed order).
    #[test]
    fn workers_that_cannot_start_leave_the_queue_bounded() {
        let pool = GoPool::new("t", 2);
        pool.fail_spawns(usize::MAX);
        let (tx, rx) = mpsc::channel();
        let accepted: Vec<usize> = (0..10)
            .filter(|&i| {
                let tx = tx.clone();
                pool.try_schedule(Box::new(move || tx.send(i).unwrap())).is_ok()
            })
            .collect();
        assert_eq!(vec![0], accepted, "the buffer holds one task");
        assert_eq!(1, lock(&pool.shared.state).queue.len());

        pool.fail_spawns(0);
        pool.schedule(Box::new(move || tx.send(10).unwrap()));
        let mut ran: Vec<usize> =
            (0..2).map(|_| rx.recv_timeout(Duration::from_secs(5)).expect("a task runs")).collect();
        ran.sort_unstable();
        assert_eq!(vec![0, 10], ran);
    }

    /// A scheduler that waits while no worker thread can be started tries
    /// again now and then (not in a loop), and its task runs once a worker
    /// starts.
    #[test]
    fn a_scheduler_waiting_for_a_worker_that_cannot_start_tries_again() {
        const ATTEMPTS: usize = 1000;
        let pool = Arc::new(GoPool::new("t", 1));
        pool.fail_spawns(ATTEMPTS);
        let (tx, rx) = mpsc::channel();
        let first = tx.clone();
        assert!(pool.try_schedule(Box::new(move || first.send(1).unwrap())).is_ok(), "the first task is queued");
        let scheduler = {
            let pool = Arc::clone(&pool);
            std::thread::spawn(move || pool.schedule(Box::new(move || tx.send(2).unwrap())))
        };
        std::thread::sleep(Duration::from_millis(300));
        assert!(!scheduler.is_finished(), "scheduled past a full queue");
        let tried = ATTEMPTS - pool.shared.failing_spawns.load(Ordering::SeqCst);
        assert!((2..=10).contains(&tried), "{tried} attempts to start a worker in 300 ms");

        pool.fail_spawns(0);
        scheduler.join().expect("no panic");
        let ran: Vec<i32> = (0..2).map(|_| rx.recv_timeout(Duration::from_secs(5)).expect("a task runs")).collect();
        assert_eq!(vec![1, 2], ran);
    }

    /// A pool of one worker slot whose worker cannot start, with its first
    /// task queued, and the channel its tasks report on (the first sends 1).
    fn pool_without_worker() -> (Arc<GoPool>, mpsc::Sender<i32>, mpsc::Receiver<i32>) {
        let pool = Arc::new(GoPool::new("t", 1));
        pool.fail_spawns(usize::MAX);
        let (tx, rx) = mpsc::channel();
        let first = tx.clone();
        assert!(pool.try_schedule(Box::new(move || first.send(1).unwrap())).is_ok(), "the first task is queued");
        (pool, tx, rx)
    }

    /// Holds the pool's next worker start; the test passes the barrier once
    /// to know the start is under way, and again to let it go on.
    fn hold_next_start(pool: &GoPool) -> Arc<std::sync::Barrier> {
        let held = Arc::new(std::sync::Barrier::new(2));
        *lock(&pool.shared.held_spawn) = Some(Arc::clone(&held));
        held
    }

    fn wait_until_blocked(pool: &GoPool, blocked: usize) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while lock(&pool.shared.state).blocked != blocked {
            assert!(Instant::now() < deadline, "{blocked} schedulers did not wait");
            std::thread::yield_now();
        }
    }

    /// While one scheduler holds the only worker slot for a start that
    /// fails, another finds the pool full and waits without a deadline. When
    /// the first then gives up, the waiting one tries in its place: its task
    /// runs once a worker can start. `retried`: the start held is one the
    /// first scheduler tries after waiting (its first ones failed at once).
    fn a_scheduler_giving_up_wakes_one_waiting(retried: bool, give_up: impl FnOnce(&GoPool) -> bool + Send + 'static) {
        let (pool, tx, rx) = pool_without_worker();
        let held = (!retried).then(|| hold_next_start(&pool));
        let giving_up = {
            let pool = Arc::clone(&pool);
            std::thread::spawn(move || give_up(&pool))
        };
        let held = held.unwrap_or_else(|| {
            wait_until_blocked(&pool, 1);
            hold_next_start(&pool)
        });
        held.wait();
        let waiting = {
            let pool = Arc::clone(&pool);
            std::thread::spawn(move || pool.schedule(Box::new(move || tx.send(2).unwrap())))
        };
        wait_until_blocked(&pool, 1);
        held.wait();
        assert!(giving_up.join().expect("no panic"), "the first scheduler gives up");

        pool.fail_spawns(0);
        let ran: Vec<i32> =
            (0..2).map(|_| rx.recv_timeout(Duration::from_secs(5)).expect("the waiting task runs")).collect();
        assert_eq!(vec![1, 2], ran);
        waiting.join().expect("no panic");
    }

    #[test]
    fn a_refused_try_schedule_wakes_a_scheduler_waiting_for_room() {
        a_scheduler_giving_up_wakes_one_waiting(false, |pool| pool.try_schedule(Box::new(|| {})).is_err());
    }

    #[test]
    fn a_schedule_timeout_that_expires_wakes_a_scheduler_waiting_for_room() {
        a_scheduler_giving_up_wakes_one_waiting(true, |pool| {
            pool.schedule_timeout(Duration::from_millis(500), Box::new(|| {})).is_err()
        });
    }

    /// A worker due for replacement keeps working when its replacement
    /// cannot be started.
    #[test]
    fn a_worker_whose_replacement_cannot_start_keeps_working() {
        let pool = GoPool::new("t", 1);
        let (tx, rx) = mpsc::channel();
        let first = tx.clone();
        pool.schedule(Box::new(move || first.send(GoPool::current_worker_id()).unwrap()));
        let worker = rx.recv_timeout(Duration::from_secs(5)).expect("the first task runs");
        pool.fail_spawns(1);
        for _ in 1..WORKER_RESPAWN_THRESHOLD {
            pool.schedule(Box::new(|| {}));
        }
        pool.schedule(Box::new(move || tx.send(GoPool::current_worker_id()).unwrap()));
        assert_eq!(worker, rx.recv_timeout(Duration::from_secs(5)).expect("a task runs after the replacement failed"));
        assert_eq!(0, pool.shared.failing_spawns.load(Ordering::SeqCst), "the replacement was tried");
    }

    #[test]
    fn lists_live_pools() {
        let pool = GoPool::new("listed-pool", 7);
        assert!(all_pools().contains(&PoolInfo { name: "listed-pool".into(), size: 7 }));
        drop(pool);
        assert!(!all_pools().iter().any(|p| p.name == "listed-pool"));
    }
}
