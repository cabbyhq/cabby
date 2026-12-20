//! Deferred Disconnect callbacks (upstream `node/disconnect_queue.go` and
//! `node/disconnector.go`).

use std::collections::{VecDeque, vec_deque};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use cabby_core::common::SessionEnv;
use cabby_core::logger::Logger;
use cabby_core::utils::{go_duration, shrink_drained};
use cabby_core::{log_debug, log_info};

use super::{
    Clock, DisconnectQueueConfig, MAX_DISCONNECT_RATE, METRICS_DISCONNECT_DISCARDED, Node, NodeError, Session, Ticker,
};
use crate::debug_console::{Protocol, session_protocol};
use crate::metrics::Instrumenter;
use crate::rpc::Context;

/// Where the node sends sessions whose Disconnect callback must run (upstream
/// `node.Disconnector`).
pub trait Disconnector: Send + Sync {
    /// Processes the queue until shutdown (blocks; run it on its own thread).
    fn run(&self) -> Result<(), NodeError>;
    /// Stops accepting sessions and invokes the remaining calls one by one until
    /// `ctx` is cancelled or past its deadline.
    fn shutdown(&self, ctx: &Context) -> Result<(), NodeError>;
    fn enqueue(&self, session: Arc<Session>) -> Result<(), NodeError>;
    fn size(&self) -> usize;
}

/// What a session's Disconnect call needs, copied from the session: a call
/// that waits (for its turn, or for the application) keeps neither the session,
/// with its connection and buffers, nor its node.
pub struct DisconnectPayload {
    pub(super) sid: String,
    /// The call carries all of it: URL, headers, identifiers and states.
    pub(super) env: SessionEnv,
    /// The session's channel identifiers.
    pub(super) subscriptions: Vec<String>,
    pub(super) log: Logger,
    /// The debug console's label of a failed call.
    pub(super) protocol: Protocol,
}

impl DisconnectPayload {
    pub(super) fn of(session: &Session) -> Self {
        Self {
            sid: session.get_id(),
            env: session.get_env(),
            subscriptions: session.subscriptions().channels(),
            log: session.logger(),
            protocol: session_protocol(session),
        }
    }

    /// The session's ID, named as [`Session::get_id`].
    pub fn get_id(&self) -> &str {
        &self.sid
    }
}

/// Does nothing (upstream `NoopDisconnectQueue` / `NewNoopDisconnector`).
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopDisconnectQueue;

impl Disconnector for NoopDisconnectQueue {
    fn run(&self) -> Result<(), NodeError> {
        Ok(())
    }
    fn shutdown(&self, _ctx: &Context) -> Result<(), NodeError> {
        Ok(())
    }
    fn enqueue(&self, _session: Arc<Session>) -> Result<(), NodeError> {
        Ok(())
    }
    fn size(&self) -> usize {
        0
    }
}

/// Calls Disconnect synchronously on enqueue (upstream `InlineDisconnector`).
/// It holds its node weakly, as the node holds it: a node shut down and let
/// go of is dropped.
pub struct InlineDisconnector {
    node: Weak<Node>,
}

impl InlineDisconnector {
    pub fn new(node: Arc<Node>) -> Self {
        Self { node: Arc::downgrade(&node) }
    }
}

impl Disconnector for InlineDisconnector {
    fn run(&self) -> Result<(), NodeError> {
        Ok(())
    }
    fn shutdown(&self, _ctx: &Context) -> Result<(), NodeError> {
        Ok(())
    }
    fn enqueue(&self, session: Arc<Session>) -> Result<(), NodeError> {
        self.node.upgrade().map_or(Ok(()), |node| node.disconnect_now(&session))
    }
    fn size(&self) -> usize {
        0
    }
}

/// Whether `ctx` is cancelled or past its deadline (Go `ctx.Err() != nil`).
pub(super) fn context_done(ctx: &Context) -> bool {
    ctx.cancel.is_cancelled() || ctx.deadline.is_some_and(|d| tokio::time::Instant::now() >= d)
}

/// How long [`InFlight::wait`] waits with a context that has no deadline
/// (the default `--shutdown_timeout`): a call that never returns cannot hold
/// a shutdown longer.
const NO_DEADLINE_WAIT: Duration = Duration::from_secs(30);

/// `ctx`, with a deadline [`NO_DEADLINE_WAIT`] from now when it has none.
fn bounded(ctx: &Context) -> std::borrow::Cow<'_, Context> {
    match ctx.deadline {
        Some(_) => std::borrow::Cow::Borrowed(ctx),
        None => std::borrow::Cow::Owned(ctx.with_timeout(NO_DEADLINE_WAIT)),
    }
}

/// Makes the Disconnect call, while the node lives. A panic in the call
/// is caught (the panic hook reports it), so the worker or the shutdown goes
/// on with the next ones (D-009).
fn disconnect_now(node: &Weak<Node>, payload: DisconnectPayload, stop: &CancellationToken) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        let Some(call) = node.upgrade().map(|n| n.disconnect_call(payload)) else { return };
        if !stop.is_cancelled() {
            let _ = super::call_context::with_disconnect_context(stop.clone(), call);
        }
    }));
}

/// `m`'s guard, also when a thread panicked holding it.
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Calls in progress, which a shutdown waits for: each [`InFlight::enter`]
/// counts one until its guard drops (also when the call panics).
#[derive(Clone, Default)]
pub(super) struct InFlight(Arc<Calls>);

#[derive(Default)]
struct Calls {
    count: Mutex<usize>,
    /// Signalled when the count is back to 0.
    idle: Condvar,
    /// Times `idle` was signalled.
    #[cfg(test)]
    wakeups: AtomicUsize,
}

/// One call counted by [`InFlight`].
pub(super) struct Entered(InFlight);

impl Drop for Entered {
    fn drop(&mut self) {
        let calls = &*self.0.0;
        let mut count = lock(&calls.count);
        *count -= 1;
        if *count > 0 {
            return;
        }
        drop(count);
        #[cfg(test)]
        calls.wakeups.fetch_add(1, Ordering::SeqCst);
        calls.idle.notify_all();
    }
}

impl InFlight {
    pub(super) fn enter(&self) -> Entered {
        *lock(&self.0.count) += 1;
        Entered(self.clone())
    }

    /// Waits until no call is in progress or `ctx` ends, and at most
    /// [`NO_DEADLINE_WAIT`] when `ctx` has no deadline; whether none is.
    pub(super) fn wait(&self, ctx: &Context) -> bool {
        self.wait_until_done(&bounded(ctx))
    }

    /// Waits until no call is in progress or `ctx` ends; whether none is.
    /// The context has no blocking notification, so the wait re-checks it at
    /// a short interval (only while calls are in progress).
    fn wait_until_done(&self, ctx: &Context) -> bool {
        const CONTEXT_CHECK: Duration = Duration::from_millis(20);
        let Calls { count, idle, .. } = &*self.0;
        let mut left = lock(count);
        while *left > 0 && !context_done(ctx) {
            left = idle.wait_timeout(left, CONTEXT_CHECK).unwrap_or_else(PoisonError::into_inner).0;
        }
        *left == 0
    }

    /// The calls in progress.
    #[cfg(test)]
    fn count(&self) -> usize {
        *lock(&self.0.count)
    }
}

/// A rate-limited, bounded queue of Disconnect calls run by a fixed number of
/// workers that share one throttle ticker (upstream `node.DisconnectQueue`).
///
/// The ticker comes from the node's [`super::Clock`], so tests drive the rate
/// with a controlled clock. Enqueueing never blocks: the queue grows, and
/// over `max_backlog` new sessions are discarded. The queue holds what their
/// calls need ([`DisconnectPayload`]), not the sessions, and it holds its node
/// weakly, as the node holds it: a node shut down and let go of is dropped.
pub struct DisconnectQueue {
    node: Weak<Node>,
    clock: Arc<dyn Clock>,
    metrics: Arc<dyn Instrumenter>,
    rate: Duration,
    workers: usize,
    state: Mutex<State>,
    /// Signalled when a call is queued while a worker waits for one, and at
    /// the shutdown.
    ready: Condvar,
    /// The workers' calls in progress, counted when a worker takes its
    /// call back from [`State::held`] after its tick, under the same lock: a
    /// call the shutdown does not find there is one this count includes. A
    /// worker waiting for a tick is not counted.
    in_flight: InFlight,
    /// The workers running ([`Disconnector::run`]), which the shutdown
    /// waits for once it has stopped them.
    running: InFlight,
    limit: usize,
    cancel_calls: CancellationToken,
    /// Upstream `l.With("context", "disconnector")`.
    log: Logger,
}

/// The calls waiting. One lock guards them all, so each call is in one
/// place (queued, held by a worker, or taken by the shutdown), and the stopped
/// flag and the size an insertion checks hold until it is made.
struct State {
    /// Boxed: a slot of the ring buffer is a pointer.
    queue: VecDeque<Box<DisconnectPayload>>,
    /// The call each worker took from the queue and holds while it waits for
    /// a throttle tick, by worker.
    held: Vec<Option<Box<DisconnectPayload>>>,
    /// The workers waiting for a call.
    waiting: usize,
    /// The workers' throttle ticker while they run: the shutdown stops it,
    /// which lets a worker waiting for a tick go.
    throttle: Option<Arc<dyn Ticker>>,
    /// The shutdown has begun: nothing is queued or taken any more.
    stopped: bool,
}

impl State {
    /// How many calls an empty queue keeps room for.
    const KEPT_CAPACITY: usize = 512;

    fn pop(&mut self) -> Option<Box<DisconnectPayload>> {
        let payload = self.queue.pop_front();
        shrink_drained(&mut self.queue, Self::KEPT_CAPACITY);
        payload
    }
}

impl DisconnectQueue {
    /// The throttle period (upstream unexported `rate`).
    pub fn rate(&self) -> Duration {
        self.rate
    }

    /// Upstream `NewDisconnectQueue(node, config, logger)`: period one second
    /// divided by the rate (nanosecond precision), at least one worker,
    /// `max_backlog` limit (0: unlimited).
    pub fn new(node: Arc<Node>, config: &DisconnectQueueConfig) -> Self {
        // The runner validates the rate (1 to MAX_DISCONNECT_RATE) before it
        // builds the queue; other callers get the nearest valid rate.
        let rate = Duration::from_nanos((1_000_000_000 / config.rate.clamp(1, MAX_DISCONNECT_RATE)) as u64);
        let workers = config.workers_num.max(1) as usize;

        let log = Logger::default().with("context", "disconnector");
        log_debug!(log, "calls rate", "rate" => go_duration(rate), "workers" => workers);

        Self {
            node: Arc::downgrade(&node),
            clock: node.clock(),
            metrics: node.instrumenter(),
            rate,
            workers,
            state: Mutex::new(State {
                queue: VecDeque::new(),
                held: std::iter::repeat_with(|| None).take(workers).collect(),
                waiting: 0,
                throttle: None,
                stopped: false,
            }),
            ready: Condvar::new(),
            in_flight: InFlight::default(),
            running: InFlight::default(),
            limit: config.max_backlog.max(0) as usize,
            cancel_calls: CancellationToken::new(),
            log,
        }
    }

    /// Removes the front call without making it (upstream tests call the
    /// unexported `q.disconnect.Remove()`).
    pub fn remove(&self) -> Option<Box<DisconnectPayload>> {
        lock(&self.state).pop()
    }

    /// Waits for a call and puts it in `worker`'s hands ([`State::held`]);
    /// `false` once the queue has stopped.
    fn hold_next(&self, worker: usize) -> bool {
        let mut state = lock(&self.state);
        while !state.stopped {
            if let Some(payload) = state.pop() {
                state.held[worker] = Some(payload);
                return true;
            }
            state.waiting += 1;
            state = self.ready.wait(state).unwrap_or_else(PoisonError::into_inner);
            state.waiting -= 1;
        }
        false
    }

    /// The call `worker` holds, counted as in progress; `None` when the
    /// shutdown took it back meanwhile.
    fn take_held(&self, worker: usize) -> Option<(Box<DisconnectPayload>, Entered)> {
        let mut state = lock(&self.state);
        state.held[worker].take().map(|payload| (payload, self.in_flight.enter()))
    }

    /// Stops accepting sessions and makes the queued calls one by one, until
    /// `ctx` ends: first those of the sessions workers hold while they wait
    /// for a tick, then the queue's. Returns when `ctx` ends also while a
    /// call is in progress, which then counts with the calls not made.
    fn call_remaining(&self, ctx: &Context) -> Result<(), NodeError> {
        let calls = {
            let mut state = lock(&self.state);
            if std::mem::replace(&mut state.stopped, true) {
                return Ok(());
            }
            let mut calls = std::mem::take(&mut state.queue);
            for held in state.held.iter_mut().rev().filter_map(Option::take) {
                calls.push_front(held);
            }
            calls
        };
        self.ready.notify_all();

        let left = calls.len();
        if left == 0 {
            return Ok(());
        }

        match ctx.deadline {
            Some(deadline) => {
                let time_left = deadline.saturating_duration_since(tokio::time::Instant::now());
                log_info!(self.log, "invoking remaining disconnects",
                    "interval" => cabby_core::logger::LogValue::String(time_left.as_secs_f64().to_string()),
                    "num" => left);
            }
            None => log_info!(self.log, "invoking remaining disconnects", "num" => left),
        }

        // The calls run on a thread of their own, which the shutdown waits
        // for until `ctx` ends: a call that does not return, or waits for a
        // free RPC slot, holds the shutdown no longer than its deadline or a
        // second signal. The calls left then are not made.
        let remaining = Arc::new(Remaining {
            node: self.node.clone(),
            calls: Mutex::new(calls.into_iter()),
            made: AtomicUsize::new(0),
            stop: self.cancel_calls.clone(),
        });
        if !context_done(ctx) {
            let making = InFlight::default();
            let (entered, calling) = (making.enter(), remaining.clone());
            // Before each call: the waiter's flag, and the context itself (its
            // deadline on the system clock), so no call starts once it ended.
            let (cancel, deadline) = (ctx.cancel.clone(), ctx.deadline.map(tokio::time::Instant::into_std));
            let thread = std::thread::Builder::new().name("cabby-disconnect".into()).spawn(move || {
                let _entered = entered;
                calling.make(|| {
                    calling.stop.is_cancelled()
                        || cancel.is_cancelled()
                        || deadline.is_some_and(|d| std::time::Instant::now() >= d)
                });
            });
            match thread {
                // The count is final once the thread is done (the wait
                // synchronizes with it); else it is the calls made so far.
                Ok(_) => {
                    if !making.wait_until_done(ctx) {
                        remaining.stop.cancel();
                        // A call that does not return holds the thread, not
                        // the calls after it.
                        *lock(&remaining.calls) = VecDeque::new().into_iter();
                    }
                }
                // Without a thread of their own, the calls are made here, as
                // long as `ctx` has not ended before the next one.
                Err(_) => remaining.make(|| context_done(ctx)),
            }
        }
        let actual = remaining.made.load(Ordering::Relaxed);

        log_info!(self.log, "disconnected sessions", "num" => actual);
        if actual == left {
            Ok(())
        } else {
            Err(NodeError(format!("had no time to invoke Disconnect calls: ~{}", left - actual)))
        }
    }
}

/// The Disconnect calls a shutdown makes, in order.
struct Remaining {
    node: Weak<Node>,
    /// The calls left, each dropped as it is made.
    calls: Mutex<vec_deque::IntoIter<Box<DisconnectPayload>>>,
    /// The calls made.
    made: AtomicUsize,
    /// Set when the shutdown stops waiting: no further call is made.
    stop: CancellationToken,
}

impl Remaining {
    /// Makes the calls one by one until `stopped` before one of them.
    fn make(&self, stopped: impl Fn() -> bool) {
        while !stopped() {
            let Some(payload) = lock(&self.calls).next() else { break };
            disconnect_now(&self.node, *payload, &self.stop);
            if !self.stop.is_cancelled() {
                self.made.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

impl Disconnector for DisconnectQueue {
    /// Starts the workers; they share the throttle ticker, so the total rate of
    /// calls stays within the limit. Returns once they have ended (after the
    /// shutdown), at once after a shutdown.
    fn run(&self) -> Result<(), NodeError> {
        let _running = self.running.enter();
        let throttle = self.clock.ticker(self.rate);
        {
            // Under the shutdown's lock: either the shutdown finds the
            // ticker to stop, or the workers are not started.
            let mut state = lock(&self.state);
            if state.stopped {
                drop(state);
                throttle.stop();
                return Ok(());
            }
            state.throttle = Some(throttle.clone());
        }

        std::thread::scope(|scope| {
            for worker in 0..self.workers {
                let throttle = throttle.clone();
                scope.spawn(move || {
                    while self.hold_next(worker) {
                        throttle.recv();
                        // The shutdown may have taken the call back meanwhile
                        // (and stopped the ticker): it makes it.
                        let Some((payload, _call)) = self.take_held(worker) else { continue };
                        disconnect_now(&self.node, *payload, &self.cancel_calls);
                    }
                });
            }
        });

        throttle.stop();
        Ok(())
    }

    /// Stops throttling and makes the remaining calls one by one (also those
    /// of the sessions workers hold while they wait for a tick), then waits
    /// for the workers' calls in progress and for the workers to end, until
    /// `ctx` ends: a call that does not return holds the shutdown until its
    /// deadline or its cancellation, and a worker's call 30 s at most
    /// without a deadline.
    fn shutdown(&self, ctx: &Context) -> Result<(), NodeError> {
        let res = self.call_remaining(ctx);
        let throttle = lock(&self.state).throttle.take();
        if let Some(throttle) = throttle {
            throttle.stop();
        }
        let finished = self.in_flight.wait(ctx);
        self.cancel_calls.cancel();
        if !finished && res.is_ok() {
            return Err(NodeError("had no time to finish Disconnect calls in progress".into()));
        }
        self.running.wait(ctx);
        res
    }

    /// Fails (and counts `disconnect_queue_discarded_total`) when the backlog
    /// limit is reached; silently drops sessions after shutdown.
    ///
    /// The lock is held from the checks to the insertion, so concurrent calls
    /// cannot all pass the size check and exceed the limit together, and a
    /// shutdown cannot start between the checks and the insertion. What the
    /// call needs is copied before: the session is let go on return.
    fn enqueue(&self, session: Arc<Session>) -> Result<(), NodeError> {
        let mut state = lock(&self.state);
        if state.stopped {
            return Ok(());
        }

        if self.limit > 0 && state.queue.len() >= self.limit {
            drop(state);
            self.metrics.counter_increment(METRICS_DISCONNECT_DISCARDED);
            return Err(NodeError("disconnect queue is full, discarding Disconnect".into()));
        }
        let payload = Box::new(DisconnectPayload::of(&session));
        #[cfg(test)]
        tests::AFTER_BACKLOG_CHECK.with(|hook| hook.borrow().as_ref().map(|hook| hook()));

        state.queue.push_back(payload);
        let wake = state.waiting > 0;
        drop(state);
        if wake {
            self.ready.notify_one();
        }
        Ok(())
    }

    fn size(&self) -> usize {
        lock(&self.state).queue.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node::{Config, Connection, ConnectionError, NodeOption};
    use cabby_core::common::{CommandResult, ConnectResult, Controller, ControllerError, Outcome, SessionEnv};
    use std::cell::RefCell;
    use std::sync::Barrier;
    use std::sync::mpsc;
    use std::time::Instant;

    thread_local! {
        /// Runs in `enqueue` between the backlog check and the insertion, on
        /// the thread that set it: a test pauses a producer there.
        pub(super) static AFTER_BACKLOG_CHECK: RefCell<Option<Box<dyn Fn()>>> = const { RefCell::new(None) };
    }

    struct Idle;

    impl Connection for Idle {
        fn write(&self, _: &[u8], _: Instant) -> Result<(), ConnectionError> {
            Ok(())
        }
        fn write_binary(&self, _: &[u8], _: Instant) -> Result<(), ConnectionError> {
            Ok(())
        }
        fn write_ping(&self, _: Instant) -> Result<(), ConnectionError> {
            Ok(())
        }
        fn read(&self) -> Result<Vec<u8>, ConnectionError> {
            Err(ConnectionError("websocket: close 1000 (normal)".into()))
        }
        fn close(&self, _: i32, _: &str) {}
    }

    fn session() -> Arc<Session> {
        Session::build(Arc::new(Idle), SessionEnv::new("/cable", None))
    }

    /// A queue with room for one session whose workers do not run (`run` is
    /// not called), so enqueued sessions stay; and its metrics.
    fn queue_of_one() -> (Arc<DisconnectQueue>, Arc<crate::metrics::Metrics>) {
        let metrics = Arc::new(crate::metrics::Metrics::new(Vec::new(), 0));
        let node = Node::new(
            Config::new(),
            vec![crate::node::NodeOption::Instrumenter(metrics.clone() as Arc<dyn crate::metrics::Instrumenter>)],
        );
        let mut config = DisconnectQueueConfig::new();
        config.max_backlog = 1;
        (Arc::new(DisconnectQueue::new(node, &config)), metrics)
    }

    fn discarded(metrics: &crate::metrics::Metrics) -> u64 {
        metrics.counter(METRICS_DISCONNECT_DISCARDED).expect("the counter").value()
    }

    fn queue_with_rate(rate: i64) -> DisconnectQueue {
        let node = Node::new(Config::new(), Vec::new());
        let mut config = DisconnectQueueConfig::new();
        config.rate = rate;
        DisconnectQueue::new(node, &config)
    }

    /// A node set up with a disconnector that calls its Disconnect is dropped
    /// once let go of: the disconnector holds it weakly.
    #[test]
    fn a_node_with_its_disconnector_is_dropped() {
        let node = Node::new(Config::new(), Vec::new());
        node.set_disconnector(Arc::new(InlineDisconnector::new(node.clone())));
        let weak = Arc::downgrade(&node);
        drop(node);
        assert!(weak.upgrade().is_none());
    }

    #[test]
    fn period_is_one_second_divided_by_the_rate() {
        assert_eq!(Duration::from_millis(1000), queue_with_rate(1).rate);
        assert_eq!(Duration::from_millis(10), queue_with_rate(100).rate);
        assert_eq!(Duration::from_nanos(3_333_333), queue_with_rate(300).rate);
        assert_eq!(Duration::from_micros(200), queue_with_rate(5000).rate);
    }

    /// The periods print as Go prints a `time.Duration`, fractions included.
    #[test]
    fn periods_print_as_go_durations() {
        let printed = |rate| go_duration(queue_with_rate(rate).rate);
        assert_eq!("1s", printed(1));
        assert_eq!("500ms", printed(2));
        assert_eq!("10ms", printed(100));
        assert_eq!("3.333333ms", printed(300));
        assert_eq!("200\u{b5}s", printed(5000));
        assert_eq!("1ns", printed(MAX_DISCONNECT_RATE));
    }

    /// The runner refuses rates outside 1 to `MAX_DISCONNECT_RATE`
    /// (`DisconnectQueueConfig::validate`); a queue built with one directly
    /// uses the nearest valid rate instead of dividing by zero.
    #[test]
    fn out_of_range_rates_use_the_nearest_valid_rate() {
        assert_eq!(Duration::from_secs(1), queue_with_rate(0).rate);
        assert_eq!(Duration::from_secs(1), queue_with_rate(-5).rate);
        assert_eq!(Duration::from_nanos(1), queue_with_rate(MAX_DISCONNECT_RATE).rate);
        assert_eq!(Duration::from_nanos(1), queue_with_rate(i64::MAX).rate);
    }

    /// Two sessions enqueued at the same time into a queue with room for one:
    /// one is queued, the other is discarded (an error and one count of
    /// `disconnect_queue_discarded_total`). The two producers of a round start
    /// together at a barrier.
    #[test]
    fn concurrent_enqueues_respect_the_backlog_limit() {
        const ROUNDS: usize = 200;
        let (queue, metrics) = queue_of_one();

        for round in 0..ROUNDS {
            let barrier = Arc::new(Barrier::new(2));
            let producers: Vec<_> = (0..2)
                .map(|_| {
                    let (queue, barrier, s) = (queue.clone(), barrier.clone(), session());
                    std::thread::spawn(move || {
                        barrier.wait();
                        queue.enqueue(s)
                    })
                })
                .collect();
            let results: Vec<_> = producers.into_iter().map(|p| p.join().expect("a producer")).collect();

            let errors: Vec<_> = results.iter().filter_map(|r| r.as_ref().err()).collect();
            assert_eq!(1, errors.len(), "round {round}: exactly one session is discarded: {results:?}");
            assert_eq!("disconnect queue is full, discarding Disconnect", errors[0].0);
            assert_eq!(1, queue.size(), "round {round}: the backlog limit holds");
            assert!(queue.remove().is_some());
        }
        assert_eq!(ROUNDS as u64, discarded(&metrics), "one discard counted per round");
    }

    /// The race of the test above, made deterministic: producer A passes the
    /// backlog check and is held right after it; producer B enqueues
    /// meanwhile. B waits for A's insertion, then finds the queue full and is
    /// discarded. Before, the check and the insertion took the locks
    /// separately: B passed the check too and both sessions were queued.
    #[test]
    fn an_enqueue_between_the_check_and_the_insertion_of_another_is_discarded() {
        let (queue, metrics) = queue_of_one();
        let (checked_tx, checked) = mpsc::channel::<()>();
        let (release, released) = mpsc::channel::<()>();

        let a = {
            let queue = queue.clone();
            std::thread::spawn(move || {
                AFTER_BACKLOG_CHECK.with(|hook| {
                    *hook.borrow_mut() = Some(Box::new(move || {
                        let _ = checked_tx.send(());
                        let _ = released.recv();
                    }));
                });
                queue.enqueue(session())
            })
        };
        checked.recv_timeout(Duration::from_secs(5)).expect("A passed the backlog check");

        let (b_tx, b_result) = mpsc::channel();
        let b = {
            let queue = queue.clone();
            std::thread::spawn(move || {
                let _ = b_tx.send(queue.enqueue(session()));
            })
        };
        // B cannot finish while A is held: it waits for A's insertion. (Before,
        // it was queued at once; the wait bounds that case.)
        let early = b_result.recv_timeout(Duration::from_millis(200)).ok();
        assert_eq!(None, early, "B finished while A was between its check and its insertion");

        release.send(()).expect("A is held");
        assert_eq!(Ok(()), a.join().expect("producer A"));
        let b_result = b_result.recv_timeout(Duration::from_secs(5)).expect("B finished");
        b.join().expect("producer B");
        assert_eq!(Err(NodeError("disconnect queue is full, discarding Disconnect".into())), b_result);
        assert_eq!(1, queue.size());
        assert_eq!(1, discarded(&metrics));
    }

    type Callback = dyn Fn(&str, &SessionEnv, &str, &[String]) + Send + Sync;

    /// Its Disconnect runs the test's callback; other calls are not used.
    struct OnDisconnect(Box<Callback>);

    impl Controller for OnDisconnect {
        fn start(&self) -> Result<(), ControllerError> {
            Ok(())
        }
        fn shutdown(&self) -> Result<(), ControllerError> {
            Ok(())
        }
        fn authenticate(&self, _: &str, _: Option<&SessionEnv>) -> Outcome<ConnectResult> {
            Outcome { result: None, error: Some(ControllerError::new("not used")) }
        }
        fn subscribe(&self, _: &str, _: Option<&SessionEnv>, _: &str, _: &str) -> Outcome<CommandResult> {
            Outcome { result: None, error: Some(ControllerError::new("not used")) }
        }
        fn unsubscribe(&self, _: &str, _: Option<&SessionEnv>, _: &str, _: &str) -> Outcome<CommandResult> {
            Outcome { result: None, error: Some(ControllerError::new("not used")) }
        }
        fn perform(&self, _: &str, _: Option<&SessionEnv>, _: &str, _: &str, _: &str) -> Outcome<CommandResult> {
            Outcome { result: None, error: Some(ControllerError::new("not used")) }
        }
        fn disconnect(
            &self,
            sid: &str,
            env: Option<&SessionEnv>,
            ids: &str,
            subscriptions: &[String],
        ) -> Result<(), ControllerError> {
            (self.0)(sid, env.expect("an env"), ids, subscriptions);
            Ok(())
        }
    }

    fn on_disconnect(f: impl Fn(&str, &SessionEnv, &str, &[String]) + Send + Sync + 'static) -> NodeOption {
        NodeOption::Controller(Arc::new(OnDisconnect(Box::new(f))))
    }

    /// Its Disconnect panics for the session `faulty` and passes the others'
    /// ids to the test.
    fn faulty(called: mpsc::Sender<String>) -> NodeOption {
        on_disconnect(move |sid, _, _, _| {
            assert_ne!("faulty", sid, "disconnect failed");
            let _ = called.send(sid.to_owned());
        })
    }

    /// Its Disconnect tells the test it started, then waits until the test
    /// lets it finish.
    fn held(started: mpsc::Sender<()>, release: mpsc::Receiver<()>) -> NodeOption {
        let release = Mutex::new(release);
        on_disconnect(move |_, _, _, _| {
            let _ = started.send(());
            let _ = release.lock().unwrap().recv();
        })
    }

    /// A queue of one worker over a node with the [`Faulty`] controller, its
    /// `faulty` and `next` sessions queued; and the ids Disconnect is called
    /// with.
    fn queue_with_a_faulty_session() -> (Arc<Node>, Arc<DisconnectQueue>, mpsc::Receiver<String>) {
        let (tx, rx) = mpsc::channel();
        let node = Node::new(Config::new(), vec![faulty(tx)]);
        let mut config = DisconnectQueueConfig::new();
        config.workers_num = 1;
        config.rate = 1000;
        let queue = Arc::new(DisconnectQueue::new(node.clone(), &config));
        for sid in ["faulty", "next"] {
            let s = Session::new(&node, Arc::new(Idle), "/cable", None, sid, Vec::new());
            queue.enqueue(s).expect("queued");
        }
        (node, queue, rx)
    }

    /// Extends D-009: a Disconnect call that panics leaves the worker making
    /// the next calls. Before, the panic ended the worker: with every worker
    /// gone, no Disconnect call was made and the queue filled up.
    #[test]
    fn deviation_d009_a_worker_survives_a_panicking_disconnect() {
        let (_node, queue, rx) = queue_with_a_faulty_session();
        let run = {
            let queue = queue.clone();
            std::thread::spawn(move || queue.run())
        };
        assert_eq!(Ok("next".to_owned()), rx.recv_timeout(Duration::from_secs(5)));

        queue.shutdown(&Context::default()).expect("shut down");
        assert!(matches!(run.join(), Ok(Ok(()))), "the workers end without a panic");
    }

    /// Extends D-009: at shutdown, a remaining Disconnect call that panics
    /// leaves the next ones made.
    #[test]
    fn deviation_d009_a_panicking_disconnect_leaves_the_remaining_calls_made_at_shutdown() {
        let (_node, queue, rx) = queue_with_a_faulty_session();
        queue.shutdown(&Context::default()).expect("shut down");
        assert_eq!(Ok("next".to_owned()), rx.try_recv());
    }

    /// A running queue of one worker whose Disconnect call for its one
    /// session has started and is held ([`held`]); the sender that lets the
    /// call finish, and the workers' thread.
    fn queue_with_a_call_in_progress()
    -> (Arc<DisconnectQueue>, mpsc::Sender<()>, std::thread::JoinHandle<Result<(), NodeError>>) {
        let ((started_tx, started), (release, release_rx)) = (mpsc::channel(), mpsc::channel());
        let node = Node::new(Config::new(), vec![held(started_tx, release_rx)]);
        let mut config = DisconnectQueueConfig::new();
        config.workers_num = 1;
        config.rate = 1000;
        let queue = Arc::new(DisconnectQueue::new(node.clone(), &config));
        let run = {
            let queue = queue.clone();
            std::thread::spawn(move || queue.run())
        };
        queue.enqueue(Session::new(&node, Arc::new(Idle), "/cable", None, "s", Vec::new())).expect("queued");
        started.recv_timeout(Duration::from_secs(5)).expect("the worker's call started");
        assert_eq!(0, queue.size(), "the worker took the session");
        (queue, release, run)
    }

    /// Pins D-201: the shutdown waits for a Disconnect call a worker is making, not only
    /// for the queued ones. Before, it returned while the call went on.
    #[test]
    fn the_shutdown_waits_for_a_call_in_progress() {
        let (queue, release, run) = queue_with_a_call_in_progress();
        let (done_tx, done) = mpsc::channel();
        let shutdown = {
            let queue = queue.clone();
            std::thread::spawn(move || {
                let _ = done_tx.send(queue.shutdown(&Context::default().with_timeout(Duration::from_secs(10))));
            })
        };
        assert!(done.recv_timeout(Duration::from_millis(200)).is_err(), "the shutdown waits for the call");

        release.send(()).expect("the call is held");
        assert_eq!(Ok(Ok(())), done.recv_timeout(Duration::from_secs(5)), "the shutdown ends with the call");
        shutdown.join().unwrap();
        assert!(matches!(run.join(), Ok(Ok(()))));
    }

    /// A call still in progress when the shutdown's time is up fails the
    /// shutdown, which returns then.
    #[test]
    fn the_shutdown_stops_waiting_for_a_call_in_progress_at_its_deadline() {
        let (queue, release, run) = queue_with_a_call_in_progress();
        let started = std::time::Instant::now();
        let res = queue.shutdown(&Context::default().with_timeout(Duration::from_millis(100)));
        assert_eq!(Err(NodeError("had no time to finish Disconnect calls in progress".into())), res);
        assert!(started.elapsed() < Duration::from_secs(5), "{:?}", started.elapsed());

        release.send(()).expect("the call is held");
        assert!(matches!(run.join(), Ok(Ok(()))));
    }

    /// A queue whose workers do not run, over a node whose Disconnect is
    /// [`held`], with one session queued per id; the receiver told when a
    /// call starts and the sender that lets one finish.
    fn queue_with_held_calls(sids: &[&str]) -> (Arc<Node>, Arc<DisconnectQueue>, mpsc::Receiver<()>, mpsc::Sender<()>) {
        let ((started_tx, started), (release, release_rx)) = (mpsc::channel(), mpsc::channel());
        let node = Node::new(Config::new(), vec![held(started_tx, release_rx)]);
        let queue = Arc::new(DisconnectQueue::new(node.clone(), &DisconnectQueueConfig::new()));
        for sid in sids {
            queue.enqueue(Session::new(&node, Arc::new(Idle), "/cable", None, sid, Vec::new())).expect("queued");
        }
        (node, queue, started, release)
    }

    /// The queue's shutdown with `ctx`, on a thread of its own: its result
    /// arrives on the receiver.
    fn shut_down(queue: &Arc<DisconnectQueue>, ctx: Context) -> mpsc::Receiver<Result<(), NodeError>> {
        let (done_tx, done) = mpsc::channel();
        let queue = queue.clone();
        std::thread::spawn(move || {
            let _ = done_tx.send(queue.shutdown(&ctx));
        });
        done
    }

    /// Pins D-230: a remaining Disconnect call that does not return holds the shutdown
    /// no longer than its deadline: the shutdown fails with the calls not
    /// made, that one included, and the next one is not made. Before, it
    /// waited for the call, past the deadline.
    #[test]
    fn deviation_d230_the_shutdown_stops_waiting_for_a_remaining_call_at_its_deadline() {
        let (_node, queue, started, release) = queue_with_held_calls(&["a", "b"]);
        let begun = std::time::Instant::now();
        let done = shut_down(&queue, Context::default().with_timeout(Duration::from_millis(500)));
        started.recv_timeout(Duration::from_secs(5)).expect("the first call started");

        let res = done.recv_timeout(Duration::from_secs(5));
        let _ = release.send(());
        assert_eq!(Ok(Err(NodeError("had no time to invoke Disconnect calls: ~2".into()))), res);
        assert!(begun.elapsed() < Duration::from_secs(5), "{:?}", begun.elapsed());
        assert!(started.recv_timeout(Duration::from_millis(200)).is_err(), "the next call is not made");
    }

    #[test]
    fn a_blocked_callback_does_not_keep_the_node_or_the_remaining_sessions() {
        let (node, queue, started, release) = queue_with_held_calls(&[]);
        let weak = Arc::downgrade(&node);
        let sessions = ["a", "b"].map(|sid| {
            let session = Session::new(&node, Arc::new(Idle), "/cable", None, sid, vec![]);
            let weak = Arc::downgrade(&session);
            queue.enqueue(session).unwrap();
            weak
        });
        let ctx = Context::default();
        let done = shut_down(&queue, ctx.clone());
        started.recv_timeout(Duration::from_secs(5)).unwrap();
        ctx.cancel.cancel();
        assert!(done.recv_timeout(Duration::from_secs(5)).unwrap().is_err());
        drop(node);
        assert!(weak.upgrade().is_none());
        assert!(sessions.iter().all(|s| s.upgrade().is_none()));
        release.send(()).unwrap();
    }

    /// Pins D-230: a cancelled context (a second signal) ends the wait for a remaining
    /// Disconnect call that does not return, also without a deadline.
    #[test]
    fn deviation_d230_a_second_signal_stops_the_wait_for_a_remaining_call() {
        let (_node, queue, started, release) = queue_with_held_calls(&["a"]);
        let ctx = Context::default();
        let done = shut_down(&queue, ctx.clone());
        started.recv_timeout(Duration::from_secs(5)).expect("the call started");
        assert!(done.recv_timeout(Duration::from_millis(100)).is_err(), "the shutdown waits for the call");

        ctx.cancel.cancel();
        let res = done.recv_timeout(Duration::from_secs(5));
        let _ = release.send(());
        assert_eq!(Ok(Err(NodeError("had no time to invoke Disconnect calls: ~1".into()))), res);
    }

    /// A shutdown whose context has ended makes no remaining call, and fails
    /// with all of them.
    #[test]
    fn a_shutdown_out_of_time_makes_no_remaining_call() {
        let (_node, queue, started, _release) = queue_with_held_calls(&["a", "b"]);
        let ctx = Context::default();
        ctx.cancel.cancel();
        assert_eq!(Err(NodeError("had no time to invoke Disconnect calls: ~2".into())), queue.shutdown(&ctx));
        assert!(started.try_recv().is_err(), "no call was made");
    }

    /// Remaining calls that return are all made, one by one, and the
    /// shutdown succeeds, also without a deadline.
    #[test]
    fn the_shutdown_makes_every_remaining_call_that_returns() {
        let (_node, queue, started, release) = queue_with_held_calls(&["a", "b", "c"]);
        for _ in 0..3 {
            release.send(()).expect("the calls are held");
        }
        assert_eq!(Ok(()), queue.shutdown(&Context::default()));
        assert_eq!(3, started.try_iter().count());
    }

    /// The system clock, with a throttle ticker that ticks once an hour.
    struct Hourly;

    impl Clock for Hourly {
        fn now(&self) -> Instant {
            crate::node::SystemClock.now()
        }
        fn after(&self, delay: Duration, f: Box<dyn FnOnce() + Send>) -> Box<dyn crate::node::Timer> {
            crate::node::SystemClock.after(delay, f)
        }
        fn ticker(&self, _: Duration) -> Arc<dyn crate::node::Ticker> {
            crate::node::SystemClock.ticker(Duration::from_secs(3600))
        }
    }

    /// Pins D-201: a worker waiting for a throttle tick with a session it took is not a
    /// call in progress: the shutdown takes the session back and makes its
    /// call without waiting for the tick, and returns at once, also with a
    /// context without a deadline.
    #[test]
    fn the_shutdown_makes_the_call_of_a_worker_waiting_for_its_tick() {
        let (started_tx, started) = mpsc::channel();
        let (release, release_rx) = mpsc::channel();
        release.send(()).expect("the call returns at once");
        let node = Node::new(Config::new(), vec![held(started_tx, release_rx), NodeOption::Clock(Arc::new(Hourly))]);
        let mut config = DisconnectQueueConfig::new();
        config.workers_num = 1;
        let queue = Arc::new(DisconnectQueue::new(node.clone(), &config));
        let run = {
            let queue = queue.clone();
            std::thread::spawn(move || queue.run())
        };
        queue.enqueue(Session::new(&node, Arc::new(Idle), "/cable", None, "s", Vec::new())).expect("queued");
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while queue.size() > 0 {
            assert!(std::time::Instant::now() < deadline, "the worker takes the session");
            std::thread::sleep(Duration::from_millis(1));
        }

        let begun = std::time::Instant::now();
        assert_eq!(Ok(()), queue.shutdown(&Context::default()));
        assert!(begun.elapsed() < Duration::from_secs(5), "{:?}", begun.elapsed());
        started.try_recv().expect("the shutdown made the call");

        assert!(matches!(run.join(), Ok(Ok(()))));
        assert!(started.try_recv().is_err(), "the worker made no second call");
    }

    /// The workers end with the shutdown, also those waiting for a throttle
    /// tick (one with the session it took, one with none): `run` returns.
    #[test]
    fn the_workers_end_with_the_shutdown() {
        let node = Node::new(Config::new(), vec![NodeOption::Clock(Arc::new(Hourly))]);
        let mut config = DisconnectQueueConfig::new();
        config.workers_num = 2;
        let queue = Arc::new(DisconnectQueue::new(node.clone(), &config));
        let (ran, run) = mpsc::channel();
        {
            let queue = queue.clone();
            std::thread::spawn(move || ran.send(queue.run()));
        }
        queue.enqueue(Session::new(&node, Arc::new(Idle), "/cable", None, "s", Vec::new())).expect("queued");
        let deadline = Instant::now() + Duration::from_secs(5);
        while queue.size() > 0 {
            assert!(Instant::now() < deadline, "a worker takes the session");
            std::thread::sleep(Duration::from_millis(1));
        }

        assert_eq!(Ok(()), queue.shutdown(&Context::default().with_timeout(Duration::from_secs(10))));
        assert_eq!(0, queue.running.count(), "the shutdown returns once the workers end");
        assert_eq!(Ok(Ok(())), run.recv_timeout(Duration::from_secs(2)), "the workers outlive the shutdown");
    }

    /// With a context without a deadline, the wait for calls in progress
    /// ends after 30 s: a call that never returns cannot hold a shutdown
    /// longer. A context with a deadline keeps it; one cancelled stays so.
    #[tokio::test(start_paused = true)]
    async fn without_a_deadline_the_wait_for_calls_in_progress_is_bounded() {
        let now = tokio::time::Instant::now();
        assert_eq!(Some(now + NO_DEADLINE_WAIT), bounded(&Context::default()).deadline);
        let soon = Context::default().with_timeout(Duration::from_secs(1));
        assert_eq!(soon.deadline, bounded(&soon).deadline);
        let cancelled = Context::default();
        cancelled.cancel.cancel();
        assert!(context_done(&bounded(&cancelled)));

        let in_flight = InFlight::default();
        let _stuck = in_flight.enter();
        tokio::time::advance(NO_DEADLINE_WAIT).await;
        let expired = Context { deadline: Some(now + NO_DEADLINE_WAIT), ..Context::default() };
        assert!(!in_flight.wait(&expired), "the wait gives up at the deadline");
    }

    /// The queue keeps what a session's Disconnect call needs, not the
    /// session: let go of by its transport, it is dropped at once, while the
    /// call is queued and while a worker holds it for a throttle tick. The
    /// call gets the session as it was when queued.
    #[test]
    fn a_queued_call_does_not_keep_its_session() {
        let (tx, called) = mpsc::channel();
        let record = on_disconnect(move |sid, env, ids, subscriptions| {
            let _ = tx.send((sid.to_owned(), env.clone(), ids.to_owned(), subscriptions.to_vec()));
        });
        let node = Node::new(Config::new(), vec![record, NodeOption::Clock(Arc::new(Hourly))]);
        let mut config = DisconnectQueueConfig::new();
        config.workers_num = 1;
        let queue = Arc::new(DisconnectQueue::new(node.clone(), &config));
        let enqueue = |sid: &str| {
            let headers = [("cookie".to_owned(), format!("id={sid}"))].into();
            let session = Session::new(&node, Arc::new(Idle), "/cable?a=1", Some(headers), sid, Vec::new());
            session.set_identifiers(&format!("user-{sid}"));
            session.subscriptions().add_channel("chat");
            session.update_env(&mut |env| env.merge_channel_state("chat", &[("k".to_owned(), "v".to_owned())].into()));
            let expected = (sid.to_owned(), session.get_env(), format!("user-{sid}"), vec!["chat".to_owned()]);
            let weak = Arc::downgrade(&session);
            queue.enqueue(session).expect("queued");
            let drop_deadline = Instant::now() + Duration::from_secs(2);
            while weak.upgrade().is_some() {
                assert!(Instant::now() < drop_deadline, "{sid}: the session is dropped once queued");
                std::thread::sleep(Duration::from_millis(1));
            }
            expected
        };

        let first = enqueue("held");
        let run = {
            let queue = queue.clone();
            std::thread::spawn(move || queue.run())
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        while queue.size() > 0 {
            assert!(Instant::now() < deadline, "the worker takes the call");
            std::thread::sleep(Duration::from_millis(1));
        }
        let expected = [first, enqueue("a"), enqueue("b")];
        assert_eq!(2, queue.size());

        assert_eq!(Ok(()), queue.shutdown(&Context::default()));
        assert_eq!(expected.to_vec(), called.try_iter().collect::<Vec<_>>(), "in order, the held one first");
        assert!(matches!(run.join(), Ok(Ok(()))));
    }

    /// The waiter is woken once the last call ends, not by each one: a
    /// shutdown that closes many sessions wakes once.
    #[test]
    fn only_the_last_call_to_end_wakes_the_waiter() {
        let calls = InFlight::default();
        let mut entered: Vec<_> = (0..1000).map(|_| calls.enter()).collect();
        let last = entered.pop();
        let wakeups = || calls.0.wakeups.load(Ordering::SeqCst);
        drop(entered);
        assert_eq!((1, 0), (calls.count(), wakeups()), "no wakeup while a call is in progress");

        let (done_tx, done) = mpsc::channel();
        {
            let calls = calls.clone();
            std::thread::spawn(move || done_tx.send(calls.wait(&Context::default())));
        }
        drop(last);
        assert_eq!(Ok(true), done.recv_timeout(Duration::from_secs(5)));
        assert_eq!((0, 1), (calls.count(), wakeups()));
    }

    /// The queue gives back the memory of a burst once it has drained.
    #[test]
    fn a_drained_queue_keeps_no_room_for_the_burst() {
        let mut config = DisconnectQueueConfig::new();
        config.max_backlog = 0;
        let queue = DisconnectQueue::new(Node::new(Config::new(), Vec::new()), &config);
        for _ in 0..20_000 {
            queue.enqueue(session()).expect("queued");
        }
        while queue.remove().is_some() {}
        let capacity = lock(&queue.state).queue.capacity();
        assert!(capacity <= 4 * State::KEPT_CAPACITY, "{capacity}");
    }
}
