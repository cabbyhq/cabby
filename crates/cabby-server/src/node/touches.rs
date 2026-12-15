//! Session cache touches, sent by a background thread.
//!
//! A connected session of the extended protocol touches its cache entry
//! every half of the sessions TTL (its keepalive timer). The timer callbacks
//! run on the node's task pool, next to every session's ping; a touch that
//! waited there for a broker that does not answer would hold a pool thread
//! for the broker's timeout, and enough of them would delay pings. So the
//! timer only queues the touch here, and one thread per node sends the
//! queued touches in batches ([`Node::touch_sessions`], one request per
//! batch where the broker can), as the Redis broker sends presence touches.
//!
//! A touch only extends an entry's TTL, so one may be lost: the queue holds
//! at most [`QUEUE_SIZE`] touches, and a touch that finds it full (the broker
//! is not keeping up) is dropped and counted; the count is logged at most
//! once per [`LOG_INTERVAL`]. A session whose touch still waits in the
//! queue is not queued again, so a session that keeps ticking while the
//! broker falls behind takes one place. A queued touch whose session closed
//! meanwhile is not sent (its disconnect touches the entry itself). A touch
//! is not tried again: the touches the broker fails are counted and logged
//! at most once per [`LOG_INTERVAL`], with the first failure of the batch
//! that logs them. A batch whose broker call panics is given up, and the
//! sender goes on with the next. A commit, which writes the entry, is never
//! queued: it runs in the session's command and the next command waits for
//! it.

use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, Weak};
use std::time::{Duration, Instant};

use cabby_core::broker::TouchFailures;
use cabby_core::log_warn;
use cabby_core::logger::Logger;

use super::{Node, Session};

/// The most touches waiting to be sent.
pub(super) const QUEUE_SIZE: usize = 8192;
/// The most touches sent in one batch.
pub(super) const BATCH: usize = 512;
/// How often dropped touches, and touches that failed, are logged at most.
const LOG_INTERVAL: Duration = Duration::from_secs(10);
/// How long the sender thread waits for touches before it exits.
const IDLE_TIMEOUT: Duration = Duration::from_secs(30);

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Touches counted for a log line, which comes at most once per
/// [`LOG_INTERVAL`].
#[derive(Default)]
struct Tally {
    /// Counted since the last line.
    count: usize,
    /// When the last line was logged.
    logged: Option<Instant>,
}

impl Tally {
    /// Counts `n` more; when a line is due, the count for it (and the count
    /// starts again).
    fn add(&mut self, n: usize) -> Option<usize> {
        self.count += n;
        if self.logged.is_some_and(|at| at.elapsed() < LOG_INTERVAL) {
            return None;
        }
        self.logged = Some(Instant::now());
        Some(std::mem::take(&mut self.count))
    }
}

#[derive(Default)]
struct State {
    sessions: VecDeque<Arc<Session>>,
    closed: bool,
    /// A sender thread runs.
    sending: bool,
    /// Touches that found the queue full.
    dropped: Tally,
    /// Touches the broker failed.
    failed: Tally,
}

struct Queue {
    capacity: usize,
    state: Mutex<State>,
    queued: Condvar,
    log: Logger,
}

impl Queue {
    fn new(capacity: usize, log: Logger) -> Self {
        Self { capacity, state: Mutex::default(), queued: Condvar::new(), log }
    }

    /// The next batch, waiting up to [`IDLE_TIMEOUT`] for one; `None` (and
    /// the sender is gone) when none came.
    fn next_batch(&self) -> Option<Vec<Arc<Session>>> {
        let st = lock(&self.state);
        let (mut st, _) = self
            .queued
            .wait_timeout_while(st, IDLE_TIMEOUT, |st| !st.closed && st.sessions.is_empty())
            .unwrap_or_else(PoisonError::into_inner);
        if st.sessions.is_empty() {
            st.sending = false;
            return None;
        }
        let n = st.sessions.len().min(BATCH);
        let batch: Vec<Arc<Session>> = st.sessions.drain(..n).collect();
        batch.iter().for_each(|s| s.touch_queued.store(false, Ordering::Relaxed));
        Some(batch)
    }

    /// Counts the touches of a batch that the broker failed, and logs them
    /// with the batch's first failure when a line is due.
    fn failed(&self, failures: &TouchFailures) {
        let due = lock(&self.state).failed.add(failures.failed);
        if let Some(failed) = due {
            log_warn!(self.log, "session cache touches failed", "failed" => failed, "error" => &failures.first.message);
        }
    }
}

/// The node's queue of session cache touches and its sender thread (see the
/// module docs).
pub(super) struct Touches {
    queue: Arc<Queue>,
}

impl Touches {
    pub(super) fn new(log: Logger) -> Self {
        Self::with_capacity(QUEUE_SIZE, log)
    }

    fn with_capacity(capacity: usize, log: Logger) -> Self {
        Self { queue: Arc::new(Queue::new(capacity, log)) }
    }

    /// Discards pending touches and wakes an idle sender.
    pub(super) fn shutdown(&self) {
        let sessions = {
            let mut st = lock(&self.queue.state);
            st.closed = true;
            std::mem::take(&mut st.sessions)
        };
        self.queue.queued.notify_all();
        for session in sessions {
            session.touch_queued.store(false, Ordering::Relaxed);
        }
    }

    /// Queues `session`'s touch, sent on `node`'s behalf by the sender thread
    /// (started when none runs); nothing to do when its touch is queued
    /// already, dropped when the queue is full.
    pub(super) fn push(&self, node: &Arc<Node>, session: Arc<Session>) {
        let mut st = lock(&self.queue.state);
        if st.closed || session.touch_queued.load(Ordering::Relaxed) {
            return;
        }
        if st.sessions.len() >= self.queue.capacity {
            if let Some(dropped) = st.dropped.add(1) {
                drop(st);
                log_warn!(self.queue.log, "session cache touches dropped: the broker is not keeping up", "dropped" => dropped);
            }
            return;
        }
        session.touch_queued.store(true, Ordering::Relaxed);
        st.sessions.push_back(session);
        if st.sending {
            drop(st);
            self.queue.queued.notify_one();
            return;
        }
        st.sending = true;
        drop(st);
        let (queue, node) = (Arc::clone(&self.queue), Arc::downgrade(node));
        let spawned = std::thread::Builder::new().name("cabby-session-touch".into()).spawn(move || send(&queue, &node));
        if spawned.is_err() {
            // Out of threads: the next touch tries again.
            lock(&self.queue.state).sending = false;
        }
    }
}

/// The sender thread: sends the queued touches until none comes for a while
/// or the node is gone.
fn send(queue: &Queue, node: &Weak<Node>) {
    while let Some(batch) = queue.next_batch() {
        let Some(node) = node.upgrade() else {
            lock(&queue.state).sending = false;
            return;
        };
        // A batch whose broker call panics must not take the sender with it
        // (as a task must not take a pool's worker): the next batch is sent.
        if let Ok(Err(failures)) = catch_unwind(AssertUnwindSafe(|| node.touch_sessions(&batch))) {
            queue.failed(&failures);
        }
    }
}

#[cfg(test)]
mod tests {
    use cabby_core::broker::BrokerError;

    use super::*;
    use crate::node::{Config, Connection, ConnectionError};

    struct Silent;

    impl Connection for Silent {
        fn write(&self, _msg: &[u8], _deadline: Instant) -> Result<(), ConnectionError> {
            Ok(())
        }
        fn write_binary(&self, _msg: &[u8], _deadline: Instant) -> Result<(), ConnectionError> {
            Ok(())
        }
        fn write_ping(&self, _deadline: Instant) -> Result<(), ConnectionError> {
            Ok(())
        }
        fn read(&self) -> Result<Vec<u8>, ConnectionError> {
            Err(ConnectionError("closed".into()))
        }
        fn close(&self, _code: i32, _reason: &str) {}
    }

    fn session(node: &Arc<Node>, sid: &str) -> Arc<Session> {
        Session::new(node, Arc::new(Silent), "/cable", None, sid, Vec::new())
    }

    /// Touches with a sender that is "running" but takes nothing: the queue
    /// only fills.
    fn stalled(capacity: usize) -> Touches {
        let touches = Touches::with_capacity(capacity, Logger::default());
        lock(&touches.queue.state).sending = true;
        touches
    }

    #[test]
    fn shutdown_wakes_an_idle_sender() {
        let node = Node::new(Config::new(), Vec::new());
        let touches = Touches::new(Logger::default());
        let session = session(&node, "client");
        touches.push(&node, session.clone());
        crate::node::test_support::wait_until("the sender took its batch", || {
            !session.touch_queued.load(Ordering::Relaxed)
        });
        touches.shutdown();
        crate::node::test_support::wait_until("the sender stopped", || !lock(&touches.queue.state).sending);
        touches.push(&node, session);
        assert!(!lock(&touches.queue.state).sending);
    }

    /// Touches past the queue's capacity are dropped and counted; the count
    /// is logged with the first drop of a period.
    #[test]
    fn touches_past_the_capacity_are_dropped_and_counted() {
        let node = Node::new(Config::new(), Vec::new());
        let touches = stalled(2);
        for i in 0..5 {
            touches.push(&node, session(&node, &i.to_string()));
        }
        let st = lock(&touches.queue.state);
        assert_eq!(2, st.sessions.len());
        assert!(st.dropped.logged.is_some(), "the first drop is logged");
        assert_eq!(2, st.dropped.count, "the drops after the logged one are counted for the next line");
    }

    /// The touches the broker fails are logged with the first batch that
    /// has some; the failures of the batches after it, within the interval,
    /// are counted for the next line.
    #[test]
    fn failed_touches_are_logged_at_most_once_per_interval() {
        let queue = Queue::new(QUEUE_SIZE, Logger::default());
        let failures = |failed| TouchFailures::all(failed, BrokerError { message: "no answer".into() });

        queue.failed(&failures(3));
        queue.failed(&failures(2));
        queue.failed(&failures(1));

        let st = lock(&queue.state);
        assert!(st.failed.logged.is_some(), "the first batch's failures are logged");
        assert_eq!(3, st.failed.count, "the later failures are counted for the next line");
    }

    /// A session whose touch waits in the queue is not queued again, so it
    /// takes one place whatever the number of its keepalive ticks; once its
    /// touch has been taken, its next one is queued.
    #[test]
    fn a_session_waits_in_the_queue_once() {
        let node = Node::new(Config::new(), Vec::new());
        let touches = stalled(2);
        let (a, b) = (session(&node, "a"), session(&node, "b"));
        for _ in 0..3 {
            touches.push(&node, Arc::clone(&a));
        }
        touches.push(&node, Arc::clone(&b));
        {
            let st = lock(&touches.queue.state);
            assert_eq!((0, None), (st.dropped.count, st.dropped.logged), "nothing is dropped");
        }

        let batch = touches.queue.next_batch().expect("a batch");
        assert!(batch.len() == 2 && Arc::ptr_eq(&batch[0], &a) && Arc::ptr_eq(&batch[1], &b), "{batch:?}");
        touches.push(&node, Arc::clone(&a));
        assert_eq!(1, lock(&touches.queue.state).sessions.len(), "queued again");
    }

    /// The sender sends batches of at most [`BATCH`] touches, in the order
    /// they were queued, then exits when nothing comes.
    #[test]
    fn batches_are_taken_in_order() {
        let node = Node::new(Config::new(), Vec::new());
        let queue = Queue::new(QUEUE_SIZE, Logger::default());
        let sessions: Vec<Arc<Session>> = (0..BATCH + 1).map(|i| session(&node, &i.to_string())).collect();
        lock(&queue.state).sessions.extend(sessions.iter().cloned());
        let first = queue.next_batch().expect("a batch");
        assert_eq!(BATCH, first.len());
        assert!(first.iter().zip(&sessions).all(|(a, b)| Arc::ptr_eq(a, b)));
        let second = queue.next_batch().expect("a batch");
        assert!(Arc::ptr_eq(&second[0], &sessions[BATCH]));
    }
}
