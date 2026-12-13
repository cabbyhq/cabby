//! [`Node::drain`](super::Node::drain) on a paused clock: each session gets
//! a `server_restart` disconnect at a uniformly random time within the
//! window, once.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::time::Instant;

use super::test_support::{Fixture, counts};
use super::{
    Connection, ConnectionError, DisconnectQueue, DisconnectQueueConfig, Disconnector, METRICS_DISCONNECT_DISCARDED,
    Session,
};
use cabby_core::common::{CommandResult, ConnectResult, ControllerError, Outcome, SessionEnv};

use crate::node::{DisconnectReason, Drained};
use crate::rpc::Context;

const WINDOW: Duration = Duration::from_secs(2);
/// How often the test looks at the sessions (on the paused clock).
const TICK: Duration = Duration::from_millis(1);

/// `n` connected sessions.
fn sessions(f: &Fixture, n: usize) -> Vec<Arc<Session>> {
    (0..n).map(|i| f.session(&format!("s{i}"))).collect()
}

/// A connection keeping the text of what the session writes.
#[derive(Default)]
struct Written(Mutex<Vec<String>>);

impl Connection for Written {
    fn write(&self, msg: &[u8], _: std::time::Instant) -> Result<(), ConnectionError> {
        self.0.lock().unwrap().push(String::from_utf8_lossy(msg).into_owned());
        Ok(())
    }
    fn write_binary(&self, _: &[u8], _: std::time::Instant) -> Result<(), ConnectionError> {
        Ok(())
    }
    fn write_ping(&self, _: std::time::Instant) -> Result<(), ConnectionError> {
        Ok(())
    }
    fn read(&self) -> Result<Vec<u8>, ConnectionError> {
        Err(ConnectionError("websocket: close 1000 (normal)".into()))
    }
    fn close(&self, _: i32, _: &str) {}
}

/// When each session was seen closed, from `start`, looking every [`TICK`]
/// until `drain` resolves (`None` for one still open then); and how the
/// drain ended.
async fn close_times(
    sessions: &[Arc<Session>],
    start: Instant,
    drain: impl std::future::Future<Output = Drained>,
) -> (Vec<Option<Duration>>, Drained) {
    let mut seen = vec![None; sessions.len()];
    tokio::pin!(drain);
    let mut finished = None;
    loop {
        for (s, at) in sessions.iter().zip(seen.iter_mut()) {
            if at.is_none() && s.is_closed() {
                *at = Some(start.elapsed());
            }
        }
        if let Some(finished) = finished {
            return (seen, finished);
        }
        tokio::select! {
            done = &mut drain => finished = Some(done),
            () = tokio::time::sleep(TICK) => {}
        }
    }
}

/// Pins that a drain over [`WINDOW`] whose sessions closed at `times` finished.
/// Timers on the paused clock fire on 1 ms ticks: a session due in the
/// window's last tick closes as the window ends, and its detaching, on a
/// blocking thread, can still be in progress then (seen once:
/// `WindowOver { left: 0, detaching: 1 }`). Only that is let through.
fn assert_finished(drained: Drained, times: &[Option<Duration>]) {
    let last = times.iter().flatten().max().copied().unwrap_or_default();
    let closing_at_the_end = last + TICK >= WINDOW;
    assert!(
        drained == Drained::Finished
            || closing_at_the_end && matches!(drained, Drained::WindowOver { left: 0, detaching: 1.. }),
        "{drained:?}, last close at {last:?}"
    );
}

/// The number of `server_restart` disconnects counted, and of all others.
fn restarts(f: &Fixture) -> (u64, u64) {
    let (series, _) = counts(&f.metrics);
    let restart = DisconnectReason::ServerRestart.label();
    series.iter().fold((0, 0), |(r, o), (label, n)| if *label == restart { (r + n, o) } else { (r, o + n) })
}

/// Pins D-201: every session closes within the window, at times spread over it, in an
/// order other than the one they connected in; each gets the
/// `server_restart` disconnect with `reconnect: true` and counts one
/// `server_restart`. The drain returns within the window, finished.
#[tokio::test(start_paused = true)]
async fn sessions_close_at_random_times_within_the_window() {
    const N: usize = 100;
    let f = Fixture::new();
    let written = Arc::new(Written::default());
    let mut sessions = sessions(&f, N - 1);
    sessions.push(f.session_over("written", written.clone(), Vec::new()));
    let start = Instant::now();

    let (times, drained) = close_times(&sessions, start, f.node.drain(WINDOW, &Context::default())).await;

    assert_finished(drained, &times);
    assert!(start.elapsed() <= WINDOW, "the drain took {:?}", start.elapsed());
    let times: Vec<Duration> = times.into_iter().map(|t| t.expect("every session is closed")).collect();
    assert!(times.iter().all(|t| *t <= WINDOW), "{times:?}");
    let first_half = times.iter().filter(|t| **t < WINDOW / 2).count();
    assert!((1..N).contains(&first_half), "spread over the window: {first_half} of {N} in its first half");
    assert!(times.windows(2).any(|w| w[0] > w[1]), "in random order: {times:?}");

    assert_eq!((N as u64, 0), restarts(&f));
    let last = written.0.lock().unwrap().last().cloned().unwrap_or_default();
    assert_eq!(r#"{"type":"disconnect","reason":"server_restart","reconnect":true}"#, last);
}

/// Pins D-201: the drain's Disconnect calls are made at once, on the drain's
/// pool, rather than through the rate-limited queue: with sessions closing
/// far faster than the queue's rate and more of them than its backlog, every
/// session gets its call within the shutdown's budget and none is
/// discarded.
#[tokio::test(start_paused = true)]
async fn disconnect_calls_skip_the_rate_limited_queue() {
    const N: usize = 200;
    let f = Fixture::new();
    let mut config = DisconnectQueueConfig::new();
    (config.rate, config.max_backlog) = (1, 2);
    let queue = Arc::new(DisconnectQueue::new(f.node.clone(), &config));
    f.node.set_disconnector(queue.clone());
    let sessions = sessions(&f, N);
    sessions.iter().for_each(|s| s.mark_disconnectable(true));
    let start = Instant::now();
    let ctx = Context::default().with_timeout(WINDOW * 2);

    let (times, drained) = close_times(&sessions, start, f.node.drain(WINDOW, &ctx)).await;
    assert_finished(drained, &times);
    assert!(start.elapsed() <= WINDOW);
    f.node.shutdown(&ctx).expect("the shutdown");

    assert_eq!(N, f.disconnect_calls(), "every session got its Disconnect call");
    assert_eq!(0, f.counter(METRICS_DISCONNECT_DISCARDED));
    assert_eq!(0, queue.size());
    assert!(Instant::now() < start + WINDOW * 2, "within the budget");
}

/// A controller whose Disconnect calls take [`SLOW`]; the sessions it got
/// them for, in the order the calls started.
#[derive(Default)]
struct SlowDisconnect(Mutex<Vec<String>>);

impl SlowDisconnect {
    fn calls(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

const SLOW: Duration = Duration::from_millis(100);

impl cabby_core::common::Controller for SlowDisconnect {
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
    fn disconnect(&self, sid: &str, _: Option<&SessionEnv>, _: &str, _: &[String]) -> Result<(), ControllerError> {
        self.0.lock().unwrap().push(sid.to_owned());
        std::thread::sleep(SLOW);
        Ok(())
    }
}

/// Pins D-201: sessions close on schedule however long their Disconnect calls
/// take: with 2 detaching threads and calls of 100 ms (20 calls a second),
/// all 40 sessions close within a window of 1 s (real time), the drain
/// reports that it did not finish, and the shutdown then makes the calls the
/// window left.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sessions_close_on_schedule_whatever_disconnect_takes() {
    const N: usize = 40;
    const WINDOW: Duration = Duration::from_secs(1);
    let mut config = super::Config::new();
    config.shutdown_disconnect_pool_size = 2;
    let controller = Arc::new(SlowDisconnect::default());
    let f = Fixture::with_config_and_controller(config, controller.clone());
    let sessions = sessions(&f, N);
    sessions.iter().for_each(|s| s.mark_disconnectable(true));
    let start = Instant::now();

    let (times, drained) = close_times(&sessions, start, f.node.drain(WINDOW, &Context::default())).await;

    assert!(matches!(drained, Drained::WindowOver { left: 1.., .. }), "sessions are left to detach: {drained:?}");
    let slack = Duration::from_millis(500);
    assert!(start.elapsed() < WINDOW + slack, "the drain took {:?}", start.elapsed());
    let late: Vec<_> = times.iter().filter(|t| t.is_none_or(|t| t > WINDOW + slack)).collect();
    assert!(late.is_empty(), "closed late or not at all: {late:?} of {times:?}");
    assert_eq!((N as u64, 0), restarts(&f));
    assert!(controller.calls().len() < N, "calls are left for the shutdown");

    f.node.shutdown(&Context::default().with_timeout(Duration::from_secs(10))).expect("the shutdown");
    assert_eq!(N, controller.calls().len(), "every session got its call");
}

/// The shutdown makes the Disconnect calls of the sessions still open
/// before those of the sessions the drain closed but had no time to detach.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_shutdown_detaches_open_sessions_before_the_drain_s_left() {
    const N: usize = 8;
    let mut config = super::Config::new();
    config.shutdown_disconnect_pool_size = 1;
    let controller = Arc::new(SlowDisconnect::default());
    let f = Fixture::with_config_and_controller(config, controller.clone());
    sessions(&f, N).iter().for_each(|s| s.mark_disconnectable(true));

    let drained = f.node.drain(Duration::from_millis(300), &Context::default()).await;
    let Drained::WindowOver { left: 1.., detaching } = drained else { panic!("sessions are left: {drained:?}") };
    let late = f.session("late");
    late.mark_disconnectable(true);
    let before = controller.calls().len();
    f.node.shutdown(&Context::default().with_timeout(Duration::from_secs(10))).expect("the shutdown");

    let calls = controller.calls();
    assert_eq!(N + 1, calls.len(), "{calls:?}");
    assert!(calls.len() - before > 1, "the drain left sessions to detach: {calls:?}");
    // A call the drain had in progress may start after `before` was read.
    let late_at = calls.iter().position(|sid| sid == "late").expect("the open session's call");
    assert!(late_at <= before + detaching, "the open session first: {calls:?}, {before} before, {detaching} detaching");
}

/// Pins D-201: a session another thread closed but did not detach yet is
/// detached by the shutdown, once: one Disconnect call, no `server_restart`
/// message, and the closer's own detaching afterwards does nothing.
#[test]
fn a_closed_session_not_detached_yet_is_detached_once_by_the_shutdown() {
    let f = Fixture::new();
    let written = Arc::new(Written::default());
    let s = f.session_over("closed", written.clone(), Vec::new());
    s.mark_disconnectable(true);
    s.close();
    assert!(s.is_connected(), "its detaching is still to come");

    f.node.shutdown(&Context::default().with_timeout(Duration::from_secs(10))).expect("the shutdown");
    assert_eq!(1, f.disconnect_calls());
    assert!(!s.is_connected());
    s.disconnect_from_node();

    assert_eq!(1, f.disconnect_calls(), "detached once");
    assert!(written.0.lock().unwrap().is_empty(), "no message: {:?}", written.0.lock().unwrap());
    assert_eq!((0, 0), restarts(&f));
}

/// A session that closed before its time counts nothing more.
#[tokio::test(start_paused = true)]
async fn a_session_closed_before_its_time_counts_nothing_more() {
    let f = Fixture::new();
    let sessions = sessions(&f, 2);
    sessions[0].disconnect("bye", super::CLOSE_NORMAL_CLOSURE);

    let (times, drained) = close_times(&sessions, Instant::now(), f.node.drain(WINDOW, &Context::default())).await;

    assert_finished(drained, &times);
    assert!(sessions[1].is_closed());
    assert_eq!((1, 0), restarts(&f));
}

/// The drain stops when its context ends (the shutdown timeout, or a second
/// signal): the sessions due later stay connected, for the node's shutdown,
/// and the drain returns then, cut short with the sessions it did not close.
#[tokio::test(start_paused = true)]
async fn the_drain_stops_when_its_context_ends() {
    const N: usize = 100;
    let f = Fixture::new();
    let sessions = sessions(&f, N);
    let start = Instant::now();
    let ctx = Context::default().with_timeout(WINDOW / 2);

    let (times, drained) = close_times(&sessions, start, f.node.drain(WINDOW, &ctx)).await;

    assert_eq!(WINDOW / 2, start.elapsed());
    let closed = times.iter().flatten().count();
    assert!(matches!(drained, Drained::Cut { open, .. } if open == N - closed), "{drained:?}, {closed} closed");
    assert!((1..N).contains(&closed), "{closed} of {N} closed in the first half of the window");
    assert!(times.iter().flatten().all(|t| *t <= WINDOW / 2), "{times:?}");
    assert_eq!(closed as u64, restarts(&f).0);

    let cancelled = Context::default();
    cancelled.cancel.cancel();
    let open = sessions.iter().filter(|s| !s.is_closed()).count();
    assert!(matches!(f.node.drain(WINDOW, &cancelled).await, Drained::Cut { .. }));
    assert_eq!(open, sessions.iter().filter(|s| !s.is_closed()).count(), "a cancelled drain closes nothing");
    assert_eq!(start + WINDOW / 2, Instant::now(), "and returns at once");
}

/// Without sessions the drain returns at once, finished.
#[tokio::test(start_paused = true)]
async fn a_drain_without_sessions_returns_at_once() {
    let f = Fixture::new();
    let start = Instant::now();
    assert_eq!(Drained::Finished, f.node.drain(WINDOW, &Context::default()).await);
    assert_eq!(start, Instant::now());
}
