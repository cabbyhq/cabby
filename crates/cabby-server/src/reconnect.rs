//! Waiting for a scheduled reconnect attempt while checking whether the
//! server answers again, so that a subscriber in backoff reconnects soon
//! after its server is back (the Redis subscriber, D-196, and the Postgres
//! `LISTEN` connection).

use std::future::Future;
use std::time::Duration;

use tokio::time::{Instant, Interval, MissedTickBehavior};
use tokio_util::sync::CancellationToken;

/// While a subscriber waits longer than this for a reconnect attempt, it
/// checks at most this often whether its server answers.
pub(crate) const PROBE_INTERVAL: Duration = Duration::from_secs(1);
/// How long one such check may take, connection setup included.
pub(crate) const PROBE_BUDGET: Duration = Duration::from_secs(1);

/// What ended the wait for a reconnect attempt.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Wake {
    /// The subscriber is stopping.
    Stop,
    /// The scheduled attempt is due.
    Due,
    /// The server answered a check first.
    Answered,
}

/// Waits until `deadline` (the scheduled reconnect attempt) or until `stop`.
/// With `probing`, and more than [`PROBE_INTERVAL`] to wait, it also runs
/// `probe` (whether the server answers) at most once per interval, one at a
/// time, each cut off after [`PROBE_BUDGET`], and ends at the first that
/// answers. Stopping, then the deadline, win over a check in progress, which
/// is dropped with its connection.
pub(crate) async fn wait_for_retry<F: Future<Output = bool>>(
    deadline: Instant,
    stop: &CancellationToken,
    probing: bool,
    mut probe: impl FnMut() -> F,
) -> Wake {
    let probing = probing && deadline.saturating_duration_since(Instant::now()) > PROBE_INTERVAL;
    let due = tokio::time::sleep_until(deadline);
    tokio::pin!(due);
    let mut ticks = interval(PROBE_INTERVAL);
    loop {
        let check = async {
            ticks.tick().await;
            tokio::time::timeout(PROBE_BUDGET, probe()).await.unwrap_or(false)
        };
        let answered = tokio::select! {
            biased;
            () = stop.cancelled() => return Wake::Stop,
            () = &mut due => return Wake::Due,
            answered = check, if probing => answered,
        };
        if answered {
            return Wake::Answered;
        }
    }
}

/// Ticks every `period`, the first a period from now; late ticks delay the
/// next ones rather than bunch up.
pub(crate) fn interval(period: Duration) -> Interval {
    let mut i = tokio::time::interval_at(Instant::now() + period, period);
    i.set_missed_tick_behavior(MissedTickBehavior::Delay);
    i
}
