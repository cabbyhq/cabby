//! Publishing to Redis pub/sub channels from synchronous callers: one task
//! sends `PUBLISH`es in call order (pipelined in batches) over a commands
//! connection that is reopened when it fails.
//!
//! Upstream publishes synchronously (rueidis `Do`), so a stalled Redis holds
//! the publisher back. Here publications wait in a bounded queue
//! ([`QUEUE_CAPACITY`]); a caller that finds it full blocks until there is
//! room, which gives the same back-pressure with bounded memory. Replies may
//! take up to rueidis' `ConnWriteTimeout` ([`ConnectSpec::write_timeout`]);
//! a batch that times out is dropped and the connection reopened, as rueidis
//! fails the commands of a connection it gives up on. An idle connection is
//! checked with `PING` every keep-alive period, as rueidis does.
//!
//! In a Redis Cluster, `PUBLISH` is routed by the channel's slot and a
//! pipeline must stay within one slot, so a batch is split into one pipeline
//! per slot (sent concurrently; the order of each channel is kept).
//!
//! While Redis can't be reached, the dropped batches are logged once, when
//! publishing starts failing, and publishing again is logged with the number
//! of messages dropped meanwhile ([`Outage`]).
//!
//! A shutdown sends the publications queued until then, waiting for that at
//! most [`DRAIN_TIMEOUT`]; the ones still unsent then are dropped and counted
//! in a warning.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use cabby_core::logger::Level;
use cabby_core::utils::backpressure;
use redis::cluster_routing::Slot;
use tokio::sync::mpsc::{Receiver, Sender, channel};
use tokio_util::sync::CancellationToken;

use super::connect::{self, Commands, ConnectSpec, Signal};

/// Publications that may wait for Redis before callers are held back (the
/// size of rueidis' per-connection command ring).
pub(crate) const QUEUE_CAPACITY: usize = 1024;
/// Most messages sent in one pipeline.
const MAX_BATCH: usize = 512;
/// How long a shutdown waits for the queued publications to be sent.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(2);
/// The message of the idle check (`PING <message>`).
const IDLE_CHECK: &str = "cabby";

type Publication = (String, Vec<u8>);

pub(crate) struct Publisher {
    tx: Sender<Publication>,
    /// Asks the task to send what is queued, then stop.
    drain: CancellationToken,
    /// Stops the task at once.
    stop: CancellationToken,
    /// Set when the task has stopped.
    finished: Arc<Signal>,
}

impl Publisher {
    pub(crate) fn start(spec: ConnectSpec, context: &'static str) -> Self {
        let (tx, rx) = channel(QUEUE_CAPACITY);
        let (drain, stop, finished) = (CancellationToken::new(), CancellationToken::new(), Arc::new(Signal::default()));
        let task = run(spec, context, rx, drain.clone(), stop.clone());
        let done = Arc::clone(&finished);
        connect::runtime().spawn(async move {
            task.await;
            done.set();
        });
        Self { tx, drain, stop, finished }
    }

    /// Queues a `PUBLISH`, waiting while the queue is full (Redis is slower
    /// than the publishers, or unreachable).
    pub(crate) fn publish(&self, channel: &str, payload: Vec<u8>) {
        let _ = backpressure::send_blocking(&self.tx, (channel.to_owned(), payload), connect::runtime(), None);
    }

    /// Sends the publications queued so far and stops, waiting for that at
    /// most [`DRAIN_TIMEOUT`]; then what is left is dropped.
    pub(crate) fn shutdown(&self, remaining: Duration) {
        self.drain.cancel();
        if !self.finished.wait(remaining.min(DRAIN_TIMEOUT)) {
            self.stop.cancel();
        }
    }
}

#[cfg(test)]
impl Publisher {
    /// A publisher that hands its publications to the receiver instead of
    /// sending them to Redis.
    pub(crate) fn recording() -> (Self, Receiver<Publication>) {
        let (tx, rx) = channel(QUEUE_CAPACITY);
        let finished = Arc::new(Signal::default());
        finished.set();
        (Self { tx, drain: CancellationToken::new(), stop: CancellationToken::new(), finished }, rx)
    }
}

impl Drop for Publisher {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

fn log_error(context: &'static str, msg: &str, err: &redis::RedisError) {
    super::log(Level::Error, context, msg, &[("error", err.to_string())]);
}

/// Batches dropped because Redis could not be reached: the first failure is
/// logged, the following ones are counted, and the next batch that is sent
/// logs the number of messages dropped since.
#[derive(Debug, Default)]
struct Outage {
    /// Messages dropped since the first failure; `None` while publishing works.
    dropped: Option<usize>,
}

impl Outage {
    /// `count` messages were dropped after `err`; `msg` is logged when
    /// publishing worked until now.
    fn dropped(&mut self, context: &'static str, msg: &str, err: &redis::RedisError, count: usize) {
        match &mut self.dropped {
            Some(n) => *n += count,
            None => {
                log_error(context, msg, err);
                self.dropped = Some(count);
            }
        }
    }

    /// A batch reached Redis.
    fn published(&mut self, context: &'static str) {
        if let Some(n) = self.dropped.take() {
            super::log(Level::Info, context, "Redis publishing restored", &[("dropped", n.to_string())]);
        }
    }
}

/// A batch split into pipelines that can each be sent as one request.
struct Batch {
    pipes: Vec<redis::Pipeline>,
}

impl Batch {
    /// The number of messages in the batch.
    fn len(&self) -> usize {
        self.pipes.iter().map(redis::Pipeline::len).sum()
    }

    fn new(messages: Vec<Publication>, cluster: bool) -> Self {
        let pipe = |msgs: &mut dyn Iterator<Item = Publication>| {
            let mut p = redis::pipe();
            for (channel, payload) in msgs {
                p.cmd("PUBLISH").arg(channel).arg(payload).ignore();
            }
            p
        };
        if !cluster {
            return Self { pipes: vec![pipe(&mut messages.into_iter())] };
        }
        let mut order: Vec<Slot> = Vec::new();
        let mut by_slot: HashMap<Slot, Vec<Publication>> = HashMap::new();
        for m in messages {
            let slot = Slot::for_key(m.0.as_bytes());
            by_slot
                .entry(slot)
                .or_insert_with(|| {
                    order.push(slot);
                    Vec::new()
                })
                .push(m);
        }
        let pipes = order.into_iter().filter_map(|s| by_slot.remove(&s)).map(|m| pipe(&mut m.into_iter())).collect();
        Self { pipes }
    }
}

/// Publishes until the queue is closed, or is empty once `drain` is
/// cancelled; `stop` ends it at once, and the publications it leaves unsent
/// are counted in a warning.
async fn run(
    spec: ConnectSpec,
    context: &'static str,
    mut rx: Receiver<Publication>,
    drain: CancellationToken,
    stop: CancellationToken,
) {
    let mut unsent = 0;
    tokio::select! {
        biased;
        () = stop.cancelled() => {}
        () = publish(&spec, context, &mut rx, &drain, &mut unsent) => return,
    }
    let dropped = unsent + rx.len();
    if dropped > 0 {
        super::log(Level::Warn, context, "Redis publications dropped at shutdown", &[("count", dropped.to_string())]);
    }
}

/// [`run`]'s loop; `unsent` counts the publications taken from the queue and
/// not sent yet.
async fn publish(
    spec: &ConnectSpec,
    context: &'static str,
    rx: &mut Receiver<Publication>,
    drain: &CancellationToken,
    unsent: &mut usize,
) {
    let mut conn: Option<Commands> = None;
    let mut outage = Outage::default();
    loop {
        let idle_check = async {
            match spec.keepalive {
                Some(period) => tokio::time::sleep(period).await,
                None => std::future::pending().await,
            }
        };
        let first = tokio::select! {
            biased;
            m = rx.recv() => match m { Some(m) => m, None => return },
            // Reached only while nothing is queued.
            () = drain.cancelled() => return,
            () = idle_check, if conn.is_some() => {
                if let Some(c) = conn.as_mut() {
                    // With a message: on a cluster connection, a bare
                    // `PING` is one of the commands that open a node and
                    // gets the dial timeout (`NodeConnection`).
                    let mut cmd = redis::cmd("PING");
                    cmd.arg(IDLE_CHECK);
                    let pong: redis::RedisResult<redis::Value> = connect::within(spec.write_timeout, cmd.query_async(c)).await;
                    if pong.is_err() {
                        conn = None;
                    }
                }
                continue;
            }
        };
        let mut messages = Vec::with_capacity(rx.len().min(MAX_BATCH) + 1);
        messages.push(first);
        while messages.len() < MAX_BATCH {
            match rx.try_recv() {
                Ok(m) => messages.push(m),
                Err(_) => break,
            }
        }
        *unsent = messages.len();

        // One retry on a fresh connection, then the batch is dropped (upstream
        // ignores publish failures).
        let mut pending: Option<Batch> = None;
        let mut failure = None;
        for _ in 0..2 {
            if conn.is_none() {
                match spec.commands(Some(spec.write_timeout)).await {
                    Ok(c) => conn = Some(c),
                    Err(e) => {
                        failure = Some(("failed to connect to Redis", e));
                        break;
                    }
                }
            }
            let Some(c) = conn.as_ref() else { break };
            let batch = match pending.take() {
                Some(b) => b,
                None => Batch::new(std::mem::take(&mut messages), matches!(c, Commands::Cluster(_))),
            };
            let (failed, error) = send(c, batch, spec.write_timeout, context).await;
            let Some(error) = error else {
                failure = None;
                outage.published(context);
                break;
            };
            conn = None;
            pending = Some(failed);
            failure = Some(("failed to publish", error));
        }
        if let Some((msg, e)) = failure {
            let count = pending.as_ref().map_or(messages.len(), Batch::len);
            outage.dropped(context, msg, &e, count);
        }
        *unsent = 0;
    }
}

/// Sends every pipeline of `batch`; returns those that failed because of the
/// connection (to retry) with the first such error. Pipelines Redis rejected
/// are logged and not retried.
async fn send(
    conn: &Commands,
    batch: Batch,
    timeout: Duration,
    context: &'static str,
) -> (Batch, Option<redis::RedisError>) {
    let requests = batch.pipes.into_iter().map(|pipe| {
        let mut c = conn.clone();
        async move {
            let sent: redis::RedisResult<()> = connect::within(timeout, pipe.query_async(&mut c)).await;
            (pipe, sent)
        }
    });
    let mut failed = Vec::new();
    let mut error = None;
    for (pipe, sent) in futures_util::future::join_all(requests).await {
        match sent {
            Ok(()) => {}
            Err(e) if e.code().is_some() && !e.is_io_error() => log_error(context, "failed to publish", &e),
            Err(e) => {
                error.get_or_insert(e);
                failed.push(pipe);
            }
        }
    }
    (Batch { pipes: failed }, error)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_exhausted_shutdown_budget_stops_a_stalled_publisher_immediately() {
        let (mut publisher, _rx) = Publisher::recording();
        publisher.finished = Arc::new(Signal::default());
        let start = std::time::Instant::now();
        publisher.shutdown(Duration::ZERO);
        assert!(publisher.stop.is_cancelled());
        assert!(start.elapsed() < Duration::from_secs(1));
    }

    #[test]
    fn cluster_batches_are_split_by_slot_keeping_channel_order() {
        let msgs: Vec<Publication> =
            ["a", "b", "a", "{a}x", "c"].iter().map(|c| (c.to_string(), b"1".to_vec())).collect();
        assert_eq!(1, Batch::new(msgs.clone(), false).pipes.len());
        let batch = Batch::new(msgs, true);
        // "a" and "{a}x" share a slot (hash tag); "b" and "c" have their own.
        assert_eq!(3, batch.pipes.len());
        assert_eq!(3, batch.pipes[0].len());
    }

    /// On a Redis Cluster, the idle check may take up to the write timeout,
    /// as any reply does: a check answered after 2 s (dial timeout 50 ms,
    /// write timeout 4 s) keeps the connection, and the next publication goes
    /// out on it. The commands the `redis` crate sends to open a node (a bare
    /// `PING`) keep the dial timeout. The check used to get the dial timeout
    /// too, so a slower answer dropped the connection.
    #[test]
    fn idle_checks_on_a_cluster_take_the_write_timeout() {
        use std::time::Instant;

        use super::super::RedisConfig;
        use super::super::sentinel_tests::{Fake, Script, cluster_slots};

        let spec = |addr: std::net::SocketAddr| {
            let url = format!("redis://{addr}?addr={addr}&dial_timeout=50ms&write_timeout=4s");
            RedisConfig { url, keepalive_ping_interval: 1, ..RedisConfig::new() }.connect_spec().unwrap()
        };
        let release = Arc::new(Signal::default());
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let master = Fake::serving(
            listener,
            Script {
                replies: vec![("CLUSTER SLOTS", cluster_slots(&[addr]))],
                held: vec![("PING cabby", release.clone())],
                ..Script::default()
            },
        );
        let publisher = Publisher::start(spec(addr), "test");
        publisher.publish("ch", b"1".to_vec());
        assert!(master.wait_stalled(Duration::from_secs(5)), "no idle check");
        let connections = master.connections();
        std::thread::sleep(Duration::from_secs(2));
        release.set();
        publisher.publish("ch", b"2".to_vec());
        let started = Instant::now();
        while master.count("PUBLISH") < 2 && started.elapsed() < Duration::from_secs(5) {
            std::thread::sleep(Duration::from_millis(10));
        }
        publisher.shutdown(DRAIN_TIMEOUT);
        assert_eq!(2, master.count("PUBLISH"));
        assert_eq!(connections, master.connections(), "the check dropped the connection");

        // A node that holds the bare `PING` that opens its connection.
        let release = Arc::new(Signal::default());
        let node = Fake::scripted(Script { held: vec![("PING", release.clone())], ..Script::default() });
        let spec = spec(node.addr);
        let started = Instant::now();
        let opened =
            connect::wait_on(
                Duration::from_secs(5),
                async move { spec.commands(Some(spec.write_timeout)).await.map(drop) },
            );
        let elapsed = started.elapsed();
        release.set();
        assert!(matches!(opened, Some(Err(_))), "{opened:?}");
        assert!(elapsed < Duration::from_secs(1), "{elapsed:?}");
    }
}
