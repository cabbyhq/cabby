//! `--pubsub=postgres` (D-070): cross-node pub/sub over `LISTEN`/`NOTIFY`.
//!
//! Streams are hashed into [`SHARDS`] channels (`<channel>_0` ..
//! `<channel>_15`) rather than one channel per stream: stream names may be
//! longer than PostgreSQL's 63-byte identifiers and contain any character, and
//! `LISTEN` per stream would mean thousands of them. A node listens to a shard
//! while at least one of its local streams hashes into it, and delivers a
//! message only when its stream is subscribed locally. Remote commands use
//! `<channel>_cmd`, which every node listens to.
//!
//! Payloads are JSON envelopes: `{"t":"s","m":<message>}` for a stream
//! message, `{"t":"c","m":<command>}` for a remote command. `NOTIFY` payloads
//! must stay under 8000 bytes, so an envelope larger than
//! [`INLINE_LIMIT`] is stored in `<prefix>pubsub_overflow` (for 60 seconds)
//! and the notification carries its row and, for a stream message or whisper
//! whose stream name is at most [`REF_STREAM_LIMIT`] bytes and has no NUL
//! (which Postgres text cannot hold), its stream:
//! `{"t":"ref","id":123,"s":"chat_42"}`. Receivers read the row, unless the
//! stream is one of the shard's that they do not deliver; a background task
//! deletes expired rows, in batches, on a connection of its own.
//!
//! As with Redis and NATS, a node receives its own publications through
//! pub/sub: the broker publishes, and every node, this one included, delivers
//! the message to its clients when it comes back. Publications wait in a
//! bounded queue ([`QUEUE_CAPACITY`]); a caller that finds it full blocks
//! until there is room. A shutdown sends the queued publications first,
//! waiting at most [`DRAIN_TIMEOUT`]; what is left then is dropped, counted
//! as unpublished and logged.
//!
//! A stream subscribed while its shard is not listened to yet on the live
//! connection is reported to the node's activations until the `LISTEN` is
//! done, so the node waits for it before confirming a subscription (D-105).
//!
//! Messages reach the node through a [`CatchUp`]: once the `LISTEN`
//! connection is back after a loss, the messages its streams missed
//! meanwhile are read from a broker whose history all servers share and
//! delivered (D-146).
//!
//! Notifications wait for the node in a bounded queue ([`crate::inbox`],
//! D-229): one that finds it full ([`inbox::CAPACITY`] notifications or
//! [`inbox::BYTES`]; bytes only when the catch-up is off) is dropped and
//! counted (`postgres_dropped_total`); once the dispatcher takes the
//! notifications queued before it, the drops are logged (at most once a
//! second) and the catch-up reads the dropped messages from the history,
//! for the streams of the shards they came on (every shard, for the commands
//! channel), once the notifications received before the drops on that
//! shard's channel are delivered.
//!
//! The dispatcher reads overflow rows off its path, up to
//! [`READS_IN_FLIGHT`] at a time: a shard's notification waits only for the
//! reads of earlier notifications on its own channel, so each shard's
//! messages reach the node in order and a slow read holds back its own
//! shard only; a command waits for every read before it, so it never
//! overtakes an earlier message. A row that expired or could not be read
//! counts as dropped and its stream is read back from the history. At most
//! [`WAITING_LIMIT`] notifications wait behind reads; beyond that the
//! dispatcher takes no more from its queue until reads end.

use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use cabby_core::common::{RemoteCommandMessage, StreamMessage, pub_sub_message_from_json};
use cabby_core::logger::{LogValuer, Logger, compact_value_bytes};
use cabby_core::pubsub::{
    Activations, Carries, CatchUp, Dropped, Handler, PubSubError, Published, Received, Subscriber, drop_misrouted,
};
use cabby_core::utils::backpressure;
use cabby_core::{log_debug, log_error, log_info, log_warn};
use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use serde_json::value::RawValue;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::connect::{self, ConnectSpec, ListenSink, Listener, Params, Pool};
use super::{Metrics, Names, OVERFLOW, PgError, PostgresConfig, SHARDS, limit_text, no_answer, schema, shard};
use crate::inbox::{self, Inbox, Outbox};

/// The largest envelope sent inline (bytes); larger ones spill over.
pub const INLINE_LIMIT: usize = 7500;
/// The longest stream name (bytes) a spilled envelope's notification
/// carries; even with every byte escaped it stays below `NOTIFY`'s 8000.
pub const REF_STREAM_LIMIT: usize = 1024;
/// Publications that may wait for Postgres before callers are held back (as
/// the Redis publisher, D-040).
pub const QUEUE_CAPACITY: usize = 1024;
/// Most publications sent in one pipelined batch.
const MAX_BATCH: usize = 64;
/// How long a spilled payload is kept.
const OVERFLOW_TTL_SECS: i64 = 60;
/// How often expired overflow rows are deleted.
const SWEEP_INTERVAL: Duration = Duration::from_secs(30);
/// Expired overflow rows deleted per statement (each its own transaction).
const SWEEP_BATCH: i64 = 10_000;
/// How long one sweep may delete; the next one goes on from there.
const SWEEP_BUDGET: Duration = Duration::from_secs(10);
/// The server-side limits of a sweep statement: in all, and waiting for a
/// lock on the table (rows locked by others are skipped).
const SWEEP_STATEMENT_TIMEOUT: Duration = Duration::from_secs(5);
const SWEEP_LOCK_TIMEOUT: Duration = Duration::from_secs(2);
/// The server limits Cabby sets on the sweep connection, for errors.
const SWEEP_LIMITS: &[(&str, &str)] = &[
    ("statement_timeout", "Cabby's limit for one sweep statement, 5s; the next sweep goes on"),
    ("lock_timeout", "Cabby waits at most 2s for a lock another session holds; the next sweep tries again"),
];
/// How long `start` waits for the `LISTEN` connection.
const START_WAIT: Duration = Duration::from_secs(10);
/// How long a shutdown waits for the queued publications to be sent.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(2);
/// Command connections for publishing and reading spilled payloads.
const POOL_SIZE: usize = 2;
/// Most overflow rows the dispatcher reads at once (pipelined on the pool's
/// connections).
pub const READS_IN_FLIGHT: usize = 8;
/// Most notifications waiting for overflow row reads.
pub const WAITING_LIMIT: usize = inbox::CAPACITY;

/// What a `NOTIFY` payload holds.
#[derive(Debug, PartialEq, Eq)]
pub enum Envelope<'a> {
    /// A stream message or a remote command (the pub/sub JSON).
    Inline(&'a [u8]),
    /// An overflow row, with its stream when the notification names it.
    Ref { id: i64, stream: Option<Cow<'a, str>> },
}

#[derive(serde::Deserialize)]
struct RawEnvelope<'a> {
    t: &'a str,
    #[serde(borrow, default)]
    m: Option<&'a RawValue>,
    #[serde(default)]
    id: Option<i64>,
    #[serde(borrow, default)]
    s: Option<Cow<'a, str>>,
}

/// One publication in the publisher's queue: the channel, the envelope and,
/// for an envelope that spills over, the stream its notification names.
#[derive(Debug)]
struct Publication {
    channel: String,
    envelope: String,
    stream: Option<String>,
}

/// Encodes a stream message (`"s"`) or remote command (`"c"`) envelope.
pub fn encode(kind: &str, message_json: &[u8]) -> String {
    let mut out = String::with_capacity(message_json.len() + 16);
    out.push_str("{\"t\":\"");
    out.push_str(kind);
    out.push_str("\",\"m\":");
    out.push_str(&String::from_utf8_lossy(message_json));
    out.push('}');
    out
}

/// The notification for a spilled envelope (the publisher's statement
/// writes the same JSON, spaced as `json_build_object` spaces it).
pub fn reference(id: i64, stream: Option<&str>) -> String {
    serde_json::json!({"t": "ref", "id": id, "s": stream}).to_string()
}

/// The stream a spilled `envelope`'s notification names: `stream`, unless
/// the envelope goes inline, the name is longer than [`REF_STREAM_LIMIT`],
/// or it has a NUL (Postgres would refuse it as text, and the publication
/// with it). Without one, receivers read the row.
fn ref_stream(stream: Option<&str>, envelope: &str) -> Option<String> {
    stream.filter(|s| s.len() <= REF_STREAM_LIMIT && !s.contains('\0') && spills(envelope)).map(str::to_owned)
}

/// Whether an envelope must spill over.
pub fn spills(envelope: &str) -> bool {
    envelope.len() > INLINE_LIMIT
}

/// Decodes an envelope.
pub fn decode(payload: &str) -> Result<Envelope<'_>, String> {
    let env: RawEnvelope<'_> = serde_json::from_str(payload).map_err(|e| e.to_string())?;
    match (env.t, env.m, env.id) {
        ("s" | "c", Some(m), _) => Ok(Envelope::Inline(m.get().as_bytes())),
        ("ref", _, Some(id)) => Ok(Envelope::Ref { id, stream: env.s }),
        (t, _, _) => Err(format!("unknown envelope type {t:?}")),
    }
}

/// Upstream `Publish`'s debug record.
fn log_publish(log: &Logger, channel: &str, msg: Published<'_>) {
    log_debug!(log, "publish message", "channel" => channel, "data" => msg.log_value());
}

struct Running {
    listener: Listener,
    tx: mpsc::Sender<Publication>,
    stop: CancellationToken,
    /// Asks the publisher to send what is queued, then stop.
    drain: CancellationToken,
    publisher: tokio::task::JoinHandle<()>,
    /// What the publisher left unsent when it was stopped ([`Unsent`]).
    unsent: Arc<AtomicUsize>,
}

#[derive(Default)]
struct Subscriptions {
    streams: HashSet<String>,
    shards: [usize; SHARDS],
}

/// Cross-node pub/sub over PostgreSQL `LISTEN`/`NOTIFY`.
pub struct PostgresSubscriber {
    /// The node, through the catch-up (D-146).
    catch_up: Arc<CatchUp>,
    names: Names,
    spec: Arc<ConnectSpec>,
    auto_migrate: bool,
    metrics: Metrics,
    log: Logger,
    subscriptions: Arc<Mutex<Subscriptions>>,
    running: Arc<Mutex<Option<Running>>>,
    /// How often expired overflow rows are deleted ([`SWEEP_INTERVAL`]).
    sweep_interval: Duration,
    /// Streams waiting for their shard's `LISTEN` (D-105).
    activations: Option<Arc<Activations>>,
}

/// Waits until a subscriber listens to a stream's shard, without holding any
/// of its locks (tests, and callers that need a subscription to be live).
#[derive(Clone)]
pub struct ListenProbe {
    names: Names,
    subscriptions: Arc<Mutex<Subscriptions>>,
    running: Arc<Mutex<Option<Running>>>,
}

impl ListenProbe {
    fn waiter(&self) -> Option<connect::ListenWaiter> {
        self.running.lock().unwrap_or_else(PoisonError::into_inner).as_ref().map(|r| r.listener.waiter())
    }

    /// Waits up to `timeout` until `stream`'s shard is listened to; true at
    /// once when `stream` is not subscribed.
    pub fn wait_stream(&self, stream: &str, timeout: Duration) -> bool {
        if !self.subscriptions.lock().unwrap_or_else(PoisonError::into_inner).streams.contains(stream) {
            return true;
        }
        self.waiter().is_some_and(|w| w.wait_listening(&self.names.stream_channel(stream), timeout))
    }

    /// Waits up to `timeout` until every wanted channel is listened to.
    pub fn wait_ready(&self, timeout: Duration) -> bool {
        self.waiter().is_some_and(|w| w.wait_ready(timeout))
    }
}

impl PostgresSubscriber {
    /// A [`ListenProbe`] for this subscriber.
    pub fn probe(&self) -> ListenProbe {
        ListenProbe {
            names: self.names.clone(),
            subscriptions: self.subscriptions.clone(),
            running: self.running.clone(),
        }
    }

    pub fn new(node: Arc<dyn Handler>, config: &PostgresConfig, metrics: Metrics) -> Result<Self, PubSubError> {
        let names = Names::from_config(config).map_err(PubSubError)?;
        let spec = ConnectSpec::from_config(config, "--pubsub=postgres").map_err(PubSubError)?;
        Ok(Self {
            names,
            spec: Arc::new(spec),
            auto_migrate: config.auto_migrate,
            metrics,
            log: super::logger("pubsub"),
            subscriptions: Arc::new(Mutex::new(Subscriptions::default())),
            running: Arc::new(Mutex::new(None)),
            sweep_interval: SWEEP_INTERVAL,
            activations: node.activations(),
            catch_up: CatchUp::new(node, super::logger("pubsub")),
        })
    }

    /// Deletes expired overflow rows every `interval` instead of every
    /// [`SWEEP_INTERVAL`] (tests); takes effect at `start`.
    #[doc(hidden)]
    #[must_use]
    pub fn with_sweep_interval(mut self, interval: Duration) -> Self {
        self.sweep_interval = interval;
        self
    }

    fn subs(&self) -> std::sync::MutexGuard<'_, Subscriptions> {
        self.subscriptions.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn running(&self) -> std::sync::MutexGuard<'_, Option<Running>> {
        self.running.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Queues `envelope` for `channel`; `stream` is the stream of a stream
    /// message or whisper, which a spilled envelope's notification names.
    fn publish(&self, channel: String, msg: Published<'_>, envelope: String, stream: Option<&str>) {
        log_publish(&self.log, &channel, msg);
        let stream = ref_stream(stream, &envelope);
        // Publishing may wait for room in the queue: not under the lock.
        let tx = self.running().as_ref().map(|r| r.tx.clone());
        if let Some(tx) = tx {
            let publication = Publication { channel, envelope, stream };
            let _ = backpressure::send_blocking(&tx, publication, connect::runtime(), None);
        }
    }

    /// The channels to listen to: commands plus every shard in use.
    fn channels(&self, subs: &Subscriptions) -> Vec<String> {
        let mut out = vec![self.names.command_channel()];
        out.extend((0..SHARDS).filter(|i| subs.shards[*i] > 0).map(|i| self.names.shard_channel(i)));
        out
    }
}

/// Hands notifications to the dispatcher task, in order, and settles the
/// streams whose shard is listened to (D-105).
struct Forward {
    inbox: Inbox<Notification>,
    metrics: Metrics,
    names: Names,
    subscriptions: Arc<Mutex<Subscriptions>>,
    activations: Option<Arc<Activations>>,
    catch_up: Arc<CatchUp>,
}

/// A notification: (channel, payload).
type Notification = (String, String);

impl inbox::Item for Notification {
    fn size(&self) -> usize {
        self.0.len() + self.1.len()
    }

    fn channel(&self) -> Option<&str> {
        Some(&self.0)
    }
}

impl ListenSink for Forward {
    fn notification(&self, channel: &str, payload: &str) {
        if !self.inbox.push((channel.to_owned(), payload.to_owned())) {
            self.metrics.dropped();
        }
    }

    fn listening(&self, channels: &BTreeSet<String>) {
        let Some(a) = self.activations.as_ref().filter(|a| !a.is_empty()) else { return };
        let subs = self.subscriptions.lock().unwrap_or_else(PoisonError::into_inner);
        for stream in subs.streams.iter().filter(|s| channels.contains(&self.names.stream_channel(s))) {
            a.settled(stream);
        }
    }

    fn connected(&self, _reconnected: bool) {
        // On the task that reports this connection's loss, later: the current
        // connection is this one.
        self.catch_up.restored(self.catch_up.generation());
    }

    fn lost(&self) {
        if let Some(a) = &self.activations {
            a.settle_all();
        }
        self.catch_up.lost();
    }
}

struct Dispatcher {
    /// The node, through the catch-up (D-146).
    node: Arc<CatchUp>,
    metrics: Metrics,
    pool: Arc<Pool>,
    subscriptions: Arc<Mutex<Subscriptions>>,
    names: Names,
    overflow_select: String,
    log: Logger,
}

/// An overflow row read: the row's payload, `None` when it expired.
type Row = Result<Option<String>, PgError>;

/// A notification waiting for the reads before it.
enum Step {
    /// An inline envelope.
    Payload(String),
    /// An overflow row (`seq`: the order its read was asked for), the stream
    /// its notification named, and what its read returned once it has.
    Read { seq: u64, id: i64, stream: Option<String>, row: Option<Row> },
    /// Messages on the channel were dropped from here on: its shard's
    /// streams are read back.
    Dropped,
}

struct Waiter {
    /// Reads asked for before it: a command waits for all of them.
    after: u64,
    step: Step,
}

/// The notifications waiting for overflow row reads, by channel (see the
/// module docs).
struct Waiting {
    lanes: HashMap<String, VecDeque<Waiter>>,
    /// Notifications in `lanes`.
    count: usize,
    /// Reads to start, in order: (channel, seq, id).
    unstarted: VecDeque<(String, u64, i64)>,
    /// The reads asked for and not done yet.
    reading: BTreeSet<u64>,
    /// The next read's `seq`.
    next: u64,
    /// The commands channel, which waits behind every read.
    commands: String,
}

impl Waiting {
    fn new(commands: String) -> Self {
        Self {
            lanes: HashMap::new(),
            count: 0,
            unstarted: VecDeque::new(),
            reading: BTreeSet::new(),
            next: 0,
            commands,
        }
    }

    /// Whether a notification on `channel` must wait: behind the reads on
    /// its channel, or for the commands, behind every read.
    fn holds(&self, channel: &str) -> bool {
        !self.lanes.is_empty()
            && (self.lanes.contains_key(channel) || (channel == self.commands && !self.reading.is_empty()))
    }

    fn hold(&mut self, channel: String, payload: String) {
        self.push(channel, Step::Payload(payload));
    }

    /// Row `id`, notified on `channel` (for `stream`, if named), is to be read.
    fn read(&mut self, channel: String, id: i64, stream: Option<String>) {
        let seq = self.next;
        self.next += 1;
        self.reading.insert(seq);
        self.unstarted.push_back((channel.clone(), seq, id));
        self.push(channel, Step::Read { seq, id, stream, row: None });
    }

    /// Messages on `channel` were dropped from here on: one mark for the
    /// drops after the same notification.
    fn dropped(&mut self, channel: String) {
        let marked = self.lanes.get(&channel).and_then(VecDeque::back).is_some_and(|w| matches!(w.step, Step::Dropped));
        if !marked {
            self.push(channel, Step::Dropped);
        }
    }

    fn push(&mut self, channel: String, step: Step) {
        let after = self.next - u64::from(matches!(step, Step::Read { .. }));
        self.lanes.entry(channel).or_default().push_back(Waiter { after, step });
        self.count += 1;
    }

    /// Read `seq` on `channel` returned `row`.
    fn done(&mut self, channel: &str, seq: u64, row: Row) {
        self.reading.remove(&seq);
        let waiting = self.lanes.get_mut(channel).and_then(|lane| {
            lane.iter_mut().find_map(|w| match &mut w.step {
                Step::Read { seq: read, row: slot @ None, .. } if *read == seq => Some(slot),
                _ => None,
            })
        });
        if let Some(slot) = waiting {
            *slot = Some(row);
        }
    }

    /// The next notification on `channel` that waits no more.
    fn next_ready(&mut self, channel: &str) -> Option<Step> {
        let lane = self.lanes.get_mut(channel)?;
        let front = lane.front()?;
        let behind_reads = channel == self.commands && self.reading.first().is_some_and(|r| *r < front.after);
        if behind_reads || matches!(front.step, Step::Read { row: None, .. }) {
            return None;
        }
        let waiter = lane.pop_front()?;
        self.count -= 1;
        if lane.is_empty() {
            self.lanes.remove(channel);
        }
        Some(waiter.step)
    }
}

impl Dispatcher {
    async fn run(self, mut rx: Outbox<Notification>, stop: CancellationToken) {
        let this = &self;
        let mut waiting = Waiting::new(self.names.command_channel());
        let mut reads = FuturesUnordered::new();
        loop {
            let handed = tokio::select! {
                biased;
                () = stop.cancelled() => return,
                Some(read) = reads.next(), if !reads.is_empty() => {
                    let (channel, seq, row): (String, u64, Row) = read;
                    self.read_done(&mut waiting, &channel, seq, row)
                }
                received = rx.recv(), if waiting.count < WAITING_LIMIT => match received {
                    None => return,
                    Some(received) => self.take(&mut waiting, received),
                },
            };
            rx.handed(handed);
            while reads.len() < READS_IN_FLIGHT
                && let Some((channel, seq, id)) = waiting.unstarted.pop_front()
            {
                reads.push(async move {
                    let row = this.fetch(id).await;
                    (channel, seq, row)
                });
            }
        }
    }

    /// Handles what the queue gave; how many messages it handed over.
    fn take(&self, waiting: &mut Waiting, received: inbox::Received<Notification>) -> u64 {
        match received {
            inbox::Received::Item((channel, payload)) => u64::from(self.handle(waiting, channel, payload)),
            inbox::Received::Dropped(lost) => {
                self.dropped(waiting, &lost.channels);
                0
            }
        }
    }

    /// Reads back the messages dropped on `channels` (on every shard for
    /// the commands channel) once the notifications received before the
    /// drops are delivered: on a shard whose channel waits for reads, behind
    /// those; on the others at once.
    fn dropped(&self, waiting: &mut Waiting, channels: &inbox::Channels) {
        let shards = channels.map(|c| self.names.shard_of(c)).unwrap_or_else(|| (0..SHARDS).collect());
        let (later, now): (Vec<usize>, Vec<usize>) =
            shards.into_iter().partition(|n| waiting.lanes.contains_key(&self.names.shard_channel(*n)));
        for n in later {
            waiting.dropped(self.names.shard_channel(n));
        }
        if !now.is_empty() {
            self.read_back(Some(now));
        }
    }

    /// Read `seq` on `channel` returned `row`: delivers what waits no more;
    /// how many.
    fn read_done(&self, waiting: &mut Waiting, channel: &str, seq: u64, row: Row) -> u64 {
        waiting.done(channel, seq, row);
        let commands = waiting.commands.clone();
        self.flush(waiting, channel) + if channel == commands { 0 } else { self.flush(waiting, &commands) }
    }

    /// Delivers a notification, or queues it behind the reads it waits for;
    /// a spilled message is read (unless it would not be delivered here).
    /// False when it waits.
    fn handle(&self, waiting: &mut Waiting, channel: String, payload: String) -> bool {
        match decode(&payload) {
            Ok(Envelope::Inline(json)) if !waiting.holds(&channel) => self.deliver(&channel, json),
            Ok(Envelope::Inline(_)) => {
                waiting.hold(channel, payload);
                return false;
            }
            Ok(Envelope::Ref { stream: Some(stream), .. }) if self.not_delivered_here(&channel, &stream) => {}
            Ok(Envelope::Ref { id, stream }) => {
                waiting.read(channel, id, stream.map(Cow::into_owned));
                return false;
            }
            Err(e) => {
                log_warn!(self.log, "failed to parse pubsub message", "data" => compact_value_bytes(payload.as_bytes()).log_value(), "error" => e);
            }
        }
        true
    }

    /// Delivers what waits no more on `channel`, in order; how many messages.
    fn flush(&self, waiting: &mut Waiting, channel: &str) -> u64 {
        let mut handed = 0;
        while let Some(step) = waiting.next_ready(channel) {
            match step {
                Step::Payload(payload) => {
                    if let Ok(Envelope::Inline(json)) = decode(&payload) {
                        self.deliver(channel, json);
                    }
                }
                Step::Read { id, stream, row: Some(row), .. } => self.deliver_row(channel, id, stream.as_deref(), row),
                Step::Read { row: None, .. } => unreachable!("a read still waited for is not ready"),
                Step::Dropped => {
                    self.read_back(self.names.shard_of(channel).map(|n| vec![n]));
                    continue;
                }
            }
            handed += 1;
        }
        handed
    }

    /// Delivers an overflow row's message, or logs why it can't. A row that
    /// expired or could not be read counts as dropped, and its stream (or
    /// its channel's streams) is read back from the history.
    fn deliver_row(&self, channel: &str, id: i64, stream: Option<&str>, row: Row) {
        match row {
            Ok(Some(full)) => {
                return match decode(&full) {
                    Ok(Envelope::Inline(json)) => self.deliver(channel, json),
                    _ => {
                        log_warn!(self.log, "failed to parse pubsub message", "data" => compact_value_bytes(full.as_bytes()).log_value())
                    }
                };
            }
            Ok(None) => log_warn!(self.log, "spilled pubsub message expired before it was read", "id" => id),
            Err(e) => log_error!(self.log, "failed to read spilled pubsub message", "id" => id, "error" => e.0),
        }
        self.metrics.dropped();
        match stream {
            Some(stream) => self.node.dropped(Dropped::Streams(&[stream])),
            None => self.read_back(self.names.shard_of(channel).map(|n| vec![n])),
        }
    }

    /// Reads back the messages dropped on the channels of `shards` (`None`:
    /// on the commands channel, which carries any stream's, or on any).
    fn read_back(&self, shards: Option<Vec<usize>>) {
        match shards {
            Some(shards) => self.node.dropped(Dropped::Matching(&|s| shards.contains(&shard(s)))),
            None => self.node.dropped(Dropped::All),
        }
    }

    async fn fetch(&self, id: i64) -> Result<Option<String>, PgError> {
        let params: Params = vec![Box::new(id)];
        let rows = self.pool.query(&self.overflow_select, &params).await?;
        Ok(rows.first().map(|r| r.try_get(0)).transpose()?)
    }

    fn subscribed(&self, stream: &str) -> bool {
        self.subscriptions.lock().unwrap_or_else(PoisonError::into_inner).streams.contains(stream)
    }

    /// Whether a spilled message for `stream` on `channel` would not be
    /// delivered: a stream of that shard not subscribed here. Its row is not
    /// read. Anything else (a stream of another shard, the commands
    /// channel) is read and handled as before.
    fn not_delivered_here(&self, channel: &str, stream: &str) -> bool {
        self.names.shard_of(channel) == Some(shard(stream)) && !self.subscribed(stream)
    }

    /// Upstream `handleMessage`: stream messages for local streams and
    /// remote commands go to the node. A whisper travels as the
    /// [`cabby_core::common::WHISPER_COMMAND`] on its stream's shard channel
    /// (D-155): like a stream message, it goes to the node, as the whisper it
    /// carries, only for a local stream. A shard's channel carries only the
    /// messages and whispers of its streams; anything else there is dropped
    /// (D-212).
    fn deliver(&self, channel: &str, json: &[u8]) {
        let on_shard = self.names.shard_of(channel);
        let in_shard = |stream: &str| on_shard == Some(shard(stream));
        let carries =
            if self.names.is_command_channel(channel) { Carries::Anything } else { Carries::Streams(&in_shard) };
        match pub_sub_message_from_json(json).map(Received::from) {
            Ok(msg) if !msg.belongs_on(&carries) => drop_misrouted(self.node.as_ref(), &self.log, channel, json),
            Ok(Received::Stream(msg) | Received::Whisper(msg)) if !self.subscribed(&msg.stream) => {}
            Ok(Received::Batch(_)) => {
                log_warn!(self.log, "received unknown message", "channel" => channel, "data" => compact_value_bytes(json).log_value());
            }
            Ok(msg) => msg.deliver(self.node.as_ref(), &self.log, channel),
            Err(e) => {
                log_warn!(self.log, "failed to parse pubsub message", "data" => compact_value_bytes(json).log_value(), "error" => e.to_string());
            }
        }
    }
}

/// The publisher's queue, and the size of the batch it is sending (0
/// between batches). When the publisher is stopped before it is done (at
/// the shutdown's deadline), dropping it records in `count` what is left
/// unsent: that batch, counted whole as a batch that times out is, and what
/// is still queued.
struct Unsent {
    rx: mpsc::Receiver<Publication>,
    batch: usize,
    count: Arc<AtomicUsize>,
}

impl Unsent {
    fn new(rx: mpsc::Receiver<Publication>, count: Arc<AtomicUsize>) -> Self {
        Self { rx, batch: 0, count }
    }
}

impl Drop for Unsent {
    fn drop(&mut self) {
        self.count.store(self.batch + self.rx.len(), Ordering::Relaxed);
    }
}

/// Waits up to [`DRAIN_TIMEOUT`] for `publisher` to send what is queued and
/// end, then stops it; returns how many publications it left unsent
/// (recorded in `unsent` as it is dropped, see [`Unsent`]).
async fn finish_publishing(
    mut publisher: tokio::task::JoinHandle<()>,
    unsent: &AtomicUsize,
    remaining: Duration,
) -> usize {
    if tokio::time::timeout(remaining.min(DRAIN_TIMEOUT), &mut publisher).await.is_ok() {
        return 0;
    }
    publisher.abort();
    // Resolves once the task is dropped.
    let _ = publisher.await;
    unsent.load(Ordering::Relaxed)
}

/// Sends queued publications: pipelined `pg_notify` calls, or an overflow
/// insert plus notification for large envelopes, in queue order.
///
/// A batch that fails is logged with its size and dropped, and each of its
/// messages is counted as unpublished; it is not sent again. Once `drain` is
/// cancelled, the loop ends when the queue is empty. The pool has
/// already replaced a connection found closed before the batch is sent, so a
/// retry would only help after a failure mid-batch, where it may publish
/// twice: a `pg_notify` whose reply was lost has been committed.
async fn publish_loop(
    pool: Arc<Pool>,
    notify_sql: String,
    spill_sql: String,
    mut queue: Unsent,
    metrics: Metrics,
    log: Logger,
    drain: CancellationToken,
) {
    loop {
        // The previous batch is counted (published or not).
        queue.batch = 0;
        let first = tokio::select! {
            biased;
            m = queue.rx.recv() => match m { Some(m) => m, None => return },
            // Reached only while nothing is queued.
            () = drain.cancelled() => return,
        };
        let mut batch = vec![first];
        while batch.len() < MAX_BATCH {
            match queue.rx.try_recv() {
                Ok(m) => batch.push(m),
                Err(_) => break,
            }
        }
        queue.batch = batch.len();
        let deadline = tokio::time::Instant::now() + connect::QUERY_TIMEOUT;
        let conn = match pool.get(deadline).await {
            Ok(c) => c,
            Err(e) => {
                metrics.error();
                metrics.unpublished(batch.len());
                log_error!(log, "failed to publish messages", "count" => batch.len(), "error" => e.0);
                continue;
            }
        };
        // Both statements are prepared before the batch is sent: a first
        // spill preparing its statement mid-batch would let the messages after
        // it overtake it.
        let prepared = tokio::time::timeout_at(deadline, async {
            conn.prepare(&notify_sql).await?;
            conn.prepare(&spill_sql).await
        })
        .await;
        if !matches!(prepared, Ok(Ok(_))) {
            metrics.error();
            metrics.unpublished(batch.len());
            let error = match prepared {
                Ok(Err(e)) => limit_text(&e, &[]),
                _ => no_answer("preparing the publish statements", connect::QUERY_TIMEOUT, &pool.description()).0,
            };
            log_error!(log, "failed to publish messages", "count" => batch.len(), "error" => error);
            pool.discard(&conn);
            continue;
        }
        let sends = batch.iter().map(|Publication { channel, envelope, stream }| {
            let conn = conn.clone();
            let spill = spills(envelope);
            if spill {
                metrics.spillover();
            }
            let (notify_sql, spill_sql) = (&notify_sql, &spill_sql);
            async move {
                if spill {
                    conn.query(spill_sql, &[channel, envelope, stream]).await.map(drop)
                } else {
                    conn.query(notify_sql, &[channel, envelope]).await.map(drop)
                }
            }
        });
        let started = std::time::Instant::now();
        let results = tokio::time::timeout_at(deadline, futures_util::future::join_all(sends)).await;
        metrics.took(started.elapsed());
        match results {
            Ok(results) => {
                let failed: Vec<String> =
                    results.into_iter().filter_map(Result::err).map(|e| limit_text(&e, &[])).collect();
                if let Some(first) = failed.first() {
                    for _ in &failed {
                        metrics.error();
                    }
                    metrics.unpublished(failed.len());
                    log_error!(log, "failed to publish messages", "count" => failed.len(), "error" => first.clone());
                    if conn.client.is_closed() {
                        pool.discard(&conn);
                    }
                }
            }
            Err(_) => {
                // Some of the batch may have been published: the timeout
                // doesn't tell which, so all of it is counted.
                metrics.error();
                metrics.unpublished(batch.len());
                let error = no_answer("publishing", connect::QUERY_TIMEOUT, &pool.description()).0;
                log_error!(log, "failed to publish messages", "count" => batch.len(), "error" => error);
                pool.discard(&conn);
            }
        }
    }
}

/// Deletes expired overflow rows every `interval` ([`SWEEP_INTERVAL`]) on a connection of
/// its own (opened at the first sweep), so publishing and reading spilled
/// payloads never wait behind it. Rows go in batches of [`SWEEP_BATCH`] that
/// skip rows another session holds (another node's sweep, for one), for at
/// most [`SWEEP_BUDGET`] per sweep.
async fn sweep_loop(
    spec: Arc<ConnectSpec>,
    app: String,
    sql: String,
    interval: Duration,
    metrics: Metrics,
    log: Logger,
    stop: CancellationToken,
) {
    let mut client: Option<tokio_postgres::Client> = None;
    loop {
        tokio::select! {
            biased;
            () = stop.cancelled() => return,
            () = tokio::time::sleep(interval) => {}
        }
        if let Err(e) = sweep(&spec, &app, &mut client, &sql, &stop).await {
            metrics.error();
            log_warn!(log, "failed to delete expired pubsub overflow rows", "error" => e.0);
        }
    }
}

/// One sweep; the rows deleted.
async fn sweep(
    spec: &ConnectSpec,
    app: &str,
    client: &mut Option<tokio_postgres::Client>,
    sql: &str,
    stop: &CancellationToken,
) -> Result<u64, PgError> {
    let started = std::time::Instant::now();
    let mut total = 0;
    loop {
        if client.as_ref().is_none_or(tokio_postgres::Client::is_closed) {
            let c = spec.connect(app).await?;
            let settings = format!(
                "SET statement_timeout = '{}s'; SET lock_timeout = '{}s'",
                SWEEP_STATEMENT_TIMEOUT.as_secs(),
                SWEEP_LOCK_TIMEOUT.as_secs()
            );
            tokio::time::timeout(connect::QUERY_TIMEOUT, c.batch_execute(&settings)).await.map_err(|_| {
                no_answer("preparing the sweep connection", connect::QUERY_TIMEOUT, &spec.description)
            })??;
            *client = Some(c);
        }
        let Some(c) = client.as_ref() else { unreachable!("connected above") };
        let deleted = match tokio::time::timeout(connect::QUERY_TIMEOUT, c.execute(sql, &[&SWEEP_BATCH])).await {
            Ok(Ok(n)) => n,
            Ok(Err(e)) => return Err(PgError(limit_text(&e, SWEEP_LIMITS))),
            Err(_) => {
                *client = None;
                return Err(no_answer("deleting expired rows", connect::QUERY_TIMEOUT, &spec.description));
            }
        };
        total += deleted;
        if deleted < SWEEP_BATCH as u64 || started.elapsed() >= SWEEP_BUDGET || stop.is_cancelled() {
            return Ok(total);
        }
    }
}

impl Subscriber for PostgresSubscriber {
    fn start(&self, _done: Sender<PubSubError>) -> Result<(), PubSubError> {
        log_info!(
            self.log,
            &format!(
                "Starting Postgres pub/sub: {} (channel: {}, table: {})",
                self.spec.description,
                self.names.channel,
                self.names.table_display(OVERFLOW)
            )
        );
        let (spec, names, auto_migrate, log) =
            (self.spec.clone(), self.names.clone(), self.auto_migrate, self.log.clone());
        connect::block_on(
            async move { schema::prepare(&spec, &names, auto_migrate, schema::PUBSUB_TABLES, &log).await },
        )
        .map_err(|e| PubSubError(format!("failed to prepare the Postgres schema, cause: {}", e.0)))?;

        // Lock order: subscriptions, then running (as in `subscribe`), so a
        // subscription made while starting is either in the initial channels
        // or listened to once `running` is set.
        let subs = self.subs();
        let mut running = self.running();
        if running.is_some() {
            return Ok(());
        }
        let stop = CancellationToken::new();
        let pool = Pool::new(
            self.spec.clone(),
            &format!("cabby pubsub {}", self.names.channel),
            POOL_SIZE,
            self.metrics.clone(),
        );
        let overflow = self.names.table(OVERFLOW);

        let notify_sql = "SELECT pg_notify($1, $2)".to_owned();
        let spill_sql = format!(
            "WITH o AS (INSERT INTO {overflow} (payload, expires_at) VALUES ($2, NOW() + INTERVAL '{OVERFLOW_TTL_SECS} seconds') RETURNING id) \
             SELECT pg_notify($1, json_build_object('t', 'ref', 'id', id, 's', $3::text)::text) FROM o"
        );
        // The publish connection opens now, alongside the LISTEN connection, so
        // the first broadcast doesn't wait for a connection.
        let warm_up = {
            let (pool, notify_sql, spill_sql) = (pool.clone(), notify_sql.clone(), spill_sql.clone());
            connect::runtime().spawn(async move {
                let deadline = tokio::time::Instant::now() + START_WAIT;
                let conn = pool.get(deadline).await?;
                let prepared = tokio::time::timeout_at(deadline, async {
                    conn.prepare(&notify_sql).await?;
                    conn.prepare(&spill_sql).await
                })
                .await;
                match prepared {
                    Ok(Ok(_)) => Ok(()),
                    Ok(Err(e)) => Err(PgError(limit_text(&e, &[]))),
                    Err(_) => Err(no_answer("preparing the publish statements", START_WAIT, &pool.description())),
                }
            })
        };

        let (tx, rx) = mpsc::channel(QUEUE_CAPACITY);
        let drain = CancellationToken::new();
        let unsent = Arc::new(AtomicUsize::new(0));
        let publisher = connect::runtime().spawn(publish_loop(
            pool.clone(),
            notify_sql,
            spill_sql,
            Unsent::new(rx, unsent.clone()),
            self.metrics.clone(),
            self.log.clone(),
            drain.clone(),
        ));
        connect::runtime().spawn(sweep_loop(
            self.spec.clone(),
            format!("cabby pubsub-maintenance {}", self.names.channel),
            format!(
                "DELETE FROM {overflow} WHERE id IN (SELECT id FROM {overflow} WHERE expires_at < NOW() \
                 LIMIT $1 FOR UPDATE SKIP LOCKED)"
            ),
            self.sweep_interval,
            self.metrics.clone(),
            self.log.clone(),
            stop.clone(),
        ));

        self.catch_up.start();
        let receiving = inbox::Receiving::new(self.log.clone(), "Postgres notifications");
        self.catch_up.set_backlog(receiving.backlog());
        // Bounded by bytes only when nothing reads dropped messages back.
        let (ntx, nrx) = receiving.queue(inbox::Limits::new(self.catch_up.is_enabled()));
        let dispatcher = Dispatcher {
            node: self.catch_up.clone(),
            metrics: self.metrics.clone(),
            pool,
            subscriptions: self.subscriptions.clone(),
            names: self.names.clone(),
            overflow_select: format!("SELECT payload FROM {overflow} WHERE id = $1"),
            log: self.log.clone(),
        };
        connect::runtime().spawn(dispatcher.run(nrx, stop.clone()));

        let listener = Listener::start(
            self.spec.clone(),
            &format!("cabby pubsub-listen {}", self.names.channel),
            self.channels(&subs),
            Arc::new(Forward {
                inbox: ntx,
                metrics: self.metrics.clone(),
                names: self.names.clone(),
                subscriptions: self.subscriptions.clone(),
                activations: self.activations.clone(),
                catch_up: self.catch_up.clone(),
            }),
            self.metrics.clone(),
            self.log.clone(),
        );
        let waiter = listener.waiter();
        *running = Some(Running { listener, tx, stop, drain, publisher, unsent });
        drop(running);
        drop(subs);
        if !waiter.wait_ready(START_WAIT) {
            log_warn!(self.log, "LISTEN connection is not ready yet; retrying in the background");
        }
        match connect::block_on(warm_up) {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                log_warn!(self.log, "publish connection is not ready yet; connecting on the first broadcast", "error" => e.0);
            }
            Err(_) => log_warn!(self.log, "publish connection is not ready yet; connecting on the first broadcast"),
        }
        Ok(())
    }

    fn shutdown(&self) -> Result<(), PubSubError> {
        self.shutdown_within(DRAIN_TIMEOUT)
    }

    fn shutdown_within(&self, remaining: Duration) -> Result<(), PubSubError> {
        let Some(running) = self.running().take() else {
            return Ok(());
        };
        log_debug!(self.log, "shutting down Postgres pub/sub");
        // The publications queued so far go out first; a publisher still busy
        // after DRAIN_TIMEOUT is aborted, and what it leaves (its batch and
        // the queue) is counted.
        running.drain.cancel();
        let (publisher, unsent) = (running.publisher, running.unsent);
        let left = connect::block_on(async move { finish_publishing(publisher, &unsent, remaining).await });
        if left > 0 {
            self.metrics.unpublished(left);
            log_warn!(self.log, "publications dropped at shutdown", "count" => left);
        }
        running.listener.shutdown();
        running.stop.cancel();
        self.catch_up.shutdown();
        Ok(())
    }

    fn broadcast(&self, msg: &StreamMessage) {
        cabby_core::pubsub::stream_publication(msg, |published, json| {
            let kind = if matches!(published, Published::Command(_)) { "c" } else { "s" };
            self.publish(self.names.stream_channel(&msg.stream), published, encode(kind, &json), Some(&msg.stream));
        });
    }

    fn broadcast_command(&self, cmd: &RemoteCommandMessage) {
        let envelope = encode("c", &cabby_core::gojson::to_vec(cmd));
        self.publish(self.names.command_channel(), Published::Command(cmd), envelope, None);
    }

    /// Registers the stream and, for a shard's first stream, asks the
    /// `LISTEN` connection to listen to it; does not wait for the server
    /// (see [`PostgresSubscriber::probe`]), so no lock is held for long. A
    /// stream whose shard is not listened to yet is pending until it is
    /// (D-105).
    fn subscribe(&self, stream: &str) {
        let mut subs = self.subs();
        if !subs.streams.insert(stream.to_owned()) {
            return;
        }
        self.catch_up.subscribed(stream);
        log_debug!(self.log, "subscribing", "channel" => stream);
        let i = shard(stream);
        subs.shards[i] += 1;
        if let Some(r) = self.running().as_ref() {
            r.listener.listen_tracked(&self.names.shard_channel(i), subs.shards[i] == 1, || {
                if let Some(a) = &self.activations {
                    a.requested(stream);
                }
            });
        }
    }

    fn unsubscribe(&self, stream: &str) {
        let mut subs = self.subs();
        if !subs.streams.remove(stream) {
            return;
        }
        self.catch_up.unsubscribed(stream);
        if let Some(a) = &self.activations {
            a.settled(stream);
        }
        log_debug!(self.log, "unsubscribing", "channel" => stream);
        let i = shard(stream);
        subs.shards[i] -= 1;
        if subs.shards[i] == 0
            && let Some(r) = self.running().as_ref()
        {
            r.listener.unlisten(&self.names.shard_channel(i));
        }
    }

    fn is_multi_node(&self) -> bool {
        true
    }
}

impl Drop for PostgresSubscriber {
    fn drop(&mut self) {
        let _ = Subscriber::shutdown(self);
    }
}

/// Brokers publish through the subscriber's `Broadcaster` subset.
impl cabby_core::broker::Broadcaster for PostgresSubscriber {
    fn broadcast(&self, msg: &StreamMessage) {
        Subscriber::broadcast(self, msg);
    }

    fn broadcast_command(&self, msg: &RemoteCommandMessage) {
        Subscriber::broadcast_command(self, msg);
    }

    fn subscribe(&self, stream: &str) {
        Subscriber::subscribe(self, stream);
    }

    fn unsubscribe(&self, stream: &str) {
        Subscriber::unsubscribe(self, stream);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pubsub::delivery_support::{DISCONNECT, Delivered, Missed, message, whisper};

    /// Connections to a port nothing listens on.
    fn unreachable_spec() -> Arc<ConnectSpec> {
        let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
        let config =
            PostgresConfig { url: format!("postgres://u@{closed}/db?sslmode=disable"), ..PostgresConfig::new() };
        Arc::new(ConnectSpec::from_config(&config, "--pubsub=postgres").unwrap())
    }

    /// Every message of a batch that can't be published is counted in
    /// `postgres_unpublished_total`; `postgres_errors_total` counts the
    /// failed operation.
    #[test]
    fn unpublished_messages_are_counted() {
        let spec = unreachable_spec();
        let registry = Arc::new(crate::metrics::Metrics::new(Vec::new(), 0));
        let metrics = Metrics::register(registry.clone());
        let pool = Pool::new(spec, "test", 1, metrics.clone());
        let (tx, rx) = mpsc::channel(QUEUE_CAPACITY);
        for i in 0..5 {
            tx.try_send(Publication { channel: "c".to_owned(), envelope: format!("m{i}"), stream: None }).unwrap();
        }
        let drain = CancellationToken::new();
        let log = super::super::logger("pubsub");
        connect::runtime().spawn(publish_loop(
            pool,
            "SELECT 1".into(),
            "SELECT 1".into(),
            Unsent::new(rx, Arc::default()),
            metrics,
            log,
            drain.clone(),
        ));
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let unpublished = || registry.counter(super::super::UNPUBLISHED).map_or(0, |c| c.value());
        while unpublished() < 5 && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        drain.cancel();
        assert_eq!(5, unpublished());
        assert!(registry.counter(super::super::ERRORS).unwrap().value() >= 1);
    }

    /// A publisher still busy at the shutdown's deadline is stopped, and what
    /// it leaves unsent counts the batch it was sending (here, waiting for a
    /// connection to a server that never answers) as well as the queue.
    /// Before, only the queue was counted.
    #[test]
    fn a_publisher_stopped_mid_batch_counts_its_batch_and_the_queue() {
        let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let config = PostgresConfig {
            url: format!("postgres://u@{}/db?sslmode=disable", silent.local_addr().unwrap()),
            ..PostgresConfig::new()
        };
        let spec = Arc::new(ConnectSpec::from_config(&config, "--pubsub=postgres").unwrap());
        let metrics = Metrics::register(Arc::new(crate::metrics::Metrics::new(Vec::new(), 0)));
        let pool = Pool::new(spec, "test", 1, metrics.clone());
        let (tx, rx) = mpsc::channel(QUEUE_CAPACITY);
        for i in 0..MAX_BATCH + 3 {
            tx.try_send(Publication { channel: "c".to_owned(), envelope: format!("m{i}"), stream: None }).unwrap();
        }
        let (drain, unsent) = (CancellationToken::new(), Arc::new(AtomicUsize::new(0)));
        let log = super::super::logger("pubsub");
        let publisher = connect::runtime().spawn(publish_loop(
            pool,
            "SELECT 1".into(),
            "SELECT 1".into(),
            Unsent::new(rx, unsent.clone()),
            metrics,
            log,
            drain.clone(),
        ));
        drain.cancel();

        let left = connect::block_on(async move { finish_publishing(publisher, &unsent, DRAIN_TIMEOUT).await });

        assert_eq!(MAX_BATCH + 3, left);
        drop(silent);
    }

    /// The names of the dispatcher's channels (`cabby_<shard>`, `cabby_cmd`).
    fn names() -> Names {
        Names::from_config(&PostgresConfig { channel: "cabby".into(), ..PostgresConfig::new() }).unwrap()
    }

    /// A queue of notifications holding at most `messages`, and what its
    /// queues share.
    fn queue(messages: usize) -> (inbox::Receiving, Inbox<Notification>, Outbox<Notification>) {
        let receiving = inbox::Receiving::new(Logger::default(), "tests");
        let (tx, rx) = receiving.queue(inbox::Limits::of(messages, inbox::BYTES));
        (receiving, tx, rx)
    }

    /// A dispatcher whose node is `delivered`, with `streams` subscribed;
    /// its pool never connects.
    fn dispatcher(delivered: Arc<Delivered>, streams: &[&str]) -> Dispatcher {
        let spec = unreachable_spec();
        let metrics = Metrics::register(Arc::new(crate::metrics::Metrics::new(Vec::new(), 0)));
        let subscriptions =
            Subscriptions { streams: streams.iter().map(|s| (*s).to_owned()).collect(), ..Default::default() };
        Dispatcher {
            node: CatchUp::new(delivered, Logger::default()),
            metrics: metrics.clone(),
            pool: Pool::new(spec, "test", 1, metrics),
            subscriptions: Arc::new(Mutex::new(subscriptions)),
            names: names(),
            overflow_select: String::new(),
            log: super::super::logger("pubsub"),
        }
    }

    /// A whisper travels as a command on its stream's shard channel, which
    /// other streams share: like a stream message, it reaches the node only
    /// when its stream is subscribed here. Other commands reach the node as
    /// before on the command channel, and so does a whisper command that
    /// does not decode (the node reports it).
    #[test]
    fn a_whisper_reaches_the_node_only_for_a_stream_subscribed_here() {
        let delivered = Arc::new(Delivered::default());
        let dispatcher = dispatcher(Arc::clone(&delivered), &["chat"]);
        let other = std::iter::successors(Some("other".to_owned()), |s| Some(format!("{s}_")))
            .find(|s| shard(s) == shard("chat"))
            .unwrap();
        let on = names().stream_channel("chat");
        for stream in [other.as_str(), "chat"] {
            dispatcher.deliver(&on, &message(stream));
            dispatcher.deliver(&on, &whisper(stream));
        }
        dispatcher.deliver("cabby_cmd", DISCONNECT);
        dispatcher.deliver("cabby_cmd", br#"{"command":"whisper","payload":"not a message"}"#);

        assert_eq!(
            vec!["message chat", "whisper chat", "command disconnect", "command whisper"],
            *delivered.0.lock().unwrap()
        );
    }

    /// Pins D-226: the notification of a spilled message names its stream,
    /// and a node does not read the overflow row of a stream of the shard
    /// that it does not deliver: the messages after it do not wait for that
    /// read (here, on a server that never answers).
    #[test]
    fn deviation_d226_a_spilled_message_for_a_stream_not_delivered_here_is_not_read() {
        let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let config = PostgresConfig {
            url: format!("postgres://u@{}/db?sslmode=disable", silent.local_addr().unwrap()),
            ..PostgresConfig::new()
        };
        let delivered = Arc::new(Delivered::default());
        let mut dispatcher = dispatcher(Arc::clone(&delivered), &["chat"]);
        dispatcher.pool = Pool::new(
            Arc::new(ConnectSpec::from_config(&config, "--pubsub=postgres").unwrap()),
            "test",
            1,
            Metrics::register(Arc::new(crate::metrics::Metrics::new(Vec::new(), 0))),
        );
        let other = std::iter::successors(Some("other".to_owned()), |s| Some(format!("{s}_")))
            .find(|s| shard(s) == shard("chat"))
            .unwrap();
        let on = names().stream_channel("chat");
        let (_, tx, rx) = queue(8);
        let stop = CancellationToken::new();
        connect::runtime().spawn(dispatcher.run(rx, stop.clone()));
        assert!(tx.push((on.clone(), reference(1, Some(&other)))));
        assert!(tx.push((on, encode("s", &message("chat")))));

        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while delivered.0.lock().unwrap().is_empty() && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        stop.cancel();
        assert_eq!(vec!["message chat"], *delivered.0.lock().unwrap());
    }

    /// Pins D-070: notifications that find the node's queue full are
    /// dropped, and the streams of the shard they came on are read from the
    /// history once the queue is taken: the node gets every message once, in
    /// order. Here the whole burst arrives before the dispatcher runs.
    #[test]
    fn deviation_d070_notifications_beyond_the_queue_are_read_from_the_history() {
        const BURST: u64 = inbox::CAPACITY as u64 + 1000;
        let missed = Missed::new(BURST);
        let registry = Arc::new(crate::metrics::Metrics::new(Vec::new(), 0));
        let (receiving, tx, rx) = queue(inbox::CAPACITY);
        missed.catch_up.set_backlog(receiving.backlog());
        let mut dispatcher = dispatcher(Arc::new(Delivered::default()), &[Missed::STREAM]);
        dispatcher.node = missed.catch_up.clone();
        let forward = Forward {
            inbox: tx,
            metrics: Metrics::register(registry.clone()),
            names: names(),
            subscriptions: dispatcher.subscriptions.clone(),
            activations: None,
            catch_up: missed.catch_up.clone(),
        };
        let on = names().stream_channel(Missed::STREAM);
        for offset in 2..=BURST {
            forward.notification(&on, &encode("s", &missed.live_json(offset)));
        }
        let stop = CancellationToken::new();
        connect::runtime().spawn(dispatcher.run(rx, stop.clone()));

        let live = missed.assert_every_message_once(inbox::CAPACITY + 1);
        stop.cancel();
        assert_eq!(BURST - live, registry.counter(super::super::DROPPED).unwrap().value(), "drops counted");
    }

    /// A channel's notifications wait for the reads before them and come
    /// out in order, whatever order the reads end in; other channels do not
    /// wait.
    #[test]
    fn a_channel_keeps_its_order_across_reads() {
        let mut waiting = Waiting::new("cmd".into());
        waiting.read("a".into(), 1, None);
        waiting.hold("a".into(), "inline".into());
        waiting.read("a".into(), 2, None);
        assert!(waiting.holds("a") && !waiting.holds("b"));
        assert_eq!(vec![("a".to_owned(), 0, 1), ("a".to_owned(), 1, 2)], Vec::from(waiting.unstarted.clone()));
        waiting.done("a", 1, Ok(Some("second".into())));
        assert!(waiting.next_ready("a").is_none(), "the first read is still out");
        waiting.done("a", 0, Ok(None));
        assert_eq!(vec!["row 1", "inline", "row 2"], ready(&mut waiting, "a"));
        assert!(!waiting.holds("a"));
        assert_eq!(0, waiting.count);
    }

    /// What waits no more on `channel`, in order.
    fn ready(waiting: &mut Waiting, channel: &str) -> Vec<String> {
        std::iter::from_fn(|| waiting.next_ready(channel))
            .map(|step| match step {
                Step::Payload(payload) => payload,
                Step::Read { id, .. } => format!("row {id}"),
                Step::Dropped => "dropped".to_owned(),
            })
            .collect()
    }

    /// Drops after the same notification wait as one mark, behind the
    /// notifications before them.
    #[test]
    fn drops_in_a_row_wait_as_one() {
        let mut waiting = Waiting::new("cmd".into());
        waiting.read("a".into(), 1, None);
        waiting.dropped("a".into());
        waiting.dropped("a".into());
        waiting.hold("a".into(), "inline".into());
        waiting.dropped("a".into());
        waiting.done("a", 0, Ok(None));
        assert_eq!(vec!["row 1", "dropped", "inline", "dropped"], ready(&mut waiting, "a"));
    }

    /// A command waits for every read before it, on any channel, so that a
    /// remote command never overtakes an earlier message; not for reads
    /// asked for after it.
    #[test]
    fn a_command_waits_for_every_read_before_it() {
        let mut waiting = Waiting::new("cmd".into());
        assert!(!waiting.holds("cmd"), "nothing to wait for");
        waiting.read("a".into(), 1, None);
        assert!(waiting.holds("cmd"));
        waiting.hold("cmd".into(), "disconnect".into());
        waiting.read("b".into(), 2, None);
        assert!(ready(&mut waiting, "cmd").is_empty());
        waiting.done("a", 0, Ok(None));
        assert_eq!(vec!["row 1"], ready(&mut waiting, "a"));
        assert_eq!(vec!["disconnect"], ready(&mut waiting, "cmd"), "the later read on b is still out");
        assert!(waiting.holds("b") && waiting.holds("cmd"));
    }

    /// Pins D-070: a spilled message whose row expired or could not be read
    /// counts as dropped, and its stream is read from the history.
    #[test]
    fn deviation_d070_a_spilled_message_not_read_is_read_from_the_history() {
        let missed = Missed::new(3);
        let registry = Arc::new(crate::metrics::Metrics::new(Vec::new(), 0));
        let mut dispatcher = dispatcher(Arc::new(Delivered::default()), &[Missed::STREAM]);
        (dispatcher.node, dispatcher.metrics) = (missed.catch_up.clone(), Metrics::register(registry.clone()));
        let on = names().stream_channel(Missed::STREAM);
        dispatcher.deliver_row(&on, 7, Some(Missed::STREAM), Ok(None));
        dispatcher.deliver(&on, &missed.live_json(3));
        assert_eq!(1, missed.assert_every_message_once(1), "the first only");
        assert_eq!(1, registry.counter(super::super::DROPPED).unwrap().value(), "the expired one counted");
    }

    /// Pins D-070: a drop notice waits for the notifications received
    /// before it on its shard's channel: a stream whose first message waited
    /// behind a read has a position when its dropped messages are read back.
    #[test]
    fn deviation_d070_a_drop_waits_for_the_notifications_before_it() {
        let missed = Missed::unseen(3, 3);
        let mut dispatcher = dispatcher(Arc::new(Delivered::default()), &[Missed::STREAM]);
        dispatcher.node = missed.catch_up.clone();
        let same = std::iter::successors(Some("other".to_owned()), |s| Some(format!("{s}_")))
            .find(|s| shard(s) == shard(Missed::STREAM))
            .unwrap();
        let on = names().stream_channel(Missed::STREAM);
        let mut waiting = Waiting::new(names().command_channel());
        let item = |payload: String| inbox::Received::Item((on.clone(), payload));
        assert_eq!(0, dispatcher.take(&mut waiting, item(reference(9, None))), "a row to read");
        assert_eq!(0, dispatcher.take(&mut waiting, item(encode("s", &missed.live_json(1)))), "behind the read");
        let lost = inbox::Lost { count: 1, channels: inbox::Channels::Named([on.as_str().into()].into()) };
        dispatcher.take(&mut waiting, inbox::Received::Dropped(lost));
        assert_eq!(0, dispatcher.take(&mut waiting, item(encode("s", &missed.live_json(3)))), "behind the read");
        let (_, seq, _) = waiting.unstarted.pop_front().expect("the read");
        dispatcher.read_done(&mut waiting, &on, seq, Ok(Some(encode("s", &message(&same)))));
        assert_eq!(0, waiting.count, "nothing waits");
        missed.assert_every_message_once(2);
    }

    /// A spilled message holds back the notifications of its own channel
    /// only, until its row is read: a message on another shard's channel is
    /// delivered meanwhile (here the row is read on a server that never
    /// answers).
    #[test]
    fn a_spilled_message_holds_back_its_own_channel_only() {
        let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let config = PostgresConfig {
            url: format!("postgres://u@{}/db?sslmode=disable", silent.local_addr().unwrap()),
            ..PostgresConfig::new()
        };
        let delivered = Arc::new(Delivered::default());
        let elsewhere = std::iter::successors(Some("news".to_owned()), |s| Some(format!("{s}_")))
            .find(|s| shard(s) != shard("chat"))
            .unwrap();
        let mut dispatcher = dispatcher(Arc::clone(&delivered), &["chat", &elsewhere]);
        dispatcher.pool = Pool::new(
            Arc::new(ConnectSpec::from_config(&config, "--pubsub=postgres").unwrap()),
            "test",
            1,
            Metrics::register(Arc::new(crate::metrics::Metrics::new(Vec::new(), 0))),
        );
        let (receiving, tx, rx) = queue(8);
        let stop = CancellationToken::new();
        connect::runtime().spawn(dispatcher.run(rx, stop.clone()));
        let chat = names().stream_channel("chat");
        assert!(tx.push((chat.clone(), reference(1, Some("chat")))));
        assert!(tx.push((chat, encode("s", &message("chat")))));
        assert!(tx.push((names().stream_channel(&elsewhere), encode("s", &message(&elsewhere)))));

        // The notifications are taken in order: once the last one is handed
        // over, the other two were taken before it, and wait.
        let backlog = receiving.backlog();
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while backlog.handed() < 1 && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        stop.cancel();
        assert_eq!((3, 1), (backlog.received(), backlog.handed()));
        assert_eq!(vec![format!("message {elsewhere}")], *delivered.0.lock().unwrap());
    }

    /// Pins D-226: only a spilled message for a stream of the channel's
    /// shard that is not subscribed here goes unread; one on the commands
    /// channel, for a stream of another shard, or without a stream (Cabby
    /// 0.6) is read.
    #[test]
    fn deviation_d226_only_a_stream_of_the_shard_not_subscribed_here_goes_unread() {
        let dispatcher = dispatcher(Arc::new(Delivered::default()), &["chat"]);
        let n = names();
        let same = std::iter::successors(Some("other".to_owned()), |s| Some(format!("{s}_")))
            .find(|s| shard(s) == shard("chat"))
            .unwrap();
        let elsewhere = std::iter::successors(Some("far".to_owned()), |s| Some(format!("{s}_")))
            .find(|s| shard(s) != shard("chat"))
            .unwrap();
        let on = n.stream_channel("chat");
        assert!(dispatcher.not_delivered_here(&on, &same));
        assert!(!dispatcher.not_delivered_here(&on, "chat"), "subscribed here");
        assert!(!dispatcher.not_delivered_here(&on, &elsewhere), "another shard");
        assert!(!dispatcher.not_delivered_here(&n.command_channel(), &same), "the commands channel");
        assert_eq!(Ok(Envelope::Ref { id: 1, stream: None }), decode("{\"t\":\"ref\",\"id\":1}"), "no stream: read");
    }

    /// Pins D-212: a shard's channel carries the messages and whispers of
    /// its streams only; a message or whisper of a stream of another shard,
    /// and any remote command (a whisper command that does not decode
    /// included), are dropped there and counted. The command channel carries
    /// remote commands and messages for any stream.
    #[test]
    fn deviation_d212_a_shard_channel_carries_its_streams_only() {
        let delivered = Arc::new(Delivered::default());
        let elsewhere = std::iter::successors(Some("news".to_owned()), |s| Some(format!("{s}_")))
            .find(|s| shard(s) != shard("chat"))
            .unwrap();
        let dispatcher = dispatcher(Arc::clone(&delivered), &["chat", &elsewhere]);
        let on = names().stream_channel("chat");
        for json in [
            message(&elsewhere),
            whisper(&elsewhere),
            DISCONNECT.to_vec(),
            b"{\"command\":\"whisper\",\"payload\":\"x\"}".to_vec(),
        ] {
            dispatcher.deliver(&on, &json);
        }
        dispatcher.deliver(&on, &message("chat"));
        dispatcher.deliver("cabby_cmd", &message(&elsewhere));
        dispatcher.deliver("cabby_cmd", DISCONNECT);
        dispatcher.deliver("cabby_in", &message("chat"));

        let elsewhere = format!("message {elsewhere}");
        assert_eq!(
            vec![
                "dropped",
                "dropped",
                "dropped",
                "dropped",
                "message chat",
                &elsewhere,
                "command disconnect",
                "dropped"
            ],
            *delivered.0.lock().unwrap()
        );
    }

    #[test]
    fn small_envelopes_go_inline() {
        let msg = StreamMessage { stream: "chat".into(), data: "hi".into(), ..Default::default() };
        let json = cabby_core::gojson::to_vec(&msg);
        let env = encode("s", &json);
        assert!(!spills(&env));
        assert_eq!(Ok(Envelope::Inline(json.as_slice())), decode(&env));

        let cmd = RemoteCommandMessage { command: "disconnect".into(), payload: "{\"identifier\":\"x\"}".into() };
        let json = cabby_core::gojson::to_vec(&cmd);
        assert_eq!(Ok(Envelope::Inline(json.as_slice())), decode(&encode("c", &json)));
    }

    #[test]
    fn envelopes_over_the_limit_spill_over() {
        let at_limit = "x".repeat(INLINE_LIMIT - encode("s", b"\"\"").len());
        let env = encode("s", format!("\"{at_limit}\"").as_bytes());
        assert_eq!(INLINE_LIMIT, env.len());
        assert!(!spills(&env), "exactly at the limit stays inline");
        let env = encode("s", format!("\"{at_limit}x\"").as_bytes());
        assert!(spills(&env));

        let r = reference(123, None);
        assert_eq!("{\"id\":123,\"s\":null,\"t\":\"ref\"}", r);
        assert_eq!(Ok(Envelope::Ref { id: 123, stream: None }), decode(&r));
        // As Cabby 0.6 writes it.
        assert_eq!(Ok(Envelope::Ref { id: 123, stream: None }), decode("{\"t\":\"ref\",\"id\":123}"));
        // As the publisher's statement writes it (`json_build_object`).
        let r = "{\"t\" : \"ref\", \"id\" : 7, \"s\" : \"chat\\u0001\"}";
        assert_eq!(Ok(Envelope::Ref { id: 7, stream: Some("chat\u{1}".into()) }), decode(r));
    }

    /// A spilled envelope's notification names a stream of at most
    /// [`REF_STREAM_LIMIT`] bytes without a NUL; an envelope that goes
    /// inline needs none.
    #[test]
    fn a_spilled_notification_names_streams_it_can_carry() {
        let spilled = "x".repeat(INLINE_LIMIT + 1);
        let longest = "s".repeat(REF_STREAM_LIMIT);
        assert_eq!(Some(longest.clone()), ref_stream(Some(&longest), &spilled));
        assert_eq!(None, ref_stream(Some(&format!("{longest}s")), &spilled), "too long");
        assert_eq!(None, ref_stream(Some("a\0b"), &spilled), "a NUL");
        assert_eq!(None, ref_stream(Some("chat"), "{}"), "inline");
        assert_eq!(None, ref_stream(None, &spilled), "a remote command");
    }

    #[test]
    fn unknown_envelopes_are_rejected() {
        assert!(decode("{\"t\":\"x\",\"m\":{}}").is_err());
        assert!(decode("{\"t\":\"ref\"}").is_err());
        assert!(decode("not json").is_err());
    }
}
