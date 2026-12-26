//! Redis pub/sub subscriptions that stay alive (deviation D-003, AnyCable issue 275).
//!
//! One engine owns one dedicated RESP3 subscriber connection and keeps the set of
//! channels Redis holds for it equal to the *desired* set (the channels with
//! local subscribers):
//!
//! - Every subscription change Redis reports (`subscribe`/`unsubscribe` pushes,
//!   solicited or not) is applied to the *confirmed* set; a channel whose state
//!   differs from the desired one is fixed right away. An unsolicited
//!   `unsubscribe` for a channel with local subscribers is therefore followed by
//!   a re-`SUBSCRIBE` (AnyCable issue 275), and a channel without local subscribers is always
//!   released (D-004, AnyCable issue 263).
//! - Each push carries Redis' count of the connection's subscriptions; a count
//!   that differs from the confirmed set means Redis changed something silently,
//!   and every desired channel is subscribed again (`SUBSCRIBE` is idempotent).
//! - Every [`RECONCILE_INTERVAL`] (from the end of the last one) the engine
//!   re-subscribes the primary channel to obtain a fresh count and fixes any
//!   difference between the sets.
//! - Every [`HEARTBEAT_INTERVAL`] (likewise) it sends `PING`; a reply that does not arrive
//!   within [`RESPONSE_TIMEOUT`] (or any lost connection) makes it reconnect and
//!   subscribe to every desired channel again (half-open connections).
//!
//! Commands on the connection are sent one at a time, except the `SUBSCRIBE`s
//! of many channels ([`SUBSCRIBES_AT_ONCE`]), and replies are never used for
//! state (pushes are): an unsolicited push can be taken by the client library
//! as the reply of a command in flight, and each reply after it is then taken
//! for the next command's. Only a `SUBSCRIBE` that Redis refuses must be told
//! from the others: when such a push comes, the `SUBSCRIBE`s in flight are
//! sent again once replies are those of their commands ([`Session::realign`]).
//! With an `UNSUBSCRIBE` in flight such a push looks like its confirmation: a
//! `PING` sent along with each shows by its reply whether one came.
//!
//! While a connection is up, a channel that becomes desired is reported to the
//! owner's [`Activations`] until Redis confirms it (or the `SUBSCRIBE` fails,
//! the channel is no longer desired, the connection is lost, or the channel
//! turns out to be still subscribed: released and wanted again before the
//! engine acted on either), so the node can wait for it before confirming a
//! subscription (D-105).
//!
//! An owner with a [`CatchUp`] hears when a connection is lost, and when a
//! new one has every desired channel subscribed (a `PING` answered after the
//! `SUBSCRIBE`s: Redis runs a connection's commands in order), so the
//! messages missed in between can be delivered (D-146).
//!
//! Pushes wait for the engine in a bounded queue ([`crate::inbox`], D-229):
//! a message that finds it full ([`inbox::Limits`]: [`inbox::CAPACITY`]
//! messages or [`inbox::BYTES`], bytes only without a catch-up that reads
//! them back) is dropped and counted ([`Sink::dropped`]); once the engine
//! takes the messages queued before it, the drops are logged (at most once
//! a second) and the [`CatchUp`], if any, reads the dropped messages from
//! the history, for the streams whose channels they came on. Subscription
//! changes and the disconnection are never dropped.
//!
//! While it waits more than a second for a reconnect attempt, the engine checks
//! whether Redis answers (a connection opened as the subscriber's is, then
//! `PING`): at most once a second, one at a time, each within a second
//! ([`crate::reconnect`]). The first `PONG` starts one early reconnect for that
//! wait (D-196). It is not counted as an attempt if it ends before the
//! scheduled one is due and before the primary channel is confirmed: the wait
//! then goes on, without checks, to the scheduled attempt. Still running when
//! the scheduled one is due, it is that attempt, and the wait after it (or the
//! exit, after the last attempt) comes later by as much as it started early:
//! the engine gives up no sooner than on the schedule. Only the primary
//! channel's confirmation resets the attempt count.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cabby_core::log_at;
use cabby_core::logger::{Attr, Level, Logger};
use cabby_core::pubsub::{Activations, CatchUp, Dropped};
use cabby_core::utils::go_duration;
use futures_util::StreamExt as _;
use redis::aio::{AsyncPushSender, MultiplexedConnection, SendError};
use redis::{PushInfo, PushKind, Value};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::ChannelPrefix;
use super::connect::{self, ConnectSpec, Signal};
use crate::inbox::{self, Inbox, Outbox, Received};
use crate::reconnect::{Wake, interval, wait_for_retry};

/// How often the subscriber connection is checked with `PING`.
pub(crate) const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(5);
/// How long any command on the subscriber connection may take.
pub(crate) const RESPONSE_TIMEOUT: Duration = Duration::from_secs(5);
/// How often the subscription set is reconciled with Redis.
pub(crate) const RECONCILE_INTERVAL: Duration = Duration::from_secs(10);
/// Delay before re-subscribing a channel Redis dropped on its own: avoids a
/// tight loop if Redis keeps dropping it, and well within D-003's 15 s bound.
pub(crate) const RESUBSCRIBE_DELAY: Duration = Duration::from_secs(1);
/// Upstream `batchSubscribeSize`.
const BATCH_SIZE: usize = 256;
/// How many `SUBSCRIBE`s of [`BATCH_SIZE`] channels may wait for their reply at
/// once: a reconnect with many channels takes a fraction of their round trips.
const SUBSCRIBES_AT_ONCE: usize = 16;
/// How many times `SUBSCRIBE`s are sent when Redis sends unsubscribe pushes on
/// its own each time, before the connection is given up
/// ([`Session::subscribe`]).
const SUBSCRIBE_ROUNDS: usize = 5;
/// The most `PING`s of [`Session::realign`], 1, 2, 4 ms and so on apart: about
/// 4 s in all, more than a reply takes on a connection that works.
const REALIGN_PINGS: u32 = 12;
/// At most this many pushes are applied in one pass (`Session::drain`).
const DRAIN_MAX: usize = 1024;

/// Receives what the subscriber connection delivers.
pub(crate) trait Sink: Send + Sync + 'static {
    fn message(&self, channel: &str, payload: &[u8]);

    /// A message was dropped: the queue was full (D-229). Called on the
    /// connection's task, so it must not block.
    fn dropped(&self) {}
}

/// Where a subscriber connection's pushes go: messages into the bounded
/// queue (a drop is reported to the sink), anything else kept.
struct Pushes {
    inbox: Inbox<PushInfo>,
    sink: Arc<dyn Sink>,
    /// See [`Session::unsubscribed`].
    unsubscribed: Arc<AtomicU64>,
}

impl AsyncPushSender for Pushes {
    fn send(&self, push: PushInfo) -> Result<(), SendError> {
        if push.kind != PushKind::Message {
            if push.kind == PushKind::Unsubscribe {
                self.unsubscribed.fetch_add(1, Ordering::Release);
            }
            self.inbox.keep(push);
        } else if !self.inbox.push(push) {
            self.sink.dropped();
        }
        Ok(())
    }
}

/// A message push: `[channel, payload]`.
impl inbox::Item for PushInfo {
    fn size(&self) -> usize {
        self.data.iter().map(|v| if let Value::BulkString(b) = v { b.len() } else { 0 }).sum()
    }

    fn channel(&self) -> Option<&str> {
        match self.data.first()? {
            Value::BulkString(b) => std::str::from_utf8(b).ok(),
            _ => None,
        }
    }
}

/// Static settings of an engine.
pub(crate) struct Settings {
    /// The channel whose confirmation means "connected" (resets reconnect attempts).
    pub primary: String,
    pub max_reconnect_attempts: i64,
    /// Logged when the primary channel is (re)subscribed.
    pub connected_msg: &'static str,
    pub reconnected_msg: &'static str,
    /// Reported to `on_fatal` when reconnect attempts are exhausted.
    pub exhausted_error: &'static str,
    /// Logged (with the error) when a `SUBSCRIBE` fails on a live connection.
    pub subscribe_failed: &'static str,
    /// Logged (with the error) when the connection is lost.
    pub lost: &'static [(Level, &'static str)],
    /// The owner's logger (upstream `l.With("context", ...)...`).
    pub log: Logger,
    /// Where channels not confirmed yet are reported (D-105), by the name
    /// `prefix` gives them (a stream's name); `None`: not tracked.
    pub activations: Option<Arc<Activations>>,
    /// The prefix of the channels (see [`ChannelPrefix`]).
    pub prefix: ChannelPrefix,
    /// Told when the connection is lost and when a new one has every
    /// desired channel subscribed (D-146); `None`: nobody is told.
    pub catch_up: Option<Arc<CatchUp>>,
}

/// A handle to a subscription engine; dropping it stops the engine.
pub(crate) struct Subscriptions {
    shared: Arc<Shared>,
}

/// What the handle and the engine share.
struct Shared {
    settings: Settings,
    desired: Mutex<HashSet<String>>,
    /// A connection is up and subscribes new desired channels; written with
    /// the `desired` lock held.
    live: AtomicBool,
    tx: UnboundedSender<String>,
    rx: Mutex<Option<UnboundedReceiver<String>>>,
    stop: CancellationToken,
    finished: Signal,
    /// What the connections' queues share (D-229).
    receiving: inbox::Receiving,
}

type Fatal = Box<dyn Fn(String) + Send + Sync>;

impl Subscriptions {
    pub(crate) fn new(settings: Settings) -> Self {
        let (tx, rx) = unbounded_channel();
        let receiving = inbox::Receiving::new(settings.log.clone(), "Redis pub/sub");
        let shared = Arc::new(Shared {
            receiving,
            settings,
            desired: Mutex::new(HashSet::new()),
            live: AtomicBool::new(false),
            tx,
            rx: Mutex::new(Some(rx)),
            stop: CancellationToken::new(),
            finished: Signal::default(),
        });
        Self { shared }
    }

    /// Wants `channel` subscribed (idempotent); false if it already was.
    pub(crate) fn subscribe(&self, channel: &str) -> bool {
        let mut desired = self.shared.desired();
        let added = desired.insert(channel.to_owned());
        if added {
            // Without a connection nothing is coming soon: the channel is
            // subscribed with every other one once connected.
            if self.shared.live.load(Ordering::Acquire) {
                self.shared.requested(channel);
            }
            let _ = self.shared.tx.send(channel.to_owned());
        }
        added
    }

    /// Wants `channel` released (idempotent); false if it was not wanted.
    pub(crate) fn unsubscribe(&self, channel: &str) -> bool {
        let removed = self.shared.desired().remove(channel);
        if removed {
            self.shared.settled(channel);
            let _ = self.shared.tx.send(channel.to_owned());
        }
        removed
    }

    /// Starts the engine (once); `on_fatal` gets the error that stops it.
    pub(crate) fn start(&self, spec: ConnectSpec, sink: Arc<dyn Sink>, on_fatal: Fatal) {
        self.start_with(spec, sink, on_fatal, connect::next_retry);
    }

    /// [`Self::start`], with `retry` giving the delay before each reconnect
    /// attempt (by step, from 0).
    fn start_with(&self, spec: ConnectSpec, sink: Arc<dyn Sink>, on_fatal: Fatal, retry: fn(u32) -> Duration) {
        let Some(rx) = self.shared.rx.lock().unwrap_or_else(|e| e.into_inner()).take() else { return };
        let shared = Arc::clone(&self.shared);
        if let Some(c) = &shared.settings.catch_up {
            c.set_backlog(shared.receiving.backlog());
        }
        let engine = Engine { shared, spec, sink, on_fatal, rx, attempt: 0, early: None, checks: 0, retry };
        connect::runtime().spawn(engine.run());
    }

    /// Stops the engine and waits (up to `timeout`) until its connection is closed.
    pub(crate) fn shutdown(&self, timeout: Duration) {
        self.shared.stop.cancel();
        if self.shared.rx.lock().unwrap_or_else(|e| e.into_inner()).is_none() {
            self.shared.finished.wait(timeout);
        }
    }
}

impl Drop for Subscriptions {
    fn drop(&mut self) {
        self.shared.stop.cancel();
    }
}

impl Shared {
    /// Reads back the messages dropped on `channels`: a stream's own
    /// channel's from that stream, any other's (the primary channel's) from
    /// every stream.
    fn read_back(&self, catch_up: &CatchUp, channels: &inbox::Channels) {
        let settings = &self.settings;
        let stream_of = |c| if c == settings.primary { None } else { settings.prefix.name_of(c) };
        match channels.map(stream_of) {
            Some(streams) => catch_up.dropped(Dropped::Streams(&streams)),
            None => catch_up.dropped(Dropped::All),
        }
    }

    fn desired(&self) -> std::sync::MutexGuard<'_, HashSet<String>> {
        self.desired.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn is_desired(&self, channel: &str) -> bool {
        self.desired().contains(channel)
    }

    fn requested(&self, channel: &str) {
        if let Some(a) = &self.settings.activations {
            a.requested(self.settings.prefix.name(channel));
        }
    }

    fn settled(&self, channel: &str) {
        if let Some(a) = &self.settings.activations {
            a.settled(self.settings.prefix.name(channel));
        }
    }

    /// A connection is up: every desired channel, to subscribe now, is
    /// pending until Redis confirms it.
    fn go_live(&self) -> Vec<String> {
        let desired = self.desired();
        self.live.store(true, Ordering::Release);
        desired.iter().for_each(|c| self.requested(c));
        desired.iter().cloned().collect()
    }

    /// The connection is gone: nothing pending will be confirmed on it.
    fn go_offline(&self) {
        let _desired = self.desired();
        self.live.store(false, Ordering::Release);
        if let Some(a) = &self.settings.activations {
            a.settle_all();
        }
    }

    fn log(&self, level: Level, msg: &str, channel: Option<&str>) {
        if !cabby_core::logger::enabled(level) {
            return;
        }
        match channel {
            Some(c) => self.settings.log.log(level, msg, &[Attr::new("channel", c.into())]),
            None => self.settings.log.log(level, msg, &[]),
        }
    }

    /// A record with an `error` attribute (upstream `log.Error(msg, "error", err)`).
    fn log_error(&self, level: Level, msg: &str, err: impl std::fmt::Display) {
        log_at!(self.settings.log, level, msg, "error" => err.to_string());
    }
}

struct Engine {
    shared: Arc<Shared>,
    spec: ConnectSpec,
    sink: Arc<dyn Sink>,
    on_fatal: Fatal,
    rx: UnboundedReceiver<String>,
    attempt: i64,
    /// While the connection attempt in progress is an early reconnect (D-196),
    /// until the primary channel is confirmed.
    early: Option<Early>,
    /// The checks started so far ([`ConnectSpec::answers_ping`] takes the
    /// count, to take turns at the Sentinels).
    checks: usize,
    /// The delay before each reconnect attempt, by step ([`connect::next_retry`]).
    retry: fn(u32) -> Duration,
}

/// An early reconnect (D-196).
#[derive(Clone, Copy)]
struct Early {
    started: Instant,
    /// When the scheduled attempt it stands in for is due.
    due: Instant,
}

impl Early {
    /// How much sooner than the scheduled attempt it started, rounded up to
    /// the millisecond.
    fn head_start(self) -> Duration {
        let nanos = self.due.saturating_duration_since(self.started).as_nanos();
        Duration::from_millis(u64::try_from(nanos.div_ceil(1_000_000)).unwrap_or(u64::MAX))
    }
}

/// Why a connection was given up.
enum End {
    Stop,
    Lost(String),
}

impl Engine {
    async fn run(mut self) {
        loop {
            if self.shared.stop.is_cancelled() {
                break;
            }
            // Bounded by bytes only when nothing reads dropped messages back.
            let reading_back = self.shared.settings.catch_up.as_ref().is_some_and(|c| c.is_enabled());
            let (inbox, pushes) = self.shared.receiving.queue(inbox::Limits::new(reading_back));
            let unsubscribed = Arc::<AtomicU64>::default();
            let push_sender = Pushes { inbox, sink: Arc::clone(&self.sink), unsubscribed: Arc::clone(&unsubscribed) };
            let conn = tokio::select! {
                () = self.shared.stop.cancelled() => break,
                conn = self.spec.subscriber(push_sender, RESPONSE_TIMEOUT) => conn,
            };
            match conn {
                Err(e) => {
                    self.shared.log_error(Level::Error, "failed to connect to Redis", e);
                }
                Ok(conn) => {
                    self.shared.log(Level::Debug, "initialized pub/sub client", None);
                    let mut session = Session::new(conn, pushes, unsubscribed);
                    let end = session.run(&mut self).await;
                    self.shared.go_offline();
                    match end {
                        End::Stop => {
                            self.shared.log(Level::Debug, "close pub/sub channel", None);
                            break;
                        }
                        End::Lost(reason) => {
                            for (level, msg) in self.shared.settings.lost {
                                self.shared.log_error(*level, msg, &reason);
                            }
                            if let Some(c) = &self.shared.settings.catch_up {
                                c.lost();
                            }
                        }
                    }
                }
            }
            let go_on = match self.early.take() {
                // An early reconnect that ended before the attempt it stands
                // in for was due is not counted: the wait for that attempt
                // goes on.
                Some(early) if Instant::now() < early.due => self.wait(early.due, false).await,
                // Otherwise it was that attempt, started early.
                early => self.backoff(early.map_or(Duration::ZERO, Early::head_start)).await,
            };
            if !go_on {
                break;
            }
        }
        self.shared.finished.set();
    }

    /// Upstream `maybeReconnect`: false when the engine must stop. The last
    /// attempt started `head_start` before it was due (an early reconnect,
    /// D-196): the next wait, or giving up, comes as much later, as it would
    /// on the schedule.
    async fn backoff(&mut self, head_start: Duration) -> bool {
        if self.attempt >= self.shared.settings.max_reconnect_attempts {
            tokio::select! {
                () = tokio::time::sleep(head_start) => {}
                () = self.shared.stop.cancelled() => return false,
            }
            (self.on_fatal)(self.shared.settings.exhausted_error.to_owned());
            return false;
        }
        self.attempt += 1;
        let delay = (self.retry)((self.attempt - 1) as u32) + head_start;
        self.shared.log(Level::Info, &format!("next Redis reconnect attempt in {}", go_duration(delay)), None);
        self.wait(Instant::now() + delay, true).await
    }

    /// Waits for the reconnect attempt due at `due`, checking whether Redis
    /// answers when `probing` ([`wait_for_retry`]); a `PONG` makes the next
    /// attempt an early reconnect. False when the engine must stop.
    async fn wait(&mut self, due: Instant, probing: bool) -> bool {
        let (spec, checks) = (&self.spec, &mut self.checks);
        let probe = || {
            let n = *checks;
            *checks = n.wrapping_add(1);
            spec.answers_ping(n)
        };
        match wait_for_retry(due, &self.shared.stop, probing, probe).await {
            Wake::Stop => return false,
            Wake::Due => {}
            Wake::Answered => {
                self.shared.log(Level::Info, "Redis answers, reconnecting before the scheduled attempt", None);
                self.early = Some(Early { started: Instant::now(), due });
            }
        }
        self.shared.log(Level::Info, "reconnecting to Redis...", None);
        true
    }
}

/// One connection's state.
struct Session {
    conn: MultiplexedConnection,
    pushes: Outbox<PushInfo>,
    /// Channels Redis reported as subscribed on this connection.
    confirmed: HashSet<String>,
    /// Channels of our own `UNSUBSCRIBE`s that are still to be applied, each
    /// with the number of the last push that may confirm it
    /// ([`Self::arrived`]).
    releases: HashMap<Arc<str>, u64>,
    /// The same by `UNSUBSCRIBE`, the oldest first: the number of that push,
    /// and the channels.
    release_order: VecDeque<(u64, Vec<Arc<str>>)>,
    /// Redis' subscription count disagreed with `confirmed`.
    mismatch: bool,
    /// Channels Redis dropped on its own, re-subscribed at `dropped_at`.
    dropped: HashSet<String>,
    dropped_at: Option<Instant>,
    /// The primary channel's confirmation was logged on this connection.
    announced: bool,
    /// The unsubscribe pushes received, counted as they arrive: before they
    /// can be taken for a reply, and before they are handed over in `pushes`.
    unsubscribed: Arc<AtomicU64>,
    /// How many of them have been applied ([`Self::on_push`]).
    applied: u64,
    /// How many of them had come when replies were last known to be those of
    /// their commands.
    aligned_at: u64,
    /// The commands sent by [`Self::echo`].
    echoes: u64,
}

fn text(v: &Value) -> Option<Cow<'_, str>> {
    match v {
        Value::BulkString(b) => Some(String::from_utf8_lossy(b)),
        Value::SimpleString(s) => Some(s.into()),
        _ => None,
    }
}

/// Whether `e` refuses the user a `PING`: Redis names the command.
fn refuses_ping(e: &redis::RedisError) -> bool {
    e.code() == Some("NOPERM") && e.detail().is_some_and(|detail| detail.contains("the 'ping' command"))
}

/// Server errors (e.g. `NOPERM`) leave the connection usable; anything else
/// (I/O, timeout, closed connection) means it is gone.
pub(super) fn is_fatal(e: &redis::RedisError) -> bool {
    e.code().is_none() || e.is_io_error() || e.is_timeout() || e.is_connection_dropped()
}

impl Session {
    fn new(conn: MultiplexedConnection, pushes: Outbox<PushInfo>, unsubscribed: Arc<AtomicU64>) -> Self {
        Self {
            conn,
            pushes,
            confirmed: HashSet::new(),
            releases: HashMap::new(),
            release_order: VecDeque::new(),
            mismatch: false,
            dropped: HashSet::new(),
            dropped_at: None,
            announced: false,
            unsubscribed,
            applied: 0,
            aligned_at: 0,
            echoes: 0,
        }
    }

    async fn run(&mut self, engine: &mut Engine) -> End {
        let shared = Arc::clone(&engine.shared);
        // Upstream `resubscribe`: everything desired, in batches.
        let all = shared.go_live();
        if let Err(end) = self.subscribe(engine, all).await {
            return end;
        }
        if let Some(catch_up) = &shared.settings.catch_up {
            // Answered once Redis has run the SUBSCRIBEs before it.
            let reply: redis::RedisResult<Value> = redis::cmd("PING").query_async(&mut self.conn).await;
            if let Err(e) = reply
                && is_fatal(&e)
            {
                return End::Lost(format!("heartbeat failed: {e}"));
            }
            // On the task that reports this connection's loss, later: the current
            // connection is this one.
            catch_up.restored(catch_up.generation());
        }

        let mut heartbeat = interval(HEARTBEAT_INTERVAL);
        let mut reconcile = interval(RECONCILE_INTERVAL);

        loop {
            let dropped_at = self.dropped_at;
            let resubscribe_dropped = async move {
                match dropped_at {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            };
            let result = tokio::select! {
                biased;
                () = shared.stop.cancelled() => return End::Stop,
                () = resubscribe_dropped => {
                    self.dropped_at = None;
                    let channels = std::mem::take(&mut self.dropped);
                    self.sync(engine, channels).await
                },
                // Before the requests and the pushes: messages that keep
                // coming do not hold the heartbeat or the reconciliation back.
                // Each is next due a whole interval after it ends, so a long
                // one does not leave them due at every turn.
                _ = heartbeat.tick() => {
                    let pinged = self.ping(engine).await;
                    heartbeat.reset();
                    pinged
                },
                _ = reconcile.tick() => {
                    let reconciled = self.reconcile(engine).await;
                    reconcile.reset();
                    reconciled
                },
                // Before the pushes: while messages keep coming, a channel
                // that becomes desired waits for the pass in progress and one
                // more over the messages already received, each bounded
                // (`drain`).
                channel = engine.rx.recv() => {
                    let mut touched: HashSet<String> = channel.into_iter().collect();
                    while let Ok(c) = engine.rx.try_recv() {
                        touched.insert(c);
                    }
                    self.sync(engine, touched).await
                },
                push = self.pushes.recv() => match push {
                    None => Err(End::Lost("connection closed".to_owned())),
                    Some(push) => {
                        let mut touched = HashSet::new();
                        match self.on_push(engine, push, &mut touched) {
                            Err(end) => Err(end),
                            Ok(()) => self.sync(engine, touched).await,
                        }
                    }
                },
            };
            if let Err(end) = result {
                return end;
            }
        }
    }

    /// Applies one push, or a notice of dropped messages (D-229); channels
    /// whose state may now differ from the desired state are added to
    /// `touched`.
    fn on_push(
        &mut self,
        engine: &mut Engine,
        received: Received<PushInfo>,
        touched: &mut HashSet<String>,
    ) -> Result<(), End> {
        let shared = &engine.shared;
        let push = match received {
            Received::Item(push) => push,
            Received::Dropped(lost) => {
                if let Some(c) = &shared.settings.catch_up {
                    shared.read_back(c, &lost.channels);
                }
                return Ok(());
            }
        };
        match push.kind {
            PushKind::Message => {
                if let (Some(channel), Some(Value::BulkString(payload))) =
                    (push.data.first().and_then(text), push.data.get(1))
                {
                    engine.sink.message(&channel, payload);
                }
                self.pushes.handed(1);
            }
            PushKind::Subscribe => {
                let Some(channel) = push.data.first().and_then(text).map(Cow::into_owned) else { return Ok(()) };
                // Upstream subscribes once per connection and logs each
                // confirmation of the primary channel; the periodic
                // reconciliation re-subscribes it, so only the first one counts.
                if channel == shared.settings.primary && !self.announced {
                    self.announced = true;
                    let msg = if engine.attempt > 0 {
                        shared.settings.reconnected_msg
                    } else {
                        shared.settings.connected_msg
                    };
                    shared.log(Level::Info, msg, Some(&channel));
                    engine.attempt = 0;
                    engine.early = None;
                }
                // Confirmations of the reconciliation's re-subscriptions (D-003)
                // are not logged: upstream subscribes a channel once.
                if self.confirmed.insert(channel.clone()) {
                    shared.log(Level::Debug, "subscribe", Some(&channel));
                }
                // Active, unless an UNSUBSCRIBE of ours is still to be applied.
                if !self.releasing(&channel) {
                    shared.settled(&channel);
                }
                self.check_count(&push.data);
                touched.insert(channel);
            }
            PushKind::Unsubscribe => {
                self.applied += 1;
                let Some(channel) = push.data.first().and_then(text).map(Cow::into_owned) else { return Ok(()) };
                shared.log(Level::Debug, "unsubscribe", Some(&channel));
                let solicited = self.releases.get(channel.as_str()).is_some_and(|last| self.applied <= *last);
                self.confirmed.remove(&channel);
                self.check_count(&push.data);
                if !solicited && shared.is_desired(&channel) {
                    shared.log(Level::Warn, "Redis dropped the subscription, resubscribing", Some(&channel));
                    self.dropped.insert(channel);
                    self.dropped_at.get_or_insert_with(|| Instant::now() + RESUBSCRIBE_DELAY);
                } else {
                    touched.insert(channel);
                }
                self.retire_releases(touched);
            }
            PushKind::Disconnection => return Err(End::Lost("connection closed".to_owned())),
            _ => {}
        }
        Ok(())
    }

    /// Forgets the `UNSUBSCRIBE`s that no push still to be applied confirms. A
    /// channel of theirs that is still subscribed is one that Redis refused to
    /// release, unnoticed: it is added to `touched`.
    fn retire_releases(&mut self, touched: &mut HashSet<String>) {
        while let Some((last, channels)) = self.release_order.pop_front_if(|(last, _)| *last <= self.applied) {
            for channel in channels {
                // Not released again since.
                if self.releases.get(&channel) == Some(&last) {
                    self.releases.remove(&channel);
                    if self.confirmed.contains(&*channel) {
                        touched.insert(channel.to_string());
                    }
                }
            }
        }
    }

    /// Compares Redis' subscription count (the last push element) with ours.
    fn check_count(&mut self, data: &[Value]) {
        if let Some(Value::Int(count)) = data.last()
            && *count as usize != self.confirmed.len()
        {
            self.mismatch = true;
        }
    }

    /// Applies the pushes already received when it starts, at most
    /// [`DRAIN_MAX`] (without waiting for more, nor taking those that arrive
    /// meanwhile: messages that keep coming faster than they are handled
    /// would hold the engine here).
    fn drain(&mut self, engine: &mut Engine, touched: &mut HashSet<String>) -> Result<(), End> {
        for _ in 0..self.pushes.len().min(DRAIN_MAX) {
            if engine.shared.stop.is_cancelled() {
                break;
            }
            let Ok(push) = self.pushes.try_recv() else { break };
            self.on_push(engine, push, touched)?;
        }
        Ok(())
    }

    /// Brings `channels` to their desired state, and keeps going while the
    /// confirmations change the state of further channels.
    async fn sync(&mut self, engine: &mut Engine, mut channels: HashSet<String>) -> Result<(), End> {
        let mut rounds = 0;
        loop {
            self.drain(engine, &mut channels)?;
            if self.mismatch {
                self.resync(engine).await?;
                return Ok(());
            }
            // Messages alone change no channel: `desired` is not locked.
            if channels.is_empty() {
                return Ok(());
            }
            let (to_sub, to_unsub): (Vec<String>, Vec<String>) = {
                let desired = engine.shared.desired();
                // Still subscribed on this connection, with no UNSUBSCRIBE of
                // ours pending (released and wanted again before this pass):
                // active, though no confirmation is coming.
                channels
                    .iter()
                    .filter(|c| desired.contains(*c) && self.confirmed.contains(*c) && !self.releasing(c))
                    .for_each(|c| engine.shared.settled(c));
                let to_sub = channels
                    .iter()
                    .filter(|c| desired.contains(*c) && !self.confirmed.contains(*c) && !self.dropped.contains(*c));
                let to_unsub = channels.iter().filter(|c| !desired.contains(*c) && self.confirmed.contains(*c));
                (to_sub.cloned().collect(), to_unsub.cloned().collect())
            };
            if (to_sub.is_empty() && to_unsub.is_empty()) || rounds >= 3 {
                return Ok(());
            }
            rounds += 1;
            self.subscribe(engine, to_sub).await?;
            self.unsubscribe(engine, to_unsub).await?;
            channels = HashSet::new();
        }
    }

    /// Subscribes to every desired channel again and releases the others.
    async fn resync(&mut self, engine: &mut Engine) -> Result<(), End> {
        self.mismatch = false;
        engine.shared.log(Level::Warn, "Redis pub/sub subscriptions out of sync, resubscribing", None);
        let all: Vec<String> = engine.shared.desired().iter().cloned().collect();
        self.subscribe(engine, all).await?;
        let mut touched = HashSet::new();
        self.drain(engine, &mut touched)?;
        let extra: Vec<String> = {
            let desired = engine.shared.desired();
            self.confirmed.iter().filter(|c| !desired.contains(*c)).cloned().collect()
        };
        self.unsubscribe(engine, extra).await
    }

    /// Sends `SUBSCRIBE` for `channels` in batches, [`SUBSCRIBES_AT_ONCE`] at a
    /// time. When Redis sends an unsubscribe push on its own meanwhile, which
    /// of them it refused is not known (see the module docs): all are sent
    /// again, which changes nothing for the channels it confirmed.
    async fn subscribe(&mut self, engine: &mut Engine, channels: Vec<String>) -> Result<(), End> {
        for _ in 0..SUBSCRIBE_ROUNDS {
            if channels.is_empty() {
                return Ok(());
            }
            self.align().await?;
            let refused = self.subscribe_batches(&channels).await?;
            if self.arrived() == self.aligned_at {
                for (batch, e) in refused {
                    engine.shared.log_error(Level::Error, engine.shared.settings.subscribe_failed, e);
                    // No confirmation is coming: nobody waits for these.
                    batch.iter().for_each(|c| engine.shared.settled(c));
                }
                return Ok(());
            }
        }
        Err(End::Lost("Redis keeps dropping subscriptions on its own".to_owned()))
    }

    /// Sends the `SUBSCRIBE`s for `channels`; returns the batches that got an
    /// error reply.
    async fn subscribe_batches<'a>(
        &self,
        channels: &'a [String],
    ) -> Result<Vec<(&'a [String], redis::RedisError)>, End> {
        let conn = &self.conn;
        let requests =
            channels.chunks(BATCH_SIZE).map(|batch| async move { (batch, conn.clone().subscribe(batch).await) });
        // Collected first: each is sent only once it is polled.
        let requests: Vec<_> = requests.collect();
        let mut replies = futures_util::stream::iter(requests).buffered(SUBSCRIBES_AT_ONCE);
        let mut refused = Vec::new();
        while let Some((batch, reply)) = replies.next().await {
            match reply {
                Err(e) if is_fatal(&e) => return Err(End::Lost(e.to_string())),
                Err(e) => refused.push((batch, e)),
                Ok(()) => {}
            }
        }
        Ok(refused)
    }

    /// How many unsubscribe pushes have come. One that Redis sends on its own
    /// while a command is in flight is taken for its reply.
    fn arrived(&self) -> u64 {
        self.unsubscribed.load(Ordering::Acquire)
    }

    /// Whether the confirmation of an `UNSUBSCRIBE` of ours for `channel` may
    /// still be among the pushes to apply.
    fn releasing(&self, channel: &str) -> bool {
        self.releases.get(channel).is_some_and(|last| self.applied < *last)
    }

    /// Sends `cmd` with a message of its own as the last argument: whether its
    /// reply has it. Then no reply to a command before it is left to come. An
    /// error reply that does not quote the message is returned.
    fn echo(&mut self, mut cmd: redis::Cmd) -> impl Future<Output = Result<redis::RedisResult<bool>, End>> + use<> {
        self.echoes += 1;
        let (mut conn, message) = (self.conn.clone(), self.echoes.to_string());
        async move {
            match cmd.arg(&message).query_async::<Value>(&mut conn).await {
                Ok(reply) => Ok(Ok(text(&reply).is_some_and(|answer| answer == message))),
                Err(e) if is_fatal(&e) => Err(End::Lost(e.to_string())),
                Err(e) if e.detail().is_some_and(|detail| detail.contains(&format!("'{message}'"))) => Ok(Ok(true)),
                Err(e) => Ok(Err(e)),
            }
        }
    }

    /// Has replies be those of their commands: they are, unless an unsubscribe
    /// push has come since they last were.
    async fn align(&mut self) -> Result<(), End> {
        if self.arrived() == self.aligned_at { Ok(()) } else { self.realign().await }
    }

    /// Waits until replies are again those of their commands: until a `PING`
    /// gets its own answer. The replies left over arrive in the waits in
    /// between, with no command in flight to be taken for the reply of. When
    /// `PING` is refused, `HELLO` stands in for it: Redis lets every user run
    /// it, and with an option it does not know it changes nothing and quotes
    /// that option in its error.
    async fn realign(&mut self) -> Result<(), End> {
        for n in 0..REALIGN_PINGS {
            let mut echoed = self.echo(redis::cmd("PING")).await?;
            if echoed.is_err() {
                echoed = self.echo(redis::cmd("HELLO").arg(3).to_owned()).await?;
            }
            if matches!(echoed, Ok(true)) {
                self.aligned_at = self.arrived();
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(1 << n)).await;
        }
        Err(End::Lost("the replies to PING are not its own".to_owned()))
    }

    /// Sends `UNSUBSCRIBE` for `channels` in batches, one at a time. An error
    /// reply is that of its batch, but the confirmation of one may be a push
    /// that Redis sent on its own, and an error reply still to come: the `PING`
    /// sent right after it then gets another reply than its own, which may be
    /// an error too ([`refuses_ping`]). The pushes that have come by the time
    /// replies are aligned again tell which channels were released
    /// ([`Self::on_push`]).
    async fn unsubscribe(&mut self, engine: &mut Engine, channels: Vec<String>) -> Result<(), End> {
        for batch in channels.chunks(BATCH_SIZE) {
            self.align().await?;
            let echo = self.echo(redis::cmd("PING"));
            // In this order at every poll: the first may send neither.
            let (reply, echoed) = tokio::join!(biased; self.conn.unsubscribe(batch), echo);
            let aligned = match echoed? {
                Ok(own) => own,
                Err(e) => reply.is_err() || refuses_ping(&e),
            };
            if aligned {
                self.aligned_at = self.arrived();
            } else {
                self.realign().await?;
            }
            match reply {
                Ok(()) => {
                    let last = self.aligned_at;
                    let channels: Vec<Arc<str>> = batch.iter().map(|c| Arc::from(c.as_str())).collect();
                    self.releases.extend(channels.iter().map(|c| (Arc::clone(c), last)));
                    self.release_order.push_back((last, channels));
                }
                Err(e) if is_fatal(&e) => return Err(End::Lost(e.to_string())),
                // Refused (`NOPERM`, say): no confirmation is coming, and the
                // channels stay subscribed.
                Err(e) => engine.shared.log_error(Level::Error, "failed to unsubscribe", e),
            }
        }
        Ok(())
    }

    /// Heartbeat: any reply within the response timeout proves the connection
    /// is alive (it may even be an unsolicited push, see the module docs).
    async fn ping(&mut self, engine: &mut Engine) -> Result<(), End> {
        let reply: redis::RedisResult<Value> = redis::cmd("PING").query_async(&mut self.conn).await;
        match reply {
            Err(e) if is_fatal(&e) => Err(End::Lost(format!("heartbeat failed: {e}"))),
            // One pass over the pushes received (`sync` starts with it).
            _ => self.sync(engine, HashSet::new()).await,
        }
    }

    /// Re-subscribes the primary channel (its confirmation carries Redis'
    /// current count), then fixes every difference between the sets.
    async fn reconcile(&mut self, engine: &mut Engine) -> Result<(), End> {
        let primary = engine.shared.settings.primary.clone();
        if engine.shared.is_desired(&primary) {
            self.subscribe(engine, vec![primary]).await?;
        }
        // `sync` starts with a pass over the pushes received, the
        // confirmation among them, and adds the channels they change.
        let differing = differences(&engine.shared.desired(), &self.confirmed);
        self.sync(engine, differing).await
    }
}

/// The channels in only one of the sets. Equal sets, as they nearly always
/// are, take one pass over `desired` and allocate nothing: it is locked
/// meanwhile, which holds the node's subscribers back.
fn differences(desired: &HashSet<String>, confirmed: &HashSet<String>) -> HashSet<String> {
    let mut differing: HashSet<String> = desired.difference(confirmed).cloned().collect();
    let in_both = desired.len() - differing.len();
    if in_both < confirmed.len() {
        differing.extend(confirmed.difference(desired).cloned());
    }
    differing
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::AtomicUsize;
    use std::sync::mpsc;

    use super::*;
    use crate::pubsub::delivery_support::Missed;
    use crate::reconnect::PROBE_INTERVAL;
    use crate::redis::RedisConfig;
    use crate::redis::sentinel_tests::{Fake, PAUSE, Script, bulk, due_to_yield};

    struct Ignore;

    impl Sink for Ignore {
        fn message(&self, _channel: &str, _payload: &[u8]) {}
    }

    /// Passes each message's payload on.
    struct Reporting(mpsc::Sender<String>);

    impl Sink for Reporting {
        fn message(&self, _channel: &str, payload: &[u8]) {
            let _ = self.0.send(String::from_utf8_lossy(payload).into_owned());
        }
    }

    /// Engine settings with up to `max_reconnect_attempts` attempts in a row.
    fn settings_with(max_reconnect_attempts: i64) -> Settings {
        Settings { max_reconnect_attempts, ..settings() }
    }

    fn settings() -> Settings {
        Settings {
            primary: "primary".into(),
            max_reconnect_attempts: i64::MAX,
            connected_msg: "connected",
            reconnected_msg: "reconnected",
            exhausted_error: "attempts exceeded",
            subscribe_failed: "failed to subscribe",
            lost: &[],
            log: Logger::default(),
            activations: None,
            prefix: ChannelPrefix::default(),
            catch_up: None,
        }
    }

    fn spec_for(addr: std::net::SocketAddr) -> ConnectSpec {
        RedisConfig { url: format!("redis://{addr}"), ..RedisConfig::new() }.connect_spec().unwrap()
    }

    /// Connections to a port nothing listens on: every attempt fails at once.
    fn unreachable() -> ConnectSpec {
        spec_for(std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap())
    }

    /// An engine started on `fake` with the `retry` delays, subscribed to
    /// the primary channel; its `on_fatal` error (with when it came) goes to
    /// the receiver, and the weak handle tells whether it let go of its sink.
    fn engine_on(
        fake: &Fake,
        max_reconnect_attempts: i64,
        retry: fn(u32) -> Duration,
    ) -> (Subscriptions, mpsc::Receiver<(std::time::Instant, String)>, std::sync::Weak<dyn Sink>) {
        engine_with(fake, max_reconnect_attempts, retry, Arc::new(Ignore))
    }

    /// [`engine_on`], delivering messages to `sink`.
    fn engine_with(
        fake: &Fake,
        max_reconnect_attempts: i64,
        retry: fn(u32) -> Duration,
        sink: Arc<dyn Sink>,
    ) -> (Subscriptions, mpsc::Receiver<(std::time::Instant, String)>, std::sync::Weak<dyn Sink>) {
        let subscriptions = Subscriptions::new(settings_with(max_reconnect_attempts));
        subscriptions.subscribe("primary");
        let (tx, rx) = mpsc::channel();
        let held = Arc::downgrade(&sink);
        let fatal = Box::new(move |err| {
            let _ = tx.send((std::time::Instant::now(), err));
        });
        subscriptions.start_with(spec_for(fake.addr), sink, fatal, retry);
        (subscriptions, rx, held)
    }

    /// The engine has ended, let go of its sink, and every connection it
    /// opened (probes included) is closed.
    fn assert_nothing_left(subscriptions: &Subscriptions, fake: &Fake, held: &std::sync::Weak<dyn Sink>) {
        assert!(subscriptions.shared.finished.wait(Duration::from_secs(1)), "the engine still runs");
        for id in 0..fake.connections() {
            assert!(fake.wait_closed(id, Duration::from_secs(1)), "connection {id} is still open");
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(1);
        while held.strong_count() > 0 {
            assert!(std::time::Instant::now() < deadline, "the engine holds its sink");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Records the checks [`wait_for_retry`] starts.
    #[derive(Clone, Default)]
    struct Probes {
        starts: Arc<Mutex<Vec<Instant>>>,
        in_flight: Arc<AtomicUsize>,
        most_in_flight: Arc<AtomicUsize>,
    }

    /// One check in progress; dropped when it ends or is cut off.
    struct InFlight(Arc<AtomicUsize>);

    impl Drop for InFlight {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }

    type Check = Pin<Box<dyn Future<Output = bool> + Send>>;

    impl Probes {
        /// A check that answers after `answer_after` when `answers` says so
        /// for its number (from 1), and else never ends.
        fn probe(&self, answers: fn(usize) -> bool, answer_after: Duration) -> impl FnMut() -> Check {
            let probes = self.clone();
            move || {
                let probes = probes.clone();
                Box::pin(async move {
                    let (n, _in_flight) = probes.begin();
                    if !answers(n) {
                        std::future::pending::<()>().await;
                    }
                    tokio::time::sleep(answer_after).await;
                    true
                })
            }
        }

        fn begin(&self) -> (usize, InFlight) {
            let mut starts = self.starts.lock().unwrap();
            starts.push(Instant::now());
            let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.most_in_flight.fetch_max(now, Ordering::SeqCst);
            (starts.len(), InFlight(Arc::clone(&self.in_flight)))
        }

        /// When each check started, from `start`.
        fn offsets(&self, start: Instant) -> Vec<Duration> {
            self.starts.lock().unwrap().iter().map(|t| *t - start).collect()
        }
    }

    const NEVER: fn(usize) -> bool = |_| false;

    /// Pins D-196: a wait of 1 s or less (the first retry, 250 ms) has no
    /// check; it ends when the attempt is due.
    #[tokio::test(start_paused = true)]
    async fn deviation_d196_short_waits_are_not_probed() {
        for wait in [Duration::from_millis(250), PROBE_INTERVAL] {
            let probes = Probes::default();
            let (start, stop) = (Instant::now(), CancellationToken::new());
            let wake = wait_for_retry(start + wait, &stop, true, probes.probe(NEVER, Duration::ZERO));
            assert_eq!(Wake::Due, wake.await);
            assert_eq!(wait, start.elapsed());
            assert!(probes.offsets(start).is_empty(), "checks in a wait of {wait:?}");
        }
    }

    /// Pins D-196: checks start at most once a second, one at a time, each
    /// cut off after 1 s; the attempt is due on time, and the check in
    /// progress then is dropped.
    #[tokio::test(start_paused = true)]
    async fn deviation_d196_one_check_at_a_time_at_most_once_a_second() {
        let probes = Probes::default();
        let start = Instant::now();
        let (due, stop) = (start + Duration::from_millis(5500), CancellationToken::new());
        let wake = wait_for_retry(due, &stop, true, probes.probe(NEVER, Duration::ZERO));
        assert_eq!(Wake::Due, wake.await);
        assert_eq!(due, Instant::now());
        let offsets = probes.offsets(start);
        assert_eq!((1..=5).map(Duration::from_secs).collect::<Vec<_>>(), offsets);
        assert_eq!(1, probes.most_in_flight.load(Ordering::SeqCst), "checks in progress at once");
        assert_eq!(0, probes.in_flight.load(Ordering::SeqCst), "the last check was not dropped");
    }

    /// Pins D-196: the first check that answers ends the wait; without
    /// `probing` (the rest of a wait whose early reconnect failed) none runs.
    #[tokio::test(start_paused = true)]
    async fn deviation_d196_a_pong_ends_the_wait_once_per_wait() {
        let probes = Probes::default();
        let start = Instant::now();
        let due = start + Duration::from_secs(8);
        let stop = CancellationToken::new();
        let third = probes.probe(|n| n == 3, Duration::from_millis(300));
        assert_eq!(Wake::Answered, wait_for_retry(due, &stop, true, third).await);
        assert_eq!(Duration::from_millis(3300), start.elapsed());

        let rest = wait_for_retry(due, &stop, false, probes.probe(|_| true, Duration::ZERO));
        assert_eq!(Wake::Due, rest.await);
        assert_eq!(due, Instant::now());
        assert_eq!(3, probes.offsets(start).len(), "checks after the PONG");
    }

    /// Pins D-196: shutdown, then the scheduled attempt, win over a check
    /// in progress, even one that would answer at that very moment.
    #[tokio::test(start_paused = true)]
    async fn deviation_d196_shutdown_and_the_scheduled_attempt_win_over_a_check() {
        let probes = Probes::default();
        let start = Instant::now();
        // The first check would answer as the attempt is due.
        let (late, stop) = (probes.probe(|_| true, PROBE_INTERVAL), CancellationToken::new());
        let wake = wait_for_retry(start + 2 * PROBE_INTERVAL, &stop, true, late);
        assert_eq!(Wake::Due, wake.await);
        assert_eq!(2 * PROBE_INTERVAL, start.elapsed());

        let stopping = stop.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(1500)).await;
            stopping.cancel();
        });
        let start = Instant::now();
        let wake = wait_for_retry(start + Duration::from_secs(10), &stop, true, probes.probe(NEVER, Duration::ZERO));
        assert_eq!(Wake::Stop, wake.await);
        assert_eq!(Duration::from_millis(1500), start.elapsed());
        assert_eq!(1, probes.most_in_flight.load(Ordering::SeqCst));
        assert_eq!(0, probes.in_flight.load(Ordering::SeqCst), "the check in progress was not dropped");
    }

    /// Pins D-196: an early reconnect's head start is rounded up to the
    /// millisecond, so the waits it lengthens are never shorter than the
    /// schedule and their log lines read as whole milliseconds.
    #[test]
    fn deviation_d196_head_starts_round_up_to_the_millisecond() {
        let due = Instant::now() + Duration::from_secs(3);
        let head_start = |before: Duration| Early { started: due - before, due }.head_start();
        assert_eq!(Duration::from_millis(1250), head_start(Duration::from_micros(1_249_001)));
        assert_eq!(Duration::from_millis(1250), head_start(Duration::from_millis(1250)));
        assert_eq!(Duration::ZERO, head_start(Duration::ZERO));
    }

    /// How late on the schedule an engine test may give up: well above the
    /// few milliseconds connections take, well below the 2 s a wait that ends
    /// late or a head start counted twice would add with these delays.
    const LATE: Duration = Duration::from_millis(1500);

    /// Pins D-196: an early reconnect whose subscription Redis confirms is a
    /// connection like any other. When it drops, the attempts start again
    /// from the first step, whose wait (6 s) has a check after 1 s; neither
    /// the rest of the earlier wait nor the second step's (500 ms) has one.
    #[test]
    fn deviation_d196_a_confirmed_early_reconnect_starts_the_schedule_again() {
        const FIRST: Duration = Duration::from_secs(6);
        // Each SUBSCRIBE is confirmed, and a message follows the confirmation.
        let confirmed = format!(
            ">3\r\n{}{}:1\r\n>3\r\n{}{}{}",
            bulk("subscribe"),
            bulk("primary"),
            bulk("message"),
            bulk("primary"),
            bulk("hello")
        );
        let fake = Fake::scripted(Script { replies: vec![("SUBSCRIBE", confirmed)], ..Script::default() });
        let (tx, messages) = mpsc::channel();
        let retry = |step| if step == 0 { FIRST } else { Duration::from_millis(500) };
        let (_subscriptions, _, _) = engine_with(&fake, i64::MAX, retry, Arc::new(Reporting(tx)));
        messages.recv_timeout(Duration::from_secs(5)).expect("the first connection is confirmed");
        fake.close_all();
        messages.recv_timeout(FIRST).expect("the early reconnect is confirmed");
        assert_eq!(1, fake.count("PING"), "checks");
        fake.close_all();
        // About 1 s: the check, then the early reconnect.
        messages.recv_timeout(Duration::from_secs(3)).expect("an early reconnect in the first step's wait");
        assert_eq!(2, fake.count("PING"), "checks");
    }

    /// Pins D-196 against a server that answers `PING` and closes every
    /// connection that sends `SUBSCRIBE` (before any confirmation): each wait
    /// longer than 1 s gets one early reconnect, which fails, and the engine
    /// makes its scheduled attempts as before. It gives up after the same
    /// counted attempts, no earlier than the scheduled delays add up to, and
    /// not much later: the rest of a wait after a failed early reconnect ends
    /// when the attempt is due, and has no check (in the 4 s wait, a second
    /// check would start before the attempt).
    #[test]
    fn deviation_d196_a_pong_without_subscriptions_does_not_hasten_the_exit() {
        const DELAYS: [Duration; 3] = [Duration::from_millis(250), Duration::from_secs(4), Duration::from_secs(3)];
        let fake = Fake::scripted(Script { closing: &["SUBSCRIBE"], ..Script::default() });
        let start = std::time::Instant::now();
        let (_subscriptions, fatal, _) = engine_on(&fake, DELAYS.len() as i64, |step| DELAYS[step as usize]);
        let (at, err) = fatal.recv_timeout(Duration::from_secs(10)).expect("the engine gives up");
        assert_eq!("attempts exceeded", err);
        let scheduled: Duration = DELAYS.iter().sum();
        let elapsed = at - start;
        assert!(elapsed >= scheduled, "gave up after {elapsed:?}, before the scheduled delays ({scheduled:?})");
        assert!(elapsed < scheduled + LATE, "gave up after {elapsed:?}, late on the scheduled delays ({scheduled:?})");
        // The first connection, one per counted attempt, and one early
        // reconnect in each of the two waits longer than 1 s.
        assert_eq!(1 + DELAYS.len() + 2, fake.count("SUBSCRIBE"), "connection attempts");
        assert_eq!(2, fake.count("PING"), "checks");
    }

    /// Pins D-196: an early reconnect still in progress when the scheduled
    /// attempt is due is that attempt. Here `SUBSCRIBE` gets no answer, so
    /// each connection fails after the response timeout; with one attempt
    /// allowed, the early reconnect is the last, and the engine gives up when
    /// the scheduled attempt would have failed: after the first connection's
    /// timeout, the delay and the attempt's timeout, and not much later.
    #[test]
    fn deviation_d196_an_early_reconnect_in_progress_when_due_is_the_attempt() {
        const DELAY: Duration = Duration::from_secs(3);
        let fake = Fake::scripted(Script { unanswered: &["SUBSCRIBE"], ..Script::default() });
        let start = std::time::Instant::now();
        let (_subscriptions, fatal, _) = engine_on(&fake, 1, |_| DELAY);
        let (at, err) = fatal.recv_timeout(Duration::from_secs(30)).expect("the engine gives up");
        assert_eq!("attempts exceeded", err);
        let scheduled = 2 * RESPONSE_TIMEOUT + DELAY;
        assert!(at - start >= scheduled, "gave up after {:?}, before {scheduled:?}", at - start);
        assert!(at - start < scheduled + LATE, "gave up after {:?}, late on {scheduled:?}", at - start);
        assert_eq!(2, fake.count("SUBSCRIBE"), "connection attempts");
        assert_eq!(1, fake.count("PING"), "checks");
    }

    /// Pins D-196 against a server that answers `PING` and never answers
    /// `SUBSCRIBE`: every early reconnect stalls until the response timeout,
    /// past the time of the attempt it stands in for, so it is that attempt.
    /// The next wait is longer by as much as it started early, and so is the
    /// wait before giving up: the engine gives up after the same attempts, no
    /// sooner than on the schedule (three timeouts and two delays), and not
    /// much later.
    #[test]
    fn deviation_d196_stalled_early_reconnects_do_not_hasten_the_exit() {
        const DELAYS: [Duration; 2] = [Duration::from_secs(3), Duration::from_secs(3)];
        let fake = Fake::scripted(Script { unanswered: &["SUBSCRIBE"], ..Script::default() });
        let start = std::time::Instant::now();
        let (_subscriptions, fatal, _) = engine_on(&fake, DELAYS.len() as i64, |step| DELAYS[step as usize]);
        let (at, err) = fatal.recv_timeout(Duration::from_secs(40)).expect("the engine gives up");
        assert_eq!("attempts exceeded", err);
        let scheduled = 3 * RESPONSE_TIMEOUT + DELAYS.iter().sum::<Duration>();
        assert!(at - start >= scheduled, "gave up after {:?}, before {scheduled:?}", at - start);
        assert!(at - start < scheduled + LATE, "gave up after {:?}, late on {scheduled:?}", at - start);
        // The first connection and two early reconnects, each the attempt.
        assert_eq!(1 + DELAYS.len(), fake.count("SUBSCRIBE"), "connection attempts");
        assert_eq!(DELAYS.len(), fake.count("PING"), "checks");
    }

    /// Pins D-196: a check that stalls when the scheduled attempt is due is
    /// dropped, with its connection, and the attempt follows. That it starts
    /// on time is pinned, on a paused clock, by
    /// `deviation_d196_shutdown_and_the_scheduled_attempt_win_over_a_check`.
    #[test]
    fn deviation_d196_a_stalled_check_gives_way_to_the_scheduled_attempt() {
        const DELAY: Duration = Duration::from_millis(2500);
        let fake = Fake::scripted(Script { unanswered: &["PING"], closing: &["SUBSCRIBE"], ..Script::default() });
        let start = std::time::Instant::now();
        let (subscriptions, fatal, held) = engine_on(&fake, 1, |_| DELAY);
        let (at, _) = fatal.recv_timeout(Duration::from_secs(10)).expect("the engine gives up");
        // The second check started 2 s into the wait.
        assert!(at - start >= DELAY, "attempt after {:?}", at - start);
        assert_eq!(2, fake.count("SUBSCRIBE"), "connection attempts");
        assert_eq!(2, fake.count("PING"), "checks");
        assert_nothing_left(&subscriptions, &fake, &held);
    }

    /// Pins D-196: shutdown ends a stalled check, with its connection. That it
    /// does so at once is pinned, on a paused clock, by
    /// `deviation_d196_shutdown_and_the_scheduled_attempt_win_over_a_check`.
    #[test]
    fn deviation_d196_a_stalled_check_gives_way_to_shutdown() {
        let fake = Fake::scripted(Script { unanswered: &["PING"], closing: &["SUBSCRIBE"], ..Script::default() });
        let (subscriptions, fatal, held) = engine_on(&fake, i64::MAX, |_| Duration::from_secs(10));
        assert!(fake.wait_stalled(Duration::from_secs(5)), "no check started");
        subscriptions.shutdown(Duration::from_secs(2));
        assert_nothing_left(&subscriptions, &fake, &held);
        assert_eq!(1, fake.count("PING"), "checks");
        assert!(fatal.try_recv().is_err(), "the engine gave up");
    }

    /// The reconciliation fixes the channels in one of the sets only, and
    /// nothing when they are equal.
    #[test]
    fn a_reconciliation_fixes_only_what_differs() {
        let set = |channels: &[&str]| channels.iter().map(|c| (*c).to_owned()).collect::<HashSet<_>>();
        for (desired, confirmed, differing) in [
            (&[][..], &[][..], &[][..]),
            (&["a", "b"], &["b", "a"], &[]),
            (&["a", "b"], &["a"], &["b"]),
            (&["a"], &["a", "b"], &["b"]),
            (&["a", "b"], &["b", "c"], &["a", "c"]),
            (&["a"], &["b"], &["a", "b"]),
        ] {
            assert_eq!(
                set(differing),
                differences(&set(desired), &set(confirmed)),
                "desired {desired:?}, confirmed {confirmed:?}"
            );
        }
    }

    /// A push that confirms a subscription change of `channel`, or that Redis
    /// sends on its own; `count` channels are subscribed after it.
    fn confirmation(kind: &str, channel: &str, count: usize) -> String {
        format!(">3\r\n{}{}:{count}\r\n", bulk(kind), bulk(channel))
    }

    /// An engine that is not running, with the session of a connection to
    /// `fake`.
    fn session(subscriptions: &Subscriptions, fake: &Fake) -> (Engine, Session) {
        session_of(subscriptions, spec_for(fake.addr))
    }

    /// [`session`] of a connection with `spec`.
    fn session_of(subscriptions: &Subscriptions, spec: ConnectSpec) -> (Engine, Session) {
        let (shared, sink) = (subscriptions.shared.clone(), Arc::new(Ignore));
        let rx = shared.rx.lock().unwrap().take().unwrap();
        let (inbox, pushes) = shared.receiving.queue(inbox::Limits::new(false));
        let unsubscribed = Arc::<AtomicU64>::default();
        let push_sender = Pushes { inbox, sink: sink.clone(), unsubscribed: unsubscribed.clone() };
        let (on_fatal, retry) = (Box::new(|_| {}), connect::next_retry);
        let conn = connect::runtime().block_on(spec.subscriber(push_sender, RESPONSE_TIMEOUT)).unwrap();
        let engine = Engine { shared, spec, sink, on_fatal, rx, attempt: 0, early: None, checks: 0, retry };
        (engine, Session::new(conn, pushes, unsubscribed))
    }

    /// `subscriptions` with [`Activations`].
    fn with_activations() -> (Arc<Activations>, Subscriptions) {
        let activations = Arc::new(Activations::default());
        (activations.clone(), Subscriptions::new(Settings { activations: Some(activations), ..settings() }))
    }

    /// The channels of two `SUBSCRIBE`s, `c0` to `c256`: the last has one of
    /// its own.
    fn two_batches() -> Vec<String> {
        (0..=BATCH_SIZE).map(|i| format!("c{i}")).collect()
    }

    /// A `SUBSCRIBE` that Redis refuses is noticed also when an unsubscribe
    /// push that Redis sent on its own is taken for a confirmation of an
    /// earlier one: the last confirmation of that one is then taken for the
    /// reply of the refused one. The channels of the refused one are not left
    /// pending, the others are confirmed, and the connection stays.
    #[test]
    fn a_push_redis_sends_on_its_own_does_not_hide_a_refused_batch() {
        let channels = two_batches();
        let (last, first) = channels.split_last().unwrap();
        let confirmed: String = (1..).zip(first).map(|(n, c)| confirmation("subscribe", c, n)).collect();
        let fake = Fake::scripted(Script {
            first_replies: vec![("SUBSCRIBE c0", confirmation("unsubscribe", "other", 0) + &confirmed)],
            replies: vec![
                ("SUBSCRIBE c0", confirmed),
                ("SUBSCRIBE c256", "-NOPERM No permissions to access a channel\r\n".to_owned()),
            ],
            ..Script::default()
        });

        let (activations, subscriptions) = with_activations();
        let (mut engine, mut session) = session(&subscriptions, &fake);
        connect::runtime().block_on(async {
            channels.iter().for_each(|c| engine.shared.requested(c));
            assert!(session.subscribe(&mut engine, channels.clone()).await.is_ok(), "the connection is given up");
            assert!(!activations.any_pending(std::slice::from_ref(last)), "the refused channel is still pending");
            assert!(session.drain(&mut engine, &mut HashSet::new()).is_ok());
            assert_eq!(first.iter().cloned().collect::<HashSet<_>>(), session.confirmed);
        });
        assert!(activations.is_empty());
    }

    /// Nor does such a push that is taken for the confirmation of an
    /// `UNSUBSCRIBE` which Redis then refuses, whatever its channel: the error
    /// reply does not end up with the `SUBSCRIBE`s after it. The channel that
    /// was to be released is known to be still subscribed, and is asked for
    /// again: that refusal is reported.
    #[test]
    fn a_push_redis_sends_on_its_own_does_not_hide_a_refused_unsubscribe() {
        const REFUSED: &str = "-NOPERM No permissions to access a channel\r\n";
        let channels = two_batches();
        let (last, first) = channels.split_last().unwrap();
        for (dropped, kept) in [("other", true), ("gone", false)] {
            // How many channels stay subscribed: `gone`, unless Redis drops it.
            let left = usize::from(kept);
            let confirmed: String = (left + 1..).zip(first).map(|(n, c)| confirmation("subscribe", c, n)).collect();
            let fake = Fake::scripted(Script {
                first_replies: vec![(
                    "UNSUBSCRIBE gone",
                    confirmation("unsubscribe", dropped, left) + &PAUSE.to_string() + REFUSED,
                )],
                replies: vec![
                    ("UNSUBSCRIBE gone", REFUSED.to_owned()),
                    ("SUBSCRIBE c0", confirmed),
                    ("SUBSCRIBE c256", REFUSED.to_owned()),
                ],
                ..Script::default()
            });

            let (activations, subscriptions) = with_activations();
            let (mut engine, mut session) = session(&subscriptions, &fake);
            session.confirmed.insert("gone".to_owned());
            connect::runtime().block_on(async {
                // The `PING` comes after all the same.
                due_to_yield().await;
                assert!(session.unsubscribe(&mut engine, vec!["gone".to_owned()]).await.is_ok(), "{dropped}");
                assert_eq!(["UNSUBSCRIBE", "PING"], fake.order(&["UNSUBSCRIBE", "PING"])[..2], "{dropped}");
                channels.iter().for_each(|c| engine.shared.requested(c));
                assert!(session.subscribe(&mut engine, channels.clone()).await.is_ok(), "{dropped}");
                assert!(!activations.any_pending(std::slice::from_ref(last)), "{dropped}: c256 is still pending");
                assert_eq!(1, fake.count("SUBSCRIBE c0"), "{dropped}: its reply was not its own");

                let mut touched = HashSet::new();
                assert!(session.drain(&mut engine, &mut touched).is_ok());
                assert!(first.iter().all(|c| session.confirmed.contains(c)));
                assert_eq!(kept, session.confirmed.contains("gone"));
                assert!(touched.contains("gone"), "{dropped}: nothing is done about the refusal");
                assert!(!session.releasing("gone"));
                assert!(!session.mismatch);
                touched.retain(|c| c == "gone");
                assert!(session.sync(&mut engine, touched).await.is_ok());
            });
            assert_eq!(1 + left, fake.count("UNSUBSCRIBE gone"), "{dropped}");
            assert!(activations.is_empty());
        }
    }

    /// A channel released, wanted and released again before any confirmation
    /// is applied is not active when that of its `SUBSCRIBE` is, and none of
    /// its confirmations is taken for a push that Redis sent on its own. The
    /// next one is.
    #[test]
    fn a_channel_is_not_active_while_its_release_is_to_be_applied() {
        let fake = Fake::scripted(Script {
            replies: vec![
                ("UNSUBSCRIBE a", confirmation("unsubscribe", "a", 0)),
                ("SUBSCRIBE a", confirmation("subscribe", "a", 1)),
            ],
            ..Script::default()
        });
        let (activations, subscriptions) = with_activations();
        let (mut engine, mut session) = session(&subscriptions, &fake);
        subscriptions.subscribe("a");
        session.confirmed.insert("a".to_owned());
        connect::runtime().block_on(async {
            let a = || vec!["a".to_owned()];
            assert!(session.unsubscribe(&mut engine, a()).await.is_ok());
            engine.shared.requested("a");
            assert!(session.subscribe(&mut engine, a()).await.is_ok());
            assert!(session.unsubscribe(&mut engine, a()).await.is_ok());

            let pending = || activations.any_pending(&a());
            for (active, subscribed) in [(false, false), (false, true), (false, false)] {
                let push = session.pushes.try_recv().unwrap();
                assert!(session.on_push(&mut engine, push, &mut HashSet::new()).is_ok());
                assert_eq!((active, subscribed), (!pending(), session.confirmed.contains("a")));
            }
            assert!(session.dropped.is_empty(), "a confirmation was taken for a push Redis sent on its own");
            assert!(session.releases.is_empty());

            assert!(session.subscribe(&mut engine, a()).await.is_ok());
            fake.push_all(&confirmation("unsubscribe", "a", 0));
            assert!(session.echo(redis::cmd("PING")).await.is_ok());
            assert!(session.drain(&mut engine, &mut HashSet::new()).is_ok());
            assert!(!pending());
            assert!(session.dropped.contains("a"));
        });
    }

    /// What is kept about the channels released does not outlast the pushes that
    /// confirm it, though there are always more to apply.
    #[test]
    fn releases_are_forgotten_while_others_are_to_be_applied() {
        const BACKLOG: usize = 10;
        let fake = Fake::scripted(Script {
            counting: vec![("UNSUBSCRIBE", ">3\r\n+unsubscribe\r\n+c#\r\n:0\r\n".to_owned())],
            ..Script::default()
        });
        let subscriptions = Subscriptions::new(settings());
        let (mut engine, mut session) = session(&subscriptions, &fake);
        connect::runtime().block_on(async {
            for i in 1..=1000 {
                assert!(session.unsubscribe(&mut engine, vec![format!("c{i}")]).await.is_ok());
                while session.pushes.len() > BACKLOG {
                    let push = session.pushes.try_recv().unwrap();
                    assert!(session.on_push(&mut engine, push, &mut HashSet::new()).is_ok());
                }
                let pending = i.min(BACKLOG);
                assert_eq!((pending, pending), (session.releases.len(), session.release_order.len()));
                assert!(session.releasing(&format!("c{i}")));
            }
            assert!(session.drain(&mut engine, &mut HashSet::new()).is_ok());
        });
        assert!(session.releases.is_empty() && session.release_order.is_empty());
    }

    /// The Redis servers for tests, `CABBY_TEST_REDIS_URL` and
    /// `CABBY_TEST_REDIS62_URL`: those that are set.
    fn test_redis_urls() -> impl Iterator<Item = String> {
        ["CABBY_TEST_REDIS_URL", "CABBY_TEST_REDIS62_URL"]
            .iter()
            .filter_map(std::env::var_os)
            .filter_map(|url| url.into_string().ok().filter(|url| !url.is_empty()))
    }

    /// A `PING` that Redis refuses is known to have got its own reply, after an
    /// `UNSUBSCRIBE` that it refuses too as well as after one it confirms: no
    /// other is sent.
    #[test]
    fn a_refused_ping_after_an_unsubscribe_is_enough() {
        for confirmed in [false, true] {
            let refused = |command| format!("-NOPERM User u has no permissions to run the '{command}' command\r\n");
            let reply = if confirmed { confirmation("unsubscribe", "a", 0) } else { refused("unsubscribe") };
            let fake = Fake::scripted(Script {
                replies: vec![("UNSUBSCRIBE", reply), ("PING", refused("ping"))],
                ..Script::default()
            });
            let subscriptions = Subscriptions::new(settings());
            let (mut engine, mut session) = session(&subscriptions, &fake);
            let unsubscribed = session.unsubscribe(&mut engine, vec!["a".to_owned()]);
            assert!(connect::runtime().block_on(unsubscribed).is_ok());
            assert_eq!(["UNSUBSCRIBE", "PING"], fake.order(&["UNSUBSCRIBE", "PING", "HELLO 3 2"]).as_slice());
            assert_eq!(confirmed, session.releasing("a"));
        }
    }

    /// What the users of the tests below may not do.
    const DENIED: [&[&str]; 3] = [&["-ping"], &["-unsubscribe"], &["-ping", "-unsubscribe"]];

    /// Creates `user` on `admin`'s Redis, or has it do what `rules` say.
    fn set_user(admin: &mut redis::Connection, user: &str, rules: &[&str]) {
        let _: () = redis::cmd("ACL").arg("SETUSER").arg(user).arg(rules).query(admin).unwrap();
    }

    /// The configuration to connect to the Redis at `url` as `user`.
    fn spec_as(url: &str, user: &str) -> ConnectSpec {
        let address = url.rsplit(['@', '/']).find(|part| !part.is_empty()).unwrap();
        RedisConfig { url: format!("redis://{user}:pw@{address}"), ..RedisConfig::new() }.connect_spec().unwrap()
    }

    /// On real servers ([`test_redis_urls`]): a subscriber whose user may not
    /// run `UNSUBSCRIBE`, or `PING`, or either, stays connected when a channel
    /// is released, and gets the messages of the others.
    #[test]
    fn a_subscriber_without_permission_to_release_or_ping_stays_connected() {
        for (url, denied) in test_redis_urls().flat_map(|url| DENIED.map(|denied| (url.clone(), denied))) {
            let mut admin = redis::Client::open(url.as_str()).unwrap().get_connection().unwrap();
            let user = unique("user");
            set_user(&mut admin, &user, &["on", ">pw", "~*", "&*", "+@all"]);
            set_user(&mut admin, &user, denied);
            let (primary, released) = (unique("primary"), unique("released"));
            let subscriptions =
                Subscriptions::new(Settings { primary: primary.clone(), max_reconnect_attempts: 0, ..settings() });
            subscriptions.subscribe(&primary);
            subscriptions.subscribe(&released);
            let (sink, lost) = (Arc::new(Slow::default()), Arc::new(AtomicBool::new(false)));
            let fatal = lost.clone();
            subscriptions.start(
                spec_as(&url, &user),
                sink.clone(),
                Box::new(move |_| fatal.store(true, Ordering::SeqCst)),
            );
            let receivers = |admin: &mut redis::Connection, channel: &str| -> usize {
                redis::cmd("PUBLISH").arg(channel).arg("m").query(admin).unwrap()
            };
            let wait_for = |what: &str, admin: &mut redis::Connection, channel: &str, n: usize| {
                let until = std::time::Instant::now() + Duration::from_secs(2);
                while receivers(admin, channel) != n {
                    assert!(std::time::Instant::now() < until, "{url} {denied:?}: {what}");
                    std::thread::sleep(Duration::from_millis(5));
                }
            };
            wait_for("not subscribed", &mut admin, &released, 1);
            wait_for("not subscribed", &mut admin, &primary, 1);
            let connection = |admin: &mut redis::Connection| -> Vec<String> {
                let list: String = redis::cmd("CLIENT").arg("LIST").arg("TYPE").arg("pubsub").query(admin).unwrap();
                let of_user = list.lines().filter(|line| line.contains(&format!("user={user} ")));
                of_user.filter_map(|line| line.split(' ').next()).map(str::to_owned).collect()
            };
            let before = connection(&mut admin);
            assert_eq!(1, before.len());

            subscriptions.unsubscribe(&released);
            if !denied.contains(&"-unsubscribe") {
                wait_for("not released", &mut admin, &released, 0);
            }
            // The engine goes on at once with what comes next.
            let next = unique("next");
            subscriptions.subscribe(&next);
            wait_for("the engine is busy", &mut admin, &next, 1);
            assert_eq!(before, connection(&mut admin), "{url} {denied:?}");
            assert_eq!(1, receivers(&mut admin, &primary));
            assert!(!lost.load(Ordering::SeqCst));
            subscriptions.shutdown(Duration::from_secs(5));
            let _: () = redis::cmd("ACL").arg("DELUSER").arg(&user).query(&mut admin).unwrap();
        }
    }

    /// On real servers ([`test_redis_urls`]): replies are found to be those of
    /// their commands again after an unsubscribe push that nobody asked for,
    /// whatever the user may not run. It is asked for here behind the session's
    /// back.
    #[test]
    fn replies_are_realigned_without_permission_to_release_or_ping() {
        for (url, denied) in test_redis_urls().flat_map(|url| DENIED.map(|denied| (url.clone(), denied))) {
            let mut admin = redis::Client::open(url.as_str()).unwrap().get_connection().unwrap();
            let user = unique("user");
            set_user(&mut admin, &user, &["on", ">pw", "~*", "&*", "+@all"]);
            let subscriptions = Subscriptions::new(settings());
            let (mut engine, mut session) = session_of(&subscriptions, spec_as(&url, &user));
            let started = std::time::Instant::now();
            connect::runtime().block_on(async {
                assert!(session.conn.clone().unsubscribe("other").await.is_ok());
                set_user(&mut admin, &user, denied);
                assert_ne!(session.aligned_at, session.arrived());
                let channels = vec![unique("a"), unique("b")];
                assert!(session.subscribe(&mut engine, channels.clone()).await.is_ok(), "{url} {denied:?}");
                assert_eq!(session.aligned_at, session.arrived());
                assert!(session.drain(&mut engine, &mut HashSet::new()).is_ok());
                assert_eq!(channels.into_iter().collect::<HashSet<_>>(), session.confirmed);
            });
            assert!(started.elapsed() < Duration::from_secs(1), "{url} {denied:?}: {:?}", started.elapsed());
            let _: () = redis::cmd("ACL").arg("DELUSER").arg(&user).query(&mut admin).unwrap();
        }
    }

    /// Takes 1 ms per message, off the runtime's worker (the connection goes
    /// on reading messages meanwhile), and counts them.
    #[derive(Default)]
    struct Slow(AtomicUsize);

    impl Sink for Slow {
        fn message(&self, _channel: &str, _payload: &[u8]) {
            tokio::task::block_in_place(|| std::thread::sleep(Duration::from_millis(1)));
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// The Redis server for tests, `CABBY_TEST_REDIS_URL`: the tests that
    /// need one are skipped without it.
    fn test_redis_url() -> Option<String> {
        std::env::var("CABBY_TEST_REDIS_URL").ok().filter(|u| !u.is_empty())
    }

    /// A name no other test uses.
    fn unique(kind: &str) -> String {
        let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
        format!("cabby_test_{kind}_{}_{nanos}", std::process::id())
    }

    /// An engine connected with `engine_url`, subscribed to channel `busy`,
    /// with a [`Slow`] sink, and a publisher sending `busy` about 5 messages
    /// per millisecond (faster than the sink handles them) until dropped.
    struct Busy {
        busy: String,
        /// When the engine started; its heartbeat is due
        /// [`HEARTBEAT_INTERVAL`] later.
        started: std::time::Instant,
        admin: redis::Connection,
        subscriptions: Subscriptions,
        sink: Arc<Slow>,
        published: Arc<AtomicUsize>,
        stop: Arc<AtomicBool>,
        publisher: Option<std::thread::JoinHandle<()>>,
    }

    impl Busy {
        fn start(url: &str, engine_url: &str) -> Self {
            let busy = unique("busy");
            let client = redis::Client::open(url).unwrap();
            let subscriptions = Subscriptions::new(settings());
            subscriptions.subscribe(&busy);
            let spec = RedisConfig { url: engine_url.to_owned(), ..RedisConfig::new() }.connect_spec().unwrap();
            let sink = Arc::new(Slow::default());
            let started = std::time::Instant::now();
            subscriptions.start(spec, sink.clone(), Box::new(|_| {}));
            let mut busy_fixture = Busy {
                busy: busy.clone(),
                started,
                admin: client.get_connection().unwrap(),
                subscriptions,
                sink,
                published: Arc::default(),
                stop: Arc::default(),
                publisher: None,
            };
            busy_fixture.wait_subscribed(&busy, Duration::from_secs(5)).expect("subscribed");
            let (stop, published, mut conn) =
                (busy_fixture.stop.clone(), busy_fixture.published.clone(), client.get_connection().unwrap());
            busy_fixture.publisher = Some(std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    let mut pipe = redis::pipe();
                    for _ in 0..5 {
                        pipe.cmd("PUBLISH").arg(&busy).arg("m").ignore();
                    }
                    pipe.query::<()>(&mut conn).unwrap();
                    published.fetch_add(5, Ordering::Relaxed);
                    std::thread::sleep(Duration::from_millis(1));
                }
            }));
            busy_fixture
        }

        fn handled(&self) -> usize {
            self.sink.0.load(Ordering::Relaxed)
        }

        /// Messages published and not handled yet.
        fn backlog(&self) -> usize {
            self.published.load(Ordering::Relaxed).saturating_sub(self.handled())
        }

        fn still_publishing(&self) -> bool {
            self.publisher.as_ref().is_some_and(|p| !p.is_finished())
        }

        /// Waits up to `timeout` until Redis has `channel` subscribed; the
        /// messages handled meanwhile, or `None`.
        fn wait_subscribed(&mut self, channel: &str, timeout: Duration) -> Option<usize> {
            let handled_before = self.handled();
            let deadline = std::time::Instant::now() + timeout;
            loop {
                let (_, n): (String, i64) =
                    redis::cmd("PUBSUB").arg("NUMSUB").arg(channel).query(&mut self.admin).unwrap();
                if n == 1 {
                    return Some(self.handled() - handled_before);
                }
                if std::time::Instant::now() >= deadline {
                    return None;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    }

    impl Drop for Busy {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Relaxed);
            if let Some(publisher) = self.publisher.take() {
                let _ = publisher.join();
            }
            self.subscriptions.shutdown(Duration::from_secs(5));
        }
    }

    /// While messages keep coming faster than the sink handles them, a
    /// channel that becomes desired is still subscribed in Redis, once at
    /// most three passes of [`DRAIN_MAX`] messages are handled: the pass in
    /// progress, the heartbeat's (one pass, due just after the channel), and
    /// the one before the `SUBSCRIBE`. Runs with `CABBY_TEST_REDIS_URL`
    /// (skipped without).
    #[test]
    fn a_channel_is_subscribed_while_messages_keep_coming() {
        let Some(url) = test_redis_url() else { return };
        let mut busy = Busy::start(&url, &url);
        // Thousands of messages are waiting for the sink, and the heartbeat
        // is due within the pass in progress (a pass takes about a second).
        let heartbeat_due = busy.started + HEARTBEAT_INTERVAL;
        std::thread::sleep(
            (heartbeat_due - Duration::from_millis(100)).saturating_duration_since(std::time::Instant::now()),
        );
        assert!(busy.backlog() > 3 * DRAIN_MAX, "only {} messages wait", busy.backlog());

        let new = format!("{}_new", busy.busy);
        busy.subscriptions.subscribe(&new);
        let handled = busy.wait_subscribed(&new, Duration::from_secs(30));
        assert!(busy.still_publishing(), "the publisher stopped early");
        let handled = handled.unwrap_or_else(|| panic!("{new} is not subscribed while messages keep coming"));
        // The three passes, and what is handled until the next NUMSUB
        // (polled every 10 ms).
        assert!(handled <= 3 * DRAIN_MAX + 64, "{handled} messages handled before {new} was subscribed");
    }

    /// While messages keep coming faster than the sink handles them, the
    /// heartbeat still runs (as the reconciliation does): Redis sees the
    /// engine's `PING`. The engine connects as a user of its own, which
    /// tells its connection apart in `CLIENT LIST`. Runs with
    /// `CABBY_TEST_REDIS_URL` (skipped without, or with credentials in it).
    #[test]
    fn heartbeats_go_on_while_messages_keep_coming() {
        let Some(url) = test_redis_url().filter(|u| u.starts_with("redis://") && !u.contains('@')) else { return };
        let mut user = AclUser::create(&url);
        let engine_url = url.replacen("redis://", &format!("redis://{}:x@", user.name), 1);
        // Dropped first: the engine stops before its user goes.
        let busy = Busy::start(&url, &engine_url);
        std::thread::sleep(Duration::from_secs(1));
        assert!(busy.backlog() > DRAIN_MAX, "only {} messages wait", busy.backlog());

        let deadline = std::time::Instant::now() + HEARTBEAT_INTERVAL * 2 + Duration::from_secs(2);
        let mut pinged = false;
        while !pinged && std::time::Instant::now() < deadline {
            pinged = user.last_command().as_deref() == Some("ping");
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(busy.still_publishing(), "the publisher stopped early");
        assert!(pinged, "no heartbeat while messages keep coming");
    }

    /// A Redis user of a test's own, with every permission and no password,
    /// removed when dropped.
    struct AclUser {
        name: String,
        admin: redis::Connection,
    }

    impl AclUser {
        fn create(url: &str) -> Self {
            let (name, mut admin) = (unique("user"), redis::Client::open(url).unwrap().get_connection().unwrap());
            redis::cmd("ACL")
                .arg("SETUSER")
                .arg(&name)
                .arg("on")
                .arg("nopass")
                .arg("allchannels")
                .arg("allkeys")
                .arg("+@all")
                .query::<()>(&mut admin)
                .unwrap();
            AclUser { name, admin }
        }

        /// The last command of the user's connection, from `CLIENT LIST`.
        fn last_command(&mut self) -> Option<String> {
            let clients: String = redis::cmd("CLIENT").arg("LIST").query(&mut self.admin).unwrap();
            let user = format!(" user={} ", self.name);
            clients
                .lines()
                .find(|l| l.contains(&user))
                .and_then(|line| line.split(' ').find_map(|field| field.strip_prefix("cmd=")).map(str::to_owned))
        }
    }

    impl Drop for AclUser {
        fn drop(&mut self) {
            let _ = redis::cmd("ACL").arg("DELUSER").arg(&self.name).query::<i64>(&mut self.admin);
        }
    }

    /// Hands each message to the catch-up as [`Missed`]'s, the payload its
    /// offset, and counts the drops; stops at a message, if told to.
    struct Offsets(Missed, AtomicUsize, Option<Pause>);

    /// The engine stops at message `at` until `go` is set.
    struct Pause {
        at: u64,
        reached: connect::Signal,
        go: connect::Signal,
    }

    impl Sink for Offsets {
        fn message(&self, _channel: &str, payload: &[u8]) {
            let offset = std::str::from_utf8(payload).unwrap().parse().unwrap();
            if let Some(pause) = self.2.as_ref().filter(|p| p.at == offset) {
                pause.reached.set();
                // Off the runtime's worker, so the connection keeps reading.
                tokio::task::block_in_place(|| pause.go.wait(Duration::from_secs(10)));
            }
            cabby_core::pubsub::Handler::broadcast(self.0.catch_up.as_ref(), &self.0.live(offset));
        }

        fn dropped(&self) {
            self.1.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Pushes of the messages at `offsets` on the stream's channel, each
    /// payload its offset.
    fn pushes(offsets: std::ops::RangeInclusive<u64>) -> String {
        offsets
            .map(|offset| format!(">3\r\n{}{}{}", bulk("message"), bulk(Missed::STREAM), bulk(&offset.to_string())))
            .collect()
    }

    /// Runs `missed` through an engine whose connection gets, while the
    /// engine waits for its `PING` after subscribing, the messages from the
    /// second (the first was handed over already) to `last` at once.
    fn burst(missed: Missed, last: u64, pause: Option<Pause>) -> (Arc<Offsets>, Subscriptions, Fake) {
        let reply = format!(">3\r\n{}{}:1\r\n{}", bulk("subscribe"), bulk("primary"), pushes(2..=last));
        let fake = Fake::scripted(Script { replies: vec![("SUBSCRIBE", reply)], ..Script::default() });
        let sink = Arc::new(Offsets(missed, AtomicUsize::new(0), pause));
        let subscriptions = Subscriptions::new(Settings { catch_up: Some(sink.0.catch_up.clone()), ..settings() });
        subscriptions.subscribe("primary");
        subscriptions.start(spec_for(fake.addr), sink.clone(), Box::new(|_| {}));
        (sink, subscriptions, fake)
    }

    /// Pins D-229: messages Redis sends faster than the engine takes them
    /// wait in a bounded queue; those beyond it are dropped, and the stream
    /// whose channel they came on is read from the history once the queue is
    /// taken: the node gets every message once, in order.
    #[test]
    fn deviation_d229_messages_beyond_the_queue_are_read_from_the_history() {
        const BURST: u64 = 20_000;
        let (sink, subscriptions, _fake) = burst(Missed::new(BURST), BURST, None);
        let live = sink.0.assert_every_message_once(inbox::CAPACITY + 1);
        subscriptions.shutdown(Duration::from_secs(5));
        assert_eq!(BURST - live, sink.1.load(Ordering::Relaxed) as u64, "drops counted");
    }

    /// Pins D-229: when the history keeps fewer messages than were dropped,
    /// the messages queued behind the drops go first, then what is left in
    /// the history: the node gets them in offset order. Here the engine
    /// stops halfway through the queue while more messages arrive, so they
    /// are queued behind the drops.
    #[test]
    fn deviation_d229_messages_queued_behind_the_drops_stay_in_order() {
        const DROPPED: u64 = 500;
        const FIRST: u64 = 1 + inbox::CAPACITY as u64 + DROPPED;
        const LAST: u64 = 12_000;
        let pause = Pause { at: 4000, reached: connect::Signal::default(), go: connect::Signal::default() };
        let (sink, subscriptions, fake) = burst(Missed::keeping(LAST, 100), FIRST, Some(pause));
        let pause = sink.2.as_ref().expect("a pause");
        assert!(pause.reached.wait(Duration::from_secs(10)), "the engine takes the queue");
        // Room for these now: they queue behind the drops. The engine goes
        // on once all of them are queued, so they are queued before the read
        // ends (any queued after it would be handed over after it).
        fake.push_all(&pushes(FIRST + 1..=LAST));
        let backlog = subscriptions.shared.receiving.backlog();
        let deadline = Instant::now() + Duration::from_secs(10);
        while backlog.received() < LAST - 1 - DROPPED {
            assert!(Instant::now() < deadline, "the second burst queued: {} received", backlog.received());
            std::thread::sleep(Duration::from_millis(1));
        }
        pause.go.set();
        sink.0.assert_in_order();
        subscriptions.shutdown(Duration::from_secs(5));
        assert_eq!(DROPPED, sink.1.load(Ordering::Relaxed) as u64, "only the first burst's overflow dropped");
    }

    /// An owner dropped without `shutdown` (a server whose start fails after
    /// pub/sub started, say) stops its engine: the engine lets go of the sink
    /// (and the node behind it) and makes no more connection attempts.
    #[test]
    fn dropping_the_handle_stops_the_engine() {
        let subscriptions = Subscriptions::new(settings());
        subscriptions.subscribe("primary");
        let sink: Arc<dyn Sink> = Arc::new(Ignore);
        let held = Arc::downgrade(&sink);
        subscriptions.start(unreachable(), sink, Box::new(|_| {}));
        drop(subscriptions);
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while held.strong_count() > 0 {
            assert!(std::time::Instant::now() < deadline, "the engine still runs");
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}
