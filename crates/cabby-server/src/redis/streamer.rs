//! Redis Streams consumer-group reader with acknowledgements, pending-entry
//! auto-claim and reconnects (upstream `redis.Streamer`).

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cabby_core::logger::Logger;
use cabby_core::utils::{go_duration, nanoid};
use cabby_core::{log_debug, log_error, log_info};
use futures_util::FutureExt as _;
use futures_util::future::BoxFuture;
use redis::aio::ConnectionLike;
use redis::{Cmd, RedisResult, Value};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::task::coop::unconstrained;
use tokio_util::sync::CancellationToken;

use super::connect::{self, Commands, ConnectSpec, Signal};
use super::subscription::is_fatal;
use super::{RedisConfig, RedisError};

/// Handles one stream entry (field/value pairs).
pub type StreamHandler = Arc<dyn Fn(HashMap<String, String>) -> Result<(), RedisError> + Send + Sync>;

/// Upstream `StreamerOption`s.
#[derive(Clone, Default)]
pub struct StreamerOptions {
    pub block_ms: Option<i64>,
    pub consumer_name: Option<String>,
    pub handler: Option<StreamHandler>,
}

/// The read block time when none is given, and the time each read blocks
/// with a block time of 0 (ms, D-191).
const DEFAULT_BLOCK_MS: i64 = 2000;

/// The text of rueidis `ErrClosing`, returned by commands on a closed client.
const CLIENT_CLOSED: &str = "rueidis client is closing or unable to connect redis";

/// How long `shutdown` waits for the reader beyond one blocking read.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// Most entries one `XREADGROUP` takes (`COUNT`). Upstream passes no `COUNT`,
/// so after an outage one reply carries the whole backlog, which waits in this
/// consumer's pending list, where other consumers claim entries idle longer
/// than `block_ms` and handle them too (D-109).
const READ_COUNT: usize = 1000;

/// How long a handled entry waits at most for the ones handled after it before
/// it is acknowledged ([`Inner::ack_within`]), however long a handler call
/// takes. It bounds the entries handled again after a crash.
const ACK_WITHIN: Duration = Duration::from_millis(10);

/// See [`Client::ack_window`].
const ACK_WINDOW_GROWTH: usize = 4;

/// The streamer's current Redis client (upstream `Streamer.client`).
struct Client {
    conn: Commands,
    closed: AtomicBool,
    /// How long a command other than the read may wait for its reply on a
    /// connection without a response timeout (rueidis `ConnWriteTimeout`).
    write_timeout: Duration,
    /// How many entries are handled before they are acknowledged together: 1
    /// on a new connection, [`ACK_WINDOW_GROWTH`] times as many each time Redis
    /// has acknowledged and removed some, up to [`READ_COUNT`], and 1 again
    /// once it refuses either. A connection that has just opened and doesn't
    /// work is noticed after one entry (D-188), and a backlog takes about one
    /// acknowledgement per read.
    ack_window: AtomicUsize,
    /// The removal of the entries acknowledged last, until its reply is taken
    /// ([`Inner::removed`]): before the outcome of the next acknowledgement,
    /// during the next read, and before the reader lets go of the connection
    /// or ends. Locked by the acknowledgement or the read under way.
    removal: tokio::sync::Mutex<Option<Removal>>,
}

/// The reply to an `XDEL`: see [`refusal`].
type Removal = BoxFuture<'static, RedisResult<Option<redis::RedisError>>>;

impl Client {
    fn new(conn: Commands, write_timeout: Duration) -> Self {
        Self {
            conn,
            closed: AtomicBool::new(false),
            write_timeout,
            ack_window: AtomicUsize::new(1),
            removal: tokio::sync::Mutex::default(),
        }
    }

    /// Entries were acknowledged and removed.
    fn acknowledged(&self) {
        let window = self.ack_window.load(Ordering::Relaxed);
        self.ack_window.store((window * ACK_WINDOW_GROWTH).min(READ_COUNT), Ordering::Relaxed);
    }

    /// Redis refused to acknowledge entries, or to remove them.
    fn refused(&self) {
        self.ack_window.store(1, Ordering::Relaxed);
    }

    /// The reply to `cmd`, which is sent once this is polled.
    fn query(&self, cmd: Cmd) -> impl Future<Output = RedisResult<Value>> + Send + use<> {
        let conn = if self.closed.load(Ordering::SeqCst) { Err(closed_error()) } else { Ok(self.conn.clone()) };
        async move { request(conn?, &cmd).await }
    }
}

fn closed_error() -> redis::RedisError {
    redis::RedisError::from((redis::ErrorKind::Io, CLIENT_CLOSED))
}

/// Sends `cmd` on `conn`. An error reply comes back as a value: it is made
/// the command's error, as rueidis' `res.Error()` does.
async fn request(mut conn: Commands, cmd: &Cmd) -> RedisResult<Value> {
    match conn.req_packed_command(cmd).await? {
        Value::ServerError(e) => Err(e.into()),
        v => Ok(v),
    }
}

/// The error `reply` is, if Redis refused the command. `Err` when there is no
/// reply: the connection is not to be used further.
fn refusal(reply: RedisResult<Value>) -> RedisResult<Option<redis::RedisError>> {
    match reply {
        Ok(_) => Ok(None),
        Err(e) if is_fatal(&e) => Err(e),
        Err(e) => Ok(Some(e)),
    }
}

/// Handled entries that Redis is asked to acknowledge, then to remove. Dropped
/// before it has answered, whatever the reason, they are unsettled again
/// ([`Inner::unsettled`]).
struct Settling {
    ids: Vec<String>,
    unsettled: Arc<Mutex<Vec<String>>>,
}

impl Settling {
    /// Takes the entries in `unsettled`.
    fn new(unsettled: &Arc<Mutex<Vec<String>>>) -> Self {
        Self { ids: std::mem::take(&mut *lock(unsettled)), unsettled: Arc::clone(unsettled) }
    }

    /// Redis has answered: there is nothing more to ask it for.
    fn answered(mut self) {
        self.ids.clear();
    }
}

impl Drop for Settling {
    fn drop(&mut self) {
        let mut unsettled = lock(&self.unsettled);
        self.ids.append(&mut unsettled);
        *unsettled = std::mem::take(&mut self.ids);
    }
}

/// The task that acknowledges handled entries when the handler call after them
/// takes too long ([`Inner::acknowledge_later`]), and what makes it do so at
/// once.
type Late = (Arc<Notify>, JoinHandle<RedisResult<()>>);

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

struct Inner {
    log: Logger,
    stream: String,
    group: String,
    consumer: String,
    block_ms: i64,
    max_reconnect_attempts: i64,
    handler: StreamHandler,
    config: RedisConfig,
    spec: Mutex<Option<ConnectSpec>>,
    /// Entries whose failed handling was logged (D-148).
    failing: Mutex<FailedEntries>,
    /// The entries handled that no acknowledgement or removal is under way for
    /// ([`Settling`]): those handled since the last one, and those that a
    /// connection failed to answer for. Redis may have done either then; both
    /// are asked for again with the next acknowledgement, which changes nothing
    /// if it has.
    unsettled: Arc<Mutex<Vec<String>>>,
    client: Mutex<Option<Arc<Client>>>,
    ready: Signal,
    finished: Signal,
    shutdown: CancellationToken,
}

/// Redis Streams consumer-group reader with pending-entry auto-claim (upstream
/// `redis.Streamer`).
pub struct Streamer {
    inner: Arc<Inner>,
}

fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64)
}

impl Streamer {
    pub fn new(stream: &str, group: &str, config: &RedisConfig, options: StreamerOptions) -> Self {
        Self::with_log(stream, group, config, options, Logger::default().with("context", "redis"))
    }

    /// [`Streamer::new`] logging with `log`'s attributes.
    pub(crate) fn with_log(
        stream: &str,
        group: &str,
        config: &RedisConfig,
        options: StreamerOptions,
        log: Logger,
    ) -> Self {
        let handler: StreamHandler = options.handler.unwrap_or_else(|| Arc::new(|_| Ok(())));
        Self {
            inner: Arc::new(Inner {
                log,
                stream: stream.to_owned(),
                group: group.to_owned(),
                consumer: options.consumer_name.unwrap_or_else(|| nanoid(6)),
                // Redis refuses a negative `BLOCK`: it counts as 0.
                block_ms: options.block_ms.unwrap_or(DEFAULT_BLOCK_MS).max(0),
                max_reconnect_attempts: config.max_reconnect_attempts,
                handler,
                config: config.clone(),
                spec: Mutex::new(None),
                failing: Mutex::default(),
                unsettled: Arc::default(),
                client: Mutex::new(None),
                ready: Signal::default(),
                finished: Signal::default(),
                shutdown: CancellationToken::new(),
            }),
        }
    }

    pub fn start(&self) -> Result<(), RedisError> {
        let spec = self.inner.config.connect_spec()?;
        *self.inner.spec.lock().unwrap_or_else(|e| e.into_inner()) = Some(spec);
        let inner = Arc::clone(&self.inner);
        connect::runtime().spawn(async move { inner.run().await });
        Ok(())
    }

    pub fn shutdown(&self) -> Result<(), RedisError> {
        self.shutdown_within(Duration::MAX)
    }

    pub(crate) fn shutdown_within(&self, remaining: Duration) -> Result<(), RedisError> {
        let started = std::time::Instant::now();
        let inner = &self.inner;
        inner.shutdown.cancel();
        let Some(client) = inner.current_client() else { return Ok(()) };

        log_debug!(inner.log, "shutting down Redis streamer");

        let block = Duration::from_millis(inner.block_ms as u64);
        if !inner.finished.wait(remaining.min(block + SHUTDOWN_GRACE)) {
            // The reader still handles entries of the consumer, or waits for
            // Redis to remove some: the consumer is kept, and the reader, which
            // can send nothing more, lets go of its connection when it ends.
            client.closed.store(true, Ordering::SeqCst);
            lock(&inner.client).take();
            log_error!(inner.log, "failed to remove Redis stream consumer", "error" => "the reader is still running");
            return Ok(());
        }

        // Redis runs a connection's commands in order, and a read cut short
        // by the shutdown still blocks there: the reading connection, which
        // has no response timeout, is let go of, which closes it and ends
        // the read on Redis' side, and another connection removes the
        // consumer. Should the read take an entry before Redis sees the
        // close, Redis creates the consumer again with the entry pending,
        // for other consumers to claim.
        let (reading, spec) = if inner.without_block_time() {
            client.closed.store(true, Ordering::SeqCst);
            inner.client.lock().unwrap_or_else(|e| e.into_inner()).take();
            drop(client);
            (None, inner.spec.lock().unwrap_or_else(|e| e.into_inner()).clone())
        } else {
            (Some(client), None)
        };
        let removal = inner.removal_command();
        let c = reading.clone();
        let remove = async move {
            let conn = match (c, spec) {
                (Some(c), _) if c.closed.load(Ordering::SeqCst) => return Err(closed_error()),
                (Some(c), _) => c.conn.clone(),
                (None, Some(spec)) => spec.commands(Some(SHUTDOWN_GRACE)).await?,
                (None, None) => return Err(closed_error()),
            };
            remove_consumer(conn, &removal).await
        };
        match connect::wait_on(remaining.saturating_sub(started.elapsed()).min(SHUTDOWN_GRACE), remove) {
            Some(Ok(true)) => {}
            Some(Ok(false)) => log_info!(inner.log, "entries are pending for the Redis stream consumer: kept"),
            Some(Err(e)) => log_error!(inner.log, "failed to remove Redis stream consumer", "error" => e.to_string()),
            None => log_error!(inner.log, "failed to remove Redis stream consumer", "error" => "timeout"),
        }

        if let Some(client) = reading {
            client.closed.store(true, Ordering::SeqCst);
        }
        Ok(())
    }

    /// Waits until the consumer group is set up and reading (upstream
    /// `<-streamer.Ready()`). Returns false if `timeout` elapses first.
    pub fn wait_ready(&self, timeout: Duration) -> bool {
        self.inner.ready.wait(timeout)
    }

    /// Closes the streamer's Redis client (upstream `streamer.Client().Close()`):
    /// entries being handled can no longer be acknowledged, and the reader then
    /// reconnects up to `max_reconnect_attempts` times.
    pub fn close_client(&self) {
        if let Some(client) = self.inner.current_client() {
            client.closed.store(true, Ordering::SeqCst);
        }
    }
}

impl Drop for Streamer {
    fn drop(&mut self) {
        self.inner.shutdown.cancel();
    }
}

/// Removes consumer `ARGV[2]` from group `ARGV[1]` of stream `KEYS[1]`
/// unless entries are pending for it; returns 1 when it is removed, 0 when
/// it is kept. The check and the removal run as one: an entry the consumer
/// takes meanwhile can't be dropped with it. Redis 6.2 with
/// `lua-replicate-commands no` refuses a write after `XPENDING`, which it
/// counts as nondeterministic, unless the script replicates its commands
/// (`redis.replicate_commands()`, which Redis 7 does always).
const REMOVE_CONSUMER: &str = "\
redis.replicate_commands()
if #redis.call('XPENDING', KEYS[1], ARGV[1], '-', '+', 1, ARGV[2]) > 0 then return 0 end
redis.call('XGROUP', 'DELCONSUMER', KEYS[1], ARGV[1], ARGV[2])
return 1";

/// Sends `removal` ([`Inner::removal_command`]) on `conn`: true when the
/// consumer is removed, false when it is kept as entries are pending for it.
/// Removing it then would leave them to no consumer, since only entries
/// pending for a consumer of the group can be claimed; a consumer kept holds
/// them until another claims them (D-188). An error (the script refused,
/// for want of permission or with scripting disabled) keeps it too.
async fn remove_consumer(conn: Commands, removal: &Cmd) -> RedisResult<bool> {
    match request(conn, removal).await? {
        Value::Int(removed) => Ok(removed == 1),
        other => Err(redis::RedisError::from((
            redis::ErrorKind::Parse,
            "consumer removal failed",
            format!("unexpected reply {other:?}"),
        ))),
    }
}

impl Inner {
    /// The `EVAL` of [`REMOVE_CONSUMER`], with the stream as its key, so that
    /// it runs on the stream's node of a Redis Cluster.
    fn removal_command(&self) -> Cmd {
        redis::cmd("EVAL").arg(REMOVE_CONSUMER).arg(1).arg(&self.stream).arg(&self.group).arg(&self.consumer).to_owned()
    }

    fn current_client(&self) -> Option<Arc<Client>> {
        self.client.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// A block time of 0: each read blocks for [`DEFAULT_BLOCK_MS`], on a
    /// connection without a response timeout (D-147, D-191).
    fn without_block_time(&self) -> bool {
        self.block_ms == 0
    }

    /// How long a read blocks, how long an entry waits in a consumer's
    /// pending list before a claim pass takes it, and how often claim passes
    /// run: the block time, or [`DEFAULT_BLOCK_MS`] with a block time of 0.
    /// A read never blocks without a limit (`BLOCK 0`), so claim passes run
    /// on a quiet stream too (D-191), and an idle time of 0 would take the
    /// entries other consumers are handling (D-147).
    fn read_block_ms(&self) -> i64 {
        if self.without_block_time() { DEFAULT_BLOCK_MS } else { self.block_ms }
    }

    /// How long a reply on the streamer's connection may take: a blocking
    /// read takes up to `block_ms`, so a reply that takes much longer means
    /// the connection is dead. With a block time of 0 there is none (TCP
    /// keepalive notices a dead connection).
    fn response_timeout(&self) -> Option<Duration> {
        (!self.without_block_time()).then(|| Duration::from_millis(self.block_ms as u64) + Duration::from_secs(10))
    }

    /// Waits for `step` of the reader; `None` if shutdown comes first. Only a
    /// reader with a block time of 0, whose connection has no response
    /// timeout, is cut short: with a block time, every reply comes within
    /// the connection's response timeout.
    async fn until_shutdown<T>(&self, step: impl Future<Output = T>) -> Option<T> {
        if !self.without_block_time() {
            return Some(step.await);
        }
        tokio::select! {
            biased;
            () = self.shutdown.cancelled() => None,
            r = step => Some(r),
        }
    }

    /// Waits for `reply`, the reply on `client` to a command other than the
    /// read. Where the connection has no response timeout (a block time of
    /// 0), the reply fails after the write timeout.
    fn bounded<T, F>(&self, client: &Client, reply: F) -> impl Future<Output = RedisResult<T>> + use<T, F>
    where
        F: Future<Output = RedisResult<T>>,
    {
        let limit = self.without_block_time().then_some(client.write_timeout);
        async move {
            match limit {
                Some(limit) => connect::within(limit, reply).await,
                None => reply.await,
            }
        }
    }

    /// Upstream `initClient`: the current client, connecting if there is none.
    async fn init_client(&self) -> Result<Arc<Client>, redis::RedisError> {
        if let Some(c) = self.current_client() {
            return Ok(c);
        }
        let spec = self.spec.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let Some(spec) = spec else { return Err(closed_error()) };
        let conn = spec.commands(self.response_timeout()).await?;
        let client = Arc::new(Client::new(conn, spec.write_timeout));
        *self.client.lock().unwrap_or_else(|e| e.into_inner()) = Some(Arc::clone(&client));
        Ok(client)
    }

    async fn run(self: Arc<Self>) {
        self.consume().await;
        self.settle_removal().await;
        self.finished.set();
    }

    /// Reads the stream until shutdown, or until the reader may not reconnect.
    async fn consume(self: &Arc<Self>) {
        let mut retries = Retries::default();
        'connect: loop {
            let connected = tokio::select! {
                biased;
                () = self.shutdown.cancelled() => return,
                c = self.init_client() => c,
            };
            let client = match connected {
                Ok(c) => c,
                Err(e) => {
                    if self.reconnects_after("failed to connect to Redis", &e, &mut retries).await {
                        continue 'connect;
                    }
                    return;
                }
            };

            if retries.attempt > 0 {
                log_info!(self.log, "reconnected to Redis");
            }
            retries.attempt = 0;

            // First, create a consumer group for the stream
            let create = redis::cmd("XGROUP")
                .arg("CREATE")
                .arg(&self.stream)
                .arg(&self.group)
                .arg("$")
                .arg("MKSTREAM")
                .to_owned();
            let creating = self.bounded(&client, client.query(create));
            let Some(created) = self.until_shutdown(creating).await else { continue 'connect };
            match created {
                Ok(_) => {}
                Err(e) if e.code() == Some("BUSYGROUP") => log_debug!(self.log, "Redis consumer group already exists"),
                // Any other failure, also no answer in time, leaves the group
                // unconfirmed (D-188).
                Err(e) => {
                    if self.reconnects_after("failed to create consumer group", &e, &mut retries).await {
                        continue 'connect;
                    }
                    return;
                }
            }

            // Entries this consumer read, or claimed, before a reconnect: those
            // it handled are acknowledged, if they are not yet. A claim pass
            // takes the others only once idle for the claim idle time, so
            // they are handled now (D-147).
            let caught_up = match self.acknowledge(&client).await {
                Ok(()) => self.handle_own_pending(&client).await,
                Err(e) => Err(e),
            };
            if let Err(e) = caught_up {
                if self.reconnects_after("failed to handle pending entries of Redis stream", &e, &mut retries).await {
                    continue 'connect;
                }
                return;
            }
            if self.shutdown.is_cancelled() {
                continue 'connect;
            }

            let claim_every = self.read_block_ms();
            let mut last_claimed_at: i64 = 0;
            // Where the next claim pass starts in the group's pending list.
            let mut claim_from = String::from(SCAN_START);

            self.ready.set();

            loop {
                if self.shutdown.is_cancelled() {
                    log_debug!(self.log, "stop consuming stream");
                    return;
                }

                // A read returns once the block time has passed, which can be
                // exactly `claim_every` in whole milliseconds.
                if last_claimed_at + claim_every <= now_ms() {
                    // Not cut short by shutdown, as acknowledgements aren't
                    // (see `handle_range`): claimed entries are this
                    // consumer's.
                    match self.bounded(&client, self.autoclaim(&client, &claim_from)).await {
                        Err(e) => {
                            if self.reconnects_after("failed to claim from Redis stream", &e, &mut retries).await {
                                continue 'connect;
                            }
                            return;
                        }
                        Ok((next, reclaimed)) => {
                            last_claimed_at = now_ms();
                            claim_from = next;
                            if !reclaimed.is_empty() {
                                log_debug!(self.log, "reclaimed messages", "size" => reclaimed.len());
                                if let Err(e) = self.handle_range(&client, reclaimed).await {
                                    if self.reconnects_after("failed to ack message", &e, &mut retries).await {
                                        continue 'connect;
                                    }
                                    return;
                                }
                            }
                        }
                    }
                }

                // With a block time of 0, shutdown doesn't wait for the read
                // to return.
                let Some(read) = self.until_shutdown(self.read(&client)).await else { continue };
                match read {
                    Err(e) => {
                        if self.reconnects_after("failed to read from Redis stream", &e, &mut retries).await {
                            continue 'connect;
                        }
                        return;
                    }
                    Ok(messages) => {
                        retries.failures = 0;
                        if let Err(e) = self.handle_range(&client, messages).await {
                            if self.reconnects_after("failed to ack message", &e, &mut retries).await {
                                continue 'connect;
                            }
                            return;
                        }
                    }
                }
            }
        }
    }

    /// Reads new entries. The removal sent before the read is answered before
    /// it: when it fails, so does the read, which may have no time limit.
    async fn read(&self, client: &Client) -> RedisResult<Vec<Entry>> {
        let mut removal = client.removal.lock().await;
        let read = client.query(self.read_command());
        let ((), reply) = tokio::try_join!(biased; self.removed(client, &mut removal), read)?;
        Ok(stream_entries(&reply, &self.stream))
    }

    fn read_command(&self) -> Cmd {
        self.group_read(Some(self.read_block_ms()), ">")
    }

    /// `XREADGROUP` of entries after `from`, waiting up to `block` ms (none:
    /// it doesn't wait).
    fn group_read(&self, block: Option<i64>, from: &str) -> Cmd {
        let mut cmd = redis::cmd("XREADGROUP");
        cmd.arg("GROUP").arg(&self.group).arg(&self.consumer).arg("COUNT").arg(READ_COUNT);
        if let Some(block) = block {
            cmd.arg("BLOCK").arg(block);
        }
        cmd.arg("STREAMS").arg(&self.stream).arg(from);
        cmd
    }

    /// Handles the entries pending for this consumer: a read from an ID
    /// rather than `>` returns them from its pending list, at once, a page
    /// of [`READ_COUNT`] at a time. Shutdown stops it at the end of a page.
    async fn handle_own_pending(self: &Arc<Self>, client: &Arc<Client>) -> RedisResult<()> {
        let mut from = SCAN_START.to_owned();
        loop {
            let reply = self.bounded(client, client.query(self.group_read(None, &from))).await?;
            // Paged on the raw reply: an entry deleted meanwhile comes
            // without its fields and isn't handled, but takes its place in
            // the page.
            let Some(page) = stream_reply(&reply, &self.stream) else { return Ok(()) };
            let items = array(page);
            let Some(last) = items.last().and_then(entry_id) else { return Ok(()) };
            let full = items.len() == READ_COUNT;
            self.handle_range(client, entries(page)).await?;
            if !full || self.shutdown.is_cancelled() {
                return Ok(());
            }
            from = last;
        }
    }

    /// One claim pass from `start`; returns where the next pass starts and
    /// the entries claimed.
    async fn autoclaim(&self, client: &Client, start: &str) -> RedisResult<(String, Vec<Entry>)> {
        claimed(client.query(self.claim_command(start)).await?)
    }

    fn claim_command(&self, start: &str) -> Cmd {
        redis::cmd("XAUTOCLAIM")
            .arg(&self.stream)
            .arg(&self.group)
            .arg(&self.consumer)
            .arg(self.read_block_ms().to_string())
            .arg(start)
            .to_owned()
    }

    /// How long a handled entry may wait for its acknowledgement: at most
    /// [`ACK_WITHIN`], and well within the idle time after which other
    /// consumers claim it.
    fn ack_within(&self) -> Duration {
        ACK_WITHIN.min(Duration::from_millis(self.read_block_ms() as u64) / 4)
    }

    /// Handles `messages` and acknowledges those handled, several at a time
    /// ([`Self::handle_batch`]); one whose handling fails stays pending. An
    /// acknowledgement that doesn't reach Redis, or gets no answer in time,
    /// ends the handling with its error (D-188): the connection is not to be
    /// used further, and the entries not handled stay pending, to be claimed
    /// again.
    async fn handle_range(self: &Arc<Self>, client: &Arc<Client>, messages: Vec<Entry>) -> RedisResult<()> {
        let mut messages = messages.into_iter();
        while messages.len() > 0 {
            // A handler call may take long: another thread takes over the
            // runtime's other tasks, the batch's own acknowledgement among them.
            let late = tokio::task::block_in_place(|| self.handle_batch(client, &mut messages));
            if let Some((now, acknowledgement)) = late {
                now.notify_one();
                acknowledgement.await.unwrap_or_else(|e| {
                    Err((redis::ErrorKind::Io, "the acknowledgement ended unexpectedly", e.to_string()).into())
                })?;
            }
            self.acknowledge(client).await?;
        }
        Ok(())
    }

    /// Handles entries of `messages` until those handled are to be
    /// acknowledged: [`Client::ack_window`] of them, or the first of them
    /// [`Self::ack_within`] ago.
    fn handle_batch(self: &Arc<Self>, client: &Arc<Client>, messages: &mut std::vec::IntoIter<Entry>) -> Option<Late> {
        let (window, within) = (client.ack_window.load(Ordering::Relaxed), self.ack_within());
        let mut late = None;
        let mut handled = 0;
        // When the first of them was.
        let mut since = None;
        while let Some((id, fields)) = messages.next() {
            log_debug!(self.log, "received message");
            match (self.handler)(fields) {
                Ok(()) => {
                    since.get_or_insert_with(Instant::now);
                    handled += 1;
                    lock(&self.unsettled).push(id);
                }
                Err(e) => {
                    if lock(&self.failing).failed(&id) {
                        log_error!(self.log, "Redis stream handler failed", "error" => e.0);
                    } else {
                        log_debug!(self.log, "Redis stream handler failed again", "id" => id, "error" => e.0);
                    }
                }
            }
            let Some(since) = since else { continue };
            if handled >= window || since.elapsed() >= within {
                break;
            }
            // The next call may take longer than these can wait.
            if late.is_none() && messages.len() > 0 {
                late = Some(self.acknowledge_later(client, within));
            }
        }
        late
    }

    /// Acknowledges the entries handled by then after `delay`, or once
    /// notified.
    fn acknowledge_later(self: &Arc<Self>, client: &Arc<Client>, delay: Duration) -> Late {
        let now = Arc::new(Notify::new());
        let (inner, client, notified) = (Arc::clone(self), Arc::clone(client), Arc::clone(&now));
        let acknowledgement = tokio::spawn(async move {
            tokio::select! {
                () = tokio::time::sleep(delay) => {}
                () = notified.notified() => {}
            }
            inner.acknowledge(&client).await
        });
        (now, acknowledgement)
    }

    /// Acknowledges the entries handled and not settled ([`Self::unsettled`]),
    /// then has them removed from the stream. An error reply is logged, and the
    /// entries stay in the stream: they are still pending. Not cut short by
    /// shutdown: the reader acknowledges the entries it has read before it
    /// stops, so that shutdown can remove the consumer (D-188).
    async fn acknowledge(&self, client: &Client) -> RedisResult<()> {
        let mut removal = client.removal.lock().await;
        let entries = Settling::new(&self.unsettled);
        if entries.ids.is_empty() {
            return Ok(());
        }
        lock(&self.failing).handled(&entries.ids);
        let ack = redis::cmd("XACK").arg(&self.stream).arg(&self.group).arg(&entries.ids).to_owned();
        let ack = self.bounded(client, client.query(ack)).map(refusal);
        // Sent without waiting for the removal before it, whose outcome comes
        // first all the same.
        let ((), refused) = tokio::try_join!(biased; self.removed(client, &mut removal), ack)?;
        match refused {
            None => *removal = Some(self.remove(client, entries)),
            Some(e) => {
                client.refused();
                log_error!(self.log, "failed to ack message", "error" => e.to_string());
                entries.answered();
            }
        }
        Ok(())
    }

    /// Removes the acknowledged `entries` from the stream. The command is sent
    /// before this returns, ahead of a read that would hold it back, and its
    /// reply is waited for later ([`Client::removal`]), so that an
    /// acknowledgement takes one round trip.
    fn remove(&self, client: &Client, entries: Settling) -> Removal {
        let del = redis::cmd("XDEL").arg(&self.stream).arg(&entries.ids).to_owned();
        let reply = self.bounded(client, client.query(del));
        let mut removal: Removal = Box::pin(async move {
            let refused = refusal(reply.await)?;
            entries.answered();
            Ok(refused)
        });
        // The first poll sends it, also in a task that is due to yield.
        match unconstrained(&mut removal).now_or_never() {
            Some(outcome) => Box::pin(std::future::ready(outcome)),
            None => removal,
        }
    }

    /// Waits for the reply to `removal`, if one is under way on `client`.
    async fn removed(&self, client: &Client, removal: &mut Option<Removal>) -> RedisResult<()> {
        let Some(reply) = removal else { return Ok(()) };
        let refused = reply.await;
        *removal = None;
        match refused? {
            None => client.acknowledged(),
            Some(e) => {
                client.refused();
                log_error!(self.log, "failed to delete message", "error" => e.to_string());
            }
        }
        Ok(())
    }

    /// Waits for the removal under way, if any, before the reader lets go of
    /// its connection, or ends and shutdown removes the consumer. That takes no
    /// longer than the reply to a command sent after it, or its failure.
    async fn settle_removal(&self) {
        let Some(client) = self.current_client() else { return };
        let mut removal = client.removal.lock().await;
        if let Err(e) = self.removed(&client, &mut removal).await {
            log_error!(self.log, "failed to delete message", "error" => e.to_string());
        }
    }

    /// Logs `failure` with `error`, then [`Self::maybe_reconnect`].
    async fn reconnects_after(&self, failure: &str, error: &impl std::fmt::Display, retries: &mut Retries) -> bool {
        log_error!(self.log, failure, "error" => error.to_string());
        self.settle_removal().await;
        self.maybe_reconnect(retries).await
    }

    /// Upstream `maybeReconnect`: false when the reader must stop (attempts
    /// exceeded or shutdown).
    async fn maybe_reconnect(&self, retries: &mut Retries) -> bool {
        if retries.attempt >= self.max_reconnect_attempts {
            log_error!(self.log, "failed to reconnect to Redis: attempts exceeded");
            return false;
        }

        retries.attempt += 1;
        retries.failures = retries.failures.saturating_add(1);

        let delay = connect::next_retry(retries.step());

        log_info!(self.log, &format!("next Redis reconnect attempt in {}", go_duration(delay)));
        tokio::select! {
            () = tokio::time::sleep(delay) => {}
            () = self.shutdown.cancelled() => return false,
        }

        log_info!(self.log, "reconnecting to Redis...");

        if let Some(old) = self.client.lock().unwrap_or_else(|e| e.into_inner()).take() {
            old.closed.store(true, Ordering::SeqCst);
        }
        true
    }
}

/// The most entries [`FailedEntries`] remembers.
const MAX_FAILED_ENTRIES: usize = 10_000;

/// The entries whose failed handling was logged. An entry that isn't
/// acknowledged stays pending and is claimed again at every pass; its
/// failure is logged at error level once, and at debug level after that, so
/// an entry that fails every time (no `payload` field) gives one error
/// record instead of one per pass. An entry handled at last is forgotten.
/// Past [`MAX_FAILED_ENTRIES`], the set starts over.
#[derive(Debug, Default)]
struct FailedEntries(std::collections::HashSet<String>);

impl FailedEntries {
    /// Records a failure of entry `id`; true when it is its first.
    fn failed(&mut self, id: &str) -> bool {
        if self.0.contains(id) {
            return false;
        }
        if self.0.len() >= MAX_FAILED_ENTRIES {
            self.0.clear();
        }
        self.0.insert(id.to_owned())
    }

    /// The entries `ids` were handled.
    fn handled(&mut self, ids: &[String]) {
        if !self.0.is_empty() {
            for id in ids {
                self.0.remove(id);
            }
        }
    }
}

/// The most [`connect::next_retry`] step for failures on a connection that
/// opens (8 to 16 s).
const MAX_FAILURE_STEP: u32 = 3;

/// The reader's reconnect counters.
#[derive(Debug, Default)]
struct Retries {
    /// Reconnect attempts since a connection last opened (upstream
    /// `reconnectAttempt`), limited by `max_reconnect_attempts`.
    attempt: i64,
    /// Failures in a row since a read last succeeded: failed connections,
    /// group creations, claims and reads. A read returns within the block
    /// time when the consumer works, so it is the one that resets them.
    failures: u32,
}

impl Retries {
    /// The [`connect::next_retry`] step before the next attempt: upstream's
    /// (`attempt - 1`), or more after failures on connections that open, up
    /// to [`MAX_FAILURE_STEP`].
    ///
    /// Upstream counts attempts from the last connection that opened, so when
    /// the connection opens and a command fails every time (a value of
    /// another type at the stream key, a command the Redis user may not
    /// run), it reconnects every 250 ms and logs four records each time,
    /// without end. Here the delay grows as it does while Redis can't be
    /// reached; the first retry after a read that worked is still 250 ms
    /// (D-111).
    fn step(&self) -> u32 {
        let since_connect = u32::try_from(self.attempt - 1).unwrap_or(0);
        since_connect.max(self.failures.saturating_sub(1).min(MAX_FAILURE_STEP))
    }
}

type Entry = (String, HashMap<String, String>);

fn text(v: &Value) -> Option<String> {
    match v {
        Value::BulkString(b) => Some(String::from_utf8_lossy(b).into_owned()),
        Value::SimpleString(s) => Some(s.clone()),
        Value::Int(i) => Some(i.to_string()),
        Value::Okay => Some("OK".to_owned()),
        _ => None,
    }
}

/// The ID a claim pass starts from to scan the pending list from its start;
/// `XAUTOCLAIM` returns it as the cursor once it has scanned to the end.
const SCAN_START: &str = "0-0";

/// An `XAUTOCLAIM` reply: `[cursor, entries, deleted IDs]` (the third
/// element since Redis 7: entries no longer in the stream, which Redis has
/// already removed from the pending list). Returns the cursor, where the
/// next pass starts, and the claimed entries.
///
/// Upstream starts every pass at `0-0`: when the first 100 entries it claims
/// stay pending (their handling fails), every pass claims those again and
/// never reaches the entries after them (D-110).
fn claimed(reply: Value) -> RedisResult<(String, Vec<Entry>)> {
    match reply {
        Value::Nil => Ok((SCAN_START.to_owned(), Vec::new())),
        Value::Array(items) => {
            if items.len() < 2 {
                return Err(redis::RedisError::from((
                    redis::ErrorKind::Parse,
                    "autoclaim failed",
                    format!("got {} elements, wanted 2", items.len()),
                )));
            }
            let next = text(&items[0]).unwrap_or_else(|| SCAN_START.to_owned());
            Ok((next, entries(&items[1])))
        }
        other => Err(redis::RedisError::from((
            redis::ErrorKind::Parse,
            "autoclaim failed",
            format!("unexpected reply {other:?}"),
        ))),
    }
}

/// The ID of an `[id, [field, value, ...]]` entry.
fn entry_id(item: &Value) -> Option<String> {
    let Value::Array(pair) = item else { return None };
    text(pair.first()?)
}

/// The items of an array reply; none for any other reply.
fn array(v: &Value) -> &[Value] {
    match v {
        Value::Array(items) => items,
        _ => &[],
    }
}

/// `[[id, [field, value, ...]], ...]` (nil entries, deleted meanwhile, are skipped).
fn entries(v: &Value) -> Vec<Entry> {
    array(v)
        .iter()
        .filter_map(|item| {
            let id = entry_id(item)?;
            let Value::Array(pair) = item else { return None };
            let mut fields = HashMap::new();
            match pair.get(1) {
                Some(Value::Array(kv)) => {
                    for chunk in kv.chunks(2) {
                        if let [k, v] = chunk
                            && let (Some(k), Some(v)) = (text(k), text(v))
                        {
                            fields.insert(k, v);
                        }
                    }
                }
                Some(Value::Map(kv)) => {
                    for (k, v) in kv {
                        if let (Some(k), Some(v)) = (text(k), text(v)) {
                            fields.insert(k, v);
                        }
                    }
                }
                _ => return None,
            }
            Some((id, fields))
        })
        .collect()
}

/// The part of an `XREADGROUP` reply (RESP2 array or RESP3 map) for `stream`.
fn stream_reply<'a>(reply: &'a Value, stream: &str) -> Option<&'a Value> {
    match reply {
        Value::Array(streams) => streams.iter().find_map(|s| match s {
            Value::Array(pair) if pair.first().and_then(text).as_deref() == Some(stream) => pair.get(1),
            _ => None,
        }),
        Value::Map(streams) => streams.iter().find_map(|(k, v)| (text(k).as_deref() == Some(stream)).then_some(v)),
        _ => None,
    }
}

/// The entries of `stream` in an `XREADGROUP` reply.
fn stream_entries(reply: &Value, stream: &str) -> Vec<Entry> {
    stream_reply(reply, stream).map(entries).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::super::sentinel_tests::{Fake, Script, bulk as resp, due_to_yield};
    use super::*;

    fn bulk(s: &str) -> Value {
        Value::BulkString(s.as_bytes().to_vec())
    }

    #[test]
    fn parses_xreadgroup_replies() {
        let reply = Value::Array(vec![Value::Array(vec![
            bulk("s"),
            Value::Array(vec![Value::Array(vec![bulk("1-0"), Value::Array(vec![bulk("payload"), bulk("x")])])]),
        ])]);
        let got = stream_entries(&reply, "s");
        assert_eq!(1, got.len());
        assert_eq!("1-0", got[0].0);
        assert_eq!(Some("x"), got[0].1.get("payload").map(String::as_str));
        assert!(stream_entries(&Value::Nil, "s").is_empty());
        assert!(stream_entries(&reply, "other").is_empty());
    }

    #[test]
    fn skips_deleted_entries() {
        let list = Value::Array(vec![Value::Nil, Value::Array(vec![bulk("2-0"), Value::Nil])]);
        assert!(entries(&list).is_empty());
    }

    fn args(cmd: &Cmd) -> Vec<String> {
        cmd.args_iter()
            .map(|a| match a {
                redis::Arg::Simple(b) => String::from_utf8_lossy(b).into_owned(),
                _ => "<cursor>".to_owned(),
            })
            .collect()
    }

    /// A reader of stream `s` for consumer `c1` of group `g` with a block
    /// time of `block_ms`, not started.
    fn streamer(block_ms: i64) -> Streamer {
        let options = StreamerOptions { block_ms: Some(block_ms), consumer_name: Some("c1".to_owned()), handler: None };
        Streamer::new("s", "g", &RedisConfig::new(), options)
    }

    /// A reader shut down while it connects stops at once: here its server
    /// never answers the cluster probe (`CLUSTER SLOTS`), on a connection
    /// that waits for replies without a time limit (a block time of 0). It
    /// used to go on waiting for the answer after the shutdown.
    #[test]
    fn a_reader_shut_down_while_it_connects_stops_at_once() {
        let server = Fake::start_with(None, &["CLUSTER"]);
        let config = RedisConfig { url: format!("redis://{}?dial_timeout=30s", server.addr), ..RedisConfig::new() };
        let options = StreamerOptions { block_ms: Some(0), consumer_name: Some("c1".to_owned()), handler: None };
        let streamer = Streamer::new("s", "g", &config, options);
        streamer.start().unwrap();
        std::thread::sleep(Duration::from_millis(300));
        streamer.shutdown().unwrap();
        assert!(streamer.inner.finished.wait(Duration::from_secs(2)), "the reader is still connecting");
    }

    /// What a Redis answers a reader: no entry is pending for the consumer
    /// when it connects or at shutdown, claim passes take `claimed` entries,
    /// every read gets `read` entries, and the commands named in
    /// `unanswered` get no answer (see [`Script`]).
    fn script(unanswered: &'static [&'static str], claimed: usize, read: usize) -> Script {
        let replies = vec![
            (PENDING_READ, read_reply(&[])),
            ("XAUTOCLAIM", format!("*2\r\n{}{}", resp("0-0"), listed(&first(claimed)))),
            ("XREADGROUP", read_reply(&first(read))),
            ("EVAL", ":1\r\n".to_owned()),
        ];
        Script { unanswered, replies, ..Script::default() }
    }

    /// Entry `<i>-0`, whose payload is `<i>`.
    fn entry(i: usize) -> String {
        format!("*2\r\n{}*2\r\n{}{}", resp(&format!("{i}-0")), resp("payload"), resp(&i.to_string()))
    }

    /// Entries `1-0` to `<n>-0`.
    fn first(n: usize) -> Vec<String> {
        (1..=n).map(entry).collect()
    }

    /// A list of `entries` as Redis replies it.
    fn listed(entries: &[String]) -> String {
        format!("*{}\r\n{}", entries.len(), entries.concat())
    }

    /// An `XREADGROUP` reply with `entries` of stream `s`.
    fn read_reply(entries: &[String]) -> String {
        format!("*1\r\n*2\r\n{}{}", resp("s"), listed(entries))
    }

    /// A Redis whose reader finds a full page of entries pending for its
    /// consumer (`page` from ID 0), then none, and whose blocking read gets
    /// no answer.
    fn redis_with_pending_page(page: Vec<String>) -> Fake {
        let mut script = script(&[BLOCKING_READ], 0, 0);
        script.replies.insert(0, ("XREADGROUP GROUP g c1 COUNT 1000 STREAMS s 0-0", read_reply(&page)));
        Fake::scripted(script)
    }

    /// The read after the full page of [`redis_with_pending_page`].
    const SECOND_PAGE: &str = "XREADGROUP GROUP g c1 COUNT 1000 STREAMS s 1000-0";

    /// The read of new entries by the reader of [`reader`].
    const BLOCKING_READ: &str = "XREADGROUP GROUP g c1 COUNT 1000 BLOCK";

    /// The read of the entries pending for the consumer of [`reader`].
    const PENDING_READ: &str = "XREADGROUP GROUP g c1 COUNT 1000 STREAMS";

    /// A Redis as [`script`] with claim passes that find nothing.
    fn redis_with(unanswered: &'static [&'static str], read: usize) -> Fake {
        Fake::scripted(script(unanswered, 0, read))
    }

    /// A started reader of `server` with a block time of 0 that doesn't
    /// reconnect. `options` are the URL's.
    fn reader(server: &Fake, options: &str, handler: StreamHandler) -> Streamer {
        let config = RedisConfig {
            url: format!("redis://{}?{options}", server.addr),
            max_reconnect_attempts: 0,
            ..RedisConfig::new()
        };
        let options =
            StreamerOptions { block_ms: Some(0), consumer_name: Some("c1".to_owned()), handler: Some(handler) };
        let streamer = Streamer::new("s", "g", &config, options);
        streamer.start().unwrap();
        streamer
    }

    /// Shuts `streamer` down, which takes less than a second and stops its
    /// reader.
    fn shuts_down_at_once(streamer: &Streamer, what: &str) {
        let started = std::time::Instant::now();
        streamer.shutdown().unwrap();
        assert!(started.elapsed() < Duration::from_secs(1), "{what}: {:?}", started.elapsed());
        assert!(streamer.inner.finished.wait(Duration::ZERO), "{what}: the reader is still waiting");
    }

    /// Pins D-147: a reader with a block time of 0, whose connection has no
    /// response timeout, stops at once on shutdown while Redis doesn't
    /// answer its group creation. It used to go on waiting for the answer after the shutdown,
    /// and the shutdown waited 5 s for it.
    #[test]
    fn deviation_d147_shutdown_does_not_wait_for_a_group_creation_without_an_answer() {
        let server = redis_with(&["XGROUP CREATE"], 1);
        let streamer = reader(&server, "write_timeout=30s", Arc::new(|_| Ok(())));
        assert!(server.wait_stalled(Duration::from_secs(2)), "XGROUP CREATE was not sent");
        shuts_down_at_once(&streamer, "XGROUP CREATE");
    }

    /// With a block time of 0, a command other than the read that Redis
    /// doesn't answer fails after the write timeout, and the reader
    /// reconnects (here it may not, and stops). They used to wait for the
    /// answer without end.
    #[test]
    fn commands_of_a_reader_without_a_block_time_time_out() {
        for unanswered in [&["XGROUP CREATE"][..], &[PENDING_READ], &["XAUTOCLAIM"], &["XACK"]] {
            let server = redis_with(unanswered, 1);
            let streamer = reader(&server, "write_timeout=200ms", Arc::new(|_| Ok(())));
            assert!(server.wait_stalled(Duration::from_secs(2)), "{unanswered:?} was not sent");
            let stopped = streamer.inner.finished.wait(Duration::from_secs(2));
            assert!(stopped, "{unanswered:?}: the reader goes on as if it had been answered");
            shuts_down_at_once(&streamer, unanswered[0]);
        }
    }

    /// Pins D-188: a group creation that fails other than with `BUSYGROUP`
    /// (here, no answer within the write timeout) has the reader reconnect
    /// (here it may not, and stops) without reporting it ready. It used to
    /// carry on as if the group existed and report it ready.
    #[test]
    fn deviation_d188_a_group_creation_without_an_answer_is_retried() {
        let server = redis_with(&["XGROUP CREATE"], 1);
        let streamer = reader(&server, "write_timeout=200ms", Arc::new(|_| Ok(())));
        assert!(streamer.inner.finished.wait(Duration::from_secs(2)), "the reader carries on");
        assert!(!streamer.wait_ready(Duration::ZERO), "the reader reported it ready");
    }

    /// Pins D-188: an acknowledgement that doesn't reach Redis or gets no
    /// answer ends the batch, and the reader reconnects (here it may not,
    /// and stops); the entries it hasn't handled stay pending and are
    /// claimed again. It used to go on with the batch, then read on the same
    /// connection, which waits without a time limit with a block time of 0.
    #[test]
    fn deviation_d188_an_acknowledgement_without_an_answer_ends_the_batch() {
        let server = redis_with(&["XACK"], 2);
        let handled = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let h = handled.clone();
        let handler: StreamHandler = Arc::new(move |_| {
            h.fetch_add(1, Ordering::SeqCst);
            Ok(())
        });
        let streamer = reader(&server, "write_timeout=200ms", handler);
        assert!(streamer.inner.finished.wait(Duration::from_secs(2)), "the reader carries on");
        assert_eq!(1, handled.load(Ordering::SeqCst));
    }

    /// The IDs `server` was asked to acknowledge, per command; each command
    /// is followed by the removal of the same entries.
    fn acknowledged(server: &Fake) -> Vec<Vec<String>> {
        let acknowledged = server.arguments("XACK s g");
        assert_eq!(acknowledged, server.arguments("XDEL s"));
        acknowledged
    }

    fn ids(numbers: impl IntoIterator<Item = usize>) -> Vec<String> {
        numbers.into_iter().map(|i| format!("{i}-0")).collect()
    }

    /// A page of entries is acknowledged together, once the connection has
    /// shown that it works: the first entry alone, then more each time. An
    /// entry whose handling fails is not acknowledged.
    #[test]
    fn handled_entries_are_acknowledged_together() {
        let server = redis_with_pending_page(first(READ_COUNT));
        let handler: StreamHandler = Arc::new(|fields| match fields["payload"].as_str() {
            "3" | "700" => Err(RedisError("failed".to_owned())),
            _ => Ok(()),
        });
        let streamer = reader(&server, "write_timeout=30s", handler);
        assert!(server.wait_stalled(Duration::from_secs(5)), "the reader does not wait for new entries");

        let batches = acknowledged(&server);
        assert_eq!(ids([1]), batches[0]);
        assert_eq!(ids((1..=READ_COUNT).filter(|i| ![3, 700].contains(i))), batches.concat());
        // About 10 when none waited for `ACK_WITHIN`, on a machine that is not
        // busy.
        assert!(batches.len() < READ_COUNT / 10, "{} acknowledgements", batches.len());
        shuts_down_at_once(&streamer, "acknowledged pages");
    }

    /// Pins D-188 for entries acknowledged together: the first
    /// acknowledgement without an answer ends the batch, and the entries
    /// after those it names are not handled.
    #[test]
    fn deviation_d188_entries_after_a_failed_joint_acknowledgement_are_not_handled() {
        let mut script = script(&["XACK s g 2-0"], 0, 0);
        script.replies.insert(0, (PENDING_READ, read_reply(&first(8))));
        let server = Fake::scripted(script);
        let handled = Arc::new(AtomicUsize::new(0));
        let h = handled.clone();
        let handler: StreamHandler = Arc::new(move |_| {
            h.fetch_add(1, Ordering::SeqCst);
            Ok(())
        });
        let streamer = reader(&server, "write_timeout=200ms", handler);
        assert!(streamer.inner.finished.wait(Duration::from_secs(5)), "the reader carries on");

        let batches = server.arguments("XACK s g");
        assert_eq!(ids([1]), batches[0]);
        assert_eq!(batches.concat().len(), handled.load(Ordering::SeqCst), "entries handled after the failure");
        assert!(handled.load(Ordering::SeqCst) <= 1 + ACK_WINDOW_GROWTH);
    }

    /// Waits up to 2 s until `done`.
    fn eventually(what: &str, mut done: impl FnMut() -> bool) {
        let until = Instant::now() + Duration::from_secs(2);
        while !done() {
            assert!(Instant::now() < until, "{what}");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Entries handled are acknowledged and removed while the handler call
    /// after them goes on, however long it takes.
    #[test]
    fn a_handler_call_does_not_hold_back_the_entries_handled_before_it() {
        let mut script = script(&[BLOCKING_READ], 0, 0);
        script.replies.insert(0, (PENDING_READ, read_reply(&first(4))));
        let server = Fake::scripted(script);
        let (blocked, release) = (Arc::new(Signal::default()), Arc::new(Signal::default()));
        let (b, r) = (blocked.clone(), release.clone());
        let handler: StreamHandler = Arc::new(move |fields| {
            if fields["payload"] == "3" {
                b.set();
                r.wait(Duration::from_secs(10));
            }
            Ok(())
        });
        let streamer = reader(&server, "write_timeout=30s", handler);
        assert!(blocked.wait(Duration::from_secs(2)), "entry 3 is not handled");
        eventually("entry 2 waits for entry 3", || server.arguments("XDEL s").concat() == ids([1, 2]));
        assert_eq!(ids([1, 2]), acknowledged(&server).concat());

        release.set();
        assert!(server.wait_stalled(Duration::from_secs(2)), "the reader does not go on");
        assert_eq!(ids(1..=4), acknowledged(&server).concat());
        shuts_down_at_once(&streamer, "a slow handler");
    }

    /// Entries whose acknowledgement Redis refuses are not removed from the
    /// stream, where they are still pending, and they are acknowledged one by
    /// one as long as it does.
    #[test]
    fn entries_whose_acknowledgement_is_refused_stay_in_the_stream() {
        let mut script = script(&[BLOCKING_READ], 0, 0);
        script.replies.insert(0, (PENDING_READ, read_reply(&first(8))));
        script.replies.insert(0, ("XACK", "-NOPERM no permissions to run the 'xack' command\r\n".to_owned()));
        let server = Fake::scripted(script);
        let streamer = reader(&server, "write_timeout=30s", Arc::new(|_| Ok(())));
        assert!(server.wait_stalled(Duration::from_secs(2)), "the reader does not go on");
        assert_eq!(ids(1..=8).chunks(1).collect::<Vec<_>>(), server.arguments("XACK s g"));
        assert!(!server.received("XDEL"), "pending entries are removed");
        shuts_down_at_once(&streamer, "refused acknowledgements");
    }

    /// Entries are acknowledged one by one as long as Redis refuses to remove
    /// them from the stream.
    #[test]
    fn entries_whose_removal_is_refused_are_acknowledged_one_by_one() {
        let mut script = script(&[BLOCKING_READ], 0, 0);
        script.replies.insert(0, (PENDING_READ, read_reply(&first(8))));
        script.replies.insert(0, ("XDEL", "-NOPERM no permissions to run the 'xdel' command\r\n".to_owned()));
        let server = Fake::scripted(script);
        let streamer = reader(&server, "write_timeout=30s", Arc::new(|_| Ok(())));
        assert!(server.wait_stalled(Duration::from_secs(2)), "the reader does not go on");
        assert_eq!(ids(1..=8).chunks(1).collect::<Vec<_>>(), acknowledged(&server));
        shuts_down_at_once(&streamer, "refused removals");
    }

    /// A handled entry whose acknowledgement got no answer, which Redis may
    /// have run, is acknowledged and removed on the next connection, before
    /// the entries pending there are handled: it is neither left in the
    /// stream nor handled again.
    #[test]
    fn a_reader_that_reconnects_settles_the_entries_it_handled() {
        let release = Arc::new(Signal::default());
        let mut script = script(&[BLOCKING_READ], 0, 0);
        script.first_replies = vec![(PENDING_READ, read_reply(&first(1)))];
        let server = Fake::scripted(Script { held: vec![("XACK", release.clone())], ..script });
        let config = RedisConfig { url: format!("redis://{}", server.addr), ..RedisConfig::new() };
        let options = StreamerOptions { block_ms: Some(0), consumer_name: Some("c1".to_owned()), handler: None };
        let streamer = Streamer::new("s", "g", &config, options);
        streamer.start().unwrap();
        assert!(server.wait_stalled(Duration::from_secs(2)), "XACK was not sent");
        release.set();
        server.close_all();

        eventually("the entry is not removed", || server.arguments("XDEL s").contains(&ids([1])));
        assert_eq!(vec![ids([1]); 2], server.arguments("XACK s g"));
        shuts_down_at_once(&streamer, "reconnected");
    }

    /// A handler that records the payloads it gets, then calls `then` with
    /// each.
    fn recording(then: impl Fn(&str) + Send + Sync + 'static) -> (Arc<Mutex<Vec<String>>>, StreamHandler) {
        let payloads = Arc::<Mutex<Vec<String>>>::default();
        let recorded = payloads.clone();
        let handler: StreamHandler = Arc::new(move |fields| {
            let payload = &fields["payload"];
            lock(&recorded).push(payload.clone());
            then(payload);
            Ok(())
        });
        (payloads, handler)
    }

    /// Entries whose handling ends once the acknowledgement of the ones before
    /// them has failed are acknowledged with those on the next connection.
    #[test]
    fn entries_handled_while_an_acknowledgement_fails_are_settled_on_the_next_connection() {
        let mut script = script(&[BLOCKING_READ], 0, 0);
        script.first_replies = vec![(PENDING_READ, read_reply(&first(4)))];
        let server = Fake::scripted(script);
        let (reached, closed) = (Arc::new(Signal::default()), Arc::new(Signal::default()));
        let (r, c) = (reached.clone(), closed.clone());
        let (payloads, handler) = recording(move |payload| match payload {
            "3" => {
                r.set();
                c.wait(Duration::from_secs(5));
            }
            // Entry 3 is acknowledged meanwhile, in vain.
            "4" => std::thread::sleep(ACK_WITHIN * 10),
            _ => {}
        });
        let config = RedisConfig { url: format!("redis://{}", server.addr), ..RedisConfig::new() };
        let options =
            StreamerOptions { block_ms: Some(0), consumer_name: Some("c1".to_owned()), handler: Some(handler) };
        let streamer = Streamer::new("s", "g", &config, options);
        streamer.start().unwrap();
        assert!(reached.wait(Duration::from_secs(2)), "entry 3 is not handled");
        server.close_all();
        closed.set();

        // With entry 2, should the reply to its removal be lost.
        let settled = |command| {
            server.arguments(command).last().is_some_and(|last| ids([3, 4]).iter().all(|id| last.contains(id)))
        };
        eventually("entry 4 is forgotten", || settled("XACK s g") && settled("XDEL s"));
        assert_eq!(["1", "2", "3", "4"], lock(&payloads).as_slice());
        shuts_down_at_once(&streamer, "reconnected");
    }

    /// What a Redis answers a reader that gets entry 1 from its first read of
    /// new entries, and no other. Reads take 100 ms.
    fn one_new_entry() -> Script {
        Script {
            first_replies: vec![(BLOCKING_READ, read_reply(&first(1)))],
            delayed: Some((BLOCKING_READ, Duration::from_millis(100))),
            ..script(&[], 0, 0)
        }
    }

    /// A removal that gets no answer has the reader reconnect also while it
    /// waits for new entries, without a time limit with a block time of 0, and
    /// the entry is removed on the next connection.
    #[test]
    fn a_removal_without_an_answer_ends_the_read_after_it() {
        let release = Arc::new(Signal::default());
        let server = Fake::scripted(Script { held: vec![("XDEL", release.clone())], ..one_new_entry() });
        let config = RedisConfig { url: format!("redis://{}?write_timeout=80ms", server.addr), ..RedisConfig::new() };
        let options = StreamerOptions { block_ms: Some(0), consumer_name: Some("c1".to_owned()), handler: None };
        let streamer = Streamer::new("s", "g", &config, options);
        streamer.start().unwrap();
        assert!(server.wait_stalled(Duration::from_secs(2)), "XDEL was not sent");
        let sent = Instant::now();
        eventually("the reader waits on", || server.count("XGROUP CREATE") == 2);
        assert!(sent.elapsed() < Duration::from_secs(1), "{:?}", sent.elapsed());
        release.set();

        eventually("the entry is not removed", || server.arguments("XDEL s") == vec![ids([1]); 2]);
        shuts_down_at_once(&streamer, "reconnected");
    }

    /// Shutdown removes the consumer once the entries it acknowledged are
    /// removed, also when it cuts a read short.
    #[test]
    fn shutdown_waits_for_the_removal_of_the_entries_acknowledged() {
        let release = Arc::new(Signal::default());
        let server = Fake::scripted(Script { held: vec![("XDEL", release.clone())], ..one_new_entry() });
        let streamer = reader(&server, "write_timeout=30s", Arc::new(|_| Ok(())));
        assert!(server.wait_stalled(Duration::from_secs(2)), "XDEL was not sent");
        std::thread::scope(|s| {
            let shutdown = s.spawn(|| streamer.shutdown().unwrap());
            std::thread::sleep(Duration::from_millis(200));
            assert!(!server.received("EVAL"), "the consumer is removed before the entries");
            assert!(!shutdown.is_finished());
            release.set();
        });
        assert!(server.received("EVAL"), "the consumer is not removed");
        shuts_down_at_once(&streamer, "shut down");
    }

    /// Shutdown keeps the consumer when its reader has not ended in time, on
    /// the reading connection or another: here it waits for the removal of an
    /// entry. The reader ends later, and sends nothing more.
    #[test]
    fn shutdown_keeps_the_consumer_of_a_reader_that_goes_on() {
        for block_ms in [0, 100] {
            let release = Arc::new(Signal::default());
            let server = Fake::scripted(Script { held: vec![("XDEL", release.clone())], ..one_new_entry() });
            let config =
                RedisConfig { url: format!("redis://{}?write_timeout=30s", server.addr), ..RedisConfig::new() };
            let options =
                StreamerOptions { block_ms: Some(block_ms), consumer_name: Some("c1".to_owned()), handler: None };
            let streamer = Streamer::new("s", "g", &config, options);
            streamer.start().unwrap();
            assert!(server.wait_stalled(Duration::from_secs(2)), "XDEL was not sent");

            streamer.shutdown_within(Duration::from_millis(200)).unwrap();
            assert!(!streamer.inner.finished.wait(Duration::ZERO));
            // A removal would come on another connection, or once XDEL is
            // answered.
            std::thread::sleep(Duration::from_millis(200));
            release.set();
            assert!(streamer.inner.finished.wait(Duration::from_secs(2)), "{block_ms}: the reader goes on");
            std::thread::sleep(Duration::from_millis(200));
            assert!(!server.received("EVAL"), "{block_ms}: the consumer is removed");
        }
    }

    /// A removal is sent before anything waits for its reply, also by a task
    /// that has used up its share of the thread, whose commands wait for its
    /// next turn.
    #[test]
    fn a_removal_is_sent_by_a_task_that_is_due_to_yield() {
        let server = redis_with(&[], 0);
        let streamer = streamer(0);
        let config = RedisConfig { url: format!("redis://{}", server.addr), ..RedisConfig::new() };
        *lock(&streamer.inner.spec) = Some(config.connect_spec().unwrap());
        connect::runtime().block_on(async {
            let client = streamer.inner.init_client().await.unwrap();
            lock(&streamer.inner.unsettled).extend(ids([1]));
            due_to_yield().await;
            let _removal = streamer.inner.remove(&client, Settling::new(&streamer.inner.unsettled));
            eventually("XDEL is not sent", || server.arguments("XDEL s") == [ids([1])]);
        });
    }

    /// The outcomes of the commands on a connection apply in their order: a
    /// removal sent before an acknowledgement that Redis refuses, and answered
    /// with it, does not have the entries after them acknowledged together.
    #[test]
    fn an_earlier_removal_does_not_outweigh_a_refused_acknowledgement() {
        // Several times: applied as they come, they are in order now and then.
        for _ in 0..8 {
            let mut script = script(&[BLOCKING_READ], 0, 0);
            let replies = [
                (PENDING_READ, read_reply(&first(2))),
                ("XACK s g 1-0", ":1\r\n".to_owned()),
                // The reply to the removal of entry 1 comes with the next one.
                ("XDEL", String::new()),
                ("XACK s g 2-0", ":1\r\n-NOPERM no permissions to run the 'xack' command\r\n".to_owned()),
            ];
            script.replies.splice(0..0, replies);
            let server = Fake::scripted(script);
            let streamer = reader(&server, "write_timeout=30s", Arc::new(|_| Ok(())));
            assert!(server.wait_stalled(Duration::from_secs(2)), "the reader does not go on");
            assert_eq!(vec![ids([1]), ids([2])], server.arguments("XACK s g"));
            assert_eq!(vec![ids([1])], server.arguments("XDEL s"));
            assert_eq!(1, streamer.inner.current_client().unwrap().ack_window.load(Ordering::Relaxed));
            shuts_down_at_once(&streamer, "refused acknowledgements");
        }
    }

    /// Runs `args` on the Redis at `url`.
    fn run(url: &str, args: &[&str]) -> Value {
        let spec = RedisConfig { url: url.to_owned(), ..RedisConfig::new() }.connect_spec().unwrap();
        let mut cmd = redis::cmd(args[0]);
        cmd.arg(&args[1..]);
        let reply = async move { request(spec.commands(Some(Duration::from_secs(5))).await?, &cmd).await };
        connect::wait_on(Duration::from_secs(5), reply).expect("an answer").unwrap()
    }

    /// Adds entries with payloads `1` to `n` to `stream`.
    fn add(url: &str, stream: &str, n: usize) {
        (1..=n).for_each(|i| drop(run(url, &["XADD", stream, "*", "payload", &i.to_string()])));
    }

    /// How many entries of `stream` are pending for group `g`.
    fn pending(url: &str, stream: &str) -> i64 {
        match run(url, &["XPENDING", stream, "g"]) {
            Value::Array(summary) if matches!(summary[0], Value::Int(_)) => {
                let Value::Int(n) = summary[0] else { unreachable!() };
                n
            }
            other => panic!("{other:?}"),
        }
    }

    /// The URLs of the servers `vars` name that are set.
    fn servers(vars: &[&str]) -> Vec<String> {
        vars.iter().filter_map(|var| std::env::var(var).ok()).filter(|url| !url.is_empty()).collect()
    }

    /// A started reader of `stream` at `url` for `consumer` of group `g`, with a
    /// block time of 100 ms.
    fn live_reader(url: &str, stream: &str, consumer: &str, handler: StreamHandler) -> Streamer {
        let config = RedisConfig { url: url.to_owned(), ..RedisConfig::new() };
        let options =
            StreamerOptions { block_ms: Some(100), consumer_name: Some(consumer.to_owned()), handler: Some(handler) };
        let streamer = Streamer::new(stream, "g", &config, options);
        streamer.start().unwrap();
        streamer
    }

    /// On real servers (`CABBY_TEST_REDIS_URL`, `CABBY_TEST_REDIS62_URL` and
    /// `CABBY_TEST_REDIS_CLUSTER_URL`; skipped without any): while a consumer's
    /// handler call for entry 3 takes longer than the claim idle time, another
    /// consumer claims entry 3 and the one after it, not the ones handled
    /// before.
    #[test]
    fn entries_handled_before_a_slow_handler_call_are_not_claimed() {
        for url in servers(&["CABBY_TEST_REDIS_URL", "CABBY_TEST_REDIS62_URL", "CABBY_TEST_REDIS_CLUSTER_URL"]) {
            let stream = format!("cabby_test_{}", nanoid(8));
            run(&url, &["XGROUP", "CREATE", &stream, "g", "$", "MKSTREAM"]);
            add(&url, &stream, 4);
            let (blocked, release) = (Arc::new(Signal::default()), Arc::new(Signal::default()));
            let (b, r) = (blocked.clone(), release.clone());
            let slow = live_reader(
                &url,
                &stream,
                "slow",
                Arc::new(move |fields| {
                    if fields["payload"] == "3" {
                        b.set();
                        r.wait(Duration::from_secs(10));
                    }
                    Ok(())
                }),
            );
            assert!(blocked.wait(Duration::from_secs(5)), "{url}: entry 3 is not handled");
            std::thread::sleep(Duration::from_millis(175));
            assert_eq!(2, pending(&url, &stream), "{url}: entries 3 and 4 are");

            let (tx, claimed) = std::sync::mpsc::channel();
            let other = live_reader(
                &url,
                &stream,
                "other",
                Arc::new(move |fields| {
                    let _ = tx.send(fields["payload"].clone());
                    Ok(())
                }),
            );
            let next = || claimed.recv_timeout(Duration::from_millis(500)).ok();
            let claims: Vec<_> = std::iter::from_fn(next).collect();
            assert_eq!(["3", "4"], claims.as_slice(), "{url}");
            release.set();
            slow.shutdown().unwrap();
            other.shutdown().unwrap();
            run(&url, &["DEL", &stream]);
        }
    }

    /// A new stream with group `g`, the name of a new user that may do
    /// anything, and the URL to connect to the Redis at `url` as that user.
    fn stream_and_user(url: &str) -> (String, String, String) {
        let (stream, user) = (format!("cabby_test_{}", nanoid(8)), format!("cabby_{}", nanoid(8)));
        run(url, &["ACL", "SETUSER", &user, "on", ">pw", "~*", "&*", "+@all"]);
        run(url, &["XGROUP", "CREATE", &stream, "g", "$", "MKSTREAM"]);
        let address = url.rsplit(['@', '/']).find(|part| !part.is_empty()).unwrap();
        let user_url = format!("redis://{user}:pw@{address}");
        (stream, user, user_url)
    }

    /// On real servers (`CABBY_TEST_REDIS_URL` and `CABBY_TEST_REDIS62_URL`;
    /// skipped without any): the connection is lost before entry 3 can be
    /// acknowledged, and entry 4 is handled only after that has failed. Neither
    /// is handled again on the next connection, where the last one is.
    #[test]
    fn entries_handled_while_an_acknowledgement_fails_are_not_handled_again() {
        for url in servers(&["CABBY_TEST_REDIS_URL", "CABBY_TEST_REDIS62_URL"]) {
            let (stream, user, user_url) = stream_and_user(&url);
            add(&url, &stream, 5);
            let (admin, u) = (url.clone(), user.clone());
            let (payloads, handler) = recording(move |payload| match payload {
                "3" => drop(run(&admin, &["CLIENT", "KILL", "USER", &u])),
                "4" => std::thread::sleep(ACK_WITHIN * 10),
                _ => {}
            });
            let streamer = live_reader(&user_url, &stream, "c1", handler);
            eventually("the entries are not removed", || run(&url, &["XLEN", &stream]) == Value::Int(0));
            assert_eq!(["1", "2", "3", "4", "5"], lock(&payloads).as_slice(), "{url}");
            assert_eq!(0, pending(&url, &stream), "{url}");

            streamer.shutdown().unwrap();
            run(&url, &["ACL", "DELUSER", &user]);
            run(&url, &["DEL", &stream]);
        }
    }

    /// On real servers (`CABBY_TEST_REDIS_URL` and `CABBY_TEST_REDIS62_URL`;
    /// skipped without any): a user that may no longer run `XACK` removes
    /// nothing, one that may not run `XDEL` acknowledges all the same, and
    /// either has entries acknowledged one by one again.
    #[test]
    fn a_refused_command_ends_joint_acknowledgements() {
        for url in servers(&["CABBY_TEST_REDIS_URL", "CABBY_TEST_REDIS62_URL"]) {
            let (stream, user, user_url) = stream_and_user(&url);
            let handled = Arc::new(AtomicUsize::new(0));
            let h = handled.clone();
            let handler: StreamHandler = Arc::new(move |_| {
                h.fetch_add(1, Ordering::SeqCst);
                Ok(())
            });
            let streamer = live_reader(&user_url, &stream, "c1", handler);
            assert!(streamer.wait_ready(Duration::from_secs(5)));
            let window = || streamer.inner.current_client().unwrap().ack_window.load(Ordering::Relaxed);
            let length = || run(&url, &["XLEN", &stream]);

            add(&url, &stream, 8);
            eventually("the entries are not removed", || length() == Value::Int(0) && window() > ACK_WINDOW_GROWTH);

            run(&url, &["ACL", "SETUSER", &user, "-xack"]);
            add(&url, &stream, 4);
            eventually("the entries are not handled", || handled.load(Ordering::SeqCst) >= 12 && window() == 1);
            assert_eq!((4, Value::Int(4)), (pending(&url, &stream), length()), "{url}");

            run(&url, &["ACL", "SETUSER", &user, "+xack", "-xdel"]);
            eventually("the entries are not acknowledged", || pending(&url, &stream) == 0);
            assert_eq!((1, Value::Int(4)), (window(), length()), "{url}");

            streamer.shutdown().unwrap();
            run(&url, &["ACL", "DELUSER", &user]);
            run(&url, &["DEL", &stream]);
        }
    }

    /// Entries that take long to handle are not kept waiting for each other:
    /// each is acknowledged before the next is handled.
    #[test]
    fn entries_that_take_long_are_acknowledged_one_by_one() {
        let mut script = script(&[BLOCKING_READ], 0, 0);
        script.replies.insert(0, (PENDING_READ, read_reply(&first(6))));
        let server = Fake::scripted(script);
        let handler: StreamHandler = Arc::new(|_| {
            std::thread::sleep(ACK_WITHIN);
            Ok(())
        });
        let streamer = reader(&server, "write_timeout=30s", handler);
        assert!(server.wait_stalled(Duration::from_secs(5)), "the reader does not wait for new entries");
        // The wait starts once the first entry is handled.
        assert!(acknowledged(&server).iter().all(|batch| batch.len() <= 2), "{:?}", acknowledged(&server));
        shuts_down_at_once(&streamer, "slow entries");
    }

    /// A handled entry waits for its acknowledgement for less than the time
    /// after which other consumers claim it.
    #[test]
    fn acknowledgements_wait_less_than_the_claim_idle_time() {
        for (block_ms, ms) in [(0, 10), (2000, 10), (20, 5), (1, 0)] {
            assert_eq!(ms, streamer(block_ms).inner.ack_within().as_millis(), "block time {block_ms} ms");
        }
    }

    /// Whether `server` received the removal script and no other command
    /// that looks up pending entries or removes a consumer.
    fn removes_in_one_script(server: &Fake) -> bool {
        server.received("EVAL") && !server.received("XPENDING") && !server.received("XGROUP DELCONSUMER")
    }

    /// Pins D-188: shutdown keeps a consumer for which entries are pending,
    /// since removing it would leave them to no consumer. Here its claim
    /// pass gets no reply within the write timeout (the reply comes after the
    /// shutdown): the entries Redis claimed for it are the consumer's, but
    /// were not handled, and the removal script keeps it (its reply is 0).
    #[test]
    fn deviation_d188_shutdown_keeps_a_consumer_with_pending_entries() {
        let release = Arc::new(Signal::default());
        let mut script = script(&[], 2, 0);
        script.replies.insert(0, ("EVAL", ":0\r\n".to_owned()));
        let server = Fake::scripted(Script { held: vec![("XAUTOCLAIM", release.clone())], ..script });
        let streamer = reader(&server, "write_timeout=200ms", Arc::new(|_| Ok(())));
        assert!(server.wait_stalled(Duration::from_secs(2)), "XAUTOCLAIM was not sent");

        streamer.shutdown().unwrap();
        release.set();

        assert!(removes_in_one_script(&server), "the consumer was not removed with the script alone");
    }

    /// Pins D-188: shutdown removes the consumer with one `EVAL` whose key is
    /// the stream, so that a Redis Cluster runs it on the stream's node.
    #[test]
    fn deviation_d188_shutdown_removes_the_consumer_in_one_script() {
        let removal = args(&streamer(500).inner.removal_command());
        assert_eq!(["EVAL", REMOVE_CONSUMER, "1", "s", "g", "c1"], removal.as_slice());
    }

    /// Pins D-147: a reader that connects, or reconnects, first handles the
    /// entries pending for its consumer, read before and not acknowledged.
    /// A claim pass takes them only once they are idle for 2 s, and the next
    /// pass waits for a read to return: on a quiet stream they used to wait
    /// for a new entry.
    #[test]
    fn deviation_d147_a_reader_handles_its_pending_entries_when_it_connects() {
        let mut script = script(&[BLOCKING_READ], 0, 0);
        script.replies.insert(0, (PENDING_READ, read_reply(&first(2))));
        let server = Fake::scripted(script);
        let (tx, handled) = std::sync::mpsc::channel();
        let handler: StreamHandler = Arc::new(move |fields| {
            let _ = tx.send(fields["payload"].clone());
            Ok(())
        });
        let streamer = reader(&server, "write_timeout=30s", handler);

        let next = || handled.recv_timeout(Duration::from_secs(2)).ok();
        assert_eq!((Some("1".to_owned()), Some("2".to_owned())), (next(), next()));
        assert!(server.wait_stalled(Duration::from_secs(2)), "the reader does not wait for new entries");
        shuts_down_at_once(&streamer, "pending entries");
    }

    /// A full page of pending entries is followed by a read from its last
    /// ID, also when their handling fails, until a page is not full; then
    /// the reader waits for new entries.
    #[test]
    fn a_reader_pages_through_its_pending_entries() {
        let server = redis_with_pending_page(first(READ_COUNT));
        let streamer = reader(&server, "write_timeout=30s", Arc::new(|_| Err(RedisError("failed".to_owned()))));
        assert!(server.wait_stalled(Duration::from_secs(5)), "the reader does not wait for new entries");
        assert!(server.received(SECOND_PAGE), "the second page is not read from the last ID of the first");
        shuts_down_at_once(&streamer, "pending pages");
    }

    /// An entry deleted from the stream meanwhile (no fields) is not handled,
    /// but counts in its page: a full page with one is followed by the next.
    #[test]
    fn a_deleted_pending_entry_counts_in_its_page() {
        let mut page = first(READ_COUNT);
        page[1] = format!("*2\r\n{}*-1\r\n", resp("2-0"));
        let server = redis_with_pending_page(page);
        let (tx, handled) = std::sync::mpsc::channel();
        let handler: StreamHandler = Arc::new(move |fields| {
            let _ = tx.send(fields["payload"].clone());
            Ok(())
        });
        let streamer = reader(&server, "write_timeout=30s", handler);
        assert!(server.wait_stalled(Duration::from_secs(5)), "the reader does not wait for new entries");
        assert!(server.received(SECOND_PAGE), "a page with a deleted entry is taken as the last");
        assert_eq!(READ_COUNT - 1, handled.try_iter().filter(|payload| payload != "2").count());
        shuts_down_at_once(&streamer, "deleted entry");
    }

    /// Shutdown stops the handling of pending entries at the end of a page.
    #[test]
    fn shutdown_stops_the_pending_entries_at_a_page_boundary() {
        let server = redis_with_pending_page(first(READ_COUNT));
        let (started, release) = (Arc::new(Signal::default()), Arc::new(Signal::default()));
        let (on_start, on_release) = (started.clone(), release.clone());
        let handler: StreamHandler = Arc::new(move |_| {
            on_start.set();
            on_release.wait(Duration::from_secs(5));
            Err(RedisError("failed".to_owned()))
        });
        let streamer = reader(&server, "write_timeout=30s", handler);
        assert!(started.wait(Duration::from_secs(2)), "the first page is not handled");
        streamer.inner.shutdown.cancel();
        release.set();
        assert!(streamer.inner.finished.wait(Duration::from_secs(2)), "the reader goes on after the page");
        assert!(!server.received(SECOND_PAGE), "the reader reads the next page after the shutdown");
        shuts_down_at_once(&streamer, "pending pages");
    }

    /// Pins D-188: a consumer whose removal script Redis refuses (no
    /// permission for `EVAL`, scripting disabled) is kept at shutdown, with
    /// no other command sent in its place.
    #[test]
    fn deviation_d188_shutdown_keeps_the_consumer_when_its_removal_script_is_refused() {
        for refusal in [
            "-NOPERM User cabby has no permissions to run the 'eval' command\r\n",
            "-ERR unknown command 'EVAL'\r\n",
            "-NOSCRIPT No matching script\r\n",
        ] {
            let mut script = script(&[], 0, 0);
            script.replies.insert(0, ("EVAL", refusal.to_owned()));
            let server = Fake::scripted(script);
            let streamer = reader(&server, "write_timeout=200ms", Arc::new(|_| Ok(())));
            assert!(streamer.wait_ready(Duration::from_secs(2)), "{refusal}");
            streamer.shutdown().unwrap();
            assert!(removes_in_one_script(&server), "{refusal}: a command was sent in place of the script");
        }
    }

    /// With a block time of 0, shutdown removes the consumer on another
    /// connection than the reading one, where the read would hold the
    /// removal behind it, and closes the reading connection, which ends its
    /// read on Redis' side.
    #[test]
    fn shutdown_closes_the_reading_connection_and_removes_the_consumer_on_another() {
        let server = redis_with(&[BLOCKING_READ], 0);
        let streamer = reader(&server, "write_timeout=200ms", Arc::new(|_| Ok(())));
        assert!(server.wait_stalled(Duration::from_secs(2)), "the reader does not read");
        streamer.shutdown().unwrap();
        let reading = server.connection_of(BLOCKING_READ).expect("the read");
        let removing = server.connection_of("EVAL").expect("the removal");
        assert_ne!(reading, removing, "the removal was sent behind the read");
        assert!(server.wait_closed(reading, Duration::from_secs(2)), "the reading connection is still open");
    }

    /// A consumer for which no entry is pending is removed at shutdown (the
    /// script's reply is 1).
    #[test]
    fn shutdown_removes_a_consumer_without_pending_entries() {
        let server = redis_with(&[], 0);
        let streamer = reader(&server, "write_timeout=200ms", Arc::new(|_| Ok(())));
        assert!(streamer.wait_ready(Duration::from_secs(2)));
        streamer.shutdown().unwrap();
        assert!(removes_in_one_script(&server), "the consumer was not removed with the script");
    }

    /// The read of [`reader`] with a block time of 0 (D-191).
    const BOUNDED_READ: &str = "XREADGROUP GROUP g c1 COUNT 1000 BLOCK 2000";

    /// A read of [`reader`] without a time limit, which Cabby never sends (D-191).
    const UNBOUNDED_READ: &str = "XREADGROUP GROUP g c1 COUNT 1000 BLOCK 0";

    /// Pins D-191: with a block time of 0, a read blocks for 2 s (`BLOCK
    /// 2000`), never without a limit (`BLOCK 0`).
    #[test]
    fn deviation_d191_a_block_time_of_0_reads_for_2_s() {
        assert_eq!(
            ["XREADGROUP", "GROUP", "g", "c1", "COUNT", "1000", "BLOCK", "2000", "STREAMS", "s", ">"],
            args(&streamer(0).inner.read_command()).as_slice()
        );
    }

    /// A negative block time, which Redis refuses in `XREADGROUP`, counts
    /// as 0: reads block for 2 s on a connection without a response timeout.
    /// It used to be sent as it was, and every read failed.
    #[test]
    fn a_negative_block_time_counts_as_0() {
        let inner = &streamer(-5).inner;
        assert!(inner.without_block_time());
        assert_eq!(None, inner.response_timeout());
        assert_eq!(args(&streamer(0).inner.read_command()), args(&inner.read_command()));
        assert_eq!(args(&streamer(0).inner.claim_command("0-0")), args(&inner.claim_command("0-0")));
    }

    /// Pins D-191: with a block time of 0, a reader on a quiet stream runs a
    /// claim pass every 2 s, so the entries a consumer that exited left
    /// pending are claimed although nothing is published. Here Redis answers
    /// a read with `BLOCK 2000` with nil after 2 s, as on a quiet stream, and
    /// a read with `BLOCK 0` not at all: the claim passes used to wait for
    /// an entry.
    #[test]
    fn deviation_d191_claim_passes_run_on_a_quiet_stream() {
        let mut script = script(&[UNBOUNDED_READ], 0, 0);
        script.replies.insert(0, (BOUNDED_READ, "*-1\r\n".to_owned()));
        let delayed = Some((BOUNDED_READ, Duration::from_millis(DEFAULT_BLOCK_MS as u64)));
        let server = Fake::scripted(Script { delayed, ..script });
        let streamer = reader(&server, "write_timeout=30s", Arc::new(|_| Ok(())));

        // The second pass comes after one read: within two block times and a
        // margin of 1 s.
        let deadline = Duration::from_millis(2 * DEFAULT_BLOCK_MS as u64) + Duration::from_secs(1);
        let until = std::time::Instant::now() + deadline;
        while server.count("XAUTOCLAIM") < 2 && std::time::Instant::now() < until {
            std::thread::sleep(Duration::from_millis(50));
        }
        assert!(server.count("XAUTOCLAIM") >= 2, "claim passes within {deadline:?}");
        assert!(!server.received(UNBOUNDED_READ), "a read blocks without a limit");
        shuts_down_at_once(&streamer, "quiet stream");
    }

    /// A reader shut down while its claim pass waits for the reply handles
    /// the entries the pass claims, also with a block time of 0: they are
    /// the consumer's, and are handled before the reader stops.
    #[test]
    fn a_reader_shut_down_during_a_claim_pass_handles_the_entries_it_claims() {
        let release = Arc::new(Signal::default());
        let server = Fake::scripted(Script { held: vec![("XAUTOCLAIM", release.clone())], ..script(&[], 2, 0) });
        let handled = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let h = handled.clone();
        let handler: StreamHandler = Arc::new(move |_| {
            h.fetch_add(1, Ordering::SeqCst);
            Ok(())
        });
        let streamer = reader(&server, "write_timeout=30s", handler);
        assert!(server.wait_stalled(Duration::from_secs(2)), "XAUTOCLAIM was not sent");

        streamer.inner.shutdown.cancel();
        release.set();

        assert!(streamer.inner.finished.wait(Duration::from_secs(2)), "the reader is still running");
        assert_eq!(2, handled.load(Ordering::SeqCst));
    }

    /// A reader shut down while it handles the entries of a read handles and
    /// acknowledges all of them before it stops, also with a block time of
    /// 0, where it used to stop after the entry being handled.
    #[test]
    fn a_reader_shut_down_while_it_handles_a_read_handles_all_of_it() {
        let server = redis_with(&[], 3);
        let handled = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (first, go) = (Arc::new(Signal::default()), Arc::new(Signal::default()));
        let (h, f, g) = (handled.clone(), first.clone(), go.clone());
        let handler: StreamHandler = Arc::new(move |_| {
            if h.fetch_add(1, Ordering::SeqCst) == 0 {
                f.set();
                g.wait(Duration::from_secs(2));
            }
            Ok(())
        });
        let streamer = reader(&server, "write_timeout=30s", handler);
        assert!(first.wait(Duration::from_secs(2)), "the first entry was not handled");

        streamer.inner.shutdown.cancel();
        go.set();

        assert!(streamer.inner.finished.wait(Duration::from_secs(2)), "the reader is still running");
        assert_eq!(3, handled.load(Ordering::SeqCst));
    }

    /// Pins D-109: a read takes at most 1000 entries.
    #[test]
    fn deviation_d109_reads_are_bounded() {
        assert_eq!(
            ["XREADGROUP", "GROUP", "g", "c1", "COUNT", "1000", "BLOCK", "500", "STREAMS", "s", ">"],
            args(&streamer(500).inner.read_command()).as_slice()
        );
    }

    /// A claim pass takes entries idle for the read block time; with a block
    /// time of 0, entries idle for 2 s, and passes run at most every 2 s. An
    /// idle time of 0 took the entries other consumers were handling, before
    /// every read.
    #[test]
    fn claims_with_reads_without_a_time_limit_take_idle_entries_only() {
        let claim = |block_ms| args(&streamer(block_ms).inner.claim_command("0-0"));
        assert_eq!(["XAUTOCLAIM", "s", "g", "c1", "2000", "0-0"], claim(0).as_slice());
        assert_eq!(2000, streamer(0).inner.read_block_ms());
        assert_eq!(["XAUTOCLAIM", "s", "g", "c1", "500", "0-0"], claim(500).as_slice());
        assert_eq!(500, streamer(500).inner.read_block_ms());
    }

    /// Pins D-110: the cursor of a claim pass is where the next one starts;
    /// deleted IDs (Redis 7) are not entries.
    #[test]
    fn deviation_d110_claim_passes_continue_at_the_cursor() {
        let entry = |id: &str| Value::Array(vec![bulk(id), Value::Array(vec![bulk("payload"), bulk("x")])]);
        let reply = Value::Array(vec![
            bulk("7-0"),
            Value::Array(vec![entry("5-0"), entry("6-0")]),
            Value::Array(vec![bulk("4-0")]),
        ]);
        let (next, got) = claimed(reply).unwrap();
        assert_eq!("7-0", next);
        assert_eq!(vec!["5-0", "6-0"], got.iter().map(|(id, _)| id.as_str()).collect::<Vec<_>>());

        // At the end of the pending list the cursor is `0-0`: the next pass starts over.
        let (next, got) = claimed(Value::Array(vec![bulk("0-0"), Value::Array(vec![]), Value::Array(vec![])])).unwrap();
        assert_eq!(("0-0", 0), (next.as_str(), got.len()));
        let (next, got) = claimed(Value::Nil).unwrap();
        assert_eq!(("0-0", 0), (next.as_str(), got.len()));
        assert!(claimed(Value::Array(vec![bulk("0-0")])).is_err());
    }

    /// Redis 6.2's `XAUTOCLAIM` reply (taken from `redis:6.2-alpine`, 6.2.24,
    /// after `XDEL` of a pending entry): two elements, and the deleted entry
    /// is a bare nil among the claimed ones. It is skipped; Redis 6.2 keeps
    /// it in the pending list and returns it as nil at every pass.
    #[test]
    fn redis_6_2_claim_replies_skip_deleted_entries() {
        let entry = Value::Array(vec![bulk("2-0"), Value::Array(vec![bulk("payload"), bulk("b")])]);
        let reply = Value::Array(vec![bulk("0-0"), Value::Array(vec![Value::Nil, entry])]);
        let (next, got) = claimed(reply).unwrap();
        assert_eq!("0-0", next);
        assert_eq!(vec!["2-0"], got.iter().map(|(id, _)| id.as_str()).collect::<Vec<_>>());
        assert_eq!(Some("b"), got[0].1.get("payload").map(String::as_str));
    }

    /// Pins D-148: a failure is logged once per entry until it is handled.
    #[test]
    fn deviation_d148_failures_are_logged_once_per_entry() {
        let mut failing = FailedEntries::default();
        assert!(failing.failed("1-0"));
        assert!(!failing.failed("1-0"));
        assert!(failing.failed("2-0"));
        failing.handled(&["0-1".to_owned(), "1-0".to_owned()]);
        assert!(failing.failed("1-0"), "an entry handled and failing again is logged again");
        for i in 0..MAX_FAILED_ENTRIES {
            failing.failed(&format!("{i}-1"));
        }
        assert!(failing.0.len() <= MAX_FAILED_ENTRIES);
    }

    /// Pins D-111: the retry step after `failures` in a row, when each
    /// reconnect opens a connection (`attempt` 1) and when none opens.
    #[test]
    fn deviation_d111_retry_steps() {
        let step = |attempt, failures| Retries { attempt, failures }.step();
        // A failure after a read that worked: 250 ms, as upstream.
        assert_eq!(0, step(1, 1));
        // Commands keep failing on connections that open: the delay grows up to 8-16 s.
        assert_eq!([0, 1, 2, 3, 3, 3], [1, 2, 3, 4, 5, 6].map(|f| step(1, f)));
        // Redis can't be reached: upstream's steps (both counters grow).
        assert_eq!([0, 1, 2, 3, 4, 5], [1, 2, 3, 4, 5, 6].map(|n| step(n, n as u32)));
        // Connections fail after commands failed on one that opened.
        assert_eq!(3, step(2, 6));
        assert_eq!(4, step(5, 9));
    }
}
