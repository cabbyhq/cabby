//! The NATS client runtime shared by the NATS broker, pub/sub subscriber and
//! legacy broadcaster.
//!
//! # Bridging the synchronous interfaces to the async client
//!
//! Cabby's node, hub and broker interfaces are synchronous: the node runs
//! sessions on threads, and `broker::Broker`, `pubsub::Subscriber` and
//! `broadcast::Broadcaster` are plain traits called from those threads (and,
//! once transports run on Tokio, from Tokio tasks too). The NATS client
//! (`async-nats`) is asynchronous, so all NATS I/O runs on one dedicated,
//! process-wide Tokio runtime ([`runtime`], two worker threads named
//! `cabby-nats`), created on first use:
//!
//! * Calls that need a result (JetStream history, the session cache, the epoch)
//!   spawn the async operation on that runtime and wait for it with
//!   [`block_on`]. The wait never runs the future on the caller's thread, so
//!   it works from plain threads and from any Tokio runtime; on a
//!   multi-threaded Tokio worker it goes through `block_in_place` so other
//!   tasks of the caller's runtime keep running.
//! * Pub/sub publications are sent to a per-client actor task over a bounded
//!   channel: the call returns once the publication is queued and waits while
//!   the queue is full, as Go's `Publish` blocks on a stalled connection.
//!   Subscribe and unsubscribe go to the same actor over a separate channel
//!   that it serves first, so they don't wait behind the publication queue.
//!   A stalled connection holds them back too: async-nats sends every
//!   command over the one connection, in order, and the actor waits while
//!   async-nats has no room for the publication it hands over.
//! * Incoming messages that reach node code (pub/sub handlers, broadcast
//!   handlers) are delivered from a dedicated dispatcher thread per client,
//!   never from a runtime worker, so a slow handler cannot stall NATS I/O and
//!   handlers may call back into synchronous NATS APIs. Behind a slow
//!   handler, at most [`DISPATCH_QUEUE_CAPACITY`] messages and 64 MiB wait. Further ones
//!   are dropped (and logged), as nats.go drops a slow consumer's messages.
//!
//! No lock is held across an `.await` or a blocking wait.

use std::borrow::Cow;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, OnceLock, PoisonError, Weak};
use std::time::{Duration, Instant};

use async_nats::{Client, ConnectOptions, ServerAddr};
use tokio::runtime::Runtime;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::{DEFAULT_URL, NatsConfig, NatsError};
use crate::logger::Logger;
use crate::pubsub::CatchUp;
use crate::utils::{Shown, backpressure, blocking, go_duration, redact_refused_listed_url};
use crate::{log_debug, log_error, log_info, log_warn};

/// The process-wide runtime that runs NATS I/O.
pub fn runtime() -> &'static Runtime {
    static RUNTIME: OnceLock<Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("cabby-nats")
            .enable_all()
            .build()
            .expect("build the NATS runtime")
    })
}

/// Runs `fut` on the NATS runtime and blocks the calling thread until it
/// completes (see the module documentation).
pub fn block_on<F>(fut: F) -> F::Output
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let (tx, rx) = mpsc::sync_channel(1);
    runtime().spawn(async move {
        let _ = tx.send(fut.await);
    });
    blocking::wait(move || rx.recv()).expect("NATS runtime task panicked")
}

/// The longest wait between two connection attempts (as the Postgres
/// adapters wait at most).
const MAX_RECONNECT_WAIT: Duration = Duration::from_secs(30);

/// The delay before connection attempt `attempt` (async-nats counts from 1,
/// and again from 1 after each connection made): the first attempt after a
/// disconnect is immediate; then the `next_retry` back-off, as Redis pub/sub
/// waits (250 ms, then 2-4 s, 4-8 s, ...), at most
/// [`MAX_RECONNECT_WAIT`].
fn reconnect_delay(attempt: usize) -> Duration {
    match attempt.checked_sub(2) {
        None => Duration::ZERO,
        // From step 5 on, `next_retry` is above the bound.
        Some(step) => next_retry(step.min(5) as u32).min(MAX_RECONNECT_WAIT),
    }
}

/// The error a client reports once it has used up its reconnect attempts
/// (as Redis pub/sub words it).
pub const ATTEMPTS_EXCEEDED: &str = "failed to reconnect to NATS: attempts exceeded";

/// The URLs of the comma-separated server list, each with how errors and logs
/// show it ([`super::listed_servers`]); [`DEFAULT_URL`] when the list has none
/// (nats.go connects to its `DefaultURL` then).
pub(super) fn configured_servers(servers: &str) -> Vec<(&str, Option<Shown>)> {
    let configured: Vec<_> = super::listed_servers(servers).into_iter().filter(|(s, _)| !s.is_empty()).collect();
    if configured.is_empty() { vec![(DEFAULT_URL, None)] } else { configured }
}

/// Parses the comma-separated server list (`nats.Connect(servers)`), each URL
/// without its credentials, which the client presents through its options
/// ([`with_url_credentials`]). Errors leave out credentials (D-080); for a
/// URL that may hold part of a password, they show it as logs do and give no
/// reason, which may quote part of it (D-093). Credentials that cannot be
/// read ([`addr_credentials`]) are an error, which names no part of them.
pub fn server_addrs(servers: &str) -> Result<Vec<ServerAddr>, NatsError> {
    configured_servers(servers)
        .into_iter()
        .map(|(s, shown)| {
            let at = || match &shown {
                Some(shown) => super::logged_server(s, Some(shown)),
                None => redact_refused_listed_url(s, &super::SERVER_SCHEMES),
            };
            let addr = server_addr(s).map_err(|e| match &shown {
                Some(_) => NatsError(format!("nats: invalid server URL {:?}", at())),
                None => NatsError(format!("nats: invalid server URL {:?}: {e}", at())),
            })?;
            addr_credentials(s, &addr).map_err(|()| {
                NatsError(format!(
                    "nats: invalid credentials in server URL {:?}: they can't be read; percent-encode special \
                     characters in them",
                    at()
                ))
            })?;
            without_credentials(addr).ok_or_else(|| NatsError(format!("nats: invalid server URL {:?}: no host", at())))
        })
        .collect()
}

/// A URL of the server list as the client reads it: `nats://` when it has no
/// scheme, the loopback address when it has no host ([`with_local_host`]).
pub(super) fn server_addr(server: &str) -> std::io::Result<ServerAddr> {
    with_local_host(server).parse()
}

/// `addr` without its user and password; `None` for a URL without a host
/// (a tab or a line break hid its host from [`with_local_host`]), which can
/// hold none.
fn without_credentials(addr: ServerAddr) -> Option<ServerAddr> {
    let mut url = addr.into_inner();
    url.set_username("").and_then(|()| url.set_password(None)).ok()?;
    ServerAddr::from_url(url).ok()
}

/// The credentials of `addr`, parsed from `raw`, as the client reads its URL,
/// escapes decoded: a token (`nats://token@host`), or a user and a password
/// (`nats://user:@host` is an empty one); none without, or with an empty
/// user and no password (`nats://@host`). `Err` for credentials that cannot
/// be read: an escape that is not one (`%zz`), one that does not decode to
/// text, or a tab or a line break, which the URL parser drops.
fn addr_credentials(raw: &str, addr: &ServerAddr) -> Result<Option<Credentials>, ()> {
    let user_info = authority(raw).1.rsplit_once('@').map(|(info, _)| info);
    if user_info.is_some_and(|info| info.contains(['\t', '\n', '\r'])) {
        return Err(());
    }
    let decode =
        |s: &str| crate::gourl::path_unescape(s).ok().and_then(|bytes| String::from_utf8(bytes).ok()).ok_or(());
    let user = decode(addr.username().unwrap_or_default())?;
    // The URL parser reads no password for an empty one: `user:` has one.
    let password = match addr.password() {
        Some(password) => Some(decode(password)?),
        None => user_info.is_some_and(|info| info.contains(':')).then(String::new),
    };
    Ok(match password {
        Some(password) => Some(Credentials::UserPassword(user, password)),
        None if user.is_empty() => None,
        None => Some(Credentials::Token(user)),
    })
}

/// Credentials in a NATS server URL. `Debug` hides them.
#[derive(Clone, PartialEq, Eq)]
pub enum Credentials {
    /// `nats://user:pass@host`.
    UserPassword(String, String),
    /// `nats://token@host`.
    Token(String),
}

impl std::fmt::Debug for Credentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::UserPassword(..) => "UserPassword(***)",
            Self::Token(_) => "Token(***)",
        })
    }
}

/// The credentials of the first URL of the comma-separated server list
/// that has any ([`addr_credentials`]; a URL without a scheme is read as a
/// `nats://` one, as the client reads it), which a client presents to every
/// server.
pub fn url_credentials(servers: &str) -> Option<Credentials> {
    configured_servers(servers).into_iter().find_map(|(s, _)| addr_credentials(s, &server_addr(s).ok()?).ok()?)
}

/// The credentials of `url`, one URL read as Go reads it (escapes decoded):
/// a token, an empty one included, or a user and a password; none for a URL
/// without credentials or one Go cannot read.
pub fn go_url_credentials(url: &str) -> Option<Credentials> {
    let user = crate::gourl::GoUrl::parse(url).ok()?.user?;
    Some(match user.password {
        Some(password) => Credentials::UserPassword(user.username, password),
        None => Credentials::Token(user.username),
    })
}

/// `options` with [`url_credentials`] of `servers`: the client (async-nats)
/// authenticates with its options only, and the URLs it gets carry none
/// ([`server_addrs`]), so no text it makes of them holds them.
pub fn with_url_credentials(options: ConnectOptions, servers: &str) -> ConnectOptions {
    match url_credentials(servers) {
        Some(Credentials::UserPassword(user, password)) => options.user_and_password(user, password),
        Some(Credentials::Token(token)) => options.token(token),
        None => options,
    }
}

/// Where the authority of `url` starts, and the authority (user info, host
/// and port), as the client splits a server URL: after `://` (or from the
/// start), up to the first `/`, `?` or `#`.
fn authority(url: &str) -> (usize, &str) {
    let start = url.find("://").map_or(0, |i| i + 3);
    let rest = &url[start..];
    (start, &rest[..rest.find(['/', '?', '#']).unwrap_or(rest.len())])
}

/// `url` with the loopback address as its host when it has none
/// (`nats://:4222`, `:4222`): an empty host names this machine, as it does for
/// a TCP dial in Go. Other URLs are returned as they are, a malformed one too.
fn with_local_host(url: &str) -> Cow<'_, str> {
    let (authority_start, authority) = authority(url);
    let user_info = authority.rfind('@').map_or(0, |at| at + 1);
    let host_and_port = &authority[user_info..];
    if !host_and_port.is_empty() && !host_and_port.starts_with(':') {
        return Cow::Borrowed(url);
    }
    let (before, after) = url.split_at(authority_start + user_info);
    Cow::Owned(format!("{before}127.0.0.1{after}"))
}

/// Connects in the background (`RetryOnFailedConnect(true)`, optional
/// `DontRandomize()`): the client is returned at once and connects (and
/// reconnects) in the background, waiting [`reconnect_delay`] before each
/// attempt. It keeps trying unless `max_reconnect_attempts` sets a limit
/// (see [`max_reconnects`]); a client that runs out of attempts in a row
/// is closed for good and calls `gave_up` with [`ATTEMPTS_EXCEEDED`], once.
///
/// Connection changes are logged to `log` as upstream's handlers do
/// (`DisconnectErrHandler`: `connection failed`, `ReconnectHandler`:
/// `connection restored`), and so is a first connection that fails, once.
///
/// The connection ends once the returned client and every `Client` cloned
/// from it are dropped, drained or not. A client that is reconnecting then
/// stops once it connects: async-nats reads its commands only while
/// connected.
pub async fn connect(
    config: &NatsConfig,
    log: Logger,
    gave_up: impl FnOnce(NatsError) + Send + 'static,
) -> Result<Arc<Client>, NatsError> {
    connect_watched(config, log, None, Box::new(gave_up)).await
}

/// What a client calls once it has used up its reconnect attempts.
type GaveUp = Box<dyn FnOnce(NatsError) + Send>;

/// [`connect`], telling `catch_up` when the connection is lost and when a
/// new one has its subscriptions back (D-146).
async fn connect_watched(
    config: &NatsConfig,
    log: Logger,
    catch_up: Option<Arc<CatchUp>>,
    gave_up: GaveUp,
) -> Result<Arc<Client>, NatsError> {
    let addrs = server_addrs(&config.servers)?;
    let client_slot = Arc::new(OnceLock::new());
    let attempts = Attempts::new(log.clone(), gave_up);
    let delay_log = log.clone();
    let events = ConnectionEvents { log, servers: config.servers.clone(), client: Arc::clone(&client_slot), catch_up };
    let disconnected = Arc::new(AtomicBool::new(false));
    let options = ConnectOptions::new()
        .retry_on_initial_connect()
        .max_reconnects(max_reconnects(config.max_reconnect_attempts))
        .reconnect_delay_callback(move |attempt| {
            let delay = reconnect_delay(attempt);
            if !delay.is_zero() {
                log_debug!(delay_log, &format!("next NATS reconnect attempt in {}", go_duration(delay)));
            }
            delay
        })
        .event_callback(move |event| {
            attempts.on_event(&event);
            events.on_event(&event, &disconnected);
            std::future::ready(())
        });
    let client = Arc::new(server_options(options, config).connect(addrs).await.map_err(|e| NatsError(e.to_string()))?);
    let _ = client_slot.set(Arc::downgrade(&client));
    Ok(client)
}

/// `options` with the server order and the credentials of `config`.
fn server_options(options: ConnectOptions, config: &NatsConfig) -> ConnectOptions {
    let options = if config.dont_randomize_servers { options.retain_servers_order() } else { options };
    with_url_credentials(options, &config.servers)
}

/// How long [`probe`] waits for a server (async-nats' default connection
/// timeout).
pub const PROBE_TIMEOUT: Duration = Duration::from_secs(5);

/// Connects to a server of `config` as [`connect`] does (the same URLs,
/// credentials and order) but once, without retrying, and waits for the
/// server's answer to a `PING`; the connection is closed after. Everything
/// takes at most `timeout`.
pub async fn probe(config: &NatsConfig, timeout: Duration) -> Result<(), NatsError> {
    let addrs = server_addrs(&config.servers)?;
    let options = server_options(ConnectOptions::new().connection_timeout(timeout), config);
    let no_answer = || NatsError(format!("no answer within {}", go_duration(timeout)));
    let round_trip = async {
        let client = options.connect(addrs).await.map_err(|e| match e.kind() {
            async_nats::ConnectErrorKind::TimedOut => no_answer(),
            _ => NatsError(e.to_string()),
        })?;
        client.flush().await.map_err(|e| NatsError(e.to_string()))
    };
    tokio::time::timeout(timeout, round_trip).await.unwrap_or_else(|_| Err(no_answer()))
}

/// How often a client that servers refuse for its credentials logs it.
const REFUSAL_LOG_INTERVAL: Duration = Duration::from_secs(60);

/// Whether a connection attempt failed with `error` because the server
/// refused the client's credentials (or their absence).
fn refused_credentials(error: &str) -> bool {
    use async_nats::ConnectErrorKind::{Authentication, AuthorizationViolation};
    [AuthorizationViolation, Authentication].iter().any(|kind| kind.to_string() == error)
}

/// The reconnect policy's events, next to [`ConnectionEvents`]: a first
/// connection that fails is logged once (until a connection is made), and a
/// client that has used up its attempts calls `gave_up`. Attempts the server
/// refuses for the client's credentials are logged at warn level, at most
/// once every [`REFUSAL_LOG_INTERVAL`] (D-217).
struct Attempts {
    log: Logger,
    connected: AtomicBool,
    failure_logged: AtomicBool,
    refusal_logged: Mutex<Option<Instant>>,
    gave_up: Mutex<Option<GaveUp>>,
}

impl Attempts {
    fn new(log: Logger, gave_up: GaveUp) -> Self {
        Self {
            log,
            connected: AtomicBool::new(false),
            failure_logged: AtomicBool::new(false),
            refusal_logged: Mutex::new(None),
            gave_up: Mutex::new(Some(gave_up)),
        }
    }

    /// Whether a refusal at `now` is to be logged: the first one, and then
    /// one every [`REFUSAL_LOG_INTERVAL`].
    fn refusal_due(&self, now: Instant) -> bool {
        let mut logged = self.refusal_logged.lock().unwrap_or_else(PoisonError::into_inner);
        let due = logged.is_none_or(|at| now.saturating_duration_since(at) >= REFUSAL_LOG_INTERVAL);
        if due {
            *logged = Some(now);
        }
        due
    }

    fn on_event(&self, event: &async_nats::Event) {
        use async_nats::{ClientError, Event};
        match event {
            Event::Connected => self.connected.store(true, Ordering::SeqCst),
            Event::ClientError(ClientError::MaxReconnects) => {
                let gave_up = self.gave_up.lock().unwrap_or_else(PoisonError::into_inner).take();
                if let Some(gave_up) = gave_up {
                    gave_up(NatsError(ATTEMPTS_EXCEEDED.to_owned()));
                }
            }
            Event::ClientError(ClientError::Other(e)) if refused_credentials(e) => {
                self.failure_logged.store(true, Ordering::SeqCst);
                if self.refusal_due(Instant::now()) {
                    log_warn!(self.log, "connection refused: the NATS server does not accept the client's credentials \
                        (those of its server URL); retrying", "error" => e.as_str());
                }
            }
            // The reconnection's attempts fail after a `connection failed` already.
            Event::ClientError(ClientError::Other(e))
                if !self.connected.load(Ordering::SeqCst) && !self.failure_logged.swap(true, Ordering::SeqCst) =>
            {
                log_warn!(self.log, "connection failed", "error" => e.as_str());
            }
            _ => {}
        }
    }
}

/// How long a reconnected client waits for the server to confirm that its
/// subscriptions are back ([`resubscribed`]).
const RESUBSCRIBED_TIMEOUT: Duration = Duration::from_secs(5);

/// Logs connection changes (upstream's nats.go handlers) and tells the
/// catch-up about them.
struct ConnectionEvents {
    log: Logger,
    servers: String,
    /// The client these events are about. Not a client itself: async-nats
    /// keeps the event handler for as long as the connection runs, and the
    /// connection runs while a client is left.
    client: Arc<OnceLock<Weak<Client>>>,
    catch_up: Option<Arc<CatchUp>>,
}

impl ConnectionEvents {
    fn client(&self) -> Option<Arc<Client>> {
        self.client.get().and_then(Weak::upgrade)
    }

    fn on_event(&self, event: &async_nats::Event, disconnected: &AtomicBool) {
        match event {
            async_nats::Event::Disconnected => {
                disconnected.store(true, Ordering::SeqCst);
                // async-nats does not say why the connection was lost (Go logs
                // the read error, e.g. `EOF`).
                log_warn!(self.log, "connection failed", "error" => "disconnected");
                if let Some(c) = &self.catch_up {
                    c.lost();
                }
            }
            // The first connection is not a reconnect (Go calls `ConnectedCB` then).
            async_nats::Event::Connected if disconnected.swap(false, Ordering::SeqCst) => {
                log_info!(self.log, "connection restored", "url" => self.connected_url());
                if let (Some(catch_up), Some(client)) = (&self.catch_up, self.client()) {
                    let catch_up = Arc::clone(catch_up);
                    // Reported late: ignored if this connection is lost first.
                    let connection = catch_up.generation();
                    runtime().spawn(async move {
                        resubscribed(&client).await;
                        catch_up.restored(connection);
                    });
                }
            }
            _ => {}
        }
    }

    /// Go `nc.ConnectedUrl()` for logs (upstream `FilteredURL`): the configured
    /// URL of the server connected to. A configured URL that may hold part of a
    /// password is redacted as in error texts first (D-093).
    fn connected_url(&self) -> String {
        let configured = configured_servers(&self.servers);
        let normalize = |(s, shown): &(&str, Option<Shown>)| match shown {
            None if !s.contains("://") => super::logged_server_url(&format!("nats://{s}")),
            _ => super::logged_server(s, shown.as_ref()),
        };
        if configured.len() == 1 {
            return normalize(&configured[0]);
        }
        match self.client() {
            Some(c) => {
                let info = c.server_info();
                super::logged_server_url(&format!("nats://{}:{}", info.host, info.port))
            }
            None => configured.first().map(normalize).unwrap_or_default(),
        }
    }
}

/// Waits (up to [`RESUBSCRIBED_TIMEOUT`]) until the server has applied the
/// subscriptions a reconnected client sent again: async-nats sends them
/// before any later command, and the server applies a connection's commands
/// in order, so a message on a subscription made now comes back after them.
/// The connection event comes before the subscriptions are sent, and this
/// subscription is made after they are. If no answer comes, the catch-up
/// reads anyway (what the history holds then), unless the connection broke
/// again meanwhile: then the next connection's catch-up reads.
async fn resubscribed(client: &Client) {
    use tokio_stream::StreamExt;

    let inbox = client.new_inbox();
    let Ok(mut probe) = client.subscribe(inbox.clone()).await else { return };
    if client.publish(inbox, Vec::new().into()).await.is_ok() {
        let _ = tokio::time::timeout(RESUBSCRIBED_TIMEOUT, probe.next()).await;
    }
    let _ = probe.unsubscribe().await;
}

/// The async-nats reconnect limit for Go's `MaxReconnects(n)`: negative is
/// unlimited (`None`); 0, "never reconnect" in Go, has no async-nats
/// equivalent and allows one attempt (deviation D-024).
pub fn max_reconnects(n: i64) -> Option<usize> {
    match n {
        n if n < 0 => None,
        0 => Some(1),
        n => Some(usize::try_from(n).unwrap_or(usize::MAX)),
    }
}

/// Upstream `utils.NextRetry(step)`: 250ms for the first retry, then a random
/// delay in [2^step, 2^(step+1)) seconds, truncated to whole seconds.
pub(crate) fn next_retry(step: u32) -> Duration {
    if step == 0 {
        return Duration::from_millis(250);
    }
    let left = 2f64.powi(step as i32);
    let mut buf = [0u8; 8];
    let r = match getrandom::fill(&mut buf) {
        Ok(()) => (u64::from_le_bytes(buf) >> 11) as f64 / (1u64 << 53) as f64,
        Err(_) => 0.5,
    };
    Duration::from_secs((left + left * r) as u64)
}

/// Received messages that may wait for their handler, per connection: a
/// message that finds the queue full is dropped.
pub const DISPATCH_QUEUE_CAPACITY: usize = 65_536;

/// Per connection, each direction has its own budget for subjects and payloads.
const QUEUE_BYTES: usize = 64 << 20;

/// A thread delivering incoming messages to synchronous handlers in arrival
/// order, through a queue of [`DISPATCH_QUEUE_CAPACITY`]: a message that
/// finds it full is dropped and counted, and the drops are logged (at the
/// 1st, 2nd, 4th, 8th, ... one). Dropping the sender (or the dispatcher)
/// stops the thread once the queue is drained.
pub struct Dispatcher<T: Send + 'static> {
    tx: tokio::sync::mpsc::Sender<(T, OwnedSemaphorePermit)>,
    bytes: Arc<Semaphore>,
    dropped: Arc<AtomicUsize>,
    log: Logger,
}

impl<T: Send + 'static> Clone for Dispatcher<T> {
    fn clone(&self) -> Self {
        Self {
            tx: self.tx.clone(),
            bytes: self.bytes.clone(),
            dropped: Arc::clone(&self.dropped),
            log: self.log.clone(),
        }
    }
}

impl<T: Send + 'static> Dispatcher<T> {
    pub fn spawn(name: &str, log: Logger, handle: impl FnMut(T) + Send + 'static) -> Self {
        Self::with_capacity(name, DISPATCH_QUEUE_CAPACITY, log, handle)
    }

    fn with_capacity(name: &str, capacity: usize, log: Logger, mut handle: impl FnMut(T) + Send + 'static) -> Self {
        // Tokio's channel takes memory as messages come, not for its capacity up front.
        let (tx, mut rx) = tokio::sync::mpsc::channel::<(T, OwnedSemaphorePermit)>(capacity);
        std::thread::Builder::new()
            .name(name.to_owned())
            .spawn(move || {
                while let Some((item, charge)) = rx.blocking_recv() {
                    drop(charge);
                    // A panicking handler must not stop delivery.
                    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| handle(item)));
                }
            })
            .expect("spawn a NATS dispatcher thread");
        Self { tx, bytes: Arc::new(Semaphore::new(QUEUE_BYTES)), dropped: Arc::new(AtomicUsize::new(0)), log }
    }

    /// Queues `item` for the handler, without waiting: a full queue drops it.
    pub fn send(&self, item: T) {
        self.send_sized(item, std::mem::size_of::<T>());
    }

    fn send_sized(&self, item: T, size: usize) {
        if let Ok(size) = u32::try_from(size)
            && let Ok(charge) = self.bytes.clone().try_acquire_many_owned(size)
            && !matches!(self.tx.try_send((item, charge)), Err(tokio::sync::mpsc::error::TrySendError::Full(_)))
        {
            return;
        }
        let dropped = self.dropped.fetch_add(1, Ordering::Relaxed) + 1;
        if dropped.is_power_of_two() {
            log_warn!(self.log, "the node is not keeping up with NATS messages; dropped messages", "dropped" => dropped);
        }
    }
}

/// A message received on a subscribed subject.
#[derive(Debug, Clone)]
pub struct Incoming {
    pub subject: String,
    pub payload: Vec<u8>,
}

/// The payload is copied: the client's is a part of the buffer it was read
/// into, with the message's headers and other messages, and would keep all of
/// it for as long as the message is queued, uncharged (D-164).
impl From<async_nats::Message> for Incoming {
    fn from(m: async_nats::Message) -> Self {
        Self { subject: m.subject.to_string(), payload: m.payload.to_vec() }
    }
}

impl Dispatcher<Incoming> {
    fn incoming(&self, item: Incoming) {
        let size = item.subject.capacity().saturating_add(item.payload.capacity());
        self.send_sized(item, size);
    }
}

/// Subscription changes and closing, applied before any queued publication.
enum Control {
    Subscribe(String, Option<mpsc::SyncSender<Result<(), NatsError>>>),
    Unsubscribe(String),
    Close(mpsc::SyncSender<()>),
}

/// How long closing waits for the connection to drain.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(2);

/// Publications that may wait for the connection before publishers are held
/// back (Go buffers about as much in the connection's writer and socket).
pub const PUBLISH_QUEUE_CAPACITY: usize = 1024;

/// The longest a publisher waits for room in the queue before the
/// publication fails (Go nats.go `DefaultFlusherTimeout`, the write deadline
/// of a stalled connection).
pub const PUBLISH_TIMEOUT: Duration = Duration::from_secs(60);

type Publication = (String, Vec<u8>, OwnedSemaphorePermit);

struct Publications {
    tx: tokio::sync::mpsc::Sender<Publication>,
    bytes: Arc<Semaphore>,
}

impl Publications {
    fn new() -> (Self, tokio::sync::mpsc::Receiver<Publication>) {
        let (tx, rx) = tokio::sync::mpsc::channel(PUBLISH_QUEUE_CAPACITY);
        (Self { tx, bytes: Arc::new(Semaphore::new(QUEUE_BYTES)) }, rx)
    }

    /// The byte and message limits share one timeout. The permit travels
    /// with the publication so a failed send or aborted actor releases it.
    fn send(&self, subject: &str, payload: Vec<u8>, timeout: Duration) -> Result<(), NatsError> {
        let size = subject.len().saturating_add(payload.capacity());
        if size > QUEUE_BYTES {
            return Err(NatsError("nats: publication exceeds the queue byte limit".into()));
        }
        let started = Instant::now();
        let charge = match self.bytes.clone().try_acquire_many_owned(size as u32) {
            Ok(charge) => charge,
            Err(_) => {
                let bytes = self.bytes.clone();
                block_on(async move {
                    tokio::time::timeout(
                        timeout.saturating_sub(started.elapsed()),
                        bytes.acquire_many_owned(size as u32),
                    )
                    .await
                    .map_err(|_| NatsError("nats: timeout".into()))?
                    .map_err(|_| NatsError("nats: connection closed".into()))
                })?
            }
        };
        let item = (subject.to_owned(), payload, charge);
        backpressure::send_blocking(&self.tx, item, runtime(), Some(timeout.saturating_sub(started.elapsed()))).map_err(
            |e| match e {
                backpressure::SendError::Closed => NatsError("nats: connection closed".into()),
                backpressure::SendError::TimedOut => NatsError("nats: timeout".into()),
            },
        )
    }
}

/// A core NATS connection for pub/sub with a synchronous API (Go `*nats.Conn`
/// as used by the pub/sub subscriber and the legacy broadcaster).
///
/// Publications go through a bounded queue in call order: a publisher that
/// finds it full waits (up to [`PUBLISH_TIMEOUT`]), as Go's `Publish` blocks
/// on a stalled connection. Subscribe and unsubscribe return at once and are
/// applied in call order by the same actor task, ahead of queued
/// publications; a stalled connection delays them as it delays publications
/// (see the module documentation). Incoming messages of all subscriptions go
/// to one handler, called from a dedicated thread in arrival order.
pub struct Connection {
    publications: Publications,
    control: tokio::sync::mpsc::UnboundedSender<Control>,
    /// The actor task, aborted when it does not finish closing in time.
    actor: tokio::task::AbortHandle,
}

impl Connection {
    /// Connects (retrying in the background, see [`connect`]; `gave_up` is
    /// called if the client runs out of reconnect attempts) and starts the
    /// actor and the dispatcher thread named `name`.
    pub fn open(
        config: &NatsConfig,
        name: &str,
        log: Logger,
        on_message: impl FnMut(Incoming) + Send + 'static,
        gave_up: impl FnOnce(NatsError) + Send + 'static,
    ) -> Result<Self, NatsError> {
        Self::open_with(config, name, log, on_message, None, Box::new(gave_up))
    }

    /// [`Connection::open`], telling `catch_up` when the connection is lost
    /// and when a new one has its subscriptions back (D-146).
    pub fn open_watched(
        config: &NatsConfig,
        name: &str,
        log: Logger,
        on_message: impl FnMut(Incoming) + Send + 'static,
        catch_up: &Arc<CatchUp>,
        gave_up: impl FnOnce(NatsError) + Send + 'static,
    ) -> Result<Self, NatsError> {
        Self::open_with(config, name, log, on_message, Some(Arc::clone(catch_up)), Box::new(gave_up))
    }

    fn open_with(
        config: &NatsConfig,
        name: &str,
        log: Logger,
        on_message: impl FnMut(Incoming) + Send + 'static,
        catch_up: Option<Arc<CatchUp>>,
        gave_up: GaveUp,
    ) -> Result<Self, NatsError> {
        let config = config.clone();
        let conn_log = log.clone();
        let client = block_on(async move { connect_watched(&config, conn_log, catch_up, gave_up).await })?;
        let dispatcher = Dispatcher::spawn(name, log.clone(), on_message);
        let (publications, publications_rx) = Publications::new();
        let (control, control_rx) = tokio::sync::mpsc::unbounded_channel();
        let actor = runtime().spawn(run_connection(client, control_rx, publications_rx, dispatcher, log));
        Ok(Self { publications, control, actor: actor.abort_handle() })
    }

    /// Queues a publication, waiting while the queue is full (up to
    /// [`PUBLISH_TIMEOUT`], after which it fails like Go's write deadline).
    /// A publication larger than the byte budget fails immediately.
    pub fn publish(&self, subject: &str, payload: Vec<u8>) -> Result<(), NatsError> {
        self.publications.send(subject, payload, PUBLISH_TIMEOUT)
    }

    /// Subscribes to `subject` (no-op when already subscribed).
    pub fn subscribe(&self, subject: &str) {
        let _ = self.control.send(Control::Subscribe(subject.to_owned(), None));
    }

    /// Subscribes and waits for the subscription to be registered with the
    /// client, reporting failures.
    pub fn subscribe_sync(&self, subject: &str) -> Result<(), NatsError> {
        let (tx, rx) = mpsc::sync_channel(1);
        self.control
            .send(Control::Subscribe(subject.to_owned(), Some(tx)))
            .map_err(|_| NatsError("nats: connection closed".into()))?;
        blocking::wait(move || rx.recv()).unwrap_or_else(|_| Err(NatsError("nats: connection closed".into())))
    }

    pub fn unsubscribe(&self, subject: &str) {
        let _ = self.control.send(Control::Unsubscribe(subject.to_owned()));
    }

    /// Drops all subscriptions and closes the connection, waiting (bounded) for
    /// queued publications to be flushed. An actor that has not closed by
    /// then (it waits for a stalled client) is aborted, which lets the client,
    /// the subscriptions' tasks and the dispatcher thread go.
    pub fn close(&self) {
        self.close_within(Duration::MAX);
    }

    /// Closes within the remaining shutdown budget, aborting a stalled actor.
    pub fn close_within(&self, remaining: Duration) {
        let timeout = remaining.min(DRAIN_TIMEOUT * 2 + Duration::from_secs(1));
        let (tx, rx) = mpsc::sync_channel(1);
        if self.control.send(Control::Close(tx)).is_ok() && blocking::wait(move || rx.recv_timeout(timeout)).is_err() {
            self.actor.abort();
        }
    }
}

/// One subscription's reader task: forwards messages to the dispatcher until
/// told to stop, then unsubscribes and acknowledges. Dropped (with the actor),
/// it aborts the task.
struct SubscriptionTask {
    /// Taken when the task is told to stop.
    stop: Option<tokio::sync::oneshot::Sender<tokio::sync::oneshot::Sender<()>>>,
    reader: tokio::task::AbortHandle,
}

impl Drop for SubscriptionTask {
    fn drop(&mut self) {
        self.reader.abort();
    }
}

async fn run_connection(
    client: Arc<Client>,
    mut control: tokio::sync::mpsc::UnboundedReceiver<Control>,
    mut publications: tokio::sync::mpsc::Receiver<Publication>,
    dispatcher: Dispatcher<Incoming>,
    log: Logger,
) {
    let mut subscriptions: std::collections::HashMap<String, SubscriptionTask> = std::collections::HashMap::new();
    loop {
        tokio::select! {
            biased;
            cmd = control.recv() => match cmd {
                None => return,
                Some(Control::Subscribe(subject, reply)) => {
                    let result = subscribe(&client, &mut subscriptions, &subject, &dispatcher).await;
                    match (reply, result) {
                        (Some(r), result) => {
                            let _ = r.send(result);
                        }
                        (None, Err(e)) => log_error!(log, "failed to subscribe", "stream" => subject, "error" => e.0),
                        (None, Ok(())) => {}
                    }
                }
                Some(Control::Unsubscribe(subject)) => {
                    if let Some(task) = subscriptions.remove(&subject) {
                        stop_subscription(task).await;
                    }
                }
                Some(Control::Close(done)) => {
                    for (_, task) in subscriptions.drain() {
                        stop_subscription(task).await;
                    }
                    // Publications queued before closing still go out (Go
                    // flushes the connection's buffer when closing).
                    let _ = tokio::time::timeout(DRAIN_TIMEOUT, async {
                        while let Ok((subject, payload, _charge)) = publications.try_recv() {
                            let _ = client.publish(subject, payload.into()).await;
                        }
                    })
                    .await;
                    let _ = tokio::time::timeout(DRAIN_TIMEOUT, client.drain()).await;
                    let _ = done.send(());
                    return;
                }
            },
            p = publications.recv() => match p {
                None => return,
                Some((subject, payload, _charge)) => {
                    // A publication the client refuses (larger than the server takes, say).
                    if let Err(e) = client.publish(subject, payload.into()).await {
                        log_error!(log, "failed to publish message", "error" => e.to_string());
                    }
                }
            },
        }
    }
}

async fn subscribe(
    client: &async_nats::Client,
    subscriptions: &mut std::collections::HashMap<String, SubscriptionTask>,
    subject: &str,
    dispatcher: &Dispatcher<Incoming>,
) -> Result<(), NatsError> {
    use tokio_stream::StreamExt;

    if subscriptions.contains_key(subject) {
        return Ok(());
    }
    let mut sub = client.subscribe(subject.to_owned()).await.map_err(|e| NatsError(e.to_string()))?;
    let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<tokio::sync::oneshot::Sender<()>>();
    let d = dispatcher.clone();
    let reader = tokio::spawn(async move {
        loop {
            tokio::select! {
                msg = sub.next() => match msg {
                    Some(m) => d.incoming(m.into()),
                    None => return,
                },
                ack = &mut stop_rx => {
                    let _ = sub.unsubscribe().await;
                    if let Ok(ack) = ack {
                        let _ = ack.send(());
                    }
                    return;
                }
            }
        }
    });
    subscriptions.insert(subject.to_owned(), SubscriptionTask { stop: Some(stop_tx), reader: reader.abort_handle() });
    Ok(())
}

/// Stops a reader task and waits until its UNSUB is queued, so that later
/// publications are not delivered to it (Go unsubscribes synchronously).
async fn stop_subscription(mut task: SubscriptionTask) {
    let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
    if task.stop.take().is_some_and(|stop| stop.send(ack_tx).is_ok()) {
        let _ = ack_rx.await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Pins D-217: attempts that servers refuse for the client's credentials
    /// are told apart from other failures, and logged at most once a minute.
    #[test]
    fn refusals_for_credentials_are_logged_once_a_minute() {
        assert!(refused_credentials("authorization violation"));
        assert!(refused_credentials("failed signing nonce"));
        assert!(!refused_credentials("IO error"));
        let attempts = Attempts::new(Logger::root(), Box::new(|_| {}));
        let now = Instant::now();
        assert!(attempts.refusal_due(now), "the first one");
        assert!(!attempts.refusal_due(now + Duration::from_secs(59)));
        assert!(attempts.refusal_due(now + REFUSAL_LOG_INTERVAL));
        assert!(!attempts.refusal_due(now + REFUSAL_LOG_INTERVAL + Duration::from_secs(1)));

        // Two refusals in a row: one warning.
        crate::logger::captured::install();
        let attempts = Attempts::new(Logger::root().with("test", "two-refusals"), Box::new(|_| {}));
        let refused = async_nats::Event::ClientError(async_nats::ClientError::Other("authorization violation".into()));
        attempts.on_event(&refused);
        attempts.on_event(&refused);
        let logged = crate::logger::captured::records(|r| r.attrs.first().is_some_and(|a| a == "test=two-refusals"));
        assert_eq!(1, logged.len(), "{logged:?}");
        assert_eq!(crate::logger::Level::Warn, logged[0].level);
        assert!(logged[0].msg.starts_with("connection refused"), "{logged:?}");
    }

    /// A client presents the credentials of the first server URL that has
    /// any: a token, or a user and a password, escapes decoded.
    #[test]
    fn credentials_come_from_the_first_server_url_with_any() {
        assert_eq!(None, url_credentials("nats://127.0.0.1:4222, nats://127.0.0.1:4223"));
        assert_eq!(
            Some(Credentials::Token("s3cr3t".into())),
            url_credentials("nats://127.0.0.1:4222, nats://s3cr3t@127.0.0.1:4223, nats://other@127.0.0.1:4224")
        );
        assert_eq!(
            Some(Credentials::UserPassword("al ice".into(), "p@ss:w".into())),
            url_credentials("nats://al%20ice:p%40ss%3Aw@127.0.0.1:4222")
        );
    }

    /// A client reads its credentials as it reads its server URLs: a URL
    /// without a scheme as a `nats://` one, and any character the URL takes
    /// in them (escapes decoded). Credentials that cannot be read stop the
    /// start, with an error that names no part of them; an empty user with
    /// no password is none. Before, credentials in a URL without a scheme,
    /// or with such a character, were not sent, and an empty one hid the
    /// credentials of a later URL.
    #[test]
    fn credentials_are_read_as_the_server_urls_are() {
        let token = |t: &str| Some(Credentials::Token(t.into()));
        for (servers, want) in [
            ("tok@h1:4222", token("tok")),
            ("alice:pa%40ss@127.0.0.1:4222", Some(Credentials::UserPassword("alice".into(), "pa@ss".into()))),
            ("nats://to^ken@h1:4222", token("to^ken")),
            ("nats://to{k}en@h1:4222", token("to{k}en")),
            ("nats://t\u{e9}k@h1:4222", token("t\u{e9}k")),
            ("nats://t%C3%A9k@h1:4222", token("t\u{e9}k")),
            ("nats://@h1:4222, nats://s3cr3t@h2:4222", token("s3cr3t")),
            ("nats://@h1:4222", None),
            ("nats://alice:@h1:4222", Some(Credentials::UserPassword("alice".into(), String::new()))),
            ("alice:@h1:4222", Some(Credentials::UserPassword("alice".into(), String::new()))),
        ] {
            assert_eq!(want, url_credentials(servers), "{servers}");
            let addrs = server_addrs(servers).unwrap_or_else(|e| panic!("{servers}: {e}"));
            assert!(addrs.iter().all(|a| !a.has_user_pass() && a.password().is_none()), "{servers}: {addrs:?}");
        }
        // A tab or a line break, which the URL parser drops, cannot be read either.
        for servers in [
            "nats://Qx7m%zzZp9@h1:4222",
            "nats://alice:Qx7m%FFZp9@h1:4222",
            "Qx7m%zz@h1:4222",
            "nats://Qx7m\tZp9@h1:4222",
            "nats://alice:Qx7m\nZp9@h1:4222",
            "nats://Qx7m\rZp9@h1:4222",
        ] {
            let err = server_addrs(servers).expect_err(servers).to_string();
            assert!(err.contains("invalid credentials in server URL") && err.contains("h1:4222"), "{servers}: {err}");
            assert!(!err.contains("Qx7m") && !err.contains("Zp9"), "{servers}: {err}");
        }
    }

    /// A URL whose host a tab hid (the URL parser drops it) is an error,
    /// not a panic.
    #[test]
    fn a_url_without_a_host_after_a_tab_is_an_error() {
        let err = server_addrs("nats://\t/x").expect_err("no host").to_string();
        assert!(err.starts_with("nats: invalid server URL"), "{err}");
    }

    #[test]
    fn server_addrs_split_on_commas() {
        let addrs = server_addrs("nats://a:4222, nats://b:4223").unwrap();
        assert_eq!(2, addrs.len());
        assert!(server_addrs("nats://a:4222,::bad::").is_err());
    }

    /// A server list without a URL (empty, or blanks and commas only)
    /// connects to the default server, as nats.go does. Before, the client
    /// got no server to try and its connection attempts spun on a runtime
    /// thread without end.
    #[test]
    fn a_list_without_a_url_connects_to_the_default_server() {
        for servers in ["", " ", " , ", ",,"] {
            let addrs = server_addrs(servers).unwrap_or_else(|e| panic!("{servers:?}: {e}"));
            let [addr] = &addrs[..] else { panic!("{servers:?}: {addrs:?}") };
            assert_eq!(("127.0.0.1", 4222), (addr.host(), addr.port()), "{servers:?}");
        }
    }

    /// A URL without a host names this machine, as an empty host does for a
    /// TCP dial in Go: the client connects to the loopback address. Before,
    /// the URL was refused ("empty host"), so `--enats_addr=nats://:4222` with
    /// NATS pub/sub, broadcasts or the NATS broker stopped Cabby at startup.
    #[test]
    fn a_url_without_a_host_connects_to_this_machine() {
        for (servers, port) in [
            ("nats://:4223", 4223),
            (":4223", 4223),
            ("nats://user:pass@:4223", 4223),
            ("nats://:4223/", 4223),
            ("nats://", 4222),
        ] {
            let addrs = server_addrs(servers).unwrap_or_else(|e| panic!("{servers}: {e}"));
            let [addr] = &addrs[..] else { panic!("{servers}: {addrs:?}") };
            assert_eq!(("127.0.0.1", port), (addr.host(), addr.port()), "{servers}");
        }
        let addrs = server_addrs("nats://user:pass@:4223").unwrap();
        assert!(!addrs[0].has_user_pass(), "the credentials go through the options");
        assert_eq!(None, addrs[0].password());
        let addrs = server_addrs("nats://a:4222, nats://:4223").unwrap();
        assert_eq!(vec!["a", "127.0.0.1"], addrs.iter().map(ServerAddr::host).collect::<Vec<_>>());
    }

    /// Pins D-080: errors leave out the user and password, wherever the URL is
    /// cut. A URL that may hold part of a password is shown as logs show it,
    /// without the reason, which may quote part of it (D-093).
    #[test]
    fn deviation_d080_errors_leave_out_credentials() {
        let invalid_port = "NATS server URL is invalid: invalid port number";
        for (servers, url, reason) in [
            ("nats://u:s3cret@host:bad", "nats://host:bad", Some(invalid_port)),
            ("nats://u:s3cret/ZQX@host:4222", "nats://host:4222", None),
            ("nats://u:s3cret#ZQX@host:4222", "nats://host:4222", None),
            ("u:s3cret?ZQX@host:4222", "host:4222", None),
            ("nats://ok:4222, nats://u:s3cret,ZQX@host:4222", "***", None),
            ("bogus://h:4222", "bogus://h:4222", Some("invalid scheme for NATS server URL: bogus")),
            // With an `@`, a scheme NATS does not use may be part of a password.
            ("bogus://u:s3cret@h:4222", "h:4222", None),
            ("Qx7m://s3cret@h:4222", "h:4222", None),
        ] {
            let err = server_addrs(servers).unwrap_err().to_string();
            let want = format!("nats: invalid server URL {url:?}");
            assert_eq!(reason.map_or_else(|| want.clone(), |r| format!("{want}: {r}")), err, "{servers}");
            assert!(!err.contains("s3cret") && !err.contains("ZQX"), "{servers}: {err}");
        }
    }

    /// Pins D-093: a URL that may hold part of a password (a comma in it made a
    /// port of its start) shows its scheme only, then `***`, in errors and
    /// logs; the URLs after the first of such URLs in a row show `***` only
    /// (they may start with part of the password).
    #[test]
    fn deviation_d093_a_comma_in_a_password_leaves_no_part_of_it() {
        let err = server_addrs("nats://ok:4222, bogus://u:4821,s3cret@host:4222").unwrap_err().to_string();
        assert_eq!(r#"nats: invalid server URL "***""#, err);
        let err = server_addrs("nats://alice:,Qx7m,Zp9L://wK4j,@host:4222").unwrap_err().to_string();
        assert_eq!(r#"nats: invalid server URL "***""#, err);

        // A later server with an `@` and no scheme may end a password with an
        // `@` and a comma in it: all before it is hidden.
        let servers = "nats://u:4821,s3cret@host:4222, nats://u:4821#s3cret@other:4222, u:s3cret@third:4222";
        let config = NatsConfig { servers: servers.to_owned(), ..NatsConfig::new() };
        assert_eq!("nats://***, ***, ***, third:4222", config.filtered_servers());
        let config = NatsConfig { servers: "nats://u:48@21,s3cret@host:4222".to_owned(), ..NatsConfig::new() };
        assert_eq!("nats://***, host:4222", config.filtered_servers());
        // So does one whose scheme is not a NATS one.
        let config =
            NatsConfig { servers: "nats://alice:Qx7m@Zp9L,ab://wK4j@host:4222".to_owned(), ..NatsConfig::new() };
        assert_eq!("nats://***, host:4222", config.filtered_servers());

        let events = |servers: &str| ConnectionEvents {
            log: Logger::root(),
            servers: servers.to_owned(),
            client: Arc::default(),
            catch_up: None,
        };
        assert_eq!("nats://other:4222", events("nats://u:4821#s3cret@other:4222").connected_url());
        assert_eq!("nats://***", events("nats://u:4821,s3cret@host:4222").connected_url());
        assert_eq!("nats://***:s***t@host:4222", events("nats://u:s3cret@host:4222").connected_url());
        assert_eq!("nats://host:4222", events("host:4222").connected_url());
        // With an `@`, a scheme NATS does not use may be part of a password.
        assert_eq!("host:4222", events("Qx7m://s3cret@host:4222").connected_url());
    }

    /// Pins D-093: nats.go reads nothing after a server's host, so an `@` there
    /// may end a password with a `/`, `?` or `#` in it: the server is shown
    /// from its last `@`. Servers that may share credentials are hidden as one
    /// password with an `@` and a comma would be, unless each has a scheme.
    #[test]
    fn deviation_d093_an_at_after_the_host_or_without_a_scheme_hides_the_server() {
        let filtered =
            |servers: &str| NatsConfig { servers: servers.to_owned(), ..NatsConfig::new() }.filtered_servers();
        assert_eq!("nats://host:4222", filtered("nats://alice:Qx7m@Zp9L/wK4j@host:4222"));
        assert_eq!("nats://host:4222", filtered("nats://alice:Qx7m@Zp9L?wK4j@host:4222"));
        assert_eq!("***, h2:4222", filtered("tok@h1:4222,tok@h2:4222"));
        assert_eq!(
            "nats://***:***@h1:4222, nats://***:***@h2:4222",
            filtered("nats://u:tok@h1:4222,nats://u:tok@h2:4222")
        );
    }

    #[test]
    fn deviation_d024_zero_max_reconnects_allows_one_attempt() {
        assert_eq!(None, max_reconnects(-1));
        assert_eq!(Some(1), max_reconnects(0));
        assert_eq!(Some(5), max_reconnects(5));
    }

    /// Pins D-151: a client that loses NATS keeps trying to
    /// reconnect unless `max_reconnect_attempts` sets a limit (it gave up after
    /// 5 attempts, about 10 s, and stayed closed). An adapter's own NATS
    /// section in a configuration file is decoded over `NatsConfig::default`,
    /// which has the same values.
    #[test]
    fn by_default_a_lost_connection_is_retried_without_limit() {
        assert_eq!(None, max_reconnects(NatsConfig::new().max_reconnect_attempts));
        assert_eq!(NatsConfig::new(), NatsConfig::default());
    }

    /// The first attempt after a disconnect is immediate; then the wait backs
    /// off from 250 ms to at most 30 s, however many attempts follow.
    #[test]
    fn reconnect_delays_back_off_to_a_bound() {
        assert_eq!(Duration::ZERO, reconnect_delay(1));
        assert_eq!(Duration::from_millis(250), reconnect_delay(2));
        for (attempt, secs) in [(3, 2..4), (4, 4..8), (5, 8..16), (6, 16..31)] {
            let delay = reconnect_delay(attempt).as_secs();
            assert!(secs.contains(&delay), "attempt {attempt}: {delay}s");
        }
        for attempt in [7, 100, usize::MAX] {
            assert_eq!(MAX_RECONNECT_WAIT, reconnect_delay(attempt), "attempt {attempt}");
        }
    }

    /// A client that runs out of reconnect attempts (2 here, with nothing
    /// listening) reports it once, with the error the server exits with.
    #[test]
    fn a_client_out_of_attempts_reports_it_once() {
        let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let config =
            NatsConfig { servers: format!("nats://127.0.0.1:{port}"), max_reconnect_attempts: 2, ..NatsConfig::new() };
        let (tx, rx) = mpsc::channel();
        let gave_up = move |e| {
            let _ = tx.send(e);
        };
        let client = block_on(async move { connect(&config, Logger::root(), gave_up).await }).unwrap();

        assert_eq!(Ok(NatsError(ATTEMPTS_EXCEEDED.to_owned())), rx.recv_timeout(Duration::from_secs(10)));
        assert!(rx.recv_timeout(Duration::from_millis(300)).is_err(), "reported once");
        drop(client);
    }

    #[test]
    fn next_retry_ranges() {
        assert_eq!(Duration::from_millis(250), next_retry(0));
        for step in 1..5 {
            let d = next_retry(step).as_secs();
            assert!((1 << step..1 << (step + 1)).contains(&d), "{step}: {d}");
        }
    }

    /// While the handler is busy, received messages wait in a queue of
    /// bounded size: the ones that find it full are dropped and counted, the
    /// queued ones are handled in order. The queue used to grow without
    /// bound behind a slow handler.
    #[test]
    fn a_dispatcher_drops_messages_past_its_capacity() {
        let (started_tx, started) = mpsc::channel();
        let (release, released) = mpsc::channel::<()>();
        let (handled_tx, handled) = mpsc::channel();
        let dispatcher = Dispatcher::with_capacity("cabby-test-dispatch", 4, Logger::root(), move |n: u32| {
            if n == 0 {
                let _ = started_tx.send(());
                let _ = released.recv();
            }
            let _ = handled_tx.send(n);
        });
        dispatcher.send(0);
        started.recv_timeout(Duration::from_secs(10)).expect("the handler takes the first message");

        for n in 1..=10 {
            dispatcher.clone().send(n);
        }
        let dropped = dispatcher.dropped.load(Ordering::Relaxed);
        release.send(()).unwrap();
        drop(dispatcher);

        assert_eq!(vec![0, 1, 2, 3, 4], handled.iter().collect::<Vec<_>>());
        assert_eq!(6, dropped);
    }

    #[test]
    fn a_busy_dispatcher_drops_and_counts_messages_over_its_byte_limit() {
        let (started_tx, started) = mpsc::channel();
        let (release, wait) = mpsc::channel();
        let (handled_tx, handled) = mpsc::channel();
        let dispatcher = Dispatcher::spawn("cabby-test-bytes", Logger::root(), move |msg: Incoming| {
            if msg.payload.is_empty() {
                started_tx.send(()).unwrap();
                wait.recv().unwrap();
            }
            handled_tx.send(msg.payload.len()).unwrap();
        });
        let message = |len| Incoming { subject: "s".into(), payload: vec![0; len] };
        dispatcher.incoming(message(0));
        started.recv_timeout(Duration::from_secs(5)).unwrap();
        let len = 512 << 10;
        let _reserved = dispatcher.bytes.try_acquire_many((QUEUE_BYTES - len - 1) as u32).unwrap();
        dispatcher.incoming(message(len));
        dispatcher.clone().incoming(message(len));
        assert_eq!(1, dispatcher.dropped.load(Ordering::Relaxed));
        assert_eq!(0, dispatcher.bytes.available_permits());
        release.send(()).unwrap();
        assert_eq!(0, handled.recv_timeout(Duration::from_secs(5)).unwrap());
        assert_eq!(len, handled.recv_timeout(Duration::from_secs(5)).unwrap());
        assert_eq!(len + 1, dispatcher.bytes.available_permits());
    }

    /// D-164: a queued message holds the bytes it is charged for, and no part
    /// of the buffer it was read into: here one byte each out of 900 KiB,
    /// which the queue would hold for 864 B of its budget.
    #[test]
    fn deviation_d164_queued_messages_do_not_hold_the_buffers_they_were_read_into() {
        /// A read buffer, and what shows whether it is still held.
        struct Buffer(Vec<u8>, #[expect(dead_code, reason = "held for its count")] Arc<()>);
        impl AsRef<[u8]> for Buffer {
            fn as_ref(&self) -> &[u8] {
                &self.0
            }
        }
        let (started_tx, started) = mpsc::channel();
        let (release, wait) = mpsc::channel::<()>();
        let (handled_tx, handled) = mpsc::channel();
        let dispatcher = Dispatcher::spawn("cabby-test-buffers", Logger::root(), move |msg: Incoming| {
            if msg.payload.is_empty() {
                started_tx.send(()).unwrap();
                wait.recv().unwrap();
            }
            handled_tx.send(msg).unwrap();
        });
        dispatcher.incoming(Incoming { subject: "s".into(), payload: Vec::new() });
        started.recv_timeout(Duration::from_secs(5)).unwrap();

        let held = Arc::new(());
        for _ in 0..96 {
            let read = bytes::Bytes::from_owner(Buffer(vec![b'x'; 900 << 10], Arc::clone(&held)));
            let message = async_nats::Message {
                subject: "subject".into(),
                reply: None,
                payload: read.slice(100..101),
                headers: None,
                status: None,
                description: None,
                length: read.len(),
            };
            drop(read);
            dispatcher.incoming(message.into());
        }
        assert_eq!(1, Arc::strong_count(&held), "read buffers held by the queue");
        let charged = QUEUE_BYTES - dispatcher.bytes.available_permits();
        assert_eq!(0, dispatcher.dropped.load(Ordering::Relaxed));
        release.send(()).unwrap();
        let messages: Vec<Incoming> =
            (0..97).map(|_| handled.recv_timeout(Duration::from_secs(5)).unwrap()).skip(1).collect();
        assert!(messages.iter().all(|msg| msg.subject == "subject" && msg.payload == b"x"));
        let queued: usize = messages.iter().map(|msg| msg.subject.capacity() + msg.payload.capacity()).sum();
        assert_eq!(queued, charged, "all that the queue held is charged");
    }

    #[test]
    fn queued_publications_hold_bytes_until_sent_or_discarded() {
        let (queue, mut rx) = Publications::new();
        let len = 512 << 10;
        let _reserved = queue.bytes.try_acquire_many((QUEUE_BYTES - len - 1) as u32).unwrap();
        let send = || queue.send("s", vec![0; len], Duration::from_millis(10));
        send().unwrap();
        assert_eq!(0, queue.bytes.available_permits());
        assert_eq!("nats: timeout", send().unwrap_err().0);
        assert_eq!(1, rx.len());
        drop(rx.try_recv().unwrap());
        send().unwrap();
        drop(rx);
        assert_eq!(len + 1, queue.bytes.available_permits());
        assert_eq!("nats: connection closed", send().unwrap_err().0);
        assert_eq!(len + 1, queue.bytes.available_permits());
    }

    /// Closing a connection whose actor waits for the NATS client (here a
    /// client that never connects, with its command queue full) lets go of
    /// the connection's task and its dispatcher thread once the close's wait
    /// is over. They used to stay for as long as the client waited.
    #[test]
    fn closing_a_stalled_connection_lets_its_task_and_thread_go() {
        let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let config = NatsConfig { servers: format!("nats://127.0.0.1:{port}"), ..NatsConfig::new() };
        let handler = Arc::new(());
        let held = Arc::downgrade(&handler);
        let on_message = move |_: Incoming| {
            let _ = &handler;
        };
        let conn = Connection::open(&config, "cabby-test-stalled", Logger::root(), on_message, |_| {}).unwrap();
        // More than the client queues while it is not connected (2048): the
        // actor hands them over, then waits for room there.
        for _ in 0..2100 {
            conn.publish("s", Vec::new()).unwrap();
        }
        std::thread::sleep(Duration::from_millis(500));
        conn.close();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while held.strong_count() > 0 && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(0, held.strong_count(), "the dispatcher thread still holds the handler");
    }

    /// A stand-in NATS server for one client: it greets the client and
    /// answers its pings. The first channel gets a message once the client
    /// has connected, the second once the client has closed the connection
    /// (nothing if it stays open for 30 s).
    fn one_client_server() -> (u16, mpsc::Receiver<()>, mpsc::Receiver<()>) {
        use std::io::{BufRead, Write};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let (connected_tx, connected) = mpsc::channel();
        let (closed_tx, closed) = mpsc::channel();
        std::thread::spawn(move || {
            let Ok((stream, _)) = listener.accept() else { return };
            let _ = stream.set_read_timeout(Some(Duration::from_secs(30)));
            let mut writer = stream.try_clone().unwrap();
            let info = format!(r#"INFO {{"server_id":"test","host":"127.0.0.1","port":{port},"max_payload":1048576}}"#);
            let _ = writer.write_all(format!("{info}\r\n").as_bytes());
            let mut reader = std::io::BufReader::new(stream);
            let mut line = String::new();
            loop {
                line.clear();
                match reader.read_line(&mut line) {
                    Ok(0) => break,
                    Ok(_) if line.starts_with("PING") => {
                        let _ = writer.write_all(b"PONG\r\n");
                        let _ = connected_tx.send(());
                    }
                    Ok(_) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => break,
                    Err(_) => return,
                }
            }
            let _ = closed_tx.send(());
        });
        (port, connected, closed)
    }

    /// A probe connects once and closes its connection after the server's
    /// `PONG`; a closed port fails it at once, without retrying.
    #[test]
    fn a_probe_connects_once_and_closes() {
        let (port, connected, closed) = one_client_server();
        let config = NatsConfig { servers: format!("nats://127.0.0.1:{port}"), ..NatsConfig::new() };
        assert_eq!(Ok(()), block_on(async move { probe(&config, PROBE_TIMEOUT).await }));
        connected.recv_timeout(Duration::from_secs(1)).expect("the probe got its PONG");
        assert_eq!(Ok(()), closed.recv_timeout(Duration::from_secs(5)), "the connection is closed");

        let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let config = NatsConfig { servers: format!("nats://127.0.0.1:{port}"), ..NatsConfig::new() };
        let started = Instant::now();
        assert!(block_on(async move { probe(&config, PROBE_TIMEOUT).await }).is_err());
        assert!(started.elapsed() < Duration::from_secs(1), "{:?}", started.elapsed());
    }

    /// Dropping the last handle of a connected client, without draining it,
    /// closes its connection: the client's tasks end. They used to stay,
    /// connected, for as long as the process ran (the client's own event
    /// handler held the client), as did those of a connection whose close
    /// had to give up waiting.
    #[test]
    fn dropping_a_client_closes_its_connection() {
        let (port, connected, closed) = one_client_server();
        let config = NatsConfig { servers: format!("nats://127.0.0.1:{port}"), ..NatsConfig::new() };
        let client = block_on(async move { connect(&config, Logger::root(), |_| {}).await }).unwrap();
        connected.recv_timeout(Duration::from_secs(10)).expect("the client connects");
        drop(client);
        assert_eq!(Ok(()), closed.recv_timeout(Duration::from_secs(5)), "the connection is closed");

        let (port, connected, closed) = one_client_server();
        let config = NatsConfig { servers: format!("nats://127.0.0.1:{port}"), ..NatsConfig::new() };
        let conn = Connection::open(&config, "cabby-test-dropped", Logger::root(), |_| {}, |_| {}).unwrap();
        connected.recv_timeout(Duration::from_secs(10)).expect("the connection is made");
        drop(conn);
        assert_eq!(Ok(()), closed.recv_timeout(Duration::from_secs(5)), "the connection is closed");
    }

    #[test]
    fn block_on_works_inside_other_runtimes() {
        assert_eq!(2, block_on(async { 1 + 1 }));
        let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
        assert_eq!(3, rt.block_on(async { block_on(async { 3 }) }));
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap();
        assert_eq!(4, rt.block_on(async { tokio::spawn(async { block_on(async { 4 }) }).await.unwrap() }));
    }
}
