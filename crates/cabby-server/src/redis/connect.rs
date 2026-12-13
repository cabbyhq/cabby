//! Connecting to Redis: what a [`super::RedisConfig`] resolves to, the runtime
//! Redis background work runs on, and connection builders (single instance,
//! sentinel-managed master, cluster) on top of the `redis` crate.
//!
//! A sentinel-managed master is found by asking the Sentinel nodes here, and
//! a master over TLS is reached with Cabby's own TLS settings (D-138): its
//! certificate is accepted for the address the Sentinel gives or for the host
//! of the first Sentinel address, and the client certificate is presented
//! whether verification is on or off.
//!
//! The `redis` crate's cluster client checks every node's certificate itself
//! (against the host in the URL for the nodes given there, against the address
//! a node announces for the others), but a node it cannot reach ends in a
//! timeout or `ClusterConnectionNotFound`. With verification on, Cabby checks
//! the certificates of the cluster's masters once more with the same rule
//! when a cluster connection is made and when a command is slow, so that a
//! refused certificate is reported with the node it belongs to (D-138): it
//! fails the first connection, and is logged once afterwards.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use redis::aio::{AsyncPushSender, ConnectionLike, MultiplexedConnection};
use redis::cluster::ClusterClientBuilder;
use redis::cluster_async::ClusterConnection;
use redis::cluster_routing::RoutingInfo;
use redis::io::tcp::{TcpSettings, socket2};
use redis::{
    AsyncConnectionConfig, Client, ClientTlsConfig, Cmd, ConnectionAddr, ConnectionInfo, ErrorKind, IntoConnectionInfo,
    Pipeline, ProtocolVersion, RedisConnectionInfo, RedisError, RedisFuture, RedisResult, TlsCertificates, TlsMode,
    Value,
};
use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{CertificateError, ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme};
use tokio::runtime::Runtime;

/// The runtime Redis background tasks run on. It is separate from the caller's
/// runtime so that the synchronous adapter interfaces (`start`, `shutdown`,
/// `subscribe`, ...) can be called from anywhere, including from inside another
/// Tokio runtime, and may wait for background work without deadlocking it.
pub(crate) fn runtime() -> &'static Runtime {
    static RT: OnceLock<Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("cabby-redis")
            .enable_all()
            .build()
            .expect("building the Redis runtime")
    })
}

/// Runs `fut` on the Redis runtime and waits (synchronously) up to `timeout`
/// for its result; `None` if it did not finish in time. Safe to call from any
/// thread; a worker of a multi-threaded Tokio runtime tells it first
/// (`block_in_place`).
pub(crate) fn wait_on<F>(timeout: Duration, fut: F) -> Option<F::Output>
where
    F: std::future::Future + Send + 'static,
    F::Output: Send + 'static,
{
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    runtime().spawn(async move {
        let _ = tx.send(fut.await);
    });
    cabby_core::utils::blocking::wait(move || rx.recv_timeout(timeout).ok())
}

/// `fut`'s result, or a `TimedOut` I/O error once `limit` has passed.
pub(crate) async fn within<T, E: From<std::io::Error>>(
    limit: Duration,
    fut: impl std::future::Future<Output = Result<T, E>>,
) -> Result<T, E> {
    tokio::time::timeout(limit, fut)
        .await
        .unwrap_or_else(|_| Err(std::io::Error::from(std::io::ErrorKind::TimedOut).into()))
}

/// A one-shot flag that threads can wait for.
#[derive(Default)]
pub(crate) struct Signal {
    set: std::sync::Mutex<bool>,
    cond: std::sync::Condvar,
}

impl Signal {
    pub(crate) fn set(&self) {
        *self.set.lock().unwrap_or_else(|e| e.into_inner()) = true;
        self.cond.notify_all();
    }

    /// Waits until set; false if `timeout` elapsed first.
    pub(crate) fn wait(&self, timeout: Duration) -> bool {
        let g = self.set.lock().unwrap_or_else(|e| e.into_inner());
        let (g, _) = self.cond.wait_timeout_while(g, timeout, |set| !*set).unwrap_or_else(|e| e.into_inner());
        *g
    }
}

/// Upstream `utils.NextRetry(step)`: 250 ms, then a random delay in
/// `[2^step, 2^(step+1))` seconds (whole seconds).
pub(crate) fn next_retry(step: u32) -> Duration {
    if step == 0 {
        return Duration::from_millis(250);
    }
    let left = 2f64.powi(step.min(30) as i32);
    let secs = left + left * random_unit();
    Duration::from_secs(secs as u64)
}

fn random_unit() -> f64 {
    let mut b = [0u8; 8];
    if getrandom::fill(&mut b).is_err() {
        return 0.5;
    }
    (u64::from_le_bytes(b) >> 11) as f64 / (1u64 << 53) as f64
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Addr {
    Tcp(String, u16),
    Unix(PathBuf),
}

impl Addr {
    /// Parses a resolved `host:port` (rueidis init address) or a socket path.
    #[cfg(test)]
    pub(crate) fn parse(addr: &str, unix: bool) -> Result<Self, String> {
        Self::parse_shown(addr, unix, true)
    }

    /// [`Self::parse`]; errors quote the address only when `shown` (not when
    /// it comes from a URL that may hold part of a password, D-093).
    pub(crate) fn parse_shown(addr: &str, unix: bool, shown: bool) -> Result<Self, String> {
        if unix {
            return Ok(Addr::Unix(PathBuf::from(addr)));
        }
        let quoted = if shown { format!(" {addr:?}") } else { String::new() };
        let invalid = || format!("invalid Redis address{quoted}");
        let (host, port) = match addr.strip_prefix('[') {
            Some(rest) => rest.split_once("]:").ok_or_else(invalid)?,
            None => addr.rsplit_once(':').ok_or_else(invalid)?,
        };
        let port = port.parse().map_err(|_| format!("invalid port in Redis address{quoted}"))?;
        Ok(Addr::Tcp(host.to_owned(), port))
    }
}

impl std::fmt::Display for Addr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Addr::Tcp(h, p) => f.write_str(&super::url::join_host_port(h, &p.to_string())),
            Addr::Unix(p) => write!(f, "{}", p.display()),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct TlsSpec {
    /// Skip server certificate verification (upstream `InsecureSkipVerify`).
    pub insecure: bool,
    /// Custom root CA bundle (PEM).
    pub root_pem: Option<Vec<u8>>,
    /// Client certificate and key (PEM) for mutual TLS.
    pub client: Option<(Vec<u8>, Vec<u8>)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Topology {
    Single(Addr),
    /// Several init addresses (upstream treats them as a cluster).
    Cluster(Vec<Addr>),
    Sentinel {
        sentinels: Vec<Addr>,
        master: String,
        username: String,
        password: String,
        /// TLS to the Sentinel nodes (`None`: plain, as upstream; D-115).
        tls: Option<TlsSpec>,
    },
}

/// Everything needed to open connections for a Redis configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ConnectSpec {
    pub topology: Topology,
    /// How often an idle commands connection is checked with `PING`, and the
    /// TCP keepalive period of connections to Redis (rueidis
    /// `Dialer.KeepAlive`); `None` disables both.
    pub keepalive: Option<Duration>,
    /// How long replies on a commands connection may take (rueidis
    /// `ConnWriteTimeout`).
    pub write_timeout: Duration,
    pub username: String,
    pub password: String,
    pub db: i64,
    pub tls: Option<TlsSpec>,
    pub dial_timeout: Option<Duration>,
    pub client_name: String,
    /// What the cluster connections made with this spec (and its clones)
    /// found out about the nodes' certificates.
    pub reports: NodeReports,
}

/// The node checks' findings, shared by a spec's clones: whether a cluster
/// connection was made, and the refused nodes already reported. Not part of
/// what a spec says, so every two compare equal.
#[derive(Debug, Clone, Default)]
pub(crate) struct NodeReports(Arc<NodeReportsInner>);

#[derive(Debug, Default)]
struct NodeReportsInner {
    connected: AtomicBool,
    reported: Mutex<HashSet<String>>,
}

impl PartialEq for NodeReports {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for NodeReports {}

impl NodeReports {
    /// Logs each refused node not reported yet.
    fn report(&self, refused: Vec<Refusal>) {
        for r in refused {
            if self.0.reported.lock().unwrap_or_else(PoisonError::into_inner).insert(r.node.clone()) {
                super::log(
                    cabby_core::logger::Level::Error,
                    "redis",
                    "Redis Cluster node refused",
                    &[("node", r.node), ("error", r.reason)],
                );
            }
        }
    }
}

impl TlsSpec {
    fn mode(&self) -> TlsMode {
        if self.insecure { TlsMode::Insecure } else { TlsMode::Secure }
    }

    fn certificates(&self) -> Option<TlsCertificates> {
        if self.root_pem.is_none() && self.client.is_none() {
            return None;
        }
        Some(TlsCertificates {
            client_tls: self
                .client
                .as_ref()
                .map(|(cert, key)| ClientTlsConfig { client_cert: cert.clone(), client_key: key.clone() }),
            root_cert: self.root_pem.clone(),
        })
    }
}

fn connection_addr(addr: &Addr, tls: Option<&TlsSpec>) -> ConnectionAddr {
    match addr {
        Addr::Unix(p) => ConnectionAddr::Unix(p.clone()),
        Addr::Tcp(host, port) => match tls {
            None => ConnectionAddr::Tcp(host.clone(), *port),
            Some(t) => {
                ConnectionAddr::TcpTls { host: host.clone(), port: *port, insecure: t.insecure, tls_params: None }
            }
        },
    }
}

/// Commands connection: one node (single instance or sentinel master) or a cluster.
#[derive(Clone)]
pub(crate) enum Commands {
    Single(MultiplexedConnection),
    Cluster(ClusterCommands),
}

/// A cluster connection, the check of its nodes' certificates when TLS is
/// verified, and how long a reply may take (`None`: without a time limit).
#[derive(Clone)]
pub(crate) struct ClusterCommands {
    conn: ClusterConnection<NodeConnection>,
    check: Option<Arc<NodeCheck>>,
    response_timeout: Option<Duration>,
}

impl ClusterCommands {
    /// [`ClusterConnection::route_command`], as every command on the
    /// connection ([`Self::guard`]).
    pub(crate) fn route_command(&mut self, cmd: Cmd, routing: RoutingInfo) -> RedisFuture<'_, Value> {
        let guard = self.guard();
        guard.wrap(Box::pin(self.conn.route_command(cmd, routing)))
    }

    fn guard(&self) -> Guard {
        Guard { check: self.check.clone(), response_timeout: self.response_timeout }
    }
}

/// What every command on a cluster connection runs under: the check of the
/// nodes' certificates when it is slow ([`watched`]) and the response
/// timeout. The response timeout covers the whole command, retries and
/// redirections included, as the `redis` crate's own would.
struct Guard {
    check: Option<Arc<NodeCheck>>,
    response_timeout: Option<Duration>,
}

impl Guard {
    fn wrap<'a, T: Send + 'a>(self, fut: RedisFuture<'a, T>) -> RedisFuture<'a, T> {
        let fut = watched(self.check, fut);
        match self.response_timeout {
            Some(limit) => Box::pin(within(limit, fut)),
            None => fut,
        }
    }
}

/// A reply that may take as long as it takes, for the `redis` crate (which
/// takes no `None` there).
const NO_TIME_LIMIT: Duration = Duration::from_secs(365 * 24 * 3600);

/// A connection to one node of a cluster. The commands the `redis` crate
/// sends to open and check it (a bare `PING`, `READONLY`, `CLUSTER SLOTS`) get the
/// dial timeout, the response timeout of the connection as the crate opens it
/// ([`ConnectSpec::cluster_commands`]): a node that stops answering them is
/// given up on its own, and the cluster connection serves the others
/// (D-069). The other commands have no time limit here; [`Guard`] gives them
/// the caller's.
#[derive(Clone)]
pub(crate) struct NodeConnection {
    checks: MultiplexedConnection,
    commands: MultiplexedConnection,
}

impl NodeConnection {
    /// Whether `cmd` is one the `redis` crate sends to open or check a node:
    /// a bare `PING` or `READONLY`, or `CLUSTER SLOTS`. Cabby's own checks
    /// carry an argument (`PING <message>`) and get the caller's time limit.
    fn is_check(cmd: &Cmd) -> bool {
        let is = |words: &[&str]| {
            let mut args = cmd.args_iter();
            let named = words.iter().all(|word| {
                matches!(args.next(), Some(redis::Arg::Simple(arg)) if arg.eq_ignore_ascii_case(word.as_bytes()))
            });
            named && args.next().is_none()
        };
        is(&["PING"]) || is(&["READONLY"]) || is(&["CLUSTER", "SLOTS"])
    }
}

impl redis::cluster_async::Connect for NodeConnection {
    fn connect_with_config<'a, T>(info: T, config: AsyncConnectionConfig) -> RedisFuture<'a, Self>
    where
        T: IntoConnectionInfo + Send + 'a,
    {
        Box::pin(async move {
            let checks = MultiplexedConnection::connect_with_config(info, config).await?;
            let mut commands = checks.clone();
            commands.set_response_timeout(NO_TIME_LIMIT);
            Ok(Self { checks, commands })
        })
    }
}

impl ConnectionLike for NodeConnection {
    fn req_packed_command<'a>(&'a mut self, cmd: &'a Cmd) -> RedisFuture<'a, Value> {
        if Self::is_check(cmd) { self.checks.req_packed_command(cmd) } else { self.commands.req_packed_command(cmd) }
    }

    fn req_packed_commands<'a>(
        &'a mut self,
        cmd: &'a Pipeline,
        offset: usize,
        count: usize,
    ) -> RedisFuture<'a, Vec<Value>> {
        self.commands.req_packed_commands(cmd, offset, count)
    }

    fn get_db(&self) -> i64 {
        self.commands.get_db()
    }
}

/// How long a command on a cluster connection runs before the nodes'
/// certificates are checked: a command redirected to a node whose
/// certificate is refused is retried by the `redis` crate until the caller's
/// timeout.
const SLOW_CLUSTER_COMMAND: Duration = Duration::from_secs(1);

/// `fut`, which starts `check` once it has run for [`SLOW_CLUSTER_COMMAND`].
fn watched<'a, T: Send + 'a>(check: Option<Arc<NodeCheck>>, mut fut: RedisFuture<'a, T>) -> RedisFuture<'a, T> {
    let Some(check) = check else { return fut };
    Box::pin(async move {
        tokio::select! {
            result = &mut fut => result,
            () = tokio::time::sleep(SLOW_CLUSTER_COMMAND) => {
                check.start();
                fut.await
            }
        }
    })
}

impl ConnectionLike for Commands {
    fn req_packed_command<'a>(&'a mut self, cmd: &'a Cmd) -> RedisFuture<'a, Value> {
        match self {
            Commands::Single(c) => c.req_packed_command(cmd),
            Commands::Cluster(c) => c.guard().wrap(c.conn.req_packed_command(cmd)),
        }
    }

    fn req_packed_commands<'a>(
        &'a mut self,
        cmd: &'a Pipeline,
        offset: usize,
        count: usize,
    ) -> RedisFuture<'a, Vec<Value>> {
        match self {
            Commands::Single(c) => c.req_packed_commands(cmd, offset, count),
            Commands::Cluster(c) => c.guard().wrap(c.conn.req_packed_commands(cmd, offset, count)),
        }
    }

    fn get_db(&self) -> i64 {
        match self {
            Commands::Single(c) => c.get_db(),
            Commands::Cluster(c) => c.conn.get_db(),
        }
    }
}

/// A node whose certificate the check refused.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Refusal {
    /// `host:port`.
    node: String,
    /// The certificate error, and the name the certificate must be valid for.
    reason: String,
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Redis Cluster node {}: {}", self.node, self.reason)
    }
}

impl From<Refusal> for RedisError {
    fn from(r: Refusal) -> Self {
        RedisError::from(std::io::Error::new(std::io::ErrorKind::InvalidData, r.to_string()))
    }
}

/// Which name a node's certificate is checked against, as the `redis` crate
/// checks it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NodeName {
    /// A node given in `--redis_url`: the host there.
    Url,
    /// A node the cluster names: the address it announces.
    Announced,
}

impl NodeName {
    fn rule(self) -> &'static str {
        match self {
            NodeName::Url => "the host of its --redis_url address",
            NodeName::Announced => "the address the node announces",
        }
    }
}

/// The refusal for a failed handshake with `host:port`, when the failure is
/// the server's certificate (anything else, such as a node that is down, is
/// not about certificates and is left to the connection's own errors).
fn refusal(host: &str, port: u16, name: NodeName, e: &std::io::Error) -> Option<Refusal> {
    let tls = e.get_ref()?.downcast_ref::<rustls::Error>()?;
    let rustls::Error::InvalidCertificate(cert) = tls else { return None };
    let names = match cert {
        CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. } => {
            format!("; its certificate must be valid for {host}, {}", name.rule())
        }
        _ => String::new(),
    };
    let node = super::url::join_host_port(host, &port.to_string());
    Some(Refusal { node, reason: format!("{tls}{names}") })
}

/// The masters a `CLUSTER SLOTS` reply names, in the order of their slots
/// (an empty or unknown endpoint, `""` or `?`, is left out).
fn cluster_masters(slots: &Value) -> Vec<(String, u16)> {
    let text = |v: &Value| match v {
        Value::BulkString(b) => Some(String::from_utf8_lossy(b).into_owned()),
        Value::SimpleString(s) => Some(s.clone()),
        _ => None,
    };
    let mut masters: Vec<(String, u16)> = Vec::new();
    let Value::Array(ranges) = slots else { return masters };
    for range in ranges {
        let Value::Array(items) = range else { continue };
        let Some(Value::Array(master)) = items.get(2) else { continue };
        let (Some(host), Some(Value::Int(port))) = (master.first().and_then(text), master.get(1)) else { continue };
        let Ok(port) = u16::try_from(*port) else { continue };
        if !host.is_empty() && host != "?" && !masters.contains(&(host.clone(), port)) {
            masters.push((host, port));
        }
    }
    masters
}

/// How many nodes [`NodeCheck::refusals`] probes at a time.
const PROBES_AT_ONCE: usize = 16;

/// Checks the certificates of a cluster's masters with the rule the `redis`
/// crate applies; a refused node is reported once per spec
/// ([`NodeReports`]).
pub(crate) struct NodeCheck {
    spec: ConnectSpec,
    /// Verifies the server's certificate against the trusted CAs and the
    /// name the connection is made with; presents the client certificate.
    tls: Arc<ClientConfig>,
    running: AtomicBool,
}

impl NodeCheck {
    /// A check for `spec`'s cluster, when TLS is verified.
    fn new(spec: &ConnectSpec) -> RedisResult<Option<Arc<Self>>> {
        let Some(tls) = spec.verified_tls() else { return Ok(None) };
        let tls = spec.tls_client_config(tls, |inner| inner)?;
        Ok(Some(Arc::new(NodeCheck { spec: spec.clone(), tls, running: AtomicBool::new(false) })))
    }

    /// The refusal of `host:port`'s certificate, if it is refused.
    async fn probe(&self, host: &str, port: u16, name: NodeName) -> Option<Refusal> {
        let e = self.spec.tls_handshake(&self.tls, host, port).await.err()?;
        refusal(host, port, name, &e)
    }

    /// The refused nodes among `nodes`, in their order. They are probed
    /// [`PROBES_AT_ONCE`] at a time, each within the dial timeout, so nodes
    /// that don't answer delay the check by one timeout, not one each.
    async fn refusals(&self, nodes: &[(String, u16)], name: NodeName) -> Vec<Refusal> {
        let mut refused = Vec::new();
        for batch in nodes.chunks(PROBES_AT_ONCE) {
            let probes = batch.iter().map(|(host, port)| self.probe(host, *port, name));
            refused.extend(futures_util::future::join_all(probes).await.into_iter().flatten());
        }
        refused
    }

    /// The refused masters of the cluster, as a node given in the URL lists
    /// them (`CLUSTER SLOTS`).
    async fn refused_masters(&self) -> Vec<Refusal> {
        let config = self.spec.connection_config(Some(self.spec.connect_timeout()));
        let Ok(mut conn) = self.spec.first_node(ProtocolVersion::RESP2, &config).await else { return Vec::new() };
        let Ok(slots) = redis::cmd("CLUSTER").arg("SLOTS").query_async::<Value>(&mut conn).await else {
            return Vec::new();
        };
        self.refusals(&cluster_masters(&slots), NodeName::Announced).await
    }

    /// Starts a check in the background (one at a time) that logs each
    /// refused master once.
    fn start(self: &Arc<Self>) {
        if self.running.swap(true, Ordering::SeqCst) {
            return;
        }
        let check = Arc::clone(self);
        tokio::spawn(async move {
            check.spec.reports.report(check.refused_masters().await);
            check.running.store(false, Ordering::SeqCst);
        });
    }
}

fn install_crypto_provider() {
    static ONCE: OnceLock<()> = OnceLock::new();
    ONCE.get_or_init(|| {
        // The `redis` crate builds its rustls configurations from the process
        // default provider; Cabby uses ring everywhere.
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

impl ConnectSpec {
    fn tls_mode(&self) -> Option<TlsMode> {
        self.tls.as_ref().map(TlsSpec::mode)
    }

    /// The TLS settings, when certificates are verified.
    fn verified_tls(&self) -> Option<&TlsSpec> {
        self.tls.as_ref().filter(|t| !t.insecure)
    }

    /// How long opening a connection to one node may take (the URL's
    /// `dial_timeout`, 5 s by default).
    pub(crate) fn connect_timeout(&self) -> Duration {
        self.dial_timeout.unwrap_or(Duration::from_secs(5))
    }

    /// The longest opening a commands connection ([`Self::commands`]) may
    /// take: one connect timeout for each step of it that waits for servers.
    /// A cluster connection waits for the given nodes, then for the masters
    /// the slot map names (each set at once), then names the connection;
    /// with TLS verified, the masters' certificates are checked first (the
    /// slot map from the given nodes, one after the other, then the masters
    /// at once). A single address is opened, named and probed for a cluster
    /// ([`is_cluster_node`]) before that. A Sentinel set is asked one Sentinel
    /// after the other (connecting, listing the masters; then connecting to
    /// the master it names and asking its role).
    pub(crate) fn open_timeout(&self) -> Duration {
        let count = |n: usize| u32::try_from(n).unwrap_or(u32::MAX);
        let named = u32::from(!self.client_name.is_empty());
        let cluster = |given: usize| {
            let check = self.verified_tls().map_or(0, |_| count(given).saturating_add(1));
            (2 + named).saturating_add(check)
        };
        let steps = match &self.topology {
            Topology::Cluster(addrs) => cluster(addrs.len()),
            Topology::Single(_) => 2 + named + cluster(1),
            Topology::Sentinel { sentinels, .. } => count(sentinels.len()).saturating_mul(4).saturating_add(named),
        };
        self.connect_timeout().saturating_mul(steps)
    }

    fn certificates(&self) -> Option<TlsCertificates> {
        self.tls.as_ref()?.certificates()
    }

    fn redis_info(&self, protocol: ProtocolVersion) -> RedisConnectionInfo {
        let mut info = RedisConnectionInfo::default().set_db(self.db).set_protocol(protocol);
        if !self.username.is_empty() {
            info = info.set_username(&self.username);
        }
        if !self.password.is_empty() {
            info = info.set_password(&self.password);
        }
        info
    }

    fn connection_addr(&self, addr: &Addr) -> ConnectionAddr {
        connection_addr(addr, self.tls.as_ref())
    }

    /// TCP keepalive probes every keep-alive period, as Go's `net.Dialer`
    /// sends them with rueidis' `Dialer.KeepAlive`: a connection waiting for
    /// a reply without a time limit (a blocking read) learns that Redis is
    /// gone.
    fn tcp_settings(&self) -> TcpSettings {
        let settings = TcpSettings::default();
        match self.tcp_keepalive() {
            Some(keepalive) => settings.set_keepalive(keepalive),
            None => settings,
        }
    }

    /// The TCP keepalive of [`Self::tcp_settings`], for the connections made
    /// here (to a Sentinel's master over TLS).
    fn tcp_keepalive(&self) -> Option<socket2::TcpKeepalive> {
        let period = self.keepalive?;
        Some(crate::tcp_keepalive::go_keepalive(period, period))
    }

    /// A client for one node.
    fn client_for(&self, addr: &Addr, protocol: ProtocolVersion) -> RedisResult<Client> {
        install_crypto_provider();
        let info = self
            .connection_addr(addr)
            .into_connection_info()?
            .set_redis_settings(self.redis_info(protocol))
            .set_tcp_settings(self.tcp_settings());
        self.client_from_info(info)
    }

    fn client_from_info(&self, info: ConnectionInfo) -> RedisResult<Client> {
        match (self.certificates(), info.addr()) {
            (Some(certs), ConnectionAddr::TcpTls { .. }) => Client::build_with_tls(info, certs),
            _ => Client::open(info),
        }
    }

    /// Clients for the nodes to try, in order (a single instance, or the
    /// nodes of a cluster); none for sentinels ([`Self::sentinel_master`]).
    fn node_clients(&self, protocol: ProtocolVersion) -> RedisResult<Vec<Client>> {
        match &self.topology {
            Topology::Single(addr) => Ok(vec![self.client_for(addr, protocol)?]),
            Topology::Cluster(addrs) => {
                let mut clients = Vec::with_capacity(addrs.len());
                for addr in addrs {
                    clients.push(self.client_for(addr, protocol)?);
                }
                // Spread nodes' subscriber connections over the cluster.
                if clients.len() > 1 {
                    let mut b = [0u8; 1];
                    let _ = getrandom::fill(&mut b);
                    let n = clients.len();
                    clients.rotate_left(b[0] as usize % n);
                }
                Ok(clients)
            }
            Topology::Sentinel { .. } => Ok(Vec::new()),
        }
    }

    /// A connection to the master of a sentinel-managed set: each Sentinel in
    /// turn lists the masters it monitors (`SENTINEL MASTERS`, as the `redis`
    /// crate asks), and the first master of the set that is up and answers
    /// `ROLE` as a master is used. An error from a master outranks one from a
    /// Sentinel, which outranks finding no master. The Sentinels are asked in
    /// order from the one at `first` (wrapping around).
    async fn sentinel_master(
        &self,
        protocol: ProtocolVersion,
        config: &AsyncConnectionConfig,
        first: usize,
    ) -> RedisResult<MultiplexedConnection> {
        let Topology::Sentinel { sentinels, master, username, password, tls } = &self.topology else {
            return Err(RedisError::from((ErrorKind::InvalidClientConfig, "not a Sentinel configuration")));
        };
        install_crypto_provider();
        let tls_config = self.tls.as_ref().map(|t| self.master_tls_config(t)).transpose()?;
        let (mut master_err, mut sentinel_err) = (None, None);
        let turn = first % sentinels.len().max(1);
        for sentinel in sentinels.iter().cycle().skip(turn).take(sentinels.len()) {
            let masters = match self.sentinel_masters(sentinel, username, password, tls.as_ref()).await {
                Ok(masters) => masters,
                Err(e) => {
                    sentinel_err = Some(e);
                    continue;
                }
            };
            for (host, port) in valid_masters(&masters, master) {
                match self.master_connection(&host, port, protocol, config, tls_config.as_ref()).await {
                    Ok(mut conn) => match self.within_dial_timeout(is_master(&mut conn)).await {
                        Ok(true) => return Ok(conn),
                        Ok(false) => {}
                        Err(e) => master_err = Some(e),
                    },
                    Err(e) => master_err = Some(e),
                }
            }
        }
        Err(master_err.or(sentinel_err).unwrap_or_else(|| {
            RedisError::from((ErrorKind::MasterNameNotFoundBySentinel, "Master with given name not found in sentinel"))
        }))
    }

    /// The masters one Sentinel monitors (`SENTINEL MASTERS`), over TLS with
    /// `tls` (`--redis_sentinel_tls`, D-115).
    async fn sentinel_masters(
        &self,
        addr: &Addr,
        username: &str,
        password: &str,
        tls: Option<&TlsSpec>,
    ) -> RedisResult<Vec<HashMap<String, String>>> {
        let mut info = RedisConnectionInfo::default().set_protocol(ProtocolVersion::RESP2);
        if !username.is_empty() {
            info = info.set_username(username);
        }
        if !password.is_empty() {
            info = info.set_password(password);
        }
        let info = connection_addr(addr, tls)
            .into_connection_info()?
            .set_redis_settings(info)
            .set_tcp_settings(self.tcp_settings());
        let client = match (tls.and_then(TlsSpec::certificates), info.addr()) {
            (Some(certs), ConnectionAddr::TcpTls { .. }) => Client::build_with_tls(info, certs)?,
            _ => Client::open(info)?,
        };
        let mut conn = client
            .get_multiplexed_async_connection_with_config(&self.connection_config(Some(self.connect_timeout())))
            .await?;
        redis::cmd("SENTINEL").arg("MASTERS").query_async(&mut conn).await
    }

    /// A connection to a master at `host:port` (as a Sentinel gave it):
    /// plain, or over TLS with `tls_config`. Either is opened (the commands
    /// that open it answered) within the dial timeout.
    async fn master_connection(
        &self,
        host: &str,
        port: u16,
        protocol: ProtocolVersion,
        config: &AsyncConnectionConfig,
        tls_config: Option<&Arc<ClientConfig>>,
    ) -> RedisResult<MultiplexedConnection> {
        let Some(tls_config) = tls_config else {
            let info = ConnectionAddr::Tcp(host.to_owned(), port)
                .into_connection_info()?
                .set_redis_settings(self.redis_info(protocol))
                .set_tcp_settings(self.tcp_settings());
            return Client::open(info)?.get_multiplexed_async_connection_with_config(config).await;
        };
        let info = self.redis_info(protocol);
        let open = async {
            let stream = self.tls_handshake(tls_config, host, port).await?;
            MultiplexedConnection::new_with_config(&info, stream, config.clone()).await
        };
        let (conn, driver) = self.within_dial_timeout(open).await?;
        // The driver ends when the last handle of the connection is dropped.
        tokio::spawn(driver);
        Ok(conn)
    }

    /// A TLS connection to `host:port` with `tls_config`, checked against
    /// `host`, within the dial timeout.
    async fn tls_handshake(
        &self,
        tls_config: &Arc<ClientConfig>,
        host: &str,
        port: u16,
    ) -> std::io::Result<tokio_rustls::client::TlsStream<tokio::net::TcpStream>> {
        let name = ServerName::try_from(host.to_owned()).map_err(|e| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, format!("invalid TLS server name {host:?}: {e}"))
        })?;
        let connector = tokio_rustls::TlsConnector::from(Arc::clone(tls_config));
        let connect = async {
            let tcp = tokio::net::TcpStream::connect((host, port)).await?;
            let _ = tcp.set_nodelay(true);
            if let Some(keepalive) = self.tcp_keepalive() {
                let _ = socket2::SockRef::from(&tcp).set_tcp_keepalive(&keepalive);
            }
            connector.connect(name, tcp).await
        };
        within(self.connect_timeout(), connect).await
    }

    /// The TLS settings of connections to a sentinel-managed master: the CA
    /// (or the system trust store) and the name check of [`MasterVerifier`]
    /// with verification on, nothing with it off; the client certificate in
    /// both cases (D-138).
    fn master_tls_config(&self, tls: &TlsSpec) -> RedisResult<Arc<ClientConfig>> {
        let first_sentinel = self.first_sentinel_name();
        self.tls_client_config(tls, |inner| Arc::new(MasterVerifier { inner, first_sentinel }))
    }

    /// TLS settings from `tls`: with verification on, the verifier `verifier`
    /// makes of a check against the CA (or the system trust store) and the
    /// connection's name; none with it off. The client certificate in both
    /// cases.
    fn tls_client_config(
        &self,
        tls: &TlsSpec,
        verifier: impl FnOnce(Arc<WebPkiServerVerifier>) -> Arc<dyn ServerCertVerifier>,
    ) -> RedisResult<Arc<ClientConfig>> {
        let invalid = |what: &'static str, e: String| RedisError::from((ErrorKind::InvalidClientConfig, what, e));
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let builder = ClientConfig::builder_with_provider(provider.clone())
            .with_protocol_versions(&[&rustls::version::TLS12, &rustls::version::TLS13])
            .map_err(|e| invalid("invalid TLS settings", e.to_string()))?;
        let verifier: Arc<dyn ServerCertVerifier> = if tls.insecure {
            Arc::new(crate::client_tls::NoVerification)
        } else {
            let mut roots = RootCertStore::empty();
            match &tls.root_pem {
                Some(pem) => {
                    for cert in CertificateDer::pem_slice_iter(pem).flatten() {
                        let _ = roots.add(cert);
                    }
                }
                // The system trust store; unreadable entries are skipped.
                None => {
                    for cert in rustls_native_certs::load_native_certs().certs {
                        let _ = roots.add(cert);
                    }
                }
            }
            let inner = WebPkiServerVerifier::builder_with_provider(Arc::new(roots), provider)
                .build()
                .map_err(|e| invalid("failed to build the TLS verifier", e.to_string()))?;
            verifier(inner)
        };
        let builder = builder.dangerous().with_custom_certificate_verifier(verifier);
        let config = match &tls.client {
            None => builder.with_no_client_auth(),
            Some((cert, key)) => {
                let chain = CertificateDer::pem_slice_iter(cert)
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| invalid("Unable to parse client certificate chain PEM", e.to_string()))?;
                let key = PrivateKeyDer::from_pem_slice(key)
                    .map_err(|e| invalid("Unable to extract private key from PEM file", e.to_string()))?;
                builder
                    .with_client_auth_cert(chain, key)
                    .map_err(|e| invalid("Unable to build client with TLS parameters provided.", e.to_string()))?
            }
        };
        Ok(Arc::new(config))
    }

    /// The host of the first Sentinel address, as a TLS server name.
    fn first_sentinel_name(&self) -> Option<ServerName<'static>> {
        match &self.topology {
            Topology::Sentinel { sentinels, .. } => match sentinels.first() {
                Some(Addr::Tcp(host, _)) => ServerName::try_from(host.clone()).ok(),
                _ => None,
            },
            _ => None,
        }
    }

    /// A step of opening a connection that waits for the server, within the
    /// dial timeout: the connection may wait for replies without a time
    /// limit (`response_timeout: None`).
    async fn within_dial_timeout<T>(&self, step: impl std::future::Future<Output = RedisResult<T>>) -> RedisResult<T> {
        within(self.connect_timeout(), step).await
    }

    fn connection_config(&self, response_timeout: Option<Duration>) -> AsyncConnectionConfig {
        AsyncConnectionConfig::new()
            .set_connection_timeout(Some(self.connect_timeout()))
            .set_response_timeout(response_timeout)
    }

    /// A connection to the master: through the Sentinels (asked from the one
    /// at `first_sentinel`), or to the first node that accepts one.
    async fn first_connection(
        &self,
        protocol: ProtocolVersion,
        config: &AsyncConnectionConfig,
        first_sentinel: usize,
    ) -> RedisResult<MultiplexedConnection> {
        let mut conn = if matches!(self.topology, Topology::Sentinel { .. }) {
            self.sentinel_master(protocol, config, first_sentinel).await?
        } else {
            self.first_node(protocol, config).await?
        };
        self.set_name(&mut conn).await;
        Ok(conn)
    }

    /// A connection to the first node of [`Self::node_clients`] that accepts one.
    async fn first_node(
        &self,
        protocol: ProtocolVersion,
        config: &AsyncConnectionConfig,
    ) -> RedisResult<MultiplexedConnection> {
        let mut last = None;
        for client in self.node_clients(protocol)? {
            match client.get_multiplexed_async_connection_with_config(config).await {
                Ok(conn) => return Ok(conn),
                Err(e) => last = Some(e),
            }
        }
        Err(last.unwrap_or_else(|| RedisError::from((ErrorKind::Io, "no Redis address to connect to"))))
    }

    /// Names the connection with the URL's `client_name`, if any (on a
    /// cluster connection, the connection to each node it holds). A failure
    /// (or no answer within the dial timeout) leaves the connection unnamed.
    async fn set_name(&self, conn: &mut impl ConnectionLike) {
        if !self.client_name.is_empty() {
            let name = redis::cmd("CLIENT").arg("SETNAME").arg(&self.client_name).to_owned();
            let _: RedisResult<Value> = self.within_dial_timeout(name.query_async(conn)).await;
        }
    }

    /// A dedicated RESP3 connection whose pushes (messages, subscription
    /// changes, disconnection) go to `pushes`.
    pub(crate) async fn subscriber(
        &self,
        pushes: impl AsyncPushSender,
        response_timeout: Duration,
    ) -> RedisResult<MultiplexedConnection> {
        let config = self.connection_config(Some(response_timeout)).set_push_sender(pushes);
        self.first_connection(ProtocolVersion::RESP3, &config, 0).await
    }

    /// Whether Redis answers `PING` with `PONG` on a connection opened as
    /// [`Self::subscriber`] opens one (same discovery, TLS and
    /// authentication), closed right after. The caller bounds the time it
    /// takes (D-196). Check `n` asks the Sentinels from the one at `n`, so
    /// that a Sentinel that does not answer stalls one check in each round,
    /// not all of them; cluster seeds are tried from a random one, as for
    /// the subscriber.
    ///
    /// Each check opens its connection from scratch: a TLS handshake each
    /// time, and a host name lookup, which runs on a blocking thread and is
    /// not cut short when the check is (it ends on its own).
    pub(crate) async fn answers_ping(&self, n: usize) -> bool {
        let pong = async {
            let mut conn = self.first_connection(ProtocolVersion::RESP3, &self.connection_config(None), n).await?;
            redis::cmd("PING").query_async::<String>(&mut conn).await
        };
        pong.await.is_ok_and(|reply| reply == "PONG")
    }

    /// A connection for regular commands. `response_timeout: None` waits for
    /// replies indefinitely.
    ///
    /// Several addresses are a cluster. A single address is probed with
    /// `CLUSTER SLOTS` first, as rueidis `NewClient` does: a node of a Redis
    /// Cluster gets a cluster connection (seeded with that node), anything
    /// else a plain one.
    pub(crate) async fn commands(&self, response_timeout: Option<Duration>) -> RedisResult<Commands> {
        if let Topology::Cluster(addrs) = &self.topology {
            return self.cluster_commands(addrs, response_timeout).await;
        }
        let config = self.connection_config(response_timeout);
        let mut conn = self.first_connection(ProtocolVersion::RESP2, &config, 0).await?;
        if let Topology::Single(addr @ Addr::Tcp(..)) = &self.topology
            && self.within_dial_timeout(is_cluster_node(&mut conn)).await?
        {
            return self.cluster_commands(std::slice::from_ref(addr), response_timeout).await;
        }
        Ok(Commands::Single(conn))
    }

    async fn cluster_commands(&self, addrs: &[Addr], response_timeout: Option<Duration>) -> RedisResult<Commands> {
        install_crypto_provider();
        let nodes: Vec<ConnectionInfo> =
            addrs.iter().map(|a| self.connection_addr(a).into_connection_info()).collect::<RedisResult<_>>()?;
        let mut builder = ClusterClientBuilder::new(nodes)
            .connection_timeout(self.connect_timeout())
            // Only for the commands that open and check a node
            // (`NodeConnection`): `ClusterCommands` times the others.
            .response_timeout(self.connect_timeout())
            .overall_response_timeout(None)
            .tcp_settings(self.tcp_settings());
        if !self.username.is_empty() {
            builder = builder.username(&self.username);
        }
        if !self.password.is_empty() {
            builder = builder.password(&self.password);
        }
        if let Some(mode) = self.tls_mode() {
            builder = builder.tls(mode);
        }
        if let Some(certs) = self.certificates() {
            builder = builder.certs(certs);
        }
        let client = builder.build()?;
        let check = NodeCheck::new(self)?;
        // `get_async_generic_connection` is hidden in the `redis` crate, and
        // `NodeConnection` tells the commands the crate sends on node
        // connections by name: the exact version pin in Cargo.toml is
        // load-bearing, and a bump re-checks both.
        let mut conn = match client.get_async_generic_connection::<NodeConnection>().await {
            Ok(conn) => conn,
            Err(e) => {
                // A node given in the URL whose certificate is refused, named.
                let given: Vec<(String, u16)> = addrs
                    .iter()
                    .filter_map(|a| match a {
                        Addr::Tcp(host, port) => Some((host.clone(), *port)),
                        Addr::Unix(_) => None,
                    })
                    .collect();
                let refused = match &check {
                    Some(check) => check.refusals(&given, NodeName::Url).await.into_iter().next(),
                    None => None,
                };
                return Err(refused.map_or(e, RedisError::from));
            }
        };
        if let Some(check) = &check {
            if self.reports.0.connected.load(Ordering::SeqCst) {
                // A reconnect (the cluster may have changed meanwhile): a
                // refused master is reported from the background, and the
                // connection serves the other masters without waiting.
                check.start();
            } else if let Some(first) = check.refused_masters().await.into_iter().next() {
                // Before the first connection (at startup) a refused master
                // fails the connection.
                return Err(first.into());
            }
        }
        // The `redis` crate sends `CLIENT SETNAME` to every node it is
        // connected to; a node it connects to later is not named.
        self.set_name(&mut conn).await;
        self.reports.0.connected.store(true, Ordering::SeqCst);
        Ok(Commands::Cluster(ClusterCommands { conn, check, response_timeout }))
    }
}

/// The addresses of the masters of `set` that a Sentinel lists as up (the
/// `redis` crate's checks: the name, an `ip` and a valid `port`, `master` in
/// the flags and neither `s_down` nor `o_down`).
fn valid_masters(masters: &[HashMap<String, String>], set: &str) -> Vec<(String, u16)> {
    masters
        .iter()
        .filter(|m| m.get("name").map(String::as_str) == Some(set))
        .filter(|m| {
            m.get("flags").is_some_and(|f| f.contains("master") && !f.contains("s_down") && !f.contains("o_down"))
        })
        .filter_map(|m| Some((m.get("ip")?.clone(), m.get("port")?.parse().ok()?)))
        .collect()
}

/// Whether the server answers `ROLE` (or, without it, `INFO replication`) as a master.
async fn is_master(conn: &mut MultiplexedConnection) -> RedisResult<bool> {
    let is = |v: &Value| match v {
        Value::BulkString(b) => b.as_slice() == b"master",
        Value::SimpleString(s) => s == "master",
        _ => false,
    };
    match redis::cmd("ROLE").query_async::<Value>(conn).await {
        Ok(Value::Array(items)) => Ok(items.first().is_some_and(is)),
        Ok(_) => Ok(false),
        Err(e) if e.is_io_error() || e.is_timeout() || e.is_connection_dropped() => Err(e),
        Err(_) => {
            let info: String = redis::cmd("INFO").arg("REPLICATION").query_async(conn).await?;
            Ok(info.lines().any(|l| l.trim() == "role:master"))
        }
    }
}

/// Checks the certificate of a sentinel-managed master (D-138): it must be
/// valid for the name the connection is made with (the address the Sentinel
/// gives) or, failing that, for the host of the first Sentinel address. When it
/// is valid for neither, the error is the one for the address the Sentinel
/// gives.
#[derive(Debug)]
struct MasterVerifier {
    inner: Arc<WebPkiServerVerifier>,
    first_sentinel: Option<ServerName<'static>>,
}

impl ServerCertVerifier for MasterVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        match self.inner.verify_server_cert(end_entity, intermediates, server_name, ocsp_response, now) {
            Err(
                e @ rustls::Error::InvalidCertificate(
                    CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. },
                ),
            ) => match &self.first_sentinel {
                Some(name) if name != server_name => {
                    self.inner.verify_server_cert(end_entity, intermediates, name, ocsp_response, now).map_err(|_| e)
                }
                _ => Err(e),
            },
            other => other,
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.inner.supported_verify_schemes()
    }
}

/// rueidis' cluster probe: a node answering `CLUSTER SLOTS` with slots belongs
/// to a Redis Cluster. Servers without cluster support answer with an error
/// (`cluster support disabled`, an unknown or forbidden command), which means
/// a standalone server; only a lost connection is an error.
async fn is_cluster_node(conn: &mut MultiplexedConnection) -> RedisResult<bool> {
    match redis::cmd("CLUSTER").arg("SLOTS").query_async::<Value>(conn).await {
        Ok(Value::Array(slots)) => Ok(!slots.is_empty()),
        Ok(_) => Ok(false),
        Err(e) if e.is_io_error() || e.is_timeout() || e.is_connection_dropped() => Err(e),
        Err(_) => Ok(false),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_addresses() {
        assert_eq!(Addr::Tcp("localhost".into(), 6379), Addr::parse("localhost:6379", false).unwrap());
        assert_eq!(Addr::Tcp("::1".into(), 7000), Addr::parse("[::1]:7000", false).unwrap());
        assert_eq!("[::1]:7000", Addr::parse("[::1]:7000", false).unwrap().to_string());
        assert_eq!(Addr::Unix("/tmp/r.sock".into()), Addr::parse("/tmp/r.sock", true).unwrap());
        assert!(Addr::parse("nohost", false).is_err());
    }

    /// One connect timeout per step of opening a connection that waits for
    /// servers ([`ConnectSpec::open_timeout`]).
    #[test]
    fn opening_a_connection_waits_one_connect_timeout_per_step() {
        let config = |query: &str| {
            let mut config = super::super::RedisConfig::new();
            config.url = format!("{query}&dial_timeout=1s");
            config
        };
        let steps = |config: super::super::RedisConfig| config.connect_spec().unwrap().open_timeout().as_secs();
        assert_eq!(2, steps(config("redis://a:1?addr=b:2&addr=c:3")));
        assert_eq!(3, steps(config("redis://a:1?addr=b:2&addr=c:3&client_name=n")));
        assert_eq!(6, steps(config("rediss://a:1?addr=b:2&addr=c:3")));
        let unverified = super::super::RedisConfig { tls_verify: false, ..config("rediss://a:1?addr=b:2") };
        assert_eq!(2, steps(unverified));
        assert_eq!(4, steps(config("redis://a:1?db=0")));
        assert_eq!(6, steps(config("redis://a:1?client_name=n")));
        assert_eq!(6, steps(config("rediss://a:1?db=0")));
        assert_eq!(8, steps(config("redis://a:1?addr=b:2&master_set=m")));
    }

    #[test]
    fn retry_delays_follow_upstream() {
        assert_eq!(Duration::from_millis(250), next_retry(0));
        for _ in 0..20 {
            let d = next_retry(2);
            assert!(d >= Duration::from_secs(4) && d < Duration::from_secs(8), "{d:?}");
        }
    }

    #[test]
    fn connections_send_tcp_keepalive_probes_unless_keepalive_is_off() {
        let mut config = super::super::RedisConfig::new();
        assert!(config.connect_spec().unwrap().tcp_settings().keepalive().is_some());
        config.keepalive_ping_interval = 0;
        assert!(config.connect_spec().unwrap().tcp_settings().keepalive().is_some());
        config.keepalive_ping_interval = -1;
        assert!(config.connect_spec().unwrap().tcp_settings().keepalive().is_none());
    }

    /// D-138: a Sentinel master's certificate is accepted for the address the
    /// Sentinel gives or for the first Sentinel's host; otherwise the error is
    /// the one for the address the Sentinel gives. `server.crt` (self-signed,
    /// used as its own CA) is valid for `localhost` and `127.0.0.1`.
    #[test]
    fn master_certificates_are_checked_for_either_name() {
        let pem = std::fs::read(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/server.crt")).unwrap();
        let cert = CertificateDer::pem_slice_iter(&pem).next().unwrap().unwrap();
        let mut roots = RootCertStore::empty();
        roots.add(cert.clone()).unwrap();
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let inner = WebPkiServerVerifier::builder_with_provider(Arc::new(roots), provider).build().unwrap();
        let name = |n: &str| ServerName::try_from(n.to_owned()).unwrap();
        let verify = |first_sentinel: Option<&str>, given: &str| {
            let verifier = MasterVerifier { inner: inner.clone(), first_sentinel: first_sentinel.map(name) };
            verifier
                .verify_server_cert(&cert, &[], &name(given), &[], UnixTime::now())
                .map(|_| ())
                .map_err(|e| e.to_string())
        };

        assert_eq!(Ok(()), verify(None, "127.0.0.1"));
        assert_eq!(Ok(()), verify(Some("sentinel.test"), "localhost"));
        assert_eq!(Ok(()), verify(Some("localhost"), "10.1.2.3"), "valid for the first Sentinel's host");
        assert_eq!(Ok(()), verify(Some("127.0.0.1"), "redis-1.test"));
        let refused = verify(Some("sentinel.test"), "10.1.2.3").unwrap_err();
        assert!(
            refused.starts_with("invalid peer certificate: certificate not valid for name \"10.1.2.3\""),
            "{refused}"
        );
        let refused = verify(None, "10.1.2.3").unwrap_err();
        assert!(
            refused.starts_with("invalid peer certificate: certificate not valid for name \"10.1.2.3\""),
            "{refused}"
        );
    }

    /// D-138: a failed handshake is reported with the node when it is the
    /// server's certificate; a name mismatch says which name the certificate
    /// must carry. Other failures are left to the connection's own errors.
    #[test]
    fn refused_node_certificates_name_the_node() {
        let io = |e: rustls::Error| std::io::Error::new(std::io::ErrorKind::InvalidData, e);
        let mismatch = rustls::Error::InvalidCertificate(CertificateError::NotValidForNameContext {
            expected: ServerName::try_from("127.0.0.1").unwrap().to_owned(),
            presented: vec!["DnsName(\"redis.test\")".to_owned()],
        });
        let r = refusal("127.0.0.1", 7000, NodeName::Announced, &io(mismatch)).unwrap();
        assert_eq!(
            "Redis Cluster node 127.0.0.1:7000: invalid peer certificate: certificate not valid for name \"127.0.0.1\"; certificate is only valid for DnsName(\"redis.test\"); its certificate must be valid for 127.0.0.1, the address the node announces",
            r.to_string()
        );
        let r = refusal(
            "::1",
            7001,
            NodeName::Url,
            &io(rustls::Error::InvalidCertificate(CertificateError::NotValidForName)),
        )
        .unwrap();
        assert_eq!(
            "Redis Cluster node [::1]:7001: invalid peer certificate: NotValidForName; its certificate must be valid for ::1, the host of its --redis_url address",
            r.to_string()
        );
        let r = refusal("h", 1, NodeName::Url, &io(rustls::Error::InvalidCertificate(CertificateError::UnknownIssuer)));
        assert_eq!("Redis Cluster node h:1: invalid peer certificate: UnknownIssuer", r.unwrap().to_string());
        assert_eq!(None, refusal("h", 1, NodeName::Url, &std::io::ErrorKind::ConnectionRefused.into()));
        assert_eq!(None, refusal("h", 1, NodeName::Url, &io(rustls::Error::HandshakeNotComplete)));
    }

    /// Nodes that never answer the TLS handshake are probed at once: the
    /// check takes about one dial timeout, not one per node. Before, they
    /// were probed one after the other, and every reconnect to a Redis
    /// Cluster waited for that.
    #[test]
    fn nodes_are_probed_at_once() {
        let mut config = super::super::RedisConfig::new();
        config.url = "rediss://127.0.0.1:1?dial_timeout=300ms".into();
        let check = NodeCheck::new(&config.connect_spec().unwrap()).unwrap().expect("TLS is verified");
        // Each accepts connections (the system does) and never answers.
        let silent: Vec<std::net::TcpListener> =
            (0..4).map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap()).collect();
        let nodes: Vec<(String, u16)> =
            silent.iter().map(|l| ("127.0.0.1".to_owned(), l.local_addr().unwrap().port())).collect();

        let started = std::time::Instant::now();
        let refused =
            wait_on(Duration::from_secs(10), async move { check.refusals(&nodes, NodeName::Announced).await });

        assert_eq!(Some(0), refused.map(|r| r.len()), "a timeout is not a refusal");
        assert!(started.elapsed() < Duration::from_millis(900), "{:?}", started.elapsed());
    }

    /// Redis Cluster nodes that open a connection but never answer the
    /// commands that set it up (one `PING`, the other `CLUSTER SLOTS`) fail
    /// the connection, each after the dial timeout ([`NodeConnection`]),
    /// also on a connection that waits for replies without a time limit. It used to wait for the answers
    /// without end.
    #[test]
    fn cluster_nodes_that_do_not_answer_fail_the_connection_in_time() {
        use super::super::sentinel_tests::Fake;
        let (no_ping, no_slots) = (Fake::start_with(None, &["PING"]), Fake::start_with(None, &["CLUSTER"]));
        let mut config = super::super::RedisConfig::new();
        config.url = format!("redis://{}?addr={}&dial_timeout=300ms", no_ping.addr, no_slots.addr);
        let spec = config.connect_spec().unwrap();
        assert!(matches!(spec.topology, Topology::Cluster(_)));

        let started = std::time::Instant::now();
        let opened = wait_on(Duration::from_secs(5), async move { spec.commands(None).await.map(drop) });

        assert!(matches!(opened, Some(Err(_))), "{opened:?}");
        assert!(started.elapsed() < Duration::from_secs(2), "{:?}", started.elapsed());
    }

    /// D-069: given nodes and masters the cluster lists that stop answering
    /// leave the connection to the others: one that never answers the
    /// connection, one that answers `PING` but not `CLUSTER SLOTS` and one
    /// that opens the connection but never answers `PING`. Each is given up
    /// after the dial timeout on its own.
    #[test]
    fn cluster_nodes_that_do_not_answer_leave_the_connection_to_the_others() {
        use super::super::sentinel_tests::{Fake, Script, cluster_slots};
        let silent = || std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let (silent_node, silent_master) = (silent(), silent());
        let (master, no_ping_master) = (Fake::start_with(None, &[]), Fake::start_with(None, &["PING"]));
        let no_slots_node = Fake::start_with(None, &["CLUSTER SLOTS"]);
        let slots = cluster_slots(&[master.addr, silent_master.local_addr().unwrap(), no_ping_master.addr]);
        let node = Fake::scripted(Script { replies: vec![("CLUSTER SLOTS", slots)], ..Script::default() });
        let mut config = super::super::RedisConfig::new();
        config.url = format!(
            "redis://{}?addr={}&addr={}&dial_timeout=300ms",
            node.addr,
            silent_node.local_addr().unwrap(),
            no_slots_node.addr
        );
        let spec = config.connect_spec().unwrap();

        let opened = wait_on(Duration::from_secs(5), async move { spec.commands(None).await.map(drop) });

        assert!(matches!(opened, Some(Ok(()))), "{opened:?}");
    }

    /// A node of a cluster whose slots all are `master`'s, and the opening of
    /// a cluster connection through it (with a dial timeout of 300 ms) whose
    /// replies take up to `response_timeout`.
    fn cluster_of(
        master: std::net::SocketAddr,
        response_timeout: Option<Duration>,
    ) -> (super::super::sentinel_tests::Fake, impl std::future::Future<Output = RedisResult<Commands>>) {
        use super::super::sentinel_tests::{Fake, Script, cluster_slots};
        let node =
            Fake::scripted(Script { replies: vec![("CLUSTER SLOTS", cluster_slots(&[master]))], ..Script::default() });
        let mut config = super::super::RedisConfig::new();
        config.url = format!("redis://{}?addr={}&dial_timeout=300ms", node.addr, node.addr);
        let spec = config.connect_spec().unwrap();
        (node, async move { spec.commands(response_timeout).await })
    }

    /// A command on a cluster connection fails after the connection's
    /// response timeout, as a command and as a routed one, when the node
    /// doesn't answer it.
    #[test]
    fn cluster_commands_fail_after_the_response_timeout() {
        use super::super::sentinel_tests::Fake;
        use redis::cluster_routing::SingleNodeRoutingInfo;
        let master = Fake::start_with(None, &["GET"]);
        let (_node, opening) = cluster_of(master.addr, Some(Duration::from_millis(400)));
        let got = wait_on(Duration::from_secs(5), async move {
            let mut conn = opening.await?;
            let get = redis::cmd("GET").arg("k").to_owned();
            let sent: RedisResult<Value> = get.query_async(&mut conn).await;
            let Commands::Cluster(cluster) = &mut conn else { panic!("not a cluster connection") };
            let routed = cluster.route_command(get, RoutingInfo::SingleNode(SingleNodeRoutingInfo::Random)).await;
            Ok::<_, RedisError>([sent, routed].map(|r| r.map_err(|e| e.kind())))
        });
        let timed_out = Err(ErrorKind::Io);
        assert!(matches!(&got, Some(Ok([a, b])) if *a == timed_out && *b == timed_out), "{got:?}");
    }

    /// Without a response timeout, a reply on a cluster connection may take
    /// longer than the dial timeout, which only the commands that open and
    /// check a node get ([`NodeConnection`]).
    #[test]
    fn cluster_commands_without_a_response_timeout_may_take_longer_than_the_dial_timeout() {
        use super::super::sentinel_tests::{Fake, Script};
        let release = Arc::new(Signal::default());
        let master = Fake::scripted(Script { held: vec![("GET", release.clone())], ..Script::default() });
        let (_node, opening) = cluster_of(master.addr, None);
        let got = wait_on(Duration::from_secs(5), async move {
            let mut conn = opening.await?;
            let reply = tokio::spawn(async move { redis::cmd("GET").arg("k").query_async::<Value>(&mut conn).await });
            // The reply comes twice the dial timeout after the command.
            tokio::time::sleep(Duration::from_millis(600)).await;
            release.set();
            reply.await.expect("the command task")
        });
        assert!(matches!(got, Some(Ok(_))), "{got:?}");
    }

    /// Only the commands the `redis` crate sends to open and check a node
    /// get the dial timeout; the publisher's idle check carries a message.
    #[test]
    fn node_checks_are_the_crates_bare_commands() {
        let check = |args: &[&str]| {
            let mut cmd = redis::cmd(args[0]);
            cmd.arg(&args[1..]);
            NodeConnection::is_check(&cmd)
        };
        assert!(check(&["PING"]));
        assert!(check(&["ping"]));
        assert!(check(&["READONLY"]));
        assert!(check(&["CLUSTER", "SLOTS"]));
        assert!(!check(&["PING", "cabby"]));
        assert!(!check(&["CLUSTER", "SLOTS", "x"]));
        assert!(!check(&["CLUSTER", "SHARDS"]));
        assert!(!check(&["CLUSTER"]));
        assert!(!check(&["GET", "k"]));
    }

    #[test]
    fn cluster_slots_name_the_masters() {
        let bulk = |s: &str| Value::BulkString(s.as_bytes().to_vec());
        let node = |host: &str, port: i64| Value::Array(vec![bulk(host), Value::Int(port), bulk("id")]);
        let range = |from: i64, to: i64, master: Value, replicas: Vec<Value>| {
            let mut items = vec![Value::Int(from), Value::Int(to), master];
            items.extend(replicas);
            Value::Array(items)
        };
        let slots = Value::Array(vec![
            range(0, 99, node("10.0.0.1", 7000), vec![node("10.0.0.9", 7009)]),
            range(100, 199, node("10.0.0.2", 7000), vec![]),
            range(200, 299, node("10.0.0.1", 7000), vec![]),
            range(300, 399, node("", 7003), vec![]),
            range(400, 499, node("?", 7004), vec![]),
            range(500, 599, node("10.0.0.5", 70000), vec![]),
        ]);
        assert_eq!(vec![("10.0.0.1".to_owned(), 7000), ("10.0.0.2".to_owned(), 7000)], cluster_masters(&slots));
        assert!(cluster_masters(&Value::Nil).is_empty());
    }

    #[test]
    fn sentinels_name_valid_masters() {
        let master = |pairs: &[(&str, &str)]| pairs.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect();
        let masters: Vec<HashMap<String, String>> = vec![
            master(&[("name", "other"), ("ip", "10.0.0.1"), ("port", "6379"), ("flags", "master")]),
            master(&[("name", "mymaster"), ("ip", "10.0.0.2"), ("port", "6379"), ("flags", "master,s_down")]),
            master(&[("name", "mymaster"), ("ip", "10.0.0.3"), ("port", "x"), ("flags", "master")]),
            master(&[("name", "mymaster"), ("ip", "redis-1"), ("port", "6380"), ("flags", "master")]),
        ];
        assert_eq!(vec![("redis-1".to_owned(), 6380)], valid_masters(&masters, "mymaster"));
        assert!(valid_masters(&masters, "none").is_empty());
    }
}
