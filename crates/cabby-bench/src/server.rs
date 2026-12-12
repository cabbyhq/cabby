//! The server under test as an external process (upstream `lib/server.go`, which
//! embeds the Go server instead).
//!
//! [`Server::build`] launches `binary` with the AnyCable CLI flags both Cabby and
//! `anycable-go` accept. In the default (v1) mode that is public streams + skip-auth +
//! no RPC, the HTTP broadcaster only, no pub/sub and no presence:
//!
//! ```text
//! --host=127.0.0.1 --port=<p> --path=/cable --http_broadcast_port=<p> (same port)
//! --http_broadcast_path=/broadcast --broadcast_adapter=http --pubsub=none
//! --broker=<broker_adapter or none> --streams_presence=false
//! --metrics_http=/metrics --log_level=error
//! --public_streams --noauth --norpc
//! ```
//!
//! With `rpc_host` set it switches to HTTP RPC mode (`--rpc_host=<url>
//! --rpc_impl=http`, auth and public streams off). [`ServerTuning`] maps to the
//! matching node flags; `extra_args` come last. The metrics endpoint shares the
//! main port unless another one is given. The environment is scrubbed as for
//! every server under test ([`crate::server_env`], D-064), telemetry is disabled for the Go server
//! (`ANYCABLE_DISABLE_TELEMETRY`; Cabby has none, D-058) and
//! [`ServerConfig::env`] is added.
//!
//! With [`ServerConfig::pusher`] set, the server also gets the Pusher app flags
//! (`--pusher_app_id`, `--pusher_app_key`, `--pusher_secret`; Cabby and `anycable-go`
//! take them as they are, the `bench/soketi` and `bench/reverb` wrappers translate them),
//! [`Server::websocket_url`] is the Pusher endpoint `/app/<key>?protocol=7..` and
//! [`Server::broadcast_url`] the Pusher HTTP API's `/apps/<id>/events`.
//!
//! The metrics endpoint is optional: a server without one (Action Cable, see
//! `bench/actioncable`) answers it with an HTTP error, [`Server::has_metrics`] then
//! reports `false`, every later read fails fast, and scenarios report what depends on
//! server gauges as unknown instead of waiting for it.
//! Every wait (readiness, shutdown) has a deadline; shutdown sends SIGTERM, then
//! SIGKILL.

use std::collections::{HashMap, VecDeque};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crate::BenchError;
use crate::net::loopback;
use crate::ports::{self, Port};
use crate::pusher::PusherApp;
use crate::resources::ProcessResources;

/// Interval between readiness and exit probes (observed state, every wait bounded).
const PROBE_INTERVAL: Duration = Duration::from_millis(5);
/// Server output kept for error reports when it is otherwise discarded.
const OUTPUT_TAIL: usize = 64 * 1024;
const METRICS_TIMEOUT: Duration = Duration::from_secs(5);

/// Where the server's own stdout/stderr go. The harness's stdout is the summary
/// contract, so server output is never forwarded there.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum ServerLog {
    /// Captured and dropped (upstream: discard logger). The server runs at
    /// `--log_level=error`, so log formatting costs (nearly) nothing, as with
    /// upstream's discard logger.
    #[default]
    Discard,
    /// Written to a file (upstream reconnect_floods `--server-log`), debug level.
    File(PathBuf),
    /// Forwarded to the harness's stderr (development only).
    Stderr,
}

/// Declarative replacement for upstream's `ServerConfig.Configure func(*config.Config)`:
/// each field becomes a CLI flag. `None` keeps the server default.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ServerTuning {
    /// `--ping_interval` (seconds).
    pub ping_interval: Option<u32>,
    /// `--rpc_concurrency`.
    pub rpc_concurrency: Option<u32>,
    /// `--rpc_wait_timeout` in milliseconds; negative means the command timeout,
    /// zero no limit.
    pub rpc_wait_timeout_ms: Option<i64>,
    /// `--disconnect_rate` (calls per second).
    pub disconnect_rate: Option<u32>,
    /// `--max_disconnect_backlog_size`.
    pub disconnect_backlog: Option<u32>,
    /// `--stats_refresh_interval` (seconds); gauges lag by up to this much.
    pub stats_refresh_interval: Option<u32>,
}

/// Configuration of the server under test (upstream `ServerConfig`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerConfig {
    /// Server executable: `cabby` or `anycable-go`.
    pub binary: PathBuf,
    pub log: ServerLog,
    /// `""`/`"none"` (legacy broker, no history), `"memory"`, `"nats"`.
    pub broker_adapter: String,
    /// HTTP RPC application URL; switches off public streams and skip-auth.
    pub rpc_host: Option<String>,
    pub tuning: ServerTuning,
    /// Extra CLI flags appended after the defaults (upstream `ExtraOptions`).
    pub extra_args: Vec<String>,
    /// Extra environment variables for the server process.
    pub env: Vec<(String, String)>,
    /// Deadline for the server to accept connections.
    pub start_timeout: Duration,
    /// Time between SIGTERM and SIGKILL on shutdown.
    pub shutdown_grace: Duration,
    /// Pusher mode: the application the server serves ([`crate::pusher`]).
    pub pusher: Option<PusherApp>,
    /// Also wait until the health endpoint answers `200` ([`Server::healthy`]).
    /// Cabby listens on the port the HTTP broadcast endpoint shares as soon as
    /// the broadcaster starts, and answers the WebSocket path with a 404 until
    /// it is mounted, just before the health endpoint. Off by default: a
    /// server without `/health` (Action Cable) would never be ready.
    pub wait_for_health: bool,
}

impl ServerConfig {
    pub fn new(binary: impl Into<PathBuf>) -> Self {
        Self {
            binary: binary.into(),
            log: ServerLog::Discard,
            broker_adapter: String::new(),
            rpc_host: None,
            tuning: ServerTuning::default(),
            extra_args: Vec::new(),
            env: Vec::new(),
            start_timeout: Duration::from_secs(20),
            shutdown_grace: Duration::from_secs(5),
            pusher: None,
            wait_for_health: false,
        }
    }

    /// The CLI flags for this configuration, given the allocated ports.
    pub fn args(&self, port: u16, metrics_port: u16) -> Vec<String> {
        let broker = match self.broker_adapter.as_str() {
            "" => "none",
            b => b,
        };
        let mut a = vec![
            "--host=127.0.0.1".to_owned(),
            format!("--port={port}"),
            "--path=/cable".to_owned(),
            format!("--http_broadcast_port={port}"),
            "--http_broadcast_path=/broadcast".to_owned(),
            "--broadcast_adapter=http".to_owned(),
            "--pubsub=none".to_owned(),
            format!("--broker={broker}"),
            // The legacy broker rejects presence operations.
            "--streams_presence=false".to_owned(),
            "--metrics_http=/metrics".to_owned(),
        ];
        if metrics_port != port {
            a.push(format!("--metrics_port={metrics_port}"));
        }
        match &self.log {
            ServerLog::Discard => a.push("--log_level=error".to_owned()),
            ServerLog::File(_) => a.push("--log_level=debug".to_owned()),
            ServerLog::Stderr => {}
        }
        match &self.rpc_host {
            Some(host) => {
                a.push(format!("--rpc_host={host}"));
                a.push("--rpc_impl=http".to_owned());
            }
            None => {
                a.push("--public_streams".to_owned());
                a.push("--noauth".to_owned());
                a.push("--norpc".to_owned());
            }
        }
        let t = &self.tuning;
        let flags: [(&str, Option<String>); 6] = [
            ("ping_interval", t.ping_interval.map(|v| v.to_string())),
            ("rpc_concurrency", t.rpc_concurrency.map(|v| v.to_string())),
            ("rpc_wait_timeout", t.rpc_wait_timeout_ms.map(|v| if v < 0 { "-1".to_owned() } else { v.to_string() })),
            ("disconnect_rate", t.disconnect_rate.map(|v| v.to_string())),
            ("max_disconnect_backlog_size", t.disconnect_backlog.map(|v| v.to_string())),
            ("stats_refresh_interval", t.stats_refresh_interval.map(|v| v.to_string())),
        ];
        for (name, value) in flags {
            if let Some(v) = value {
                a.push(format!("--{name}={v}"));
            }
        }
        if let Some(app) = &self.pusher {
            a.extend(app.server_args());
        }
        a.extend(self.extra_args.iter().cloned());
        a
    }
}

/// Pids of the servers this process started and has not reaped yet.
static RUNNING: Mutex<Vec<u32>> = Mutex::new(Vec::new());

fn running() -> std::sync::MutexGuard<'static, Vec<u32>> {
    RUNNING.lock().unwrap_or_else(|e| e.into_inner())
}

/// The servers this process started and has not reaped yet.
pub(crate) fn running_pids() -> Vec<u32> {
    running().clone()
}

/// Kills (SIGKILL) the processes `pids`.
fn kill_pids(pids: &[u32]) {
    if pids.is_empty() {
        return;
    }
    let _ = Command::new("kill")
        .arg("-KILL")
        .args(pids.iter().map(u32::to_string))
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
}

/// Kills every server this process started and has not reaped: for an exit that
/// runs no destructor (`std::process::exit`), which would leave them running.
pub(crate) fn kill_running() {
    kill_pids(&running_pids());
}

/// How many times [`Server::build`] starts a server whose port is taken.
const ATTEMPTS: usize = 3;

/// Whether a start failed because the server's port was taken: Go prints
/// `listen tcp <addr>: bind: address already in use`, Cabby `listen tcp
/// <addr>: Address already in use (os error 48)` (98 on Linux).
fn port_taken(error: &str) -> bool {
    error.to_ascii_lowercase().contains("address already in use")
}

/// The tail of the server's output, for error reports.
#[derive(Default)]
struct Captured {
    tail: VecDeque<u8>,
    /// Everything forwarded to the harness's stderr ([`ServerLog::Stderr`]).
    forwarded: Vec<u8>,
    /// Panic messages seen in the output ([`Server::panics`]).
    panics: u64,
}

/// What a Rust panic message contains (`thread '..' panicked at <file>`).
const PANIC_MARK: &[u8] = b"panicked at ";

/// Panic messages in server output.
pub(crate) fn count_panics(bytes: &[u8]) -> u64 {
    bytes.windows(PANIC_MARK.len()).filter(|w| *w == PANIC_MARK).count() as u64
}

/// Server metrics from the Prometheus endpoint.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Metrics {
    values: HashMap<String, f64>,
}

impl Metrics {
    /// Parses the Prometheus text format (unlabeled samples are keyed by name).
    pub fn parse(text: &str) -> Self {
        let mut values = HashMap::new();
        for line in text.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let mut parts = line.split_whitespace();
            let (Some(name), Some(value)) = (parts.next(), parts.next()) else { continue };
            if let Ok(v) = value.parse::<f64>() {
                values.insert(name.to_owned(), v);
            }
        }
        Self { values }
    }

    /// Metric `name` (in the `anycable_go_` or `cabby_` namespace, or without one);
    /// `None` when the server does not report it.
    pub fn value(&self, name: &str) -> Option<f64> {
        ["anycable_go_", "cabby_", ""].iter().find_map(|ns| self.values.get(&format!("{ns}{name}"))).copied()
    }

    /// Metric `name` as [`Metrics::value`] finds it; 0 when unknown.
    pub fn get(&self, name: &str) -> u64 {
        self.value(name).map_or(0, |v| if v.is_finite() && v > 0.0 { v as u64 } else { 0 })
    }
}

/// A running server process.
pub struct Server {
    child: Mutex<Child>,
    pid: u32,
    port: u16,
    metrics_port: u16,
    captured: Arc<Mutex<Captured>>,
    readers: Mutex<Vec<JoinHandle<()>>>,
    grace: Duration,
    stopped: Mutex<bool>,
    /// Whether the metrics endpoint exists ([`Server::has_metrics`]), probed once.
    metrics_served: OnceLock<bool>,
    pusher: Option<PusherApp>,
    /// The server's reserved port ([`crate::ports`]), released after it stopped.
    lease: Option<Port>,
    /// How the server ended, set by [`Server::shutdown`].
    exit: Mutex<Option<ServerExit>>,
}

/// How a server under test ended ([`Server::exit`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServerExit {
    /// It exited after the harness's SIGTERM.
    Stopped(ExitStatus),
    /// It did not stop within the grace period and was killed (SIGKILL).
    Killed(Option<ExitStatus>),
    /// It was gone before the harness stopped it: a crash, an abort, the OOM
    /// killer, or a signal from outside the harness.
    ExitedEarly(ExitStatus),
}

impl ServerExit {
    /// `server_exit=<stopped|killed|exited_early>` and `server_exit_status=<code,
    /// signal <n> or unknown>` lines of a scenario summary.
    pub fn summary_lines(&self) -> String {
        let (how, status) = match self {
            ServerExit::Stopped(s) => ("stopped", Some(*s)),
            ServerExit::Killed(s) => ("killed", *s),
            ServerExit::ExitedEarly(s) => ("exited_early", Some(*s)),
        };
        format!("server_exit={how}\nserver_exit_status={}\n", status.map_or("unknown".to_owned(), status_text))
    }
}

/// An exit status as `<code>` or `signal <n>`.
pub fn status_text(status: ExitStatus) -> String {
    use std::os::unix::process::ExitStatusExt;
    match (status.code(), status.signal()) {
        (Some(code), _) => code.to_string(),
        (None, Some(signal)) => format!("signal {signal}"),
        (None, None) => "unknown".to_owned(),
    }
}

fn capture(mut stream: impl Read + Send + 'static, sink: Arc<Mutex<Captured>>, forward: bool) -> JoinHandle<()> {
    std::thread::spawn(move || {
        let mut buf = [0u8; 8192];
        while let Ok(n @ 1..) = stream.read(&mut buf) {
            let chunk = &buf[..n];
            if forward {
                let _ = std::io::stderr().write_all(chunk);
            }
            let mut c = sink.lock().unwrap_or_else(|e| e.into_inner());
            c.tail.extend(chunk);
            // A mark that ends in this chunk, even one that began in the last.
            let from = c.tail.len().saturating_sub(chunk.len() + PANIC_MARK.len() - 1);
            let recent: Vec<u8> = c.tail.range(from..).copied().collect();
            c.panics += count_panics(&recent);
            let excess = c.tail.len().saturating_sub(OUTPUT_TAIL);
            c.tail.drain(..excess);
            if forward {
                c.forwarded.extend_from_slice(chunk);
            }
        }
    })
}

impl Server {
    /// Launches the server on a reserved port ([`crate::ports`]) and waits until
    /// both the WebSocket and broadcast endpoints accept connections (and, with
    /// [`ServerConfig::wait_for_health`], the health endpoint answers). A server
    /// that finds its port taken all the same (by a process that does not
    /// reserve ports) is started again on another port, at most [`ATTEMPTS`]
    /// times, each retry logged to stderr.
    pub fn build(cfg: ServerConfig) -> Result<Server, BenchError> {
        let mut last = None;
        for n in 1..=ATTEMPTS {
            let lease = ports::reserve();
            match Self::start_once(&cfg, lease.get()) {
                Ok(mut s) => {
                    s.lease = Some(lease);
                    return Ok(s);
                }
                Err(e) if port_taken(&e.0) => {
                    eprintln!(
                        "cabby-bench: attempt {n} of {ATTEMPTS}: port {lease} is taken; starting again on another port"
                    );
                    lease.retire();
                    last = Some(e);
                }
                Err(e) => return Err(e),
            }
        }
        Err(last.unwrap_or_else(|| BenchError("server did not start".into())))
    }

    /// The server's command line and environment: `inherited` (the harness's
    /// variable names) scrubbed as for every server under test (D-064), then
    /// [`ServerConfig::env`].
    fn command<'a>(cfg: &ServerConfig, port: u16, inherited: impl IntoIterator<Item = &'a str>) -> Command {
        let mut cmd = Command::new(&cfg.binary);
        crate::server_env::scrub_env_of(&mut cmd, inherited);
        cmd.env("ANYCABLE_DISABLE_TELEMETRY", "true").args(cfg.args(port, port)).stdin(Stdio::null());
        cmd.envs(cfg.env.iter().map(|(k, v)| (k, v)));
        cmd
    }

    fn start_once(cfg: &ServerConfig, port: u16) -> Result<Server, BenchError> {
        let names: Vec<String> = std::env::vars_os().map(|(k, _)| k.to_string_lossy().into_owned()).collect();
        let mut cmd = Self::command(cfg, port, names.iter().map(String::as_str));
        let forward = cfg.log == ServerLog::Stderr;
        match &cfg.log {
            ServerLog::File(path) => {
                let f = std::fs::File::create(path)
                    .map_err(|e| BenchError(format!("server log {}: {e}", path.display())))?;
                let f2 = f.try_clone().map_err(|e| BenchError(e.to_string()))?;
                cmd.stdout(f).stderr(f2);
            }
            ServerLog::Discard | ServerLog::Stderr => {
                cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
            }
        }
        let child = cmd.spawn().map_err(|e| BenchError(format!("starting server {}: {e}", cfg.binary.display())))?;
        let server = Self::supervise(child, port, cfg, forward);
        let deadline = Instant::now() + cfg.start_timeout;
        loop {
            if ports::listening(server.pid, port) && (!cfg.wait_for_health || server.healthy()) {
                return Ok(server);
            }
            if let Some(status) = server.try_wait() {
                server.join_readers();
                *server.stopped.lock().unwrap_or_else(|e| e.into_inner()) = true;
                return Err(BenchError(format!(
                    "server {} exited ({status}) before listening on port {port}. Output:\n{}",
                    cfg.binary.display(),
                    server.output_tail()
                )));
            }
            if Instant::now() >= deadline {
                let _ = server.kill();
                let ready = if cfg.wait_for_health { "answer /health with 200" } else { "listen" };
                return Err(BenchError(format!(
                    "server {} did not {ready} on port {port} within {:?}. Output:\n{}",
                    cfg.binary.display(),
                    cfg.start_timeout,
                    server.output_tail()
                )));
            }
            std::thread::sleep(PROBE_INTERVAL);
        }
    }

    /// Takes charge of a started server process: captures its output (forwarded to
    /// the harness's stderr with `forward`).
    fn supervise(mut child: Child, port: u16, cfg: &ServerConfig, forward: bool) -> Server {
        let captured = Arc::new(Mutex::new(Captured::default()));
        let mut readers = Vec::new();
        if let Some(out) = child.stdout.take() {
            readers.push(capture(out, Arc::clone(&captured), forward));
        }
        if let Some(err) = child.stderr.take() {
            readers.push(capture(err, Arc::clone(&captured), forward));
        }
        running().push(child.id());
        Server {
            pid: child.id(),
            child: Mutex::new(child),
            port,
            metrics_port: port,
            captured,
            readers: Mutex::new(readers),
            grace: cfg.shutdown_grace,
            stopped: Mutex::new(false),
            metrics_served: OnceLock::new(),
            pusher: cfg.pusher.clone(),
            lease: None,
            exit: Mutex::new(None),
        }
    }

    /// Checks that `binary` can be executed (`--version`) and returns its version line:
    /// the external counterpart of upstream's module linkage.
    pub fn probe_binary(binary: &std::path::Path) -> Result<String, BenchError> {
        let out = Command::new(binary)
            .arg("--version")
            .env("ANYCABLE_DISABLE_TELEMETRY", "true")
            .stdin(Stdio::null())
            .output()
            .map_err(|e| BenchError(format!("running {} --version: {e}", binary.display())))?;
        if !out.status.success() {
            return Err(BenchError(format!("{} --version exited with {}", binary.display(), out.status)));
        }
        let text = String::from_utf8_lossy(&out.stdout);
        let line = text.lines().find(|l| !l.trim().is_empty()).unwrap_or_default().trim().to_owned();
        Ok(line)
    }

    pub fn pid(&self) -> u32 {
        self.pid
    }

    /// The server's port: WebSocket, SSE and HTTP broadcasts.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// `ws://127.0.0.1:<port>/cable`, or the Pusher endpoint in Pusher mode.
    pub fn websocket_url(&self) -> String {
        match &self.pusher {
            Some(app) => format!("ws://127.0.0.1:{}{}", self.port, app.websocket_path()),
            None => format!("ws://127.0.0.1:{}/cable", self.port),
        }
    }

    /// `http://127.0.0.1:<port>/broadcast`, or the Pusher HTTP API's events endpoint in
    /// Pusher mode.
    pub fn broadcast_url(&self) -> String {
        match &self.pusher {
            Some(app) => format!("http://127.0.0.1:{}{}", self.port, app.events_path()),
            None => format!("http://127.0.0.1:{}/broadcast", self.port),
        }
    }

    /// `http://127.0.0.1:<port>/metrics`.
    pub fn metrics_url(&self) -> String {
        format!("http://127.0.0.1:{}/metrics", self.metrics_port)
    }

    fn try_wait(&self) -> Option<ExitStatus> {
        let status = self.child.lock().unwrap_or_else(|e| e.into_inner()).try_wait().ok().flatten();
        if status.is_some() {
            self.reaped();
        }
        status
    }

    /// The process is reaped: its pid may belong to another process from now on.
    fn reaped(&self) {
        running().retain(|p| *p != self.pid);
    }

    /// Whether the server process has exited (a crash, an abort, the OOM killer,
    /// or the harness's own [`Server::shutdown`]). An exited process the harness has
    /// not reaped yet still reads in procfs, so [`Server::resources`] is no sign that
    /// it runs. How it ended is kept for [`Server::shutdown`].
    pub fn has_exited(&self) -> bool {
        self.try_wait().is_some()
    }

    fn kill(&self) -> std::io::Result<ExitStatus> {
        let mut child = self.child.lock().unwrap_or_else(|e| e.into_inner());
        child.kill()?;
        let status = child.wait()?;
        self.reaped();
        Ok(status)
    }

    fn join_readers(&self) {
        for r in self.readers.lock().unwrap_or_else(|e| e.into_inner()).drain(..) {
            let _ = r.join();
        }
    }

    /// The last [`OUTPUT_TAIL`] bytes of the server's output (empty with
    /// [`ServerLog::File`], whose output goes to the file).
    pub(crate) fn output_tail(&self) -> String {
        let c = self.captured.lock().unwrap_or_else(|e| e.into_inner());
        String::from_utf8_lossy(&c.tail.iter().copied().collect::<Vec<u8>>()).into_owned()
    }

    /// How the server ended, once [`Server::shutdown`] returned.
    pub fn exit(&self) -> Option<ServerExit> {
        *self.exit.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn record_exit(&self, exit: ServerExit) {
        *self.exit.lock().unwrap_or_else(|e| e.into_inner()) = Some(exit);
    }

    /// Stops the server (SIGTERM, then SIGKILL after a grace period). The first call
    /// reports the shutdown result; later calls are no-ops returning `Ok`. How it
    /// ended is kept for [`Server::exit`].
    pub fn shutdown(&self) -> Result<(), BenchError> {
        let mut stopped = self.stopped.lock().unwrap_or_else(|e| e.into_inner());
        if *stopped {
            return Ok(());
        }
        *stopped = true;
        if let Some(status) = self.try_wait() {
            self.record_exit(ServerExit::ExitedEarly(status));
            self.join_readers();
            return Err(BenchError(format!(
                "server exited before shutdown ({status}). Output:\n{}",
                self.output_tail()
            )));
        }
        let _ = Command::new("kill")
            .args(["-TERM", &self.pid.to_string()])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        let deadline = Instant::now() + self.grace;
        let result = loop {
            if let Some(status) = self.try_wait() {
                self.record_exit(ServerExit::Stopped(status));
                break Ok(());
            }
            if Instant::now() >= deadline {
                self.record_exit(ServerExit::Killed(self.kill().ok()));
                break Err(BenchError(format!("server did not stop within {:?} of SIGTERM; killed", self.grace)));
            }
            std::thread::sleep(PROBE_INTERVAL);
        };
        self.join_readers();
        result
    }

    /// All server metrics from the metrics endpoint; an error without a request when
    /// the server has none ([`Server::has_metrics`]).
    pub fn metrics(&self) -> Result<Metrics, BenchError> {
        if !self.has_metrics() {
            return Err(BenchError("the server has no metrics endpoint".into()));
        }
        fetch_metrics(self.metrics_port).map(|t| Metrics::parse(&t)).map_err(MetricsError::into_bench)
    }

    /// Whether the server serves the metrics endpoint, probed on first use: an HTTP
    /// error answer means it has none; transport errors are retried a few times.
    pub fn has_metrics(&self) -> bool {
        *self.metrics_served.get_or_init(|| {
            const ATTEMPTS: usize = 3;
            for _ in 0..ATTEMPTS {
                match fetch_metrics(self.metrics_port) {
                    Ok(_) => return true,
                    Err(MetricsError::Status(_)) => return false,
                    Err(MetricsError::Other(_)) => std::thread::sleep(Duration::from_millis(100)),
                }
            }
            false
        })
    }

    /// Server gauge `name` from the metrics endpoint (0 when unknown). Gauges lag by
    /// up to the stats refresh interval.
    pub fn gauge(&self, name: &str) -> u64 {
        self.metrics().map_or(0, |m| m.get(name))
    }

    /// Server counter `name` from the metrics endpoint (0 when unknown).
    pub fn counter(&self, name: &str) -> u64 {
        self.metrics().map_or(0, |m| m.get(name))
    }

    /// Whether the server's health endpoint (`/health`) answers `200`; `false`
    /// for any other answer and when it does not answer.
    pub fn healthy(&self) -> bool {
        http_get(self.port, "/health").is_ok_and(|(head, _)| head.split_whitespace().nth(1) == Some("200"))
    }

    /// Sessions waiting in the disconnect queue: the `disconnect_queue_size` gauge.
    /// Upstream reads the queue directly (never stale); an external server only
    /// exposes the gauge, refreshed every stats interval, so a 0 read can be stale.
    /// Callers that wait for the queue to drain must use
    /// [`crate::scenarios::reconnect_floods::wave_drained`], not this value alone.
    pub fn disconnect_queue_size(&self) -> u64 {
        self.gauge("disconnect_queue_size")
    }

    /// RSS, threads and file descriptors of the server process (`/proc/<pid>`).
    pub fn resources(&self) -> Result<ProcessResources, BenchError> {
        crate::resources::sample(self.pid)
    }

    /// [`Server::resources`] without the descriptor scan (`open_fds` and `sockets`
    /// are 0), for frequent samples.
    pub fn resources_light(&self) -> Result<ProcessResources, BenchError> {
        crate::resources::sample_light(self.pid)
    }

    /// Everything the harness forwarded from the server's stdout/stderr to its own
    /// stderr. Empty unless the log is [`ServerLog::Stderr`].
    pub fn forwarded_output(&self) -> String {
        String::from_utf8_lossy(&self.captured.lock().unwrap_or_else(|e| e.into_inner()).forwarded).into_owned()
    }

    /// Panic messages in the server's output so far (none are seen with
    /// [`ServerLog::File`]: the output goes to the file, see [`count_panics`]).
    pub fn panics(&self) -> u64 {
        self.captured.lock().unwrap_or_else(|e| e.into_inner()).panics
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if !*self.stopped.lock().unwrap_or_else(|e| e.into_inner()) {
            let _ = self.kill();
        }
    }
}

/// Why a metrics read failed.
enum MetricsError {
    /// The server answered with a non-2xx status line.
    Status(String),
    /// Transport error or malformed response.
    Other(String),
}

impl MetricsError {
    fn into_bench(self) -> BenchError {
        match self {
            MetricsError::Status(line) => BenchError(format!("metrics endpoint answered {line}")),
            MetricsError::Other(e) => BenchError(e),
        }
    }
}

/// GETs the metrics page over plain HTTP/1.0 (no chunked encoding).
fn fetch_metrics(port: u16) -> Result<String, MetricsError> {
    let (head, body) = http_get(port, "/metrics").map_err(|e| MetricsError::Other(format!("metrics endpoint: {e}")))?;
    if !head.split_whitespace().nth(1).is_some_and(|s| s.starts_with('2')) {
        return Err(MetricsError::Status(head.lines().next().unwrap_or_default().to_owned()));
    }
    Ok(body)
}

/// `GET <path>` on the loopback `port` (HTTP/1.0, within [`METRICS_TIMEOUT`]):
/// the response head and body.
fn http_get(port: u16, path: &str) -> std::io::Result<(String, String)> {
    let mut conn = TcpStream::connect_timeout(&loopback(port), METRICS_TIMEOUT)?;
    conn.set_read_timeout(Some(METRICS_TIMEOUT))?;
    conn.set_write_timeout(Some(METRICS_TIMEOUT))?;
    write!(conn, "GET {path} HTTP/1.0\r\nHost: 127.0.0.1:{port}\r\n\r\n")?;
    let mut raw = Vec::new();
    conn.read_to_end(&mut raw)?;
    let text = String::from_utf8_lossy(&raw);
    let (head, body) = text
        .split_once("\r\n\r\n")
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "malformed response"))?;
    Ok((head.to_owned(), body.to_owned()))
}

#[cfg(test)]
pub(crate) mod testing {
    use super::*;

    /// A process supervised as a server, for tests of what the harness does when
    /// the server is gone. The test holds
    /// [`crate::ports::testing::starting_processes`] (the harness starts `kill` to
    /// stop a server, too).
    pub(crate) fn supervised(program: &str, args: &[&str]) -> Server {
        let child = Command::new(program)
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap_or_else(|e| panic!("starting {program}: {e}"));
        let cfg = ServerConfig { shutdown_grace: Duration::from_secs(2), ..ServerConfig::new(program) };
        Server::supervise(child, 0, &cfg, false)
    }

    /// Polls [`Server::has_exited`] for up to 5 s.
    pub(crate) fn wait_exited(server: &Server) -> bool {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !server.has_exited() {
            if Instant::now() >= deadline {
                return false;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::testing::{supervised, wait_exited};
    use super::*;
    use crate::ports::testing::starting_processes;

    /// Pins D-064: a benchmarked server inherits no server configuration from
    /// the harness's environment, as servers under test don't.
    #[test]
    fn server_config_variables_are_not_inherited() {
        let cfg = ServerConfig { env: vec![("PORT".into(), "1".into())], ..ServerConfig::new("cabby") };
        let inherited =
            ["ANYCABLE_SECRET", "CABBY_PORT", "CABBY_NATS_SERVER_BIN", "CABBY_TEST_REDIS_URL", "PORT", "PATH"];
        let cmd = Server::command(&cfg, 8080, inherited);
        let envs: Vec<(String, Option<String>)> = cmd
            .get_envs()
            .map(|(k, v)| (k.to_string_lossy().into_owned(), v.map(|v| v.to_string_lossy().into_owned())))
            .collect();
        for removed in ["ANYCABLE_SECRET", "CABBY_PORT"] {
            assert!(envs.contains(&(removed.into(), None)), "{removed} is inherited: {envs:?}");
        }
        for kept in ["CABBY_NATS_SERVER_BIN", "CABBY_TEST_REDIS_URL", "PATH"] {
            assert!(!envs.iter().any(|(k, _)| k == kept), "{kept} is touched: {envs:?}");
        }
        // The harness's own settings still apply.
        assert!(envs.contains(&("PORT".into(), Some("1".into()))), "{envs:?}");
    }

    /// Both servers' texts for a taken port are retried (Cabby's starts with a
    /// capital letter); other start errors are not.
    #[test]
    fn a_taken_port_is_recognized_in_both_servers_texts() {
        for line in [
            "WebSocket server at http://127.0.0.1:50695 stopped: listen tcp 127.0.0.1:50695: Address already in use (os error 48)",
            "WebSocket server at http://127.0.0.1:50695 stopped: listen tcp 127.0.0.1:50695: Address already in use (os error 98)",
            "listen tcp 127.0.0.1:50695: bind: address already in use",
        ] {
            assert!(
                port_taken(&format!(
                    "server cabby exited (exit status: 1) before listening on port 50695. Output:\n{line}"
                )),
                "{line}"
            );
        }
        assert!(!port_taken(
            "server cabby exited (exit status: 1) before listening on port 50695. Output:\nunknown flag"
        ));
    }

    /// The servers that run are known until they are reaped, so an exit that runs
    /// no destructor can kill them first.
    #[test]
    fn running_servers_are_known_until_reaped() {
        let _alone = starting_processes();
        let killed = supervised("sleep", &["30"]);
        let stopped = supervised("sleep", &["30"]);
        assert!(running_pids().contains(&killed.pid()) && running_pids().contains(&stopped.pid()));
        kill_pids(&[killed.pid()]);
        assert!(wait_exited(&killed));
        assert!(!running_pids().contains(&killed.pid()));
        let _ = killed.shutdown();
        let Some(ServerExit::ExitedEarly(status)) = killed.exit() else { panic!("{:?}", killed.exit()) };
        assert_eq!("signal 9", status_text(status));
        assert!(running_pids().contains(&stopped.pid()));
        assert!(stopped.shutdown().is_ok());
        assert!(!running_pids().contains(&stopped.pid()));
    }

    /// A server that exited by itself is seen as gone before the harness stops it,
    /// and the harness's shutdown then reports how it ended.
    #[test]
    fn an_exited_server_is_seen_as_gone() {
        let _alone = starting_processes();
        let running = supervised("sleep", &["5"]);
        assert!(!running.has_exited());
        assert!(running.shutdown().is_ok());
        assert!(matches!(running.exit(), Some(ServerExit::Stopped(_))), "{:?}", running.exit());

        let crashed = supervised("sh", &["-c", "exit 3"]);
        assert!(wait_exited(&crashed), "the exited process is seen as gone");
        assert!(crashed.shutdown().is_err());
        let Some(ServerExit::ExitedEarly(status)) = crashed.exit() else { panic!("{:?}", crashed.exit()) };
        assert_eq!(Some(3), status.code());
    }

    /// A scenario summary says how the server ended: stopped by the harness, killed
    /// after the grace period, or gone before (a crash or the OOM killer).
    #[test]
    fn server_exit_summary_lines() {
        use std::os::unix::process::ExitStatusExt;
        let code = |c: i32| ExitStatus::from_raw(c << 8);
        let signal = ExitStatus::from_raw;
        assert_eq!("server_exit=stopped\nserver_exit_status=0\n", ServerExit::Stopped(code(0)).summary_lines());
        assert_eq!(
            "server_exit=exited_early\nserver_exit_status=signal 9\n",
            ServerExit::ExitedEarly(signal(9)).summary_lines()
        );
        assert_eq!("server_exit=killed\nserver_exit_status=unknown\n", ServerExit::Killed(None).summary_lines());
        assert_eq!("signal 6", status_text(signal(6)));
        assert_eq!("101", status_text(code(101)));
    }

    #[test]
    fn counts_panics() {
        assert_eq!(2, count_panics(b"thread 'a' panicked at src/x.rs:1:1:\nboom\nthread 'b' panicked at y.rs"));
        assert_eq!(0, count_panics(b"no panic here"));
    }

    #[test]
    fn parses_prometheus_text() {
        let m = Metrics::parse(
            "# HELP anycable_go_clients_num x\n# TYPE anycable_go_clients_num gauge\nanycable_go_clients_num 12\n\
             anycable_go_rpc_canceled_total 3\ncabby_rpc_error_total 5\nother{a=\"b\"} 4\n",
        );
        assert_eq!(12, m.get("clients_num"));
        assert_eq!(Some(5.0), m.value("rpc_error_total"), "the cabby_ namespace");
        assert_eq!(3, m.get("rpc_canceled_total"));
        assert_eq!(0, m.get("missing"));
    }

    #[test]
    fn v1_and_rpc_args() {
        let mut cfg = ServerConfig::new("cabby");
        let a = cfg.args(8080, 8080);
        assert!(a.contains(&"--public_streams".to_owned()) && a.contains(&"--broker=none".to_owned()));
        cfg.rpc_host = Some("http://127.0.0.1:9".into());
        cfg.tuning.rpc_wait_timeout_ms = Some(-5);
        let a = cfg.args(8080, 9090);
        assert!(a.contains(&"--rpc_host=http://127.0.0.1:9".to_owned()));
        assert!(a.contains(&"--rpc_wait_timeout=-1".to_owned()));
        assert!(a.contains(&"--metrics_port=9090".to_owned()));
        assert!(!a.contains(&"--noauth".to_owned()));
    }

    #[test]
    fn pusher_args() {
        let cfg = ServerConfig { pusher: Some(PusherApp::default()), ..ServerConfig::new("cabby") };
        let a = cfg.args(8080, 8080);
        assert!(a.contains(&"--pusher_app_key=cabby-bench-key".to_owned()));
        assert!(a.contains(&"--public_streams".to_owned()));
    }
}
