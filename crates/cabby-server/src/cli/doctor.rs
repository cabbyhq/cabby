//! `cabby doctor`: checks a configuration and the services it uses, then
//! prints the startup warnings, without starting the server.
//!
//! The configuration is read as the server reads it (flags, variables,
//! configuration files and presets) and checked as the server checks it
//! before it starts. Each service the settings use is probed once, with the
//! server's own connection code: the RPC application (an answer to a
//! connection, not a call), Redis (each distinct set of settings, Sentinel
//! and Cluster included), PostgreSQL and NATS; the embedded NATS settings and
//! the SQLite database path are checked without starting or opening them.
//! The probes run at the same time. Texts show no credentials, and the RPC
//! host without its query.

use std::fmt;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use cabby_core::logger::Level;

use super::CliError;
use super::runner::{
    BuiltAdapters, Preparation, apply_presets, check_before_start, check_log_settings, check_metrics_settings,
    startup_warnings,
};
use crate::config::{Config, EmbeddedNatsConfig, EnvMap};
use crate::nats::NatsConfig;
use crate::postgres::PostgresConfig;
use crate::redis::RedisConfig;

/// How long the gRPC check waits for every backend's HTTP/2 answer: shorter
/// than the client's background connection timeout, as a check is run by
/// hand.
const GRPC_LIMIT: Duration = Duration::from_secs(5);

/// A check's outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Status {
    Ok,
    Warn,
    Fail,
}

impl Status {
    fn label(self) -> &'static str {
        match self {
            Status::Ok => "ok",
            Status::Warn => "warn",
            Status::Fail => "fail",
        }
    }
}

/// One line of the report: `<status> <subject>: <detail>`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Line {
    status: Status,
    subject: String,
    detail: String,
}

impl Line {
    fn new(status: Status, subject: impl Into<String>, detail: impl Into<String>) -> Self {
        Self { status, subject: subject.into(), detail: detail.into() }
    }
}

/// What uses a service.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Use {
    Broker,
    Pubsub,
    /// The broadcast adapter of this name.
    Broadcasts(&'static str),
}

impl Use {
    /// The flag that selects the adapter (in errors that name it).
    fn flag(self) -> &'static str {
        match self {
            Use::Broker => "broker",
            Use::Pubsub => "pubsub",
            Use::Broadcasts(_) => "broadcast_adapter",
        }
    }
}

impl fmt::Display for Use {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Use::Broker => f.write_str("broker"),
            Use::Pubsub => f.write_str("pubsub"),
            Use::Broadcasts(adapter) => write!(f, "{adapter} broadcasts"),
        }
    }
}

/// A service the configuration uses, and what uses it.
#[derive(Debug, Clone, PartialEq)]
enum Probe {
    Rpc(crate::rpc::Config),
    Redis(RedisConfig, Vec<Use>),
    Postgres(PostgresConfig, Vec<Use>),
    Nats(Option<NatsConfig>, Vec<Use>),
    /// NATS settings whose servers are the embedded server, which doctor
    /// does not start, so does not reach.
    NatsOnEmbedded(Option<NatsConfig>, Vec<Use>),
    EmbeddedNats(EmbeddedNatsConfig),
    /// The SQLite broker's database.
    Sqlite(PathBuf),
}

/// Checks `config` (as [`super::new_config_from_cli`] gives it; `env` for
/// the presets) and the services it uses, and writes the report to `out`:
/// one line per check, then one per startup warning, then a summary.
/// Returns whether every check passed (warnings do not fail it).
pub fn doctor(mut config: Config, env: &EnvMap, out: &mut dyn Write) -> bool {
    let (config_line, prepared) = check_config(&mut config, env);
    // Presets that were not applied, or failed half way, leave nothing to check.
    let Some(prepared) = prepared else {
        write_report(&[config_line], out);
        return false;
    };
    let probes = probes(&config);
    let mut lines = vec![config_line];
    lines.extend(std::thread::scope(|scope| {
        let running: Vec<_> = probes.iter().map(|probe| scope.spawn(|| run(probe))).collect();
        running
            .into_iter()
            .zip(&probes)
            .map(|(probe, which)| {
                probe.join().unwrap_or_else(|_| Line::new(Status::Fail, subject(which), "the check panicked"))
            })
            .collect::<Vec<_>>()
    }));
    lines.extend(warning_lines(&config, &prepared));
    write_report(&lines, out);
    lines.iter().all(|l| l.status != Status::Fail)
}

/// A `warn` line for each startup warning, as the server logs them.
fn warning_lines(c: &Config, prepared: &Preparation) -> Vec<Line> {
    let warnings = startup_warnings(c, prepared).into_iter().filter(|w| w.level == Level::Warn);
    warnings.map(|w| Line::new(Status::Warn, "config", w.message)).collect()
}

/// The report: a line each, then how many checks failed.
fn write_report(lines: &[Line], out: &mut dyn Write) {
    let count = |status| lines.iter().filter(|l| l.status == status).count();
    let mut text: String =
        lines.iter().map(|l| format!("{:<4}  {}: {}\n", l.status.label(), l.subject, l.detail)).collect();
    let plural = |n: usize, word: &str| format!("{n} {word}{}", if n == 1 { "" } else { "s" });
    let checks = lines.len() - count(Status::Warn);
    text.push_str(&format!(
        "{}, {} failed, {}\n",
        plural(checks, "check"),
        count(Status::Fail),
        plural(count(Status::Warn), "warning")
    ));
    // Like the server's own output, a failed write is not an error.
    let _ = out.write_all(text.as_bytes());
}

/// Applies the presets and checks what the server refuses before it starts
/// anything, in the server's order: the log settings, the presets, the
/// metrics settings, then [`check_before_start`]. No preparation when the
/// presets were not applied.
fn check_config(c: &mut Config, env: &EnvMap) -> (Line, Option<Preparation>) {
    let source =
        c.config_file_path.as_ref().map_or_else(|| "flags and environment".to_owned(), |p| p.display().to_string());
    let presets = c.presets(env);
    let failed = |e: CliError| Line::new(Status::Fail, "config", format!("{source}: {e}"));
    let prepared = match check_log_settings(c).and_then(|()| apply_presets(c, env)) {
        Ok(prepared) => prepared,
        Err(e) => return (failed(e), None),
    };
    let line = match check_metrics_settings(c).and_then(|()| check_before_start(c, BuiltAdapters::ALL)) {
        Err(e) => failed(e),
        Ok(()) if presets.is_empty() => Line::new(Status::Ok, "config", source.clone()),
        Ok(()) => Line::new(Status::Ok, "config", format!("{source}, presets: {}", presets.join(","))),
    };
    (line, Some(prepared))
}

/// The services `c` uses, each once, in a fixed order.
fn probes(c: &Config) -> Vec<Probe> {
    let mut out = Vec::new();
    if c.rpc.dial_fun.is_none() && c.rpc.implementation() != "none" {
        out.push(Probe::Rpc(c.rpc.clone()));
    }
    let redis = crate::redis::or_defaults;
    out.extend(
        grouped([
            (c.broker.adapter == "redis", c.redis.clone(), Use::Broker),
            (c.pubsub_adapter == "redis", redis(c.redis_pubsub.redis.as_ref()), Use::Pubsub),
            (c.broadcasts("redisx"), redis(c.redis_broadcast.redis.as_ref()), Use::Broadcasts("redisx")),
            (c.broadcasts("redis"), redis(c.legacy_redis_broadcast.redis.as_ref()), Use::Broadcasts("redis")),
        ])
        .into_iter()
        .map(|(config, uses)| Probe::Redis(config, uses)),
    );
    out.extend(
        grouped([
            (c.broker.adapter == "postgres", c.postgres.clone(), Use::Broker),
            (c.pubsub_adapter == "postgres", c.postgres.clone(), Use::Pubsub),
            (c.broadcasts("postgres"), c.postgres.clone(), Use::Broadcasts("postgres")),
        ])
        .into_iter()
        .map(|(config, uses)| Probe::Postgres(config, uses)),
    );
    if c.broker.adapter == "sqlite" && !c.sqlite.path.trim().is_empty() {
        out.push(Probe::Sqlite(PathBuf::from(&c.sqlite.path)));
    }
    if c.embedded_nats.enabled {
        out.push(Probe::EmbeddedNats(c.embedded_nats.clone()));
    }
    let nats = grouped([
        (c.broker.adapter == "nats", Some(c.nats.clone()), Use::Broker),
        (c.pubsub_adapter == "nats", c.nats_pubsub.nats.clone(), Use::Pubsub),
        (c.broadcasts("nats"), c.nats_broadcast.nats.clone(), Use::Broadcasts("nats")),
    ]);
    out.extend(nats.into_iter().map(|(config, uses)| {
        let embedded = c.embedded_nats.enabled
            && config.as_ref().is_some_and(|n| served_by_embedded(&n.servers, &c.embedded_nats.service_addr));
        if embedded { Probe::NatsOnEmbedded(config, uses) } else { Probe::Nats(config, uses) }
    }));
    out
}

/// Whether every server of `servers` is the embedded NATS server listening
/// at `addr` (as its start reads it): the same port, and the same host or,
/// when it listens on every interface or on loopback, a loopback host.
/// Credentials and schemes do not matter; a server without a host is the
/// loopback address, as the client reads it.
fn served_by_embedded(servers: &str, addr: &str) -> bool {
    use crate::enats::{connect_host, is_loopback_host};
    let Ok((bind_host, Some(bind_port))) = crate::enats::parse_host_port(addr) else {
        return false;
    };
    let loopback = is_loopback_host(connect_host(&bind_host));
    cabby_core::nats::server_endpoints(servers).iter().all(|server| {
        server.as_ref().is_some_and(|(host, port)| {
            *port == bind_port && (host.eq_ignore_ascii_case(&bind_host) || (loopback && is_loopback_host(host)))
        })
    })
}

/// The settings that are used, each once with what uses it, in order.
fn grouped<T: PartialEq>(uses: impl IntoIterator<Item = (bool, T, Use)>) -> Vec<(T, Vec<Use>)> {
    let mut out: Vec<(T, Vec<Use>)> = Vec::new();
    for (used, settings, what) in uses {
        if !used {
            continue;
        }
        match out.iter_mut().find(|(s, _)| *s == settings) {
            Some((_, whats)) => whats.push(what),
            None => out.push((settings, vec![what])),
        }
    }
    out
}

/// What a probe's line starts with.
fn subject(probe: &Probe) -> String {
    let used = |kind: &str, uses: &[Use]| {
        format!("{kind} ({})", uses.iter().map(Use::to_string).collect::<Vec<_>>().join(", "))
    };
    match probe {
        Probe::Rpc(c) => format!("rpc ({})", c.implementation()),
        Probe::Redis(_, uses) => used("redis", uses),
        Probe::Postgres(_, uses) => used("postgres", uses),
        Probe::Nats(_, uses) | Probe::NatsOnEmbedded(_, uses) => used("nats", uses),
        Probe::EmbeddedNats(_) => "embedded nats".to_owned(),
        Probe::Sqlite(_) => "sqlite (broker)".to_owned(),
    }
}

/// Runs `probe`: its line, with how long it took.
fn run(probe: &Probe) -> Line {
    let started = Instant::now();
    let outcome = match probe {
        Probe::Rpc(c) => probe_rpc(c),
        Probe::Redis(c, _) => probe_redis(c),
        Probe::Postgres(c, uses) => crate::postgres::probe(c, &format!("--{}=postgres", uses[0].flag()))
            .map(|server| format!("{server} answers SELECT 1"))
            .map_err(|e| e.0),
        Probe::Nats(c, _) => probe_nats(c.as_ref()),
        Probe::NatsOnEmbedded(c, _) => {
            let servers = c.as_ref().map_or("", |c| c.servers.as_str());
            cabby_core::nats::client::server_addrs(servers).map_err(|e| e.0).map(|_| {
                let shown = cabby_core::nats::servers_without_credentials(servers);
                format!("{shown}: served by embedded NATS, not probed")
            })
        }
        Probe::EmbeddedNats(c) => check_embedded_nats(c),
        Probe::Sqlite(path) => check_sqlite(path),
    };
    let took = format!("({} ms)", started.elapsed().as_millis());
    match outcome {
        Ok(detail) => Line::new(Status::Ok, subject(probe), format!("{detail} {took}")),
        Err(reason) => Line::new(Status::Fail, subject(probe), format!("{reason} {took}")),
    }
}

/// The RPC host as the report shows it: scheme, host, port and path, without
/// credentials, query or fragment; redacted first as in error texts when it
/// may hold part of a password ([`crate::rpc::redacted_host`]).
fn shown_rpc_host(host: &str) -> String {
    let host = crate::rpc::redacted_host(host).unwrap_or_else(|| host.to_owned());
    let (scheme, rest) = host.split_once("://").map_or(("", host.as_str()), |(scheme, rest)| (scheme, rest));
    let rest = rest.split(['?', '#']).next().unwrap_or_default();
    let (authority, path) = rest.find('/').map_or((rest, ""), |i| rest.split_at(i));
    let authority = authority.rsplit_once('@').map_or(authority, |(_, host)| host);
    if scheme.is_empty() { format!("{authority}{path}") } else { format!("{scheme}://{authority}{path}") }
}

/// The RPC application's answer to a connection opened as the controller
/// opens one, without a call (gRPC: each backend's HTTP/2 SETTINGS within
/// [`GRPC_LIMIT`]; HTTP: the status of a `HEAD` within the request
/// timeout). The runtime is not waited for when it stops, so a name lookup
/// that hangs does not hold the check past its limit.
fn probe_rpc(c: &crate::rpc::Config) -> Result<String, String> {
    let host = shown_rpc_host(&c.host);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("failed to start the runtime: {e}"))?;
    let answered = match c.implementation().as_str() {
        "grpc" => crate::rpc::grpc::GrpcClient::new(c)
            .map_err(|e| e.to_string())
            .and_then(|client| runtime.block_on(client.probe(GRPC_LIMIT)))
            .map(|()| format!("{host} answers HTTP/2")),
        "http" => crate::rpc::http::HttpService::new(c)
            .map_err(|e| e.to_string())
            .and_then(|service| runtime.block_on(service.probe(crate::rpc::millis(c.effective_http_request_timeout()))))
            .and_then(|status| {
                let answer = format!("answers HTTP ({status})");
                if status >= 500 { Err(answer) } else { Ok(format!("{host} {answer}")) }
            }),
        other => Err(format!("unknown RPC implementation: {other}")),
    };
    runtime.shutdown_background();
    answered.map_err(|e| format!("{host}: {e}"))
}

/// A commands connection as the Redis broker and streams open one
/// (Sentinel discovery, Cluster slots, TLS, authentication), then `PING`,
/// within the time opening it may take plus a connect timeout.
fn probe_redis(c: &RedisConfig) -> Result<String, String> {
    use crate::redis::connect::{wait_on, within};
    let mut resolved = c.clone();
    let shown = match resolved.to_client_options() {
        Ok(_) => redis_hosts(&resolved),
        Err(e) => return Err(e.0),
    };
    let spec = c.connect_spec().map_err(|e| e.0)?;
    let (connect_timeout, limit) = (spec.connect_timeout(), spec.open_timeout() + spec.connect_timeout());
    let ping = async move {
        within(limit, async {
            let mut conn = spec.commands(Some(connect_timeout)).await?;
            redis::cmd("PING").query_async::<String>(&mut conn).await
        })
        .await
    };
    let answered = wait_on(limit + Duration::from_secs(1), ping)
        .unwrap_or_else(|| Err(std::io::Error::from(std::io::ErrorKind::TimedOut).into()));
    match answered {
        Ok(reply) if reply == "PONG" => Ok(format!("{shown} answers PING")),
        Ok(reply) => Err(format!("{shown}: unexpected answer to PING: {reply:?}")),
        Err(e) => Err(format!("{shown}: {e}")),
    }
}

/// The Redis servers of resolved settings, as the logs show them.
fn redis_hosts(c: &RedisConfig) -> String {
    let hosts = c.logged_hostnames().join(" ");
    if c.is_sentinel() {
        format!("sentinels [{hosts}], master {}", c.logged_hostname())
    } else if c.is_cluster() {
        format!("cluster [{hosts}]")
    } else {
        c.logged_hostname()
    }
}

/// One connection to a NATS server as the adapters connect, and a `PING`.
fn probe_nats(c: Option<&NatsConfig>) -> Result<String, String> {
    let c = c.cloned().ok_or_else(|| "NATS configuration is missing".to_owned())?;
    let shown = cabby_core::nats::servers_without_credentials(&c.servers);
    let timeout = cabby_core::nats::client::PROBE_TIMEOUT;
    cabby_core::nats::client::block_on(async move { cabby_core::nats::client::probe(&c, timeout).await })
        .map(|()| format!("{shown} answers PING"))
        .map_err(|e| format!("{shown}: {e}"))
}

/// The embedded NATS server's settings, as its start checks them, and its
/// executable; the server is not started.
fn check_embedded_nats(c: &EmbeddedNatsConfig) -> Result<String, String> {
    crate::enats::Service::new(c).server_config().map_err(|e| e.0)?;
    let Some(executable) = crate::enats::server_executable() else {
        let binary = crate::enats::server_binary();
        let missing = if binary.components().count() > 1 {
            format!("{} is not an executable file", binary.display())
        } else {
            format!("no {} executable on PATH", binary.display())
        };
        return Err(format!("{missing}: install nats-server or set CABBY_NATS_SERVER_BIN to its path"));
    };
    Ok(format!("settings are valid, nats-server is {}; not started", executable.display()))
}

/// The SQLite broker's database, for this process's user: a file it can
/// read and write (opened, not created nor truncated, and closed) in a
/// directory it can write (the journal files go next to it), or a path where
/// the broker can create one: the nearest directory there is must be
/// writable (the broker creates the ones it lacks). SQLite follows a link
/// to the database, so its journal files go next to the file the link leads
/// to, while the broker's lock file goes next to the link. Journal and lock
/// files already there must be readable and writable too. SQLite keeps
/// `:memory:` in memory, where it has no write-ahead log.
fn check_sqlite(path: &Path) -> Result<String, String> {
    let shown = path.display();
    if path == Path::new(":memory:") {
        return Err(format!("{shown}: SQLite keeps it in memory, and the SQLite broker needs a file (WAL journal)"));
    }
    let unwritable = |dir: &Path| format!("{shown}: its directory {} is not writable", dir.display());
    let link_dir = dir_of(path);
    // Where SQLite keeps the database: the file a link leads to.
    let db = if path.is_symlink() {
        std::fs::canonicalize(path).or_else(|_| follow_links(path)).map_err(|e| format!("{shown}: {e}"))?
    } else {
        path.to_owned()
    };
    let db_dir = dir_of(&db);
    let detail = match std::fs::metadata(path) {
        Ok(m) if !m.is_file() => return Err(format!("{shown} is not a file")),
        Ok(_) => {
            read_write(path).map_err(|e| format!("{shown} cannot be opened for reading and writing: {e}"))?;
            if !writable_dir(&db_dir) {
                return Err(unwritable(&db_dir));
            }
            format!("{shown} exists")
        }
        Err(e) if !matches!(e.kind(), std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory) => {
            return Err(format!("{shown}: {e}"));
        }
        // A link to nothing: SQLite creates the file it leads to, in a
        // directory that must be there.
        Err(_) if db != path => {
            if !db_dir.is_dir() {
                return Err(format!("{shown} links to {}, whose directory does not exist", db.display()));
            }
            if !writable_dir(&db_dir) {
                return Err(unwritable(&db_dir));
            }
            format!("{shown} links to {}, which SQLite creates", db.display())
        }
        Err(_) => {
            // The nearest entry there is; a link to nothing is not a directory.
            let dir = path.ancestors().skip(1).find(|dir| dir.as_os_str().is_empty() || dir.symlink_metadata().is_ok());
            let dir = dir.filter(|d| !d.as_os_str().is_empty()).unwrap_or(Path::new("."));
            if !dir.is_dir() {
                return Err(format!("{shown} cannot be created: {} is not a directory", dir.display()));
            }
            if !writable_dir(dir) {
                return Err(if dir == link_dir {
                    unwritable(dir)
                } else {
                    format!("{shown}: cannot create its directory: {} is not writable", dir.display())
                });
            }
            format!("{shown} does not exist yet; the broker creates it")
        }
    };
    let lock = cabby_core::broker::sqlite_lock_path(path);
    if lock.symlink_metadata().is_err() && link_dir.is_dir() && !writable_dir(&link_dir) {
        return Err(unwritable(&link_dir));
    }
    for file in std::iter::once(lock).chain(cabby_core::broker::sqlite_journal_paths(&db)) {
        if file.symlink_metadata().is_ok() {
            read_write(&file)
                .map_err(|e| format!("{} cannot be opened for reading and writing: {e}", file.display()))?;
        }
    }
    Ok(detail)
}

/// The links followed in a row before a chain counts as a loop (Linux's
/// limit).
const MAX_LINKS: usize = 40;

/// The directory of `path`'s entry (`.` for a bare name).
fn dir_of(path: &Path) -> PathBuf {
    path.parent().filter(|d| !d.as_os_str().is_empty()).unwrap_or(Path::new(".")).to_owned()
}

/// Where the links from `path` lead, as SQLite follows them: each link in
/// turn, a relative target taken from its own link's directory, up to the
/// first target that is not a link (or is missing).
fn follow_links(path: &Path) -> std::io::Result<PathBuf> {
    let mut at = path.to_owned();
    for _ in 0..=MAX_LINKS {
        if !at.is_symlink() {
            return Ok(at);
        }
        at = dir_of(&at).join(std::fs::read_link(&at)?);
    }
    Err(std::io::Error::other(format!("its links form a loop (or a chain of more than {MAX_LINKS})")))
}

/// Opens `path` for reading and writing, without creating or truncating it,
/// and closes it.
fn read_write(path: &Path) -> std::io::Result<()> {
    std::fs::OpenOptions::new().read(true).write(true).open(path).map(drop)
}

/// Whether this process's effective user may create entries in `dir`.
#[cfg(unix)]
fn writable_dir(dir: &Path) -> bool {
    use rustix::fs::Access;
    crate::file_access::may_access(dir, Access::WRITE_OK | Access::EXEC_OK)
}

/// Whether `dir` may get new entries (it is not read-only).
#[cfg(not(unix))]
fn writable_dir(dir: &Path) -> bool {
    std::fs::metadata(dir).is_ok_and(|m| !m.permissions().readonly())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cli_config(args: &[&str]) -> Config {
        let args = [&["cabby"], args].concat();
        super::super::new_config_from_cli(&args, &EnvMap::new(), Vec::new()).expect("valid flags").0
    }

    fn report(config: Config) -> (bool, String) {
        let mut out = Vec::new();
        let passed = doctor(config, &EnvMap::new(), &mut out);
        (passed, String::from_utf8(out).expect("UTF-8"))
    }

    /// Only the services the settings use are probed, each set of settings
    /// once with everything that uses it.
    #[test]
    fn only_the_services_the_configuration_uses_are_probed() {
        let kinds = |args: &[&str]| probes(&cli_config(args)).iter().map(subject).collect::<Vec<_>>();
        assert_eq!(vec!["rpc (grpc)"], kinds(&["--broadcast_adapter=http"]));
        assert_eq!(Vec::<String>::new(), kinds(&["--rpc_impl=none", "--broadcast_adapter=http"]));
        assert_eq!(
            vec!["rpc (http)"],
            kinds(&["--rpc_host=http://localhost:3000/_anycable", "--broadcast_adapter=http"])
        );
        assert_eq!(
            vec!["redis (broker, pubsub, redisx broadcasts)"],
            kinds(&["--rpc_impl=none", "--broker=redis", "--pubsub=redis", "--broadcast_adapter=http,redisx"])
        );
        assert_eq!(
            vec!["postgres (broker, pubsub, postgres broadcasts)", "nats (nats broadcasts)"],
            kinds(&["--rpc_impl=none", "--broker=postgres", "--pubsub=postgres", "--broadcast_adapter=postgres,nats"])
        );
        assert_eq!(
            vec!["nats (broker, pubsub)"],
            kinds(&["--rpc_impl=none", "--broker=nats", "--pubsub=nats", "--broadcast_adapter=http"])
        );
        // NATS through the embedded server: its settings are checked, the
        // server it would be is not probed.
        let embedded = [
            "--rpc_impl=none",
            "--embed_nats",
            "--enats_addr=nats://0.0.0.0:4242",
            "--nats_servers=nats://127.0.0.1:4242",
            "--pubsub=nats",
            "--broadcast_adapter=http",
        ];
        let served = probes(&cli_config(&embedded));
        assert!(
            matches!(&served[..], [Probe::EmbeddedNats(_), Probe::NatsOnEmbedded(_, uses)] if *uses == [Use::Pubsub]),
            "{served:?}"
        );
        assert_eq!(vec!["embedded nats", "nats (pubsub)"], served.iter().map(subject).collect::<Vec<_>>());
        let line = run(&served[1]);
        assert_eq!(Status::Ok, line.status);
        assert!(line.detail.starts_with("nats://127.0.0.1:4242: served by embedded NATS, not probed"), "{line:?}");
        // The SQLite broker's database.
        assert_eq!(
            vec!["sqlite (broker)"],
            kinds(&["--rpc_impl=none", "--broker=sqlite", "--sqlite_path=/tmp/x.db", "--broadcast_adapter=http"])
        );
        // Redis pub/sub on settings of its own: two probes.
        let mut c = cli_config(&["--rpc_impl=none", "--broker=redis", "--pubsub=redis", "--broadcast_adapter=http"]);
        let mut other = RedisConfig::new();
        other.url = "redis://other:6379".into();
        c.redis_pubsub.redis = Some(other);
        assert_eq!(vec!["redis (broker)", "redis (pubsub)"], probes(&c).iter().map(subject).collect::<Vec<_>>());
    }

    /// NATS clients reach the embedded server when every server they list
    /// is its port on its host, or on a loopback host when it listens on
    /// every interface; credentials and schemes do not matter.
    #[test]
    fn nats_servers_are_matched_to_the_embedded_server_by_host_and_port() {
        for (servers, addr) in [
            ("nats://127.0.0.1:4222", "nats://127.0.0.1:4222"),
            ("nats://user:s3cr3t@127.0.0.1:4222", "nats://127.0.0.1:4222"),
            ("nats://127.0.0.1:4222", "nats://0.0.0.0:4222"),
            ("nats://localhost:4222, nats://[::1]:4222", "nats://0.0.0.0:4222"),
            ("nats://[::1]:4222", "nats://[::]:4222"),
            ("tls://10.0.0.5:4222", "nats://10.0.0.5:4222"),
            ("127.0.0.1", "nats://0.0.0.0:4222"),
            ("nats://localhost:4222", "nats://127.0.0.1:4222"),
            ("nats://127.0.0.1:4222", "nats://localhost:4222"),
            ("nats://127.0.0.1:4222", "nats://:4222"),
            ("nats://LOCALHOST:4222", "nats://127.0.0.1:4222"),
            ("nats://:4222", "nats://0.0.0.0:4222"),
            ("", "nats://0.0.0.0:4222"),
        ] {
            assert!(served_by_embedded(servers, addr), "{servers} {addr}");
        }
        for (servers, addr) in [
            ("nats://127.0.0.1:4223", "nats://0.0.0.0:4222"),
            ("nats://10.0.0.5:4222", "nats://0.0.0.0:4222"),
            ("nats://127.0.0.1:4222", "nats://10.0.0.5:4222"),
            ("nats://127.0.0.1:4222,nats://nats.example.com:4222", "nats://0.0.0.0:4222"),
            ("", "nats://127.0.0.1:4223"),
            ("nats://127.0.0.1:4222", "nats://127.0.0.1"),
        ] {
            assert!(!served_by_embedded(servers, addr), "{servers} {addr}");
        }
    }

    /// NATS settings served by the embedded server are not probed, but
    /// credentials the client cannot read fail them, as they stop the server.
    #[test]
    fn nats_settings_on_the_embedded_server_need_readable_credentials() {
        for (servers, passes) in [("nats://user:pw@127.0.0.1:4222", true), ("nats://user:%FF@127.0.0.1:4222", false)] {
            let c = cli_config(&[
                "--embed_nats",
                "--enats_addr=nats://127.0.0.1:4222",
                "--broker=nats",
                &format!("--nats_servers={servers}"),
            ]);
            let probes = probes(&c);
            let on_embedded =
                probes.iter().find(|p| matches!(p, Probe::NatsOnEmbedded(..))).expect("served by embedded");
            let line = run(on_embedded);
            assert_eq!(passes, line.status == Status::Ok, "{servers}: {}", line.detail);
            assert!(passes || line.detail.contains("invalid credentials"), "{}", line.detail);
            assert!(!line.detail.contains("pw") && !line.detail.contains("%FF"), "{}", line.detail);
        }
    }

    /// A password with a `/`, `?` or `#` in it ends the authority early: no
    /// part of it shows in the RPC host or in the reasons a check fails, for
    /// HTTP RPC or for a scheme that may be part of the password.
    #[test]
    fn no_part_of_a_password_cut_short_shows_in_the_rpc_check() {
        for (host, fragments) in [
            ("http://127.0.0.1:1/Zp9L@127.0.0.1:9/_anycable", &["127.0.0.1:1", "Zp9L"][..]),
            ("http://user:pa55?Zp9L@127.0.0.1:9/_anycable", &["pa55", "Zp9L"][..]),
            ("https://127.0.0.1:1#Zp9L@127.0.0.1:9/_anycable", &["127.0.0.1:1", "Zp9L"][..]),
            ("Qx7m://Zp9Lw@127.0.0.1:9", &["Qx7m", "Zp9Lw"][..]),
        ] {
            let mut c = crate::rpc::Config::new();
            c.host = host.to_owned();
            if host.starts_with("Qx7m") {
                c.implementation = "grpc".into();
            }
            let shown = shown_rpc_host(host);
            let outcome = probe_rpc(&c);
            let text = format!("{shown} {outcome:?}");
            for fragment in fragments {
                assert!(!text.contains(fragment), "{host}: {fragment} in {text}");
            }
        }
    }

    /// The HTTP check reports the status of the answer; a server error
    /// fails it.
    #[test]
    fn an_http_rpc_server_error_fails_the_check() {
        use std::io::{Read as _, Write as _};
        let answering = |status: &'static str| {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            std::thread::spawn(move || {
                if let Ok((mut conn, _)) = listener.accept() {
                    let _ = conn.read(&mut [0; 1024]);
                    let _ = write!(conn, "HTTP/1.1 {status}\r\nContent-Length: 0\r\n\r\n");
                }
            });
            let mut c = crate::rpc::Config::new();
            c.host = format!("http://{addr}/_anycable");
            (addr, c)
        };
        let (addr, c) = answering("404 Not Found");
        assert_eq!(Ok(format!("http://{addr}/_anycable answers HTTP (404)")), probe_rpc(&c));
        let (addr, c) = answering("503 Service Unavailable");
        assert_eq!(Err(format!("http://{addr}/_anycable: answers HTTP (503)")), probe_rpc(&c));
    }

    /// The RPC host without credentials, query or fragment.
    #[test]
    fn the_rpc_host_is_shown_without_credentials_or_query() {
        for (host, shown) in [
            ("localhost:50051", "localhost:50051"),
            ("grpc-list://a:50051,b:50051", "grpc-list://a:50051,b:50051"),
            ("dns:///rpc.internal:50051", "dns:///rpc.internal:50051"),
            ("http://user:pa55word@rpc.internal:3000/_anycable?token=t0ken#x", "http://rpc.internal:3000/_anycable"),
            ("https://rpc.internal/_anycable?token=t0ken", "https://rpc.internal/_anycable"),
        ] {
            assert_eq!(shown, shown_rpc_host(host), "{host}");
        }
        let cut = shown_rpc_host("http://user:pa/55word@rpc.internal/_anycable");
        assert!(!cut.contains("pa/") && !cut.contains("55word") && cut.contains("rpc.internal"), "{cut}");
    }

    /// The database path: a file this user can write, or a path the broker
    /// can create (the nearest directory there is writable); not a
    /// directory, nor under a file.
    #[cfg(unix)]
    #[test]
    fn the_sqlite_path_is_checked_without_opening_it() {
        let dir = std::env::temp_dir().join(format!("cabby-doctor-sqlite-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("cabby.db");
        std::fs::write(&file, b"").unwrap();
        assert!(check_sqlite(&file).is_ok_and(|d| d.ends_with("exists")));
        assert!(check_sqlite(&dir.join("new/cabby.db")).is_ok_and(|d| d.ends_with("the broker creates it")));
        assert!(check_sqlite(Path::new("cabby-doctor-relative.db")).is_ok());
        assert_eq!(Err(format!("{} is not a file", dir.display())), check_sqlite(&dir));
        let under_file = file.join("cabby.db");
        assert_eq!(
            Err(format!("{} cannot be created: {} is not a directory", under_file.display(), file.display())),
            check_sqlite(&under_file)
        );
        assert!(check_sqlite(Path::new(":memory:")).is_err_and(|e| e.contains("keeps it in memory")));
        // Links to nothing: SQLite creates the file a link points to, not
        // its directory; the broker creates no directory over a link.
        let (to_new_file, to_nothing) = (dir.join("to-new-file.db"), dir.join("to-nothing"));
        std::os::unix::fs::symlink(dir.join("new-file.db"), &to_new_file).unwrap();
        std::os::unix::fs::symlink(dir.join("missing/cabby.db"), dir.join("to-missing-dir.db")).unwrap();
        std::os::unix::fs::symlink(dir.join("missing"), &to_nothing).unwrap();
        assert!(check_sqlite(&to_new_file).is_ok_and(|d| d.ends_with("which SQLite creates")));
        assert!(
            check_sqlite(&dir.join("to-missing-dir.db")).is_err_and(|e| e.ends_with("whose directory does not exist"))
        );
        assert_eq!(
            Err(format!(
                "{} cannot be created: {} is not a directory",
                to_nothing.join("cabby.db").display(),
                to_nothing.display()
            )),
            check_sqlite(&to_nothing.join("cabby.db"))
        );
        // Running as root: file permissions don't apply.
        if !rustix::process::geteuid().is_root() {
            use std::os::unix::fs::PermissionsExt as _;
            assert_eq!(
                Err("/nonexistent/dir/x.db: cannot create its directory: / is not writable".to_owned()),
                check_sqlite(Path::new("/nonexistent/dir/x.db"))
            );
            let read_only = dir.join("read-only");
            std::fs::create_dir(&read_only).unwrap();
            std::fs::set_permissions(&read_only, std::fs::Permissions::from_mode(0o500)).unwrap();
            assert!(check_sqlite(&read_only.join("cabby.db")).is_err_and(|e| e.ends_with("is not writable")));
            // A writable file in a directory that is not.
            std::fs::set_permissions(&read_only, std::fs::Permissions::from_mode(0o700)).unwrap();
            std::fs::write(read_only.join("cabby.db"), b"").unwrap();
            std::fs::set_permissions(&read_only, std::fs::Permissions::from_mode(0o500)).unwrap();
            assert_eq!(
                Err(format!(
                    "{}: its directory {} is not writable",
                    read_only.join("cabby.db").display(),
                    read_only.display()
                )),
                check_sqlite(&read_only.join("cabby.db"))
            );
            std::fs::set_permissions(&read_only, std::fs::Permissions::from_mode(0o700)).unwrap();
            // The broker reads the file and writes it, and its journal and lock files.
            for mode in [0o400, 0o200] {
                std::fs::set_permissions(&file, std::fs::Permissions::from_mode(mode)).unwrap();
                let checked = check_sqlite(&file);
                assert!(
                    checked.as_ref().is_err_and(|e| e.contains("cannot be opened for reading and writing")),
                    "{mode:o}: {checked:?}"
                );
            }
            std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
            let lock = dir.join("cabby.db.lock");
            std::fs::write(&lock, b"").unwrap();
            std::fs::set_permissions(&lock, std::fs::Permissions::from_mode(0o400)).unwrap();
            let checked = check_sqlite(&file);
            assert!(
                checked.as_ref().is_err_and(|e| e.starts_with(&format!("{} cannot be opened", lock.display()))),
                "{checked:?}"
            );
            std::fs::remove_file(&lock).unwrap();
            // A link to a database in a directory that is not writable: the
            // journal files go next to the database, the lock next to the link.
            let (links, ro) = (dir.join("links"), dir.join("ro"));
            std::fs::create_dir_all(&links).unwrap();
            std::fs::create_dir_all(&ro).unwrap();
            std::fs::write(ro.join("existing.db"), b"").unwrap();
            std::os::unix::fs::symlink(ro.join("existing.db"), links.join("existing.db")).unwrap();
            assert!(check_sqlite(&links.join("existing.db")).is_ok_and(|d| d.ends_with("exists")));
            std::fs::set_permissions(&ro, std::fs::Permissions::from_mode(0o555)).unwrap();
            let checked = check_sqlite(&links.join("existing.db"));
            let ro_real = std::fs::canonicalize(&ro).unwrap();
            assert_eq!(
                Err(format!(
                    "{}: its directory {} is not writable",
                    links.join("existing.db").display(),
                    ro_real.display()
                )),
                checked
            );
            std::fs::set_permissions(&ro, std::fs::Permissions::from_mode(0o755)).unwrap();
            std::fs::set_permissions(&links, std::fs::Permissions::from_mode(0o555)).unwrap();
            let checked = check_sqlite(&links.join("existing.db"));
            assert_eq!(
                Err(format!(
                    "{}: its directory {} is not writable",
                    links.join("existing.db").display(),
                    links.display()
                )),
                checked,
                "the lock file goes next to the link"
            );
            std::fs::set_permissions(&links, std::fs::Permissions::from_mode(0o755)).unwrap();
            // The journal files that count are the target's.
            let wal = ro_real.join("existing.db-wal");
            std::fs::write(&wal, b"").unwrap();
            std::fs::set_permissions(&wal, std::fs::Permissions::from_mode(0o400)).unwrap();
            let checked = check_sqlite(&links.join("existing.db"));
            assert!(
                checked.as_ref().is_err_and(|e| e.starts_with(&format!("{} cannot be opened", wal.display()))),
                "{checked:?}"
            );
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A chain of links to nothing leads where SQLite creates the database:
    /// each link followed in turn, a relative target taken from its own
    /// link's directory, up to the first target that is missing. A loop is
    /// reported as such. Before, only the first link was followed.
    #[cfg(unix)]
    #[test]
    fn a_chain_of_links_to_nothing_is_followed_to_its_end() {
        use std::os::unix::fs::symlink;
        let dir = std::env::temp_dir().join(format!("cabby-doctor-sqlite-chain-{}", std::process::id()));
        let (links, mid) = (dir.join("links"), dir.join("mid"));
        // `links/sub` is there, `mid/sub` is not: a target taken from the
        // wrong link's directory would land in the first.
        std::fs::create_dir_all(links.join("sub")).unwrap();
        std::fs::create_dir_all(&mid).unwrap();
        symlink(mid.join("to-sub.db"), links.join("to-sub.db")).unwrap();
        symlink("sub/cabby.db", mid.join("to-sub.db")).unwrap();
        symlink(mid.join("to-new.db"), links.join("to-new.db")).unwrap();
        symlink("new.db", mid.join("to-new.db")).unwrap();
        symlink("loop-b.db", links.join("loop-a.db")).unwrap();
        symlink("loop-a.db", links.join("loop-b.db")).unwrap();

        assert_eq!(
            Err(format!(
                "{} links to {}, whose directory does not exist",
                links.join("to-sub.db").display(),
                mid.join("sub/cabby.db").display()
            )),
            check_sqlite(&links.join("to-sub.db"))
        );
        assert_eq!(
            Ok(format!(
                "{} links to {}, which SQLite creates",
                links.join("to-new.db").display(),
                mid.join("new.db").display()
            )),
            check_sqlite(&links.join("to-new.db"))
        );
        let looped = check_sqlite(&links.join("loop-a.db"));
        assert_eq!(
            Err(format!("{}: its links form a loop (or a chain of more than 40)", links.join("loop-a.db").display())),
            looped
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Every startup warning appears in the report, as a `warn` line.
    #[test]
    fn every_startup_warning_appears_in_the_report() {
        for (config, prepared, expected) in super::super::runner::startup_warning_cases() {
            let mut out = Vec::new();
            write_report(&warning_lines(&config, &prepared), &mut out);
            let out = String::from_utf8(out).expect("UTF-8");
            assert!(out.lines().any(|l| l.starts_with("warn  config: ") && l.contains(expected)), "{expected}:\n{out}");
        }
    }

    /// The report: a line per check, the warnings, a summary; it fails only
    /// for a failed check.
    #[test]
    fn a_failed_check_fails_the_report_and_warnings_do_not() {
        let (passed, out) = report(cli_config(&["--rpc_impl=none", "--broadcast_adapter=http", "--public"]));
        assert!(passed, "{out}");
        assert_eq!(
            out,
            "ok    config: flags and environment\n\
             warn  config: Public streams allow clients to whisper to all subscriptions that take whispers on the \
             stream. Set --no_streams_whisper to turn this off\n\
             warn  config: Server is running in the public mode; allowed_origins allows every origin, so pages on \
             any site can open WebSocket connections too (set allowed_origins to limit them)\n\
             warn  config: Accept broadcast requests at http://127.0.0.1:8090/_broadcast (no authorization): anyone \
             who can reach it can broadcast to any stream and disconnect clients; set --broadcast_key or --secret to \
             require authorization\n\
             warn  config: Handle API requests at http://localhost:8080/api (no authorization): anyone who can reach \
             it can broadcast to any stream, disconnect clients and read presence; set --api_secret or --secret to \
             require authorization\n\
             1 check, 0 failed, 4 warnings\n"
        );

        let pusher = ["--pusher_app_id=a", "--pusher_app_key=k", "--allowed_origins=app.example.com"];
        let (passed, out) =
            report(cli_config(&[&["--rpc_impl=none", "--broadcast_adapter=http"][..], &pusher].concat()));
        assert!(!passed, "{out}");
        assert!(
            out.starts_with("fail  config: flags and environment: common.illegal_argument: Pusher requires a secret"),
            "{out}"
        );
        assert!(out.ends_with("1 check, 1 failed, 1 warning\n"), "{out}");
    }

    /// What the server refuses before it starts fails the configuration
    /// check, with the server's error.
    #[test]
    fn what_the_server_refuses_fails_the_configuration() {
        for (args, error) in [
            (
                &["--broker=bogus"][..],
                "failed to initialize broker, cause: common.illegal_argument: Unsupported broker adapter: bogus",
            ),
            (
                &["--pubsub=bogus"][..],
                "couldn't configure pub/sub, cause: common.illegal_argument: Unsupported subscriber adapter: bogus",
            ),
            (
                &["--broadcast_adapter=http,bogus"][..],
                "couldn't configure broadcasters, cause: common.illegal_argument: Unsupported broadcast adapter: bogus",
            ),
            (
                &["--broker=sqlite", "--sqlite_path= "][..],
                "failed to initialize broker, cause: --broker=sqlite needs a database path",
            ),
            (
                &["--disconnect_rate=0"][..],
                "failed to initialize disconnector, cause: disconnect rate must be between 1 and 1000000000, got 0",
            ),
            (
                &["--broker=postgres", "--postgres_schema=a-b"][..],
                "failed to initialize broker, cause: invalid --postgres_schema \"a-b\"",
            ),
            (
                &["--pubsub=postgres", "--postgres_channel=a-b"][..],
                "couldn't configure pub/sub, cause: invalid --postgres_channel \"a-b\"",
            ),
            (
                &["--broadcast_adapter=postgres", "--postgres_table_prefix=a-b"][..],
                "couldn't configure broadcasters, cause: invalid --postgres_table_prefix \"a-b\"",
            ),
            (
                &["--ssl_cert=/nonexistent/cert.pem", "--ssl_key=/nonexistent/key.pem"][..],
                "failed to initialize WebSocket server at localhost:8080, cause: failed to load SSL certificate:",
            ),
            (&["--log_format=bogus"][..], "failed to initialize default logger, cause: unknown log format: bogus."),
            (&["--log_level=bogus"][..], "failed to initialize default logger, cause: unknown log level: bogus."),
            (
                &["--metrics_namespace=bogus"][..],
                "failed to initialize metrics writer, cause: unknown metrics namespace \"bogus\"",
            ),
        ] {
            let args = [
                &["--rpc_impl=none", "--broadcast_adapter=http", "--allowed_origins=a.example.com"],
                &["--postgres_url=postgres://127.0.0.1:1/cabby"][..],
                args,
            ]
            .concat();
            let (passed, out) = report(cli_config(&args));
            assert!(!passed, "{args:?}: {out}");
            assert!(out.starts_with(&format!("fail  config: flags and environment: {error}")), "{args:?}: {out}");
        }
    }

    /// A configuration the server refuses still gets the warnings the
    /// presets lead to, at the level the server logs them.
    #[test]
    fn a_refused_configuration_keeps_its_warnings() {
        let args = [
            "--rpc_impl=none",
            "--allowed_origins=a.example.com",
            "--broker=memory",
            "--broadcast_adapter=redis",
            "--pubsub=none",
            "--redis_url=redis://127.0.0.1:1",
            "--disconnect_rate=0",
        ];
        let (passed, out) = report(cli_config(&args));
        assert!(!passed, "{out}");
        assert!(out.contains("warn  config: broadcasts through the redis adapter are delivered live"), "{out}");
    }

    /// Presets that cannot be applied fail the report alone: nothing is
    /// checked against a configuration they may have left half applied.
    #[test]
    fn presets_that_fail_stop_the_report() {
        // The log settings come first, as the server reads them first.
        let (passed, out) = report(cli_config(&["--presets=fly", "--log_format=bogus"]));
        assert!(!passed, "{out}");
        assert!(out.starts_with("fail  config: flags and environment: failed to initialize default logger"), "{out}");
        let (passed, out) = report(cli_config(&["--presets=fly", "--broadcast_adapter=http"]));
        assert!(!passed, "{out}");
        assert_eq!(
            "fail  config: flags and environment: failed to load configuration presets, cause: FLY_REGION env is \
             missing\n1 check, 1 failed, 0 warnings\n",
            out
        );
    }

    /// A listener that closes every connection it accepts, until dropped.
    struct Closing {
        addr: std::net::SocketAddr,
        stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
    }

    impl Closing {
        fn start() -> Self {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let stopped = std::sync::Arc::clone(&stop);
            std::thread::spawn(move || {
                for conn in listener.incoming() {
                    drop(conn);
                    if stopped.load(std::sync::atomic::Ordering::SeqCst) {
                        return;
                    }
                }
            });
            Self { addr, stop }
        }
    }

    impl Drop for Closing {
        fn drop(&mut self) {
            self.stop.store(true, std::sync::atomic::Ordering::SeqCst);
            let _ = std::net::TcpStream::connect(self.addr);
        }
    }

    /// A service that closes every connection fails its check, with the
    /// reason and without credentials.
    #[test]
    fn a_service_that_closes_the_connection_fails_its_check() {
        let service = Closing::start();
        let port = service.addr.port();
        let closed = service.addr.to_string();
        let cases = [
            (vec![format!("--rpc_host={closed}")], "rpc (grpc)"),
            (vec![format!("--rpc_host=http://user:pa55word@{closed}/_anycable?token=t0ken")], "rpc (http)"),
            (
                vec![
                    "--rpc_impl=none".into(),
                    "--broker=redis".into(),
                    format!("--redis_url=redis://:pa55word@{closed}"),
                ],
                "redis (broker, pubsub, redisx broadcasts)",
            ),
            (
                vec![
                    "--rpc_impl=none".into(),
                    "--broker=postgres".into(),
                    format!("--postgres_url=postgres://cabby:pa55word@{closed}/cabby"),
                ],
                "postgres (broker)",
            ),
            (
                vec![
                    "--rpc_impl=none".into(),
                    "--pubsub=nats".into(),
                    format!("--nats_servers=nats://user:pa55word@{closed}"),
                ],
                "nats (pubsub)",
            ),
        ];
        for (args, subject) in cases {
            let quiet = ["--broadcast_adapter=http,redisx", "--allowed_origins=a.example.com"];
            let quiet =
                if subject.starts_with("redis") { &quiet[..] } else { &["--broadcast_adapter=http", quiet[1]][..] };
            let args: Vec<&str> = args.iter().map(String::as_str).chain(quiet.iter().copied()).collect();
            let started = Instant::now();
            let (passed, out) = report(cli_config(&args));
            assert!(!passed, "{out}");
            assert!(started.elapsed() < Duration::from_secs(5), "{subject}: {:?}", started.elapsed());
            let failed: Vec<&str> = out.lines().filter(|l| l.starts_with("fail")).collect();
            assert_eq!(1, failed.len(), "{out}");
            assert!(failed[0].starts_with(&format!("fail  {subject}: ")), "{out}");
            assert!(failed[0].contains(&port.to_string()), "{out}");
            for fragment in ["pa55", "55word", "***", "t0ken", "token="] {
                assert!(!out.contains(fragment), "{fragment}: {out}");
            }
        }
    }
}
