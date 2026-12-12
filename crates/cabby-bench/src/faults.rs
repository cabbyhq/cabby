//! Fault schedules of `soak --fault-schedule` ([`crate::scenarios::soak`]): what
//! goes wrong, when, and how a fault window is judged once it has cleared.
//!
//! # Spec
//!
//! A comma-separated list of faults, each `<kind>[=<share>%]@<start>[+<length>]`,
//! times in Go duration syntax from the start of the load:
//!
//! | kind | length | what happens |
//! |---|---|---|
//! | `redis-freeze`, `postgres-freeze` | required | every connection to the backend stalls (nothing forwarded, sockets open) |
//! | `redis-sever`, `postgres-sever` | optional | every connection to the backend closes; new ones are accepted and closed at once for the length |
//! | `redis-failover` | none | `SENTINEL FAILOVER` of the Sentinel set's master |
//! | `rpc-down` | required | the fake RPC application stops (connections refused and dropped), then comes back |
//! | `rpc-5xx=<p>%` | required | that share of RPC calls is answered with a 500 |
//! | `stop-reading=<p>%` | required | that share of `-c` extra clients subscribe to a stream fed with 16 KiB broadcasts, then never read; the bench closes them at the end |
//!
//! For example `redis-freeze@60s+30s,rpc-5xx=20%@150s+60s`. The backend faults need
//! `--backend-url` of the same kind ([`BackendUrl`]). Faults run in the order of
//! their starts, and each starts once the previous one's window has been measured
//! ([`order_schedule`]).
//!
//! # Windows
//!
//! Each fault has a window: `pre` is the settle time before it starts, `during` runs
//! from its start until a settle time after it ended (the recovery), `post` is the
//! settle time after that ([`Fault::phases`]). Losses and client errors inside
//! `[start - grace, end + settle)` ([`Fault::tolerance`]) count against that window;
//! outside every window they fail the run. Losses of broadcasts POSTed before the
//! fault's end are `missing_during`; those POSTed after it are `missing_after_clear`
//! and, with deliveries more than `--grace` late, set the recovery time: from the
//! end until the last broadcast that some live subscriber got late or not at all.
//!
//! A window passes ([`WindowReport::failures`]) when the fault was applied, one of
//! its server counters moved ([`Fault::counters`]), the recovery took at most
//! `--max-recovery`, the server's RSS after the recovery is within
//! [`RSS_TOLERANCE`] (or [`RSS_FLOOR_MB`] when that is more) of its reference
//! ([`RssReference`]), it holds at most [`BACKEND_SLACK`] more backend
//! connections than when the fault started (through the proxy), its tasks at the end of `post` are within [`TASK_GROWTH`] (plus
//! [`TASK_SLACK`]) of those when the fault started, and, for `stop-reading`, no
//! other session was closed by the server, the server closed every stalled session,
//! and the p99 delivery latency of the other clients during the window stayed under
//! [`P99_FACTOR`] times its `pre` value (or within `--p99-floor-ms` of it).

use std::net::{SocketAddr, ToSocketAddrs};
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

use crate::scenarios::parse_go_duration;

/// The backend behind the server's broker and pub/sub.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Backend {
    Redis,
    Postgres,
    /// A Redis Sentinel set (`redis+sentinel://`).
    RedisSentinel,
}

impl Backend {
    /// The server's `--broker` and `--pubsub` adapter.
    pub fn adapter(self) -> &'static str {
        match self {
            Backend::Redis | Backend::RedisSentinel => "redis",
            Backend::Postgres => "postgres",
        }
    }
}

/// `--backend-url`: `redis://[user:pass@]host:port[/db]`,
/// `postgres://user:pass@host:port/db` (both reached through the bench's fault
/// proxy) or `redis+sentinel://host:port/<master set>` (the server asks that
/// Sentinel; no proxy).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackendUrl {
    pub backend: Backend,
    /// `user:pass@` or empty.
    userinfo: String,
    /// `host:port` of the backend (or of the Sentinel).
    pub host_port: String,
    /// What follows the authority: `/db`, `/<master set>` or empty.
    path: String,
}

impl BackendUrl {
    pub fn parse(url: &str) -> Result<Self, String> {
        let (scheme, rest) = url.split_once("://").ok_or_else(|| format!("--backend-url {url:?}: no scheme"))?;
        let backend = match scheme {
            "redis" => Backend::Redis,
            "postgres" | "postgresql" => Backend::Postgres,
            "redis+sentinel" => Backend::RedisSentinel,
            other => return Err(format!("--backend-url: unknown scheme {other:?} (redis, postgres, redis+sentinel)")),
        };
        let (authority, path) = rest.find('/').map_or((rest, ""), |i| rest.split_at(i));
        let (userinfo, host_port) = match authority.rfind('@') {
            Some(i) => (&authority[..=i], &authority[i + 1..]),
            None => ("", authority),
        };
        if !host_port.rsplit_once(':').is_some_and(|(h, p)| !h.is_empty() && p.parse::<u16>().is_ok()) {
            return Err(format!("--backend-url {url:?}: host:port expected"));
        }
        if backend == Backend::RedisSentinel && path.trim_start_matches('/').is_empty() {
            return Err(format!("--backend-url {url:?}: the master set's name is missing"));
        }
        Ok(Self { backend, userinfo: userinfo.to_owned(), host_port: host_port.to_owned(), path: path.to_owned() })
    }

    /// The backend's (or Sentinel's) address.
    pub fn socket_addr(&self) -> Result<SocketAddr, String> {
        self.host_port
            .to_socket_addrs()
            .map_err(|e| format!("{}: {e}", self.host_port))?
            .next()
            .ok_or_else(|| format!("{}: no address", self.host_port))
    }

    /// Whether the server reaches the backend through the fault proxy.
    pub fn proxied(&self) -> bool {
        self.backend != Backend::RedisSentinel
    }

    /// The Sentinel set's master name.
    pub fn master_set(&self) -> &str {
        self.path.trim_start_matches('/')
    }

    /// The server flags for this backend, reached at `proxy` when it is proxied:
    /// broker and pub/sub adapters and the connection settings.
    pub fn server_args(&self, proxy: Option<SocketAddr>) -> Vec<String> {
        let adapter = self.backend.adapter();
        let host_port = proxy.map_or_else(|| self.host_port.clone(), |a| a.to_string());
        let mut args = vec![format!("--broker={adapter}"), format!("--pubsub={adapter}")];
        match self.backend {
            Backend::Redis => args.push(format!("--redis_url=redis://{}{host_port}{}", self.userinfo, self.path)),
            Backend::Postgres => {
                args.push(format!("--postgres_url=postgres://{}{host_port}{}", self.userinfo, self.path));
            }
            Backend::RedisSentinel => {
                args.push(format!("--redis_url=redis://{}{}", self.userinfo, self.master_set()));
                args.push(format!("--redis_sentinels={}", self.host_port));
            }
        }
        args
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum FaultKind {
    Freeze(Backend),
    Sever(Backend),
    RedisFailover,
    RpcDown,
    /// Share of calls answered with a 500 (0..=1).
    Rpc5xx(f64),
    /// Share of `-c` that stops reading (0..=1).
    StopReading(f64),
}

/// One fault of a schedule.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Fault {
    pub kind: FaultKind,
    /// From the start of the load.
    pub at: Duration,
    pub length: Duration,
}

/// The counters of a Redis fault: the broker reconnects, errs or times out.
const REDIS_COUNTERS: &[&str] =
    &["redis_broker_reconnects_total", "redis_broker_errors_total", "redis_broker_timeouts_total"];
const POSTGRES_COUNTERS: &[&str] = &["postgres_reconnects_total", "postgres_errors_total"];
const RPC_COUNTERS: &[&str] = &["rpc_error_total", "rpc_retries_total", "rpc_timeout_total"];
const SLOW_COUNTERS: &[&str] = &["disconnected_slow_clients_total", "timeout_server_msg_total"];

fn percent(share: f64) -> String {
    format!("{}%", (share * 1e4).round() / 1e2)
}

impl Fault {
    /// The fault as the spec writes it (`rpc-5xx=20%@2m0s+1m0s`).
    pub fn label(&self) -> String {
        let kind = self.kind_label();
        let go = cabby_core::utils::go_duration;
        if self.length.is_zero() {
            format!("{kind}@{}", go(self.at))
        } else {
            format!("{kind}@{}+{}", go(self.at), go(self.length))
        }
    }

    /// The fault without its times (`rpc-5xx=20%`), the same for repeats.
    pub fn kind_label(&self) -> String {
        match self.kind {
            FaultKind::Freeze(b) => format!("{}-freeze", b.adapter()),
            FaultKind::Sever(b) => format!("{}-sever", b.adapter()),
            FaultKind::RedisFailover => "redis-failover".to_owned(),
            FaultKind::RpcDown => "rpc-down".to_owned(),
            FaultKind::Rpc5xx(s) => format!("rpc-5xx={}", percent(s)),
            FaultKind::StopReading(s) => format!("stop-reading={}", percent(s)),
        }
    }

    pub fn end(&self) -> Duration {
        self.at + self.length
    }

    /// The server counters of which at least one must move during the window.
    pub fn counters(&self) -> &'static [&'static str] {
        match self.kind {
            FaultKind::Freeze(Backend::Postgres) | FaultKind::Sever(Backend::Postgres) => POSTGRES_COUNTERS,
            FaultKind::Freeze(_) | FaultKind::Sever(_) | FaultKind::RedisFailover => REDIS_COUNTERS,
            FaultKind::RpcDown | FaultKind::Rpc5xx(_) => RPC_COUNTERS,
            FaultKind::StopReading(_) => SLOW_COUNTERS,
        }
    }

    /// `[start - grace, end + settle)`: losses and client errors in this span count
    /// against the window instead of failing the run; losses after the end also
    /// count toward the recovery time, which `--max-recovery` bounds.
    pub fn tolerance(&self, grace: Duration, settle: Duration) -> (Duration, Duration) {
        (self.at.saturating_sub(grace), self.end() + settle)
    }

    /// The `pre`, `during` and `post` spans of the window ([module docs](self)).
    pub fn phases(&self, settle: Duration) -> [(Duration, Duration); 3] {
        let cleared = self.end() + settle;
        [(self.at.saturating_sub(settle), self.at), (self.at, cleared), (cleared, cleared + settle)]
    }

    /// When the window has cleared and been measured: the end of `post`.
    pub fn measured(&self, settle: Duration) -> Duration {
        self.phases(settle)[2].1
    }
}

/// Parses a schedule ([module docs](self)); `backend` is the kind of
/// `--backend-url`, if any.
pub fn parse_schedule(spec: &str, backend: Option<Backend>) -> Result<Vec<Fault>, String> {
    let mut faults = Vec::new();
    for item in spec.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let bad = |why: &str| format!("--fault-schedule {item:?}: {why}");
        let (kind, when) = item.split_once('@').ok_or_else(|| bad("no @<start>"))?;
        let (name, share) = match kind.split_once('=') {
            Some((n, v)) => {
                let pct = v.strip_suffix('%').ok_or_else(|| bad("the share needs a %"))?;
                let pct: f64 = pct.parse().map_err(|_| bad("the share is not a number"))?;
                if !(pct > 0.0 && pct <= 100.0) {
                    return Err(bad("the share must be in (0, 100]%"));
                }
                (n, Some(pct / 100.0))
            }
            None => (kind, None),
        };
        let (at, length) = match when.split_once('+') {
            Some((a, l)) => (a, Some(l)),
            None => (when, None),
        };
        let at = parse_go_duration(at).map_err(|e| bad(&e))?;
        let length = length.map(parse_go_duration).transpose().map_err(|e| bad(&e))?;
        let need_backend = |b: Backend| {
            if backend == Some(b) { Ok(b) } else { Err(bad(&format!("needs a {} --backend-url", backend_label(b)))) }
        };
        let (kind, length_rule) = match (name, share) {
            ("redis-freeze", None) => (FaultKind::Freeze(need_backend(Backend::Redis)?), Length::Required),
            ("postgres-freeze", None) => (FaultKind::Freeze(need_backend(Backend::Postgres)?), Length::Required),
            ("redis-sever", None) => (FaultKind::Sever(need_backend(Backend::Redis)?), Length::Optional),
            ("postgres-sever", None) => (FaultKind::Sever(need_backend(Backend::Postgres)?), Length::Optional),
            ("redis-failover", None) => {
                need_backend(Backend::RedisSentinel)?;
                (FaultKind::RedisFailover, Length::None)
            }
            ("rpc-down", None) => (FaultKind::RpcDown, Length::Required),
            ("rpc-5xx", Some(s)) => (FaultKind::Rpc5xx(s), Length::Required),
            ("stop-reading", Some(s)) => (FaultKind::StopReading(s), Length::Required),
            ("rpc-5xx" | "stop-reading", None) => return Err(bad("needs =<share>%")),
            (_, Some(_)) if KINDS.contains(&name) => return Err(bad("takes no share")),
            _ => return Err(bad(&format!("unknown fault (one of {})", KINDS.join(", ")))),
        };
        let length = match (length_rule, length) {
            (Length::Required, None | Some(Duration::ZERO)) => return Err(bad("needs +<length>")),
            (Length::None, Some(_)) => return Err(bad("takes no length")),
            (_, l) => l.unwrap_or_default(),
        };
        faults.push(Fault { kind, at, length });
    }
    if faults.is_empty() {
        return Err("--fault-schedule: no fault".into());
    }
    Ok(faults)
}

/// Sorts `faults` by start and checks that each starts after the previous one's
/// window was measured ([`Fault::measured`]) and outside its tolerance span, so
/// no two windows overlap.
pub fn order_schedule(faults: &mut [Fault], grace: Duration, settle: Duration) -> Result<(), String> {
    faults.sort_by_key(|f| f.at);
    for pair in faults.windows(2) {
        let (prev, next) = (&pair[0], &pair[1]);
        if next.at < prev.measured(settle) || next.tolerance(grace, settle).0 < prev.tolerance(grace, settle).1 {
            return Err(format!(
                "--fault-schedule: {} starts before the window of {} has been measured (two --fault-settle after its end)",
                next.label(),
                prev.label()
            ));
        }
    }
    Ok(())
}

const KINDS: &[&str] = &[
    "redis-freeze",
    "redis-sever",
    "redis-failover",
    "postgres-freeze",
    "postgres-sever",
    "rpc-down",
    "rpc-5xx",
    "stop-reading",
];

#[derive(Clone, Copy)]
enum Length {
    Required,
    Optional,
    None,
}

fn backend_label(b: Backend) -> &'static str {
    match b {
        Backend::Redis => "redis://",
        Backend::Postgres => "postgres://",
        Backend::RedisSentinel => "redis+sentinel://",
    }
}

/// Sends one command to a Redis server (or Sentinel) at `addr` and returns its
/// first reply line (`+OK`, `-ERR ...`).
pub async fn redis_command(addr: SocketAddr, args: &[&str]) -> Result<String, String> {
    let mut cmd = format!("*{}\r\n", args.len());
    for a in args {
        cmd.push_str(&format!("${}\r\n{a}\r\n", a.len()));
    }
    let talk = async {
        let mut s = tokio::net::TcpStream::connect(addr).await.map_err(|e| format!("{addr}: {e}"))?;
        s.write_all(cmd.as_bytes()).await.map_err(|e| format!("{addr}: {e}"))?;
        let mut line = String::new();
        BufReader::new(s).read_line(&mut line).await.map_err(|e| format!("{addr}: {e}"))?;
        Ok(line.trim_end().to_owned())
    };
    tokio::time::timeout(Duration::from_secs(5), talk).await.map_err(|_| format!("{addr}: no answer in 5s"))?
}

/// The median of `values`; `None` when there are none.
pub fn median(mut values: Vec<f64>) -> Option<f64> {
    values.sort_by(f64::total_cmp);
    let n = values.len();
    match n {
        0 => None,
        _ if n % 2 == 1 => Some(values[n / 2]),
        _ => Some((values[n / 2 - 1] + values[n / 2]) / 2.0),
    }
}

/// What a window's RSS after the recovery is judged against.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub enum RssReference {
    /// RSS when the fault started (no `--rss-control`).
    #[default]
    Pre,
    /// The `--rss-control` run's median RSS over the same span of its load
    /// (`None`: it has no sample there).
    Control(Option<f64>),
}

/// The thresholds a window is judged by, from the soak's flags.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Criteria {
    /// `--max-recovery`.
    pub max_recovery: Duration,
    /// `--p99-floor-ms`: `stop-reading`'s p99 also has to grow by this much to fail.
    pub p99_floor_ms: f64,
}

/// What one fault window measured ([`WindowReport::failures`] judges it).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct WindowReport {
    /// Why the fault could not be applied.
    pub apply_error: Option<String>,
    /// The deltas of [`Fault::counters`] from the fault's start to the end of the
    /// window; `None` when the server does not report the counter, or its value
    /// could not be read at either end.
    pub counter_deltas: Vec<(&'static str, Option<f64>)>,
    /// Broadcasts lost to regular subscriptions, POSTed before the fault's end
    /// and after it.
    pub missing_during: u64,
    pub missing_after_clear: u64,
    /// From the fault's end to the POST of the last broadcast that a live
    /// subscriber got late or not at all.
    pub recovery: Duration,
    pub rss_pre_mb: f64,
    /// The median RSS over `post`, from samples every 2 s.
    pub rss_post_median_mb: Option<f64>,
    pub rss_reference: RssReference,
    /// The median RSS over `post` of the first window with the same fault
    /// ([`Fault::kind_label`]), for a repeat judged against a control.
    pub rss_first_repeat_mb: Option<f64>,
    /// Server tasks (`goroutines_num`) when the fault started and at the end of
    /// `post`, when the server reports them.
    pub tasks: Option<(f64, f64)>,
    /// Sessions of the regular clients that the server closed inside the window.
    pub server_closed: u64,
    /// `pre` and `during` p99 delivery latency of the regular clients, when there
    /// were deliveries to measure.
    pub p99_pre_ms: Option<f64>,
    pub p99_during_ms: Option<f64>,
    /// `stop-reading`: the stalled clients and how many of them the server closed.
    pub stalled: Option<(u64, u64)>,
    /// Connections to the backend through the fault proxy when the fault started
    /// and after the recovery.
    pub backend_connections: Option<(u64, u64)>,
}

/// After the recovery the server may hold this many more backend connections
/// than when the fault started.
pub const BACKEND_SLACK: u64 = 2;

/// RSS after the recovery may exceed its reference by this share, or by
/// [`RSS_FLOOR_MB`] when that is more.
pub const RSS_TOLERANCE: f64 = 0.10;
/// The growth over its reference RSS may always show: a small process (32 MiB
/// right after the warm-up) gains more than its [`RSS_TOLERANCE`] from a few
/// allocator arenas alone.
pub const RSS_FLOOR_MB: f64 = 4.0;
/// Tasks at the end of `post` may exceed those when the fault started by this
/// share plus [`TASK_SLACK`].
pub const TASK_GROWTH: f64 = 0.10;
pub const TASK_SLACK: f64 = 2.0;
/// `stop-reading`: the regular clients' p99 during the window may reach this
/// multiple of its `pre` value.
pub const P99_FACTOR: f64 = 2.0;

impl WindowReport {
    /// The criteria the window failed, empty when it passed.
    pub fn failures(&self, fault: &Fault, criteria: &Criteria) -> Vec<String> {
        let mut out = Vec::new();
        if let Some(e) = &self.apply_error {
            out.push(format!("the fault was not applied: {e}"));
        }
        if !self.counter_deltas.iter().any(|(_, d)| d.is_some_and(|d| d > 0.0)) {
            let unknown: Vec<&str> = self.counter_deltas.iter().filter(|(_, d)| d.is_none()).map(|(c, _)| *c).collect();
            out.push(format!(
                "none of {} moved{}",
                fault.counters().join(", "),
                if unknown.is_empty() { String::new() } else { format!(" (unknown: {})", unknown.join(", ")) }
            ));
        }
        if self.recovery > criteria.max_recovery {
            out.push(format!(
                "broadcasts lost or late until {} ms after the fault ended ({} lost after it), more than --max-recovery {} ms",
                self.recovery.as_millis(),
                self.missing_after_clear,
                criteria.max_recovery.as_millis()
            ));
        }
        out.extend(self.rss_failure());
        if let (Some(first), Some(median)) = (self.rss_first_repeat_mb, self.rss_post_median_mb)
            && let Some(margin) = rss_excess(median, first)
        {
            out.push(format!(
                "RSS {median:.1} MiB after this repeat of {}, more than {margin} above {first:.1} MiB after the first",
                fault.kind_label()
            ));
        }
        if let Some((pre, post)) = self.backend_connections
            && post > pre + BACKEND_SLACK
        {
            out.push(format!("{post} backend connections after the recovery, {pre} when the fault started"));
        }
        if let Some((pre, end)) = self.tasks
            && end > pre * (1.0 + TASK_GROWTH) + TASK_SLACK
        {
            out.push(format!(
                "{end:.0} tasks after the window, more than {} (plus {TASK_SLACK:.0}) above {pre:.0} when the fault started",
                percent(TASK_GROWTH)
            ));
        }
        if matches!(fault.kind, FaultKind::StopReading(_)) {
            if self.server_closed > 0 {
                out.push(format!("the server closed {} sessions of clients that read", self.server_closed));
            }
            match self.stalled {
                Some((n, closed)) if n > 0 && closed == n => {}
                Some((n, closed)) => {
                    out.push(format!("the server closed {closed} of the {n} clients that stopped reading"));
                }
                None => out.push("no client stopped reading".into()),
            }
            match (self.p99_pre_ms, self.p99_during_ms) {
                (Some(pre), Some(during)) if during >= pre * P99_FACTOR && during - pre >= criteria.p99_floor_ms => {
                    out.push(format!(
                        "p99 {during:.2} ms during the window, at least {P99_FACTOR} times the {pre:.2} ms before{}",
                        if criteria.p99_floor_ms > 0.0 {
                            format!(" and {:.2} ms more", criteria.p99_floor_ms)
                        } else {
                            String::new()
                        }
                    ));
                }
                (Some(_), Some(_)) => {}
                _ => out.push("no deliveries to measure the p99 before or during the window".into()),
            }
        }
        out
    }

    /// The RSS criterion: the median over `post` against
    /// [`WindowReport::rss_reference`].
    fn rss_failure(&self) -> Option<String> {
        let (reference, what) = match self.rss_reference {
            RssReference::Pre => (self.rss_pre_mb, "when the fault started"),
            RssReference::Control(Some(c)) => (c, "in the control run"),
            RssReference::Control(None) => return Some("the control run has no RSS sample over the same span".into()),
        };
        let Some(median) = self.rss_post_median_mb else { return Some("no RSS sample after the recovery".into()) };
        rss_excess(median, reference).map(|margin| {
            format!("median RSS {median:.1} MiB after the recovery, more than {margin} above {reference:.1} MiB {what}")
        })
    }
}

/// The margin RSS `median` exceeds over `reference` (both in MiB), as a failure
/// names it: [`RSS_TOLERANCE`] of the reference, or [`RSS_FLOOR_MB`] when that is
/// more; `None` within it.
fn rss_excess(median: f64, reference: f64) -> Option<String> {
    let share = reference * RSS_TOLERANCE;
    let (allowed, margin) = if share >= RSS_FLOOR_MB {
        (share, percent(RSS_TOLERANCE))
    } else {
        (RSS_FLOOR_MB, format!("{RSS_FLOOR_MB} MiB"))
    };
    (median > reference + allowed).then_some(margin)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secs(s: u64) -> Duration {
        Duration::from_secs(s)
    }

    #[test]
    fn parses_schedules() {
        let f = parse_schedule("redis-freeze@60s+30s, rpc-5xx=20%@2m+1m,redis-sever@5m", Some(Backend::Redis))
            .expect("parsed");
        assert_eq!(
            vec![
                Fault { kind: FaultKind::Freeze(Backend::Redis), at: secs(60), length: secs(30) },
                Fault { kind: FaultKind::Rpc5xx(0.2), at: secs(120), length: secs(60) },
                Fault { kind: FaultKind::Sever(Backend::Redis), at: secs(300), length: Duration::ZERO },
            ],
            f
        );
        assert_eq!(
            vec!["redis-freeze@1m0s+30s", "rpc-5xx=20%@2m0s+1m0s", "redis-sever@5m0s"],
            f.iter().map(Fault::label).collect::<Vec<_>>()
        );
        let f = parse_schedule("stop-reading=5%@1m+2m,redis-failover@30s", Some(Backend::RedisSentinel)).expect("ok");
        assert_eq!(FaultKind::StopReading(0.05), f[0].kind);
        assert_eq!(FaultKind::RedisFailover, f[1].kind);
    }

    #[test]
    fn rejects_bad_schedules() {
        for (spec, backend, why) in [
            ("", None, "no fault"),
            ("redis-freeze@60s", Some(Backend::Redis), "needs +<length>"),
            ("redis-freeze@60s+30s", None, "needs a redis:// --backend-url"),
            ("postgres-sever@60s", Some(Backend::Redis), "needs a postgres://"),
            ("redis-failover@60s+5s", Some(Backend::RedisSentinel), "takes no length"),
            ("rpc-5xx@60s+5s", None, "needs =<share>%"),
            ("rpc-5xx=20@60s+5s", None, "needs a %"),
            ("rpc-5xx=0%@60s+5s", None, "(0, 100]"),
            ("rpc-down=5%@60s+5s", None, "takes no share"),
            ("rpc-up@60s", None, "unknown fault"),
            ("rpc-down+5s", None, "no @<start>"),
            ("rpc-down@x+5s", None, "invalid duration"),
        ] {
            let e = parse_schedule(spec, backend).expect_err(spec);
            assert!(e.contains(why), "{spec}: {e}");
        }
    }

    #[test]
    fn backend_urls() {
        let proxy = SocketAddr::from(([127, 0, 0, 1], 7000));
        let r = BackendUrl::parse("redis://10.0.0.2:6379/").expect("redis");
        assert_eq!(
            vec!["--broker=redis", "--pubsub=redis", "--redis_url=redis://127.0.0.1:7000/"],
            r.server_args(Some(proxy))
        );
        let p = BackendUrl::parse("postgres://cabby:pw@db:5432/cabby").expect("postgres");
        assert_eq!(
            vec!["--broker=postgres", "--pubsub=postgres", "--postgres_url=postgres://cabby:pw@127.0.0.1:7000/cabby"],
            p.server_args(Some(proxy))
        );
        let s = BackendUrl::parse("redis+sentinel://127.0.0.1:26379/mymaster").expect("sentinel");
        assert!(!s.proxied());
        assert_eq!(
            vec![
                "--broker=redis",
                "--pubsub=redis",
                "--redis_url=redis://mymaster",
                "--redis_sentinels=127.0.0.1:26379"
            ],
            s.server_args(None)
        );
        for bad in ["nats://h:1", "redis://h", "redis+sentinel://h:1", "redis://:1/"] {
            assert!(BackendUrl::parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn windows() {
        let f = Fault { kind: FaultKind::RpcDown, at: secs(60), length: secs(20) };
        assert_eq!((secs(59), secs(110)), f.tolerance(secs(1), secs(30)));
        assert_eq!([(secs(30), secs(60)), (secs(60), secs(110)), (secs(110), secs(140))], f.phases(secs(30)));
        assert_eq!(secs(140), f.measured(secs(30)));
    }

    #[test]
    fn schedules_are_ordered_and_spaced() {
        let settle = secs(30);
        let mut f = parse_schedule("rpc-5xx=20%@150s+60s,redis-freeze@60s+30s", Some(Backend::Redis)).expect("ok");
        order_schedule(&mut f, secs(1), settle).expect("90 s + 2 x 30 s settle = 150 s");
        assert_eq!(vec![secs(60), secs(150)], f.iter().map(|f| f.at).collect::<Vec<_>>());
        let mut close = parse_schedule("redis-freeze@60s+30s,rpc-down@149s+5s", Some(Backend::Redis)).expect("ok");
        let e = order_schedule(&mut close, secs(1), settle).expect_err("overlaps the post phase");
        assert!(e.contains("rpc-down@2m29s+5s starts before the window of redis-freeze@1m0s+30s"), "{e}");
        let mut graced = parse_schedule("rpc-down@60s+30s,rpc-5xx=5%@150s+5s", None).expect("ok");
        assert!(order_schedule(&mut graced, secs(31), settle).is_err(), "the tolerance spans overlap");
    }

    #[test]
    fn medians() {
        assert_eq!(None, median(Vec::new()));
        assert_eq!(Some(2.0), median(vec![3.0, 1.0, 2.0]));
        assert_eq!(Some(2.5), median(vec![4.0, 1.0, 2.0, 3.0]));
    }

    const CRITERIA: Criteria = Criteria { max_recovery: Duration::from_secs(5), p99_floor_ms: 0.0 };

    #[test]
    fn judges_windows() {
        let freeze = Fault { kind: FaultKind::Freeze(Backend::Redis), at: secs(60), length: secs(30) };
        let ok = WindowReport {
            counter_deltas: vec![("redis_broker_reconnects_total", Some(2.0)), ("redis_broker_errors_total", None)],
            rss_pre_mb: 100.0,
            rss_post_median_mb: Some(109.0),
            ..Default::default()
        };
        let fails = |r: &WindowReport, f: &Fault| r.failures(f, &CRITERIA);
        assert_eq!(Vec::<String>::new(), fails(&ok, &freeze));
        let still = WindowReport { counter_deltas: vec![("redis_broker_reconnects_total", Some(0.0))], ..ok.clone() };
        assert!(fails(&still, &freeze)[0].contains("moved"));
        let grown = WindowReport { rss_post_median_mb: Some(111.0), ..ok.clone() };
        assert!(fails(&grown, &freeze)[0].contains("more than 10% above 100.0 MiB when the fault started"));
        let unsampled = WindowReport { rss_post_median_mb: None, ..ok.clone() };
        assert!(fails(&unsampled, &freeze)[0].contains("no RSS sample after the recovery"));
        let pooled = WindowReport { backend_connections: Some((5, 7)), ..ok.clone() };
        assert_eq!(Vec::<String>::new(), fails(&pooled, &freeze));
        let leaked = WindowReport { backend_connections: Some((5, 8)), ..ok.clone() };
        assert!(fails(&leaked, &freeze)[0].contains("backend connections"));
        let tasks = WindowReport { tasks: Some((100.0, 112.0)), ..ok.clone() };
        assert_eq!(Vec::<String>::new(), fails(&tasks, &freeze), "100 x 1.1 + 2");
        let more = WindowReport { tasks: Some((100.0, 112.5)), ..ok.clone() };
        assert!(fails(&more, &freeze)[0].contains("tasks after the window"));

        let healed = WindowReport { missing_after_clear: 3, recovery: secs(5), ..ok.clone() };
        assert_eq!(Vec::<String>::new(), fails(&healed, &freeze), "within --max-recovery");
        let slow = WindowReport { missing_after_clear: 3, recovery: Duration::from_millis(5001), ..ok.clone() };
        assert!(fails(&slow, &freeze)[0].contains("until 5001 ms after the fault ended (3 lost after it)"));
    }

    #[test]
    fn small_processes_may_grow_by_the_rss_floor() {
        let freeze = Fault { kind: FaultKind::Freeze(Backend::Redis), at: secs(60), length: secs(30) };
        let small = WindowReport {
            counter_deltas: vec![("redis_broker_reconnects_total", Some(1.0))],
            rss_pre_mb: 32.0,
            rss_post_median_mb: Some(36.0),
            ..Default::default()
        };
        let fails = |r: &WindowReport| r.failures(&freeze, &CRITERIA);
        assert_eq!(Vec::<String>::new(), fails(&small), "4 MiB above 32 MiB, more than 10%");
        let over = WindowReport { rss_post_median_mb: Some(36.1), ..small.clone() };
        assert!(
            fails(&over)[0].contains("more than 4 MiB above 32.0 MiB when the fault started"),
            "{:?}",
            fails(&over)
        );
        let repeat =
            WindowReport { rss_reference: RssReference::Control(Some(32.0)), rss_first_repeat_mb: Some(32.0), ..small };
        assert_eq!(Vec::<String>::new(), fails(&repeat), "a repeat gets the same floor");
    }

    #[test]
    fn judges_rss_against_a_control() {
        let freeze = Fault { kind: FaultKind::Freeze(Backend::Redis), at: secs(60), length: secs(30) };
        let base = WindowReport {
            counter_deltas: vec![("redis_broker_reconnects_total", Some(1.0))],
            rss_pre_mb: 50.0,
            rss_post_median_mb: Some(109.0),
            rss_reference: RssReference::Control(Some(100.0)),
            ..Default::default()
        };
        let fails = |r: &WindowReport| r.failures(&freeze, &CRITERIA);
        assert_eq!(Vec::<String>::new(), fails(&base), "the control, not pre, is the reference");
        let over = WindowReport { rss_post_median_mb: Some(111.0), ..base.clone() };
        assert!(fails(&over)[0].contains("above 100.0 MiB in the control run"));
        let blind = WindowReport { rss_reference: RssReference::Control(None), ..base.clone() };
        assert!(fails(&blind)[0].contains("no RSS sample over the same span"));
        let repeat = WindowReport { rss_first_repeat_mb: Some(90.0), ..base };
        assert!(fails(&repeat)[0].contains("after this repeat of redis-freeze"));
    }

    #[test]
    fn judges_stop_reading() {
        let stall = Fault { kind: FaultKind::StopReading(0.05), at: secs(60), length: secs(60) };
        let slow = WindowReport {
            counter_deltas: vec![("disconnected_slow_clients_total", Some(10.0))],
            rss_pre_mb: 100.0,
            rss_post_median_mb: Some(100.0),
            stalled: Some((10, 10)),
            p99_pre_ms: Some(2.0),
            p99_during_ms: Some(3.9),
            ..Default::default()
        };
        assert_eq!(Vec::<String>::new(), slow.failures(&stall, &CRITERIA));
        let worse = WindowReport { p99_during_ms: Some(4.0), server_closed: 1, stalled: Some((10, 9)), ..slow.clone() };
        let f = worse.failures(&stall, &CRITERIA);
        assert_eq!(3, f.len(), "{f:?}");
        assert!(f[1].contains("closed 9 of the 10"), "{f:?}");
        // With a floor, doubling a small p99 is not enough.
        let floored = Criteria { p99_floor_ms: 5.0, ..CRITERIA };
        let doubled = WindowReport { p99_during_ms: Some(6.9), ..slow.clone() };
        assert_eq!(Vec::<String>::new(), doubled.failures(&stall, &floored));
        let much = WindowReport { p99_during_ms: Some(7.0), ..slow };
        assert!(much.failures(&stall, &floored)[0].contains("and 5.00 ms more"));
    }
}
