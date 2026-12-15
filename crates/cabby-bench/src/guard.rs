//! `cabby-bench guard`: the watchdog of a stress run (`cargo xtask stress`,
//! `docs/stress-testing.md`).
//!
//! ```text
//! cabby-bench guard [--max-threads 2000] [--max-rss-mb 2048] [--interval 100ms]
//!     [--timeout 10m] [--process cabby] [--out guard.json] [--samples samples.csv]
//!     -- <scenario command...>
//! ```
//!
//! It runs inside the run's container, as its first process, and refuses to start
//! unless its cgroup has a pids limit and a memory limit, and unless its own
//! ceilings are below those limits: a scenario never runs without limits, and the
//! guard stops it before the container's limits are reached. It then starts the
//! scenario command, finds the server process by its command name
//! (`/proc/<pid>/comm`, `cabby` by default; the kernel keeps the first 15 bytes
//! of a name, so a longer `--process` matches by those) and samples it every
//! `--interval`:
//! threads (`Threads` in `/proc/<pid>/status`), resident memory (`VmRSS`), open
//! file descriptors (`/proc/<pid>/fd`) and CPU time (`/proc/<pid>/stat`), plus
//! the container's `pids.current` and `memory.current`.
//!
//! When the server passes `--max-threads` or `--max-rss-mb`, the container passes
//! 90% of its pids or memory limit ([`CONTAINER_SHARE`]), the run passes
//! `--timeout`, or the guard gets SIGTERM or SIGINT, the guard says so on stderr, kills the server and the scenario,
//! and exits with [`EXIT_CEILING`] or [`EXIT_TIMEOUT`]. As the container's first
//! process, its exit also ends every process left in the container. Otherwise it
//! exits with the scenario's exit code. The peaks, the CPU time and the reason
//! for a stop go to `--out` as JSON ([`GuardReport`]). A run in which no server
//! process was seen gets a warning on stderr: the server's ceilings never applied.

use std::io::Write;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use std::collections::BTreeMap;

use serde::Serialize;

use crate::resources::{stat_cpu_time, status_kb};
use crate::scenarios::{EXIT_USAGE, FlagDef, FlagError, Kind};
use crate::server::status_text;

/// Exit code when a ceiling stopped the run.
pub const EXIT_CEILING: i32 = 3;
/// Exit code when the run passed `--timeout`, or the guard got SIGTERM or SIGINT.
pub const EXIT_TIMEOUT: i32 = 4;
/// Exit code when the guard refuses to start (no container limits, ceilings
/// at or above them).
pub const EXIT_REFUSED: i32 = 5;

const NAME: &str = "guard";

const DEFS: &[FlagDef] = &[
    FlagDef {
        name: "max-threads",
        kind: Kind::Int,
        default: "2000",
        usage: "stop the run when the server has more threads than this",
    },
    FlagDef {
        name: "max-rss-mb",
        kind: Kind::Int,
        default: "2048",
        usage: "stop the run when the server's resident memory passes this many MiB",
    },
    FlagDef { name: "interval", kind: Kind::Duration, default: "100ms", usage: "sampling interval" },
    FlagDef { name: "timeout", kind: Kind::Duration, default: "10m0s", usage: "stop the run after this long" },
    FlagDef {
        name: "process",
        kind: Kind::Str,
        default: "cabby",
        usage: "command name of the server process (/proc/<pid>/comm)",
    },
    FlagDef { name: "out", kind: Kind::Str, default: "", usage: "write the JSON report to this file" },
    FlagDef { name: "samples", kind: Kind::Str, default: "", usage: "write every sample to this CSV file" },
];

/// Parsed flags and the scenario command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GuardConfig {
    pub max_threads: u64,
    pub max_rss_bytes: u64,
    pub interval: Duration,
    pub timeout: Duration,
    pub process: String,
    pub out: Option<PathBuf>,
    /// `--samples`: every sample as CSV.
    pub samples: Option<PathBuf>,
    pub command: Vec<String>,
}

/// What stopped a run.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Stop {
    /// `threads`, `rss_bytes`, `container_pids`, `container_memory_bytes`,
    /// `timeout_seconds` or `signal`.
    pub reason: String,
    pub value: f64,
    pub limit: f64,
    /// Seconds since the scenario started.
    pub at_seconds: f64,
}

impl Stop {
    /// The reason, as the guard prints it.
    pub fn describe(&self) -> String {
        match self.reason.as_str() {
            "signal" => format!("SIGTERM or SIGINT after {:.1}s", self.at_seconds),
            "timeout_seconds" => format!("the run passed its timeout of {}s", self.limit),
            r => format!("{r} {} passed the ceiling {} after {:.1}s", self.value, self.limit, self.at_seconds),
        }
    }
}

/// One sample of the server process.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Sample {
    pub threads: u64,
    pub rss_bytes: u64,
    pub fds: u64,
    pub cpu: Duration,
}

/// The guard's JSON report (`--out`).
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct GuardReport {
    pub process: String,
    pub interval_ms: u64,
    pub max_threads: u64,
    pub max_rss_bytes: u64,
    pub timeout_seconds: f64,
    /// The container's limits as the guard read them from its cgroup.
    pub container_pids_max: u64,
    pub container_memory_max_bytes: u64,
    /// Samples taken of the server process.
    pub samples: u64,
    /// Server processes seen (a harness that retries a start launches another).
    pub server_pids: Vec<u32>,
    pub peak_threads: u64,
    pub peak_rss_bytes: u64,
    pub peak_fds: u64,
    /// The most threads seen with each thread name (`/proc/<pid>/task/*/comm`):
    /// `cabby-node-task` is the task pool, `cabby-command` the command pool.
    pub peak_threads_by_name: BTreeMap<String, u64>,
    /// CPU time of the server processes (user + system) at their last sample.
    pub cpu_seconds: f64,
    pub peak_container_pids: u64,
    pub peak_container_memory_bytes: u64,
    /// `oom_kill` of the container's `memory.events` at the end.
    pub oom_kills: u64,
    /// Set when the guard stopped the run.
    pub stopped: Option<Stop>,
    /// The scenario's exit status (`<code>` or `signal <n>`), when it exited by itself.
    pub scenario_exit: Option<String>,
    pub elapsed_seconds: f64,
}

/// Parses `args`: flags, then `--` and the scenario command.
pub fn parse_args(args: &[String], stderr: &mut dyn Write) -> Result<GuardConfig, String> {
    let split = args.iter().position(|a| a == "--");
    let (flags, command) = match split {
        Some(i) => (&args[..i], args[i + 1..].to_vec()),
        None => (args, Vec::new()),
    };
    let p = match crate::scenarios::parse(NAME, DEFS, flags, stderr) {
        Ok(p) => p,
        Err(FlagError::Help) => return Err("help".into()),
        Err(FlagError::Invalid(m)) => return Err(m),
    };
    if command.is_empty() {
        return Err("no scenario command: cabby-bench guard [flags] -- <command...>".into());
    }
    let max_threads = p.int("max-threads", 2000);
    let max_rss_mb = p.int("max-rss-mb", 2048);
    if max_threads <= 0 || max_rss_mb <= 0 {
        return Err("--max-threads and --max-rss-mb must be > 0".into());
    }
    let interval = p.duration("interval", Duration::from_millis(100));
    let timeout = p.duration("timeout", Duration::from_secs(600));
    if interval.is_zero() || timeout.is_zero() {
        return Err("--interval and --timeout must be > 0".into());
    }
    let process = match p.string("process") {
        s if s.is_empty() => "cabby".to_owned(),
        s => s,
    };
    let out = p.string("out");
    let samples = p.string("samples");
    Ok(GuardConfig {
        max_threads: max_threads as u64,
        max_rss_bytes: (max_rss_mb as u64) << 20,
        interval,
        timeout,
        process,
        out: (!out.is_empty()).then(|| PathBuf::from(out)),
        samples: (!samples.is_empty()).then(|| PathBuf::from(samples)),
        command,
    })
}

/// A cgroup limit file's value: `None` for `max` (no limit), a missing file, or
/// a value of 2^62 or more (cgroup v1 writes "no limit" as a huge number).
pub fn cgroup_limit(text: Option<&str>) -> Option<u64> {
    let v = text?.trim();
    if v == "max" {
        return None;
    }
    v.parse::<u64>().ok().filter(|v| *v < (1u64 << 62))
}

/// The guard starts only with a pids limit and a memory limit on its cgroup, and
/// with ceilings below them (threads below the pids limit, RSS below the memory
/// limit), so it stops a run before the container's own limits do. Returns the
/// limits.
pub fn check_limits(pids_max: Option<u64>, memory_max: Option<u64>, cfg: &GuardConfig) -> Result<(u64, u64), String> {
    let hint = "run stress scenarios with `cargo xtask stress`, which starts them in a container with limits";
    let pids = pids_max.ok_or_else(|| format!("no pids limit on this process's cgroup: {hint}"))?;
    let memory = memory_max.ok_or_else(|| format!("no memory limit on this process's cgroup: {hint}"))?;
    if cfg.max_threads >= pids {
        return Err(format!("--max-threads {} must be below the container's pids limit {pids}", cfg.max_threads));
    }
    if cfg.max_rss_bytes >= memory {
        return Err(format!(
            "--max-rss-mb {} must be below the container's memory limit ({} MiB)",
            cfg.max_rss_bytes >> 20,
            memory >> 20
        ));
    }
    Ok((pids, memory))
}

/// A sample from `/proc/<pid>/status` and `/proc/<pid>/stat` text and an fd count.
pub fn parse_sample(status: &str, stat: &str, fds: u64) -> Sample {
    Sample {
        threads: status_kb(status, "Threads"),
        rss_bytes: status_kb(status, "VmRSS") * 1024,
        fds,
        cpu: stat_cpu_time(stat).unwrap_or_default(),
    }
}

/// The first ceiling `sample` passes, if any.
pub fn ceiling(sample: &Sample, cfg: &GuardConfig, at: Duration) -> Option<Stop> {
    let stop = |reason: &str, value: u64, limit: u64| Stop {
        reason: reason.to_owned(),
        value: value as f64,
        limit: limit as f64,
        at_seconds: at.as_secs_f64(),
    };
    if sample.threads > cfg.max_threads {
        return Some(stop("threads", sample.threads, cfg.max_threads));
    }
    if sample.rss_bytes > cfg.max_rss_bytes {
        return Some(stop("rss_bytes", sample.rss_bytes, cfg.max_rss_bytes));
    }
    None
}

/// The share of the container's pids and memory limits at which the guard stops
/// a run: what the whole container uses (the load generator, the kernel's socket
/// buffers) counts, not only the server.
pub const CONTAINER_SHARE: f64 = 0.9;

/// The container ceiling `pids_now` or `memory_now` passes, if any
/// ([`CONTAINER_SHARE`] of the limits).
pub fn container_ceiling(pids_now: u64, memory_now: u64, (pids, memory): (u64, u64), at: Duration) -> Option<Stop> {
    let check = |reason: &str, now: u64, limit: u64| {
        let ceiling = (limit as f64 * CONTAINER_SHARE).floor();
        (now as f64 > ceiling).then(|| Stop {
            reason: reason.to_owned(),
            value: now as f64,
            limit: ceiling,
            at_seconds: at.as_secs_f64(),
        })
    };
    check("container_pids", pids_now, pids).or_else(|| check("container_memory_bytes", memory_now, memory))
}

/// `oom_kill <n>` of a cgroup `memory.events` text.
pub fn oom_kills(events: &str) -> u64 {
    events.lines().find_map(|l| l.strip_prefix("oom_kill ")?.trim().parse().ok()).unwrap_or(0)
}

fn read(path: &str) -> Option<String> {
    std::fs::read_to_string(path).ok()
}

/// The first readable file of `paths` (cgroup v2 first, then v1).
fn read_first(paths: &[&str]) -> Option<String> {
    paths.iter().find_map(|p| read(p))
}

fn pids_max() -> Option<u64> {
    cgroup_limit(read_first(&["/sys/fs/cgroup/pids.max", "/sys/fs/cgroup/pids/pids.max"]).as_deref())
}

fn memory_max() -> Option<u64> {
    cgroup_limit(read_first(&["/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"]).as_deref())
}

fn container_now() -> (u64, u64) {
    let num = |paths: &[&str]| read_first(paths).and_then(|t| t.trim().parse::<u64>().ok()).unwrap_or(0);
    (
        num(&["/sys/fs/cgroup/pids.current", "/sys/fs/cgroup/pids/pids.current"]),
        num(&["/sys/fs/cgroup/memory.current", "/sys/fs/cgroup/memory/memory.usage_in_bytes"]),
    )
}

/// The bytes of a command name the kernel keeps (`TASK_COMM_LEN` less the NUL).
const COMM_LEN: usize = 15;

/// Whether `/proc/<pid>/comm` text names process `name`: the kernel cuts a
/// command name to its first [`COMM_LEN`] bytes, so a longer name matches by those.
pub fn comm_matches(comm: &[u8], name: &str) -> bool {
    let comm = comm.strip_suffix(b"\n").unwrap_or(comm);
    let name = name.as_bytes();
    comm == &name[..name.len().min(COMM_LEN)]
}

/// Processes named `name` ([`comm_matches`]), other than this one.
fn find_processes(name: &str) -> Vec<u32> {
    let me = std::process::id();
    let Ok(dir) = std::fs::read_dir("/proc") else { return Vec::new() };
    let mut pids: Vec<u32> = dir
        .flatten()
        .filter_map(|e| e.file_name().to_str()?.parse::<u32>().ok())
        .filter(|pid| *pid != me && std::fs::read(format!("/proc/{pid}/comm")).is_ok_and(|c| comm_matches(&c, name)))
        .collect();
    pids.sort_unstable();
    pids
}

/// Threads of `pid` by name.
fn threads_by_name(pid: u32) -> BTreeMap<String, u64> {
    let mut names = BTreeMap::new();
    if let Ok(dir) = std::fs::read_dir(format!("/proc/{pid}/task")) {
        for task in dir.flatten() {
            if let Ok(comm) = std::fs::read_to_string(task.path().join("comm")) {
                *names.entry(comm.trim_end().to_owned()).or_insert(0) += 1;
            }
        }
    }
    names
}

/// Keeps the larger count of each name.
pub fn merge_peaks(peaks: &mut BTreeMap<String, u64>, now: &BTreeMap<String, u64>) {
    for (name, n) in now {
        let p = peaks.entry(name.clone()).or_insert(0);
        *p = (*p).max(*n);
    }
}

fn sample_pid(pid: u32) -> Option<Sample> {
    let status = read(&format!("/proc/{pid}/status"))?;
    let stat = read(&format!("/proc/{pid}/stat")).unwrap_or_default();
    let fds = std::fs::read_dir(format!("/proc/{pid}/fd")).map_or(0, |d| d.count() as u64);
    Some(parse_sample(&status, &stat, fds))
}

/// Set when the guard gets SIGTERM or SIGINT (`docker stop`, Ctrl-C through
/// `docker run`): the run stops as for a ceiling. As the container's first
/// process, the guard would otherwise ignore both.
fn signal_flag() -> Arc<AtomicBool> {
    let flag = Arc::new(AtomicBool::new(false));
    let f = Arc::clone(&flag);
    crate::runtime::rt().spawn(async move {
        use tokio::signal::unix::{SignalKind, signal};
        let (Ok(mut int), Ok(mut term)) = (signal(SignalKind::interrupt()), signal(SignalKind::terminate())) else {
            return;
        };
        tokio::select! {
            _ = int.recv() => {}
            _ = term.recv() => {}
        }
        f.store(true, Ordering::SeqCst);
    });
    flag
}

fn kill(pid: u32) {
    let _ = Command::new("kill")
        .args(["-KILL", &pid.to_string()])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
}

/// Entry point: `cabby-bench guard [flags] -- <command...>`.
pub fn run(args: &[String], stderr: &mut dyn Write) -> i32 {
    let cfg = match parse_args(args, stderr) {
        Ok(cfg) => cfg,
        Err(e) => {
            if e != "help" {
                let _ = writeln!(stderr, "cabby-bench guard: {e}");
            }
            return EXIT_USAGE;
        }
    };
    let (pids, memory) = match check_limits(pids_max(), memory_max(), &cfg) {
        Ok(limits) => limits,
        Err(e) => {
            let _ = writeln!(stderr, "cabby-bench guard: refusing to run: {e}");
            return EXIT_REFUSED;
        }
    };
    let mut child = match Command::new(&cfg.command[0]).args(&cfg.command[1..]).stdin(Stdio::null()).spawn() {
        Ok(c) => c,
        Err(e) => {
            let _ = writeln!(stderr, "cabby-bench guard: starting {}: {e}", cfg.command[0]);
            return EXIT_USAGE;
        }
    };
    let report = watch(&cfg, (pids, memory), &mut child, stderr);
    if let Some(path) = &cfg.out {
        let json = serde_json::to_string_pretty(&report).unwrap_or_default();
        if let Err(e) = std::fs::write(path, json + "\n") {
            let _ = writeln!(stderr, "cabby-bench guard: writing {}: {e}", path.display());
        }
    }
    match &report.stopped {
        Some(stop) if stop.reason == "timeout_seconds" || stop.reason == "signal" => EXIT_TIMEOUT,
        Some(_) => EXIT_CEILING,
        None => child.try_wait().ok().flatten().and_then(|s| s.code()).unwrap_or(1),
    }
}

fn watch(cfg: &GuardConfig, (pids, memory): (u64, u64), child: &mut Child, stderr: &mut dyn Write) -> GuardReport {
    let mut r = GuardReport {
        process: cfg.process.clone(),
        interval_ms: cfg.interval.as_millis() as u64,
        max_threads: cfg.max_threads,
        max_rss_bytes: cfg.max_rss_bytes,
        timeout_seconds: cfg.timeout.as_secs_f64(),
        container_pids_max: pids,
        container_memory_max_bytes: memory,
        ..GuardReport::default()
    };
    // Last CPU time per server process.
    let mut cpu: Vec<(u32, Duration)> = Vec::new();
    let signalled = signal_flag();
    let mut samples = cfg.samples.as_ref().and_then(|p| std::fs::File::create(p).ok()).map(std::io::BufWriter::new);
    if let Some(f) = samples.as_mut() {
        let _ = writeln!(f, "seconds,pid,threads,rss_bytes,fds,cpu_seconds,container_pids,container_memory_bytes");
    }
    let start = Instant::now();
    let mut next = start;
    loop {
        if let Ok(Some(status)) = child.try_wait() {
            r.scenario_exit = Some(status_text(status));
            break;
        }
        let at = start.elapsed();
        let servers = find_processes(&cfg.process);
        let (pids_now, memory_now) = container_now();
        let mut stop = None;
        for pid in &servers {
            let Some(s) = sample_pid(*pid) else { continue };
            if !r.server_pids.contains(pid) {
                r.server_pids.push(*pid);
            }
            r.samples += 1;
            // Thread names every fifth sample, and whenever the count is a new peak.
            if r.samples % 5 == 1 || s.threads > r.peak_threads {
                merge_peaks(&mut r.peak_threads_by_name, &threads_by_name(*pid));
            }
            if let Some(f) = samples.as_mut() {
                let _ = writeln!(
                    f,
                    "{:.2},{pid},{},{},{},{:.2},{pids_now},{memory_now}",
                    at.as_secs_f64(),
                    s.threads,
                    s.rss_bytes,
                    s.fds,
                    s.cpu.as_secs_f64()
                );
            }
            r.peak_threads = r.peak_threads.max(s.threads);
            r.peak_rss_bytes = r.peak_rss_bytes.max(s.rss_bytes);
            r.peak_fds = r.peak_fds.max(s.fds);
            match cpu.iter_mut().find(|(p, _)| p == pid) {
                Some((_, c)) => *c = (*c).max(s.cpu),
                None => cpu.push((*pid, s.cpu)),
            }
            stop = stop.or_else(|| ceiling(&s, cfg, at));
        }
        r.peak_container_pids = r.peak_container_pids.max(pids_now);
        r.peak_container_memory_bytes = r.peak_container_memory_bytes.max(memory_now);
        stop = stop.or_else(|| container_ceiling(pids_now, memory_now, (pids, memory), at));
        if stop.is_none() && signalled.load(Ordering::SeqCst) {
            stop = Some(Stop { reason: "signal".into(), value: 1.0, limit: 0.0, at_seconds: at.as_secs_f64() });
        }
        if stop.is_none() && at > cfg.timeout {
            stop = Some(Stop {
                reason: "timeout_seconds".into(),
                value: (at.as_secs_f64() * 100.0).round() / 100.0,
                limit: cfg.timeout.as_secs_f64(),
                at_seconds: at.as_secs_f64(),
            });
        }
        if let Some(stop) = stop {
            let _ = writeln!(stderr, "cabby-bench guard: stopping the run: {}", stop.describe());
            for pid in &servers {
                kill(*pid);
            }
            let _ = child.kill();
            let _ = child.wait();
            r.stopped = Some(stop);
            break;
        }
        next += cfg.interval;
        let now = Instant::now();
        if next > now {
            std::thread::sleep(next - now);
        } else {
            next = now;
        }
    }
    r.cpu_seconds = cpu.iter().map(|(_, c)| c.as_secs_f64()).sum();
    r.oom_kills = read_first(&["/sys/fs/cgroup/memory.events", "/sys/fs/cgroup/memory/memory.oom_control"])
        .map_or(0, |t| oom_kills(&t));
    r.elapsed_seconds = start.elapsed().as_secs_f64();
    if let Some(w) = unwatched(&r) {
        let _ = writeln!(stderr, "cabby-bench guard: {w}");
    }
    r
}

/// The warning for a run in which no server process was seen.
fn unwatched(r: &GuardReport) -> Option<String> {
    r.server_pids.is_empty().then(|| {
        format!(
            "no process named {:?} was seen during the run: the --max-threads and --max-rss-mb ceilings did not apply",
            r.process
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    fn cfg() -> GuardConfig {
        parse_args(&args(&["--", "true"]), &mut Vec::new()).expect("defaults")
    }

    /// `/proc/<pid>/status` of a server with 513 threads (trimmed).
    const STATUS: &str = "Name:\tcabby\nUmask:\t0022\nState:\tS (sleeping)\nTgid:\t42\nPid:\t42\n\
        VmPeak:\t 2654208 kB\nVmHWM:\t   61440 kB\nVmRSS:\t   51200 kB\nThreads:\t513\n\
        SigQ:\t0/31402\n";
    /// `/proc/<pid>/stat`: the command name has a space and a parenthesis; utime
    /// 250 and stime 50 ticks.
    const STAT: &str = "42 (cabby (x) y) S 1 42 42 0 -1 4194560 3000 0 0 0 250 50 0 0 20 0 513 0 100 \
        2717908992 12800 18446744073709551615 1 1 0 0 0 0 0 4096 0 0 0 0 17 3 0 0 0 0 0";

    #[test]
    fn defaults_and_command() {
        let c = parse_args(
            &args(&["--max-threads", "600", "--", "cabby-bench", "timers", "--stalled", "10"]),
            &mut Vec::new(),
        )
        .unwrap();
        assert_eq!(600, c.max_threads);
        assert_eq!(2048 << 20, c.max_rss_bytes);
        assert_eq!(Duration::from_millis(100), c.interval);
        assert_eq!(Duration::from_secs(600), c.timeout);
        assert_eq!("cabby", c.process);
        assert_eq!(args(&["cabby-bench", "timers", "--stalled", "10"]), c.command);
        assert!(parse_args(&args(&["--max-threads", "10"]), &mut Vec::new()).is_err(), "no command");
        assert!(parse_args(&args(&["--max-threads", "0", "--", "x"]), &mut Vec::new()).is_err());
        assert!(parse_args(&args(&["--interval", "0", "--", "x"]), &mut Vec::new()).is_err());
    }

    #[test]
    fn parses_proc_text() {
        let s = parse_sample(STATUS, STAT, 7);
        assert_eq!(Sample { threads: 513, rss_bytes: 51200 * 1024, fds: 7, cpu: Duration::from_secs(3) }, s);
        // A process that has gone: empty text, zeros.
        assert_eq!(Sample::default(), parse_sample("", "", 0));
        assert_eq!(Duration::ZERO, parse_sample(STATUS, "42 (cabby", 0).cpu);
    }

    #[test]
    fn ceilings() {
        let c = cfg();
        let at = Duration::from_millis(1500);
        let under = Sample { threads: 2000, rss_bytes: 2048 << 20, ..Sample::default() };
        assert_eq!(None, ceiling(&under, &c, at), "at the ceiling is not past it");
        let threads = ceiling(&Sample { threads: 2001, ..under }, &c, at).unwrap();
        assert_eq!(
            ("threads", 2001.0, 2000.0, 1.5),
            (threads.reason.as_str(), threads.value, threads.limit, threads.at_seconds)
        );
        let rss = ceiling(&Sample { rss_bytes: (2048 << 20) + 1, ..under }, &c, at).unwrap();
        assert_eq!("rss_bytes", rss.reason);
        assert_eq!("threads 2001 passed the ceiling 2000 after 1.5s", threads.describe());
        let timeout = Stop { reason: "timeout_seconds".into(), value: 19.07, limit: 19.0, at_seconds: 19.07 };
        assert_eq!("the run passed its timeout of 19s", timeout.describe());
    }

    /// The whole container counts too: the guard stops at 90% of its pids or
    /// memory limit.
    #[test]
    fn container_ceilings() {
        let limits = (4096, 4u64 << 30);
        let at = Duration::from_secs(2);
        assert_eq!(None, container_ceiling(3686, 3865470566, limits, at));
        let p = container_ceiling(3687, 0, limits, at).unwrap();
        assert_eq!(("container_pids", 3687.0, 3686.0), (p.reason.as_str(), p.value, p.limit));
        let m = container_ceiling(10, 3865470567, limits, at).unwrap();
        assert_eq!("container_memory_bytes", m.reason);
    }

    #[test]
    fn cgroup_limits_and_refusal() {
        assert_eq!(None, cgroup_limit(Some("max\n")));
        assert_eq!(None, cgroup_limit(None));
        assert_eq!(None, cgroup_limit(Some("9223372036854771712\n")), "cgroup v1: no limit");
        assert_eq!(Some(4096), cgroup_limit(Some("4096\n")));
        let c = cfg();
        let gib4 = 4u64 << 30;
        assert_eq!(Ok((4096, gib4)), check_limits(Some(4096), Some(gib4), &c));
        assert!(check_limits(None, Some(gib4), &c).unwrap_err().contains("no pids limit"));
        assert!(check_limits(Some(4096), None, &c).unwrap_err().contains("no memory limit"));
        assert!(check_limits(Some(2000), Some(gib4), &c).unwrap_err().contains("below the container's pids limit"));
        assert!(check_limits(Some(4096), Some(2048 << 20), &c).unwrap_err().contains("below the container's memory"));
    }

    #[test]
    fn thread_name_peaks() {
        let mut peaks = BTreeMap::new();
        merge_peaks(&mut peaks, &[("cabby-node-task".to_owned(), 512), ("cabby".to_owned(), 1)].into());
        merge_peaks(&mut peaks, &[("cabby-node-task".to_owned(), 40), ("cabby-command".to_owned(), 3)].into());
        assert_eq!(Some(&512), peaks.get("cabby-node-task"));
        assert_eq!(Some(&3), peaks.get("cabby-command"));
        assert_eq!(3, peaks.len());
    }

    #[test]
    fn reads_oom_kills() {
        assert_eq!(2, oom_kills("low 0\nhigh 0\nmax 5\noom 2\noom_kill 2\noom_group_kill 0\n"));
        assert_eq!(0, oom_kills(""));
    }

    #[test]
    fn report_shape() {
        let r = GuardReport {
            stopped: Some(Stop { reason: "threads".into(), value: 2001.0, limit: 2000.0, at_seconds: 1.5 }),
            ..GuardReport::default()
        };
        let v = serde_json::to_value(&r).unwrap();
        for key in [
            "process",
            "peak_threads",
            "peak_rss_bytes",
            "peak_fds",
            "peak_threads_by_name",
            "cpu_seconds",
            "container_pids_max",
            "container_memory_max_bytes",
            "peak_container_pids",
            "oom_kills",
            "scenario_exit",
        ] {
            assert!(v.get(key).is_some(), "{key} missing: {v}");
        }
        assert_eq!("threads", v["stopped"]["reason"]);
    }

    /// The kernel keeps the first 15 bytes of a command name: a longer
    /// `--process` matches by those, a shorter one only exactly.
    #[test]
    fn command_names_match_as_the_kernel_keeps_them() {
        assert!(comm_matches(b"cabby\n", "cabby"));
        assert!(!comm_matches(b"cabby-bench\n", "cabby"));
        assert!(!comm_matches(b"cabby\n", "cabby-bench"));
        assert!(comm_matches(b"anycable-go-1.6\n", "anycable-go-1.6.23"));
        assert!(!comm_matches(b"anycable-go-1.7\n", "anycable-go-1.6.23"));
        assert!(comm_matches(b"exactly-15-byte\n", "exactly-15-byte"));
    }

    #[test]
    fn a_run_without_the_server_is_reported() {
        let r = GuardReport { process: "anycable-go".into(), ..GuardReport::default() };
        assert!(unwatched(&r).is_some_and(|w| w.starts_with("no process named \"anycable-go\" was seen")));
        assert_eq!(None, unwatched(&GuardReport { server_pids: vec![42], ..r }));
    }
}
