//! The server under test as an external process.
//!
//! The binary is `SUT_BIN`, or by backend: `target/debug/cabby` (Rust) and
//! `target/reference-bin/anycable-go` (Go, built by `cargo xtask reference-build`).
//! Both receive the same AnyCable CLI flags. Every listener gets a reserved port
//! ([`crate::ports`]), held until the server has stopped, and the server
//! inherits no `CABBY_*`, `ANYCABLE_*`, `PORT` or `REDIS_URL` variable apart
//! from [`KEPT_VARS`] and `CABBY_TEST_*` ([`scrub_env`], D-064).

use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;

use anyhow::{Context, Result, bail};

use crate::ports::{self, Port};
use crate::process::Supervised;
use crate::{Backend, backend, workspace_root};

const START_DEADLINE: Duration = Duration::from_secs(20);

pub use cabby_bench::server_env::{KEPT_VARS, scrub_env, scrubbed};

const IO_DEADLINE: Duration = Duration::from_secs(5);

/// The variable that makes Cabby use a valid `X-Request-ID` as the session id
/// (D-137; not a Pusher socket id, D-206): for tests that choose a session's
/// id through the header. AnyCable reads no `CABBY_*` variable.
pub const REQUEST_ID_AS_SESSION_ID: (&str, &str) = ("CABBY_REQUEST_ID_AS_SESSION_ID", "true");

pub fn sut_binary() -> PathBuf {
    if let Ok(p) = std::env::var("SUT_BIN") {
        return PathBuf::from(p);
    }
    let root = workspace_root();
    let path = match backend() {
        Backend::Rust => root.join("target/debug/cabby"),
        Backend::Go => root.join("target/reference-bin/anycable-go"),
    };
    assert!(path.exists(), "SUT binary {} missing: run via `cargo xtask test` or set SUT_BIN", path.display());
    path
}

pub struct Sut {
    pub process: Supervised,
    pub port: u16,
    /// The HTTP broadcast port: a separate reserved port, or `port` when
    /// [`SutOptions::separate_broadcast_port`] is off.
    pub broadcast_port: u16,
    /// Every port the server was started with, released once it has stopped.
    ports: Vec<Port>,
}

/// How [`Sut::try_start_with`] passes the isolated ports.
#[derive(Debug, Clone, Copy)]
pub struct SutOptions {
    /// Pass `--http_broadcast_port=<free port>` (the default). Off, the server
    /// keeps its own default, which is the main port when a broadcast key is
    /// configured (upstream `test-conformance-http`/`-embedded`); without a key
    /// it is a fixed port, so turn this off only together with a key.
    pub separate_broadcast_port: bool,
    /// Pass host and ports as `<env_prefix>HOST`/`<env_prefix>PORT`/
    /// `<env_prefix>HTTP_BROADCAST_PORT` instead of flags (settings entirely from
    /// the environment, like the upstream embedded target).
    pub via_env: bool,
    /// The prefix of the variables `via_env` sets: `ANYCABLE_` (the default,
    /// which both servers read) or `CABBY_` (Cabby only, D-061).
    pub env_prefix: &'static str,
    /// The host to pass (`127.0.0.1`, the default); empty, none is passed and
    /// the server picks its own (a preset's, for one).
    pub host: &'static str,
}

impl Default for SutOptions {
    fn default() -> Self {
        Self { separate_broadcast_port: true, via_env: false, env_prefix: "ANYCABLE_", host: "127.0.0.1" }
    }
}

impl Sut {
    /// Starts the server with extra CLI `args` and waits until it accepts connections.
    pub fn start(args: &[&str]) -> Self {
        Self::try_start(args, &[]).unwrap_or_else(|e| panic!("{e:#}"))
    }

    /// Starts the server, retrying with new ports if a listener could not bind
    /// because something outside [`crate::ports`] listens on its port, or if
    /// embedded NATS missed its start bound (see [`retry_reason`]).
    pub fn try_start(args: &[&str], env: &[(&str, &str)]) -> Result<Self> {
        Self::try_start_with(args, env, SutOptions::default())
    }

    /// [`Sut::try_start`] with explicit [`SutOptions`].
    pub fn try_start_with(args: &[&str], env: &[(&str, &str)], options: SutOptions) -> Result<Self> {
        Self::try_start_with_ports(args, env, options, |[]| Listeners::default()).map(|(sut, [])| sut)
    }

    /// [`Sut::try_start`] with one more listener of the server's own: `flag`
    /// with `{port}` replaced by its port, such as `--api_port={port}`.
    /// Returns the server and that port.
    pub fn try_start_with_port(args: &[&str], env: &[(&str, &str)], flag: &str) -> Result<(Self, u16)> {
        Self::try_start_with_ports(args, env, SutOptions::default(), |[p]| Listeners {
            args: vec![flag.replace("{port}", &p.to_string())],
            env: Vec::new(),
        })
        .map(|(sut, [p])| (sut, p))
    }

    /// [`Sut::try_start_with`] for a server with `N` more listeners of its own,
    /// such as `--api_port` or `--pusher_api_port`: `listeners` turns `N`
    /// reserved ports into arguments and variables. Every attempt gets new
    /// ports, so a retry after a collision does not reuse a taken port, and
    /// waits until the server listens on each of them, so a listener that fails
    /// after the main one is retried too. The ports must be the server
    /// process's own listeners (not a child's, such as Cabby's embedded
    /// `nats-server`). Returns the server and the ports it listens on.
    pub fn try_start_with_ports<const N: usize>(
        args: &[&str],
        env: &[(&str, &str)],
        options: SutOptions,
        listeners: impl Fn([u16; N]) -> Listeners,
    ) -> Result<(Self, [u16; N])> {
        Self::start_reserving(args, env, options, listeners, true)
    }

    /// [`Sut::try_start_with_ports`] for ports the server does not listen on
    /// itself, such as those of Cabby's embedded `nats-server` (a child
    /// process): they are reserved and renewed on every attempt the same way,
    /// but the start does not wait for them; the caller waits for what listens
    /// there. A start that fails because one of them is taken is retried with
    /// new ones when the server exits before it listens on its main port, as
    /// both servers do when embedded NATS can't bind.
    pub fn try_start_with_reserved<const N: usize>(
        args: &[&str],
        env: &[(&str, &str)],
        options: SutOptions,
        listeners: impl Fn([u16; N]) -> Listeners,
    ) -> Result<(Self, [u16; N])> {
        Self::start_reserving(args, env, options, listeners, false)
    }

    fn start_reserving<const N: usize>(
        args: &[&str],
        env: &[(&str, &str)],
        options: SutOptions,
        listeners: impl Fn([u16; N]) -> Listeners,
        wait_for_extra: bool,
    ) -> Result<(Self, [u16; N])> {
        let ((mut sut, extra), leases) = retry_with_fresh_ports(N + 2, |ports| {
            let (main, extra) = ports.split_at(2);
            let extra: [u16; N] = extra.try_into().expect("N extra ports");
            let more = listeners(extra);
            let mut all_args = args.to_vec();
            all_args.extend(more.args.iter().map(String::as_str));
            let mut all_env = env.to_vec();
            all_env.extend(more.env.iter().map(|(k, v)| (k.as_str(), v.as_str())));
            let broadcast_port = if options.separate_broadcast_port { main[1] } else { main[0] };
            let wait: &[u16] = if wait_for_extra { &extra } else { &[] };
            Self::start_once(&all_args, &all_env, options, main[0], broadcast_port, wait).map(|sut| (sut, extra))
        })?;
        sut.ports = leases;
        Ok((sut, extra))
    }

    fn start_once(
        args: &[&str],
        env: &[(&str, &str)],
        options: SutOptions,
        port: u16,
        broadcast_port: u16,
        extra_ports: &[u16],
    ) -> Result<Self> {
        let mut cmd = Command::new(sut_binary());
        scrub_env(&mut cmd);
        cmd.env("ANYCABLE_DISABLE_TELEMETRY", "true");
        cmd.envs(env.iter().copied());
        if options.via_env {
            let prefix = options.env_prefix;
            if !options.host.is_empty() {
                cmd.env(format!("{prefix}HOST"), options.host);
            }
            cmd.env(format!("{prefix}PORT"), port.to_string());
            if options.separate_broadcast_port {
                cmd.env(format!("{prefix}HTTP_BROADCAST_PORT"), broadcast_port.to_string());
            }
        } else {
            if !options.host.is_empty() {
                cmd.arg(format!("--host={}", options.host));
            }
            cmd.arg(format!("--port={port}"));
            if options.separate_broadcast_port {
                cmd.arg(format!("--http_broadcast_port={broadcast_port}"));
            }
        }
        cmd.args(args);
        let mut process = Supervised::spawn("sut", cmd)?;
        process.wait_listening(SocketAddr::from(([127, 0, 0, 1], port)), START_DEADLINE)?;
        for &p in extra_ports {
            process.wait_listening(SocketAddr::from(([127, 0, 0, 1], p)), START_DEADLINE)?;
        }
        Ok(Self { process, port, broadcast_port, ports: Vec::new() })
    }

    pub fn addr(&self) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], self.port))
    }

    /// Kills the server (SIGKILL), as a crash: it writes nothing more.
    pub fn kill(mut self) {
        self.process.kill().expect("the server is killed");
    }

    /// Performs a WebSocket opening handshake on `path` and returns the HTTP status.
    pub fn handshake_status(&self, path: &str, headers: &[(&str, &str)]) -> u16 {
        handshake_status(self.addr(), path, headers).unwrap_or_else(|e| {
            self.process.propagate_pending();
            panic!("handshake failed: {e:#}\nSUT output:\n{}", self.process.output())
        })
    }
}

/// Arguments and environment variables for the extra listeners of
/// [`Sut::try_start_with_ports`].
#[derive(Debug, Default)]
pub struct Listeners {
    pub args: Vec<String>,
    pub env: Vec<(String, String)>,
}

const START_ATTEMPTS: usize = 3;

/// Runs `attempt` with `count` reserved ports, again with new ones (up to
/// [`START_ATTEMPTS`] times, each retry logged) while it fails for a reason
/// another attempt can clear ([`retry_reason`]). Returns the result and the
/// ports, which the caller holds for as long as anything uses them; the ports
/// of a failed attempt are retired, since one of them may be taken.
fn retry_with_fresh_ports<T>(count: usize, mut attempt: impl FnMut(&[u16]) -> Result<T>) -> Result<(T, Vec<Port>)> {
    let mut last = None;
    for n in 1..=START_ATTEMPTS {
        let leases: Vec<Port> = (0..count).map(|_| ports::reserve()).collect();
        let numbers: Vec<u16> = leases.iter().map(Port::get).collect();
        match attempt(&numbers) {
            Ok(t) => return Ok((t, leases)),
            Err(e) => match retry_reason(&e) {
                Some(reason) => {
                    eprintln!("sut: attempt {n} of {START_ATTEMPTS} with ports {numbers:?}: {reason}; {e:#}");
                    leases.into_iter().for_each(Port::retire);
                    last = Some(e);
                }
                None => return Err(e),
            },
        }
    }
    Err(last.expect("at least one attempt")).context(format!("{START_ATTEMPTS} attempts failed to start"))
}

/// Why a failed start is worth another attempt, if it is: a listener's port
/// was taken ([`port_taken`]), or embedded NATS did not accept connections
/// within its 5 s start bound (both servers: `failed to start NATS server
/// within 5 seconds`), which a busy machine can make a `nats-server` child
/// miss. A server that never starts fails every attempt.
fn retry_reason(e: &anyhow::Error) -> Option<&'static str> {
    if port_taken(e) {
        Some("a port is taken")
    } else if format!("{e:#}").contains("failed to start NATS server within") {
        Some("embedded NATS missed its start bound")
    } else {
        None
    }
}

/// Whether a start failed because a listener's port was taken: Go prints
/// `listen tcp <addr>: bind: address already in use`, Cabby `listen tcp <addr>:
/// Address already in use (os error 48)` (98 on Linux).
fn port_taken(e: &anyhow::Error) -> bool {
    format!("{e:#}").to_ascii_lowercase().contains("address already in use")
}

impl Drop for Sut {
    fn drop(&mut self) {
        let _ = self.process.stop(Duration::from_secs(5));
    }
}

/// Raw RFC 6455 opening handshake; returns the response status code.
pub fn handshake_status(addr: SocketAddr, path: &str, headers: &[(&str, &str)]) -> Result<u16> {
    let mut stream = TcpStream::connect_timeout(&addr, IO_DEADLINE).context("connecting")?;
    stream.set_read_timeout(Some(IO_DEADLINE))?;
    stream.set_write_timeout(Some(IO_DEADLINE))?;
    let mut req = format!(
        "GET {path} HTTP/1.1\r\nHost: {addr}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\
         Sec-WebSocket-Protocol: actioncable-v1-json\r\n"
    );
    for (k, v) in headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str("\r\n");
    stream.write_all(req.as_bytes())?;
    let mut line = String::new();
    BufReader::new(stream).read_line(&mut line).context("reading status line")?;
    let code = line.split_whitespace().nth(1).and_then(|c| c.parse().ok());
    match code {
        Some(c) => Ok(c),
        None => bail!("malformed status line {line:?}"),
    }
}

/// A configuration file under `target/tmp`, removed on drop.
pub struct ConfigFile(PathBuf);

impl ConfigFile {
    pub fn new(tag: &str, toml: &str) -> Self {
        let dir = workspace_root().join("target/tmp");
        std::fs::create_dir_all(&dir).expect("creating target/tmp");
        let path = dir.join(format!("conformance-{tag}-{}.toml", crate::unique_suffix()));
        std::fs::write(&path, toml).expect("writing the configuration file");
        Self(path)
    }

    /// `--config-path=<file>`.
    pub fn flag(&self) -> String {
        format!("--config-path={}", self.0.display())
    }
}

impl Drop for ConfigFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Two files with the same tag (tests running in parallel) are separate:
    /// neither overwrites the other, and dropping one keeps the other.
    #[test]
    fn config_files_with_the_same_tag_are_separate() {
        let a = ConfigFile::new("same-tag", "a = 1\n");
        let b = ConfigFile::new("same-tag", "b = 2\n");
        assert_ne!(a.0, b.0);
        drop(a);
        assert_eq!("b = 2\n", std::fs::read_to_string(&b.0).expect("the second file"));
    }

    /// Pins D-064: servers under test inherit no server configuration.
    #[test]
    fn server_config_variables_are_scrubbed() {
        let vars = [
            "ANYCABLE_PORT",
            "CABBY_PORT",
            "CABBY_REDIS_URL",
            "CABBY_BACKEND",
            "CABBY_NATS_SERVER",
            "CABBY_NATS_SERVER_BIN",
            "CABBY_TEST_REDIS_URL",
            "PATH",
            "PORT",
        ];
        assert_eq!(scrubbed(vars), vec!["ANYCABLE_PORT", "CABBY_PORT", "CABBY_REDIS_URL", "CABBY_BACKEND", "PORT"]);
        assert_eq!(scrubbed(["REDIS_URL", "HOME"]), vec!["REDIS_URL"]);
    }

    /// What each server prints when a listener's port is taken (captured from
    /// the binaries), as [`Supervised::wait_listening`] reports it.
    fn exited_with(line: &str) -> anyhow::Error {
        anyhow::anyhow!("sut exited (exit status: 1) before listening on 127.0.0.1:50695. Output:\n{line}")
    }

    #[test]
    fn port_collisions_are_recognized_in_both_servers_texts() {
        for line in [
            "WebSocket server at http://127.0.0.1:50695 stopped: listen tcp 127.0.0.1:50695: Address already in use (os error 48)",
            "API HTTP server at http://127.0.0.1:50695 stopped: listen tcp 127.0.0.1:50695: Address already in use (os error 98)",
            "listen tcp 127.0.0.1:50695: bind: address already in use",
        ] {
            assert!(port_taken(&exited_with(line)), "{line}");
        }
        assert!(!port_taken(&exited_with("dial tcp 127.0.0.1:6379: connect: connection refused")));
    }

    /// A collision is retried with new ports; another error is not retried.
    #[test]
    fn a_port_collision_is_retried_with_fresh_ports() {
        let mut seen: Vec<Vec<u16>> = Vec::new();
        let taken = "listen tcp 127.0.0.1:50695: Address already in use (os error 48)";
        let (n, ports) = retry_with_fresh_ports(2, |ports| {
            seen.push(ports.to_vec());
            if seen.len() == 1 { Err(exited_with(taken)) } else { Ok(seen.len()) }
        })
        .expect("the second attempt starts");
        assert_eq!((2, seen[1].clone()), (n, ports.iter().map(Port::get).collect()));
        assert!(seen[1].iter().all(|p| !seen[0].contains(p)), "new ports: {seen:?}");

        let mut calls = 0;
        let e = retry_with_fresh_ports(0, |_| -> Result<()> {
            calls += 1;
            Err(exited_with("no such file"))
        })
        .expect_err("not a collision");
        assert_eq!(1, calls, "{e:#}");

        let e = retry_with_fresh_ports(0, |_| -> Result<()> { Err(exited_with(taken)) }).expect_err("always taken");
        assert!(format!("{e:#}").starts_with("3 attempts failed to start"), "{e:#}");
    }

    /// Embedded NATS that misses its 5 s start bound (both servers print the
    /// same cause) is started again, as a busy machine can delay it; three
    /// misses in a row still fail.
    #[test]
    fn an_embedded_nats_start_past_its_bound_is_retried() {
        let late = "failed to start embedded NATS server, cause: failed to start NATS server within 5 seconds";
        let mut calls = 0;
        let (n, _) = retry_with_fresh_ports(1, |_| {
            calls += 1;
            if calls == 1 { Err(exited_with(late)) } else { Ok(calls) }
        })
        .expect("the second attempt starts");
        assert_eq!(2, n);

        let e = retry_with_fresh_ports(1, |_| -> Result<()> { Err(exited_with(late)) }).expect_err("always late");
        assert!(format!("{e:#}").starts_with("3 attempts failed to start"), "{e:#}");
    }
}
