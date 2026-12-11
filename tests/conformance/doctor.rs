//! `cabby doctor`, a Cabby addition: the configuration is read as the server
//! reads it and each service it uses is probed, without starting the server.
//! Against the test services every check passes and the exit code is 0; with
//! one service on a closed port or silent, that check alone fails, with the
//! reason, within its time limit, and the exit code is 1. The warnings it
//! prints are the ones the server logs when it starts. AnyCable has no such
//! command, so the Go arm is not observable.

use std::net::{SocketAddr, TcpListener, TcpStream};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use cabby_testkit::fake_rpc::FakeRpc;
use cabby_testkit::fake_sentinel::FakeSentinel;
use cabby_testkit::ports::{self, Port};
use cabby_testkit::sut::{Listeners, Sut, SutOptions, scrub_env, sut_binary};
use cabby_testkit::{Backend, backend, postgres, services};

/// How long each check may take: an HTTP/2 answer from the gRPC
/// application (doctor's own limit), the HTTP RPC request timeout, opening
/// a Redis connection (connect timeout, 5 s, for each of its steps) and its
/// `PING`, a Postgres connection and its query, a NATS connection.
const GRPC_LIMIT: Duration = Duration::from_secs(5);
const HTTP_LIMIT: Duration = Duration::from_secs(3);
const REDIS_LIMIT: Duration = Duration::from_secs(30);
const POSTGRES_LIMIT: Duration = Duration::from_secs(20);
const NATS_LIMIT: Duration = Duration::from_secs(5);

/// The slack allowed past a check's limit.
const SLACK: Duration = Duration::from_secs(2);

fn rust_only() {
    if backend() == Backend::Go {
        unimplemented!("not_observable: AnyCable has no doctor command; cabby doctor is a Cabby addition");
    }
}

fn var(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set: this test needs the test services"))
}

/// Runs `cabby doctor --ignore-config-path <args>` with the server's
/// scrubbed environment; returns the exit code, the output and how long it took.
fn doctor(args: &[String]) -> (Option<i32>, String, Duration) {
    let mut cmd = Command::new(sut_binary());
    scrub_env(&mut cmd);
    cmd.arg("doctor").arg("--ignore-config-path").args(args);
    let started = Instant::now();
    let out = cmd.output().expect("running cabby doctor");
    let text = format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
    (out.status.code(), text, started.elapsed())
}

/// A loopback port nothing listens on, reserved for the test.
fn closed_port() -> Port {
    ports::reserve()
}

/// The settings of each run against the test services: gRPC RPC and the
/// Redis broker, pub/sub and streams on one Redis; HTTP RPC, the Postgres
/// broker, NATS pub/sub and streams on the Redis Cluster; the Redis broker
/// on a Sentinel-managed master.
struct Services {
    rpc: FakeRpc,
    sentinel: FakeSentinel,
    redis: services::RedisScope,
}

impl Services {
    fn start() -> Self {
        let redis = services::redis().scope("doctor");
        Self { rpc: FakeRpc::start(), sentinel: FakeSentinel::start(services::redis().addr()), redis }
    }

    fn runs(&self) -> Vec<Vec<String>> {
        let quiet = ["--allowed_origins=app.example.com", "--broadcast_key=doctor-key"];
        vec![
            vec![
                format!("--rpc_host={}", self.rpc.grpc_target()),
                "--broker=redis".into(),
                format!("--redis_url={}", self.redis.url()),
                "--broadcast_adapter=http,redisx".into(),
                quiet[0].into(),
                quiet[1].into(),
            ],
            vec![
                format!("--rpc_host={}/_anycable", self.rpc.http_url()),
                "--broker=postgres".into(),
                format!("--postgres_url={}", postgres::url()),
                "--pubsub=nats".into(),
                format!("--nats_servers={}", var("CABBY_TEST_NATS_URL")),
                "--broadcast_adapter=http,redisx".into(),
                format!("--redis_url={}", var("CABBY_TEST_REDIS_CLUSTER_URL")),
                quiet[0].into(),
                quiet[1].into(),
            ],
            vec![
                "--rpc_impl=none".into(),
                "--broker=redis".into(),
                format!("--redis_url={}", self.sentinel.implicit_url(&self.redis)),
                "--broadcast_adapter=http,redisx".into(),
                quiet[0].into(),
                quiet[1].into(),
            ],
        ]
    }
}

/// regression-for: cli/cli_test.go#TestCliConfig
/// note: cabby doctor reads the configuration as the server does and probes each service it uses: gRPC and HTTP RPC (a connection, no call), Redis (single, Cluster, Sentinel), PostgreSQL and NATS.
/// note: Against the test services every check line is ok, no line fails, and the exit code is 0.
/// note: not_observable on Go: AnyCable has no doctor command.
#[test]
fn doctor_passes_against_the_configured_services() {
    rust_only();
    let services = Services::start();
    let expected = [
        &["ok    config: ", "ok    rpc (grpc): ", "ok    redis (broker, pubsub, redisx broadcasts): "][..],
        &[
            "ok    rpc (http): ",
            "ok    redis (redisx broadcasts): cluster [",
            "ok    postgres (broker): ",
            "ok    nats (pubsub): ",
        ][..],
        &["ok    redis (broker, pubsub, redisx broadcasts): sentinels ["][..],
    ];
    for (run, expected) in services.runs().iter().zip(expected) {
        let (code, out, _) = doctor(run);
        assert_eq!(Some(0), code, "{run:?}:\n{out}");
        for line in expected {
            assert!(out.lines().any(|l| l.starts_with(line)), "{line:?} in:\n{out}");
        }
        assert!(!out.lines().any(|l| l.starts_with("fail")), "{out}");
        assert!(out.lines().last().is_some_and(|l| l.ends_with(" 0 failed, 0 warnings")), "{out}");
        assert!(!out.contains("pw_"), "no password in the report:\n{out}");
    }
}

/// regression-for: cli/cli_test.go#TestCliConfig
/// note: With one service at a time on a closed port (the gRPC and HTTP RPC hosts, the Redis URL of a single instance, a Cluster and a Sentinel, the Postgres URL, the NATS servers), exactly that check fails, naming the port, and doctor exits with 1.
/// note: Each run ends within the time limit of the failing check plus two seconds; the other checks of the run pass.
/// note: not_observable on Go: AnyCable has no doctor command.
#[test]
fn an_unreachable_service_fails_its_check_alone() {
    rust_only();
    let services = Services::start();
    let runs = services.runs();
    let (closed, other) = (closed_port(), closed_port());
    let at = format!("127.0.0.1:{}", closed.get());
    let swap = |run: usize, flag: &str, value: String| -> Vec<String> {
        runs[run]
            .iter()
            .map(|a| if a.starts_with(&format!("{flag}=")) { format!("{flag}={value}") } else { a.clone() })
            .collect()
    };
    let cases = [
        (swap(0, "--rpc_host", at.clone()), "rpc (grpc)", GRPC_LIMIT),
        (swap(1, "--rpc_host", format!("http://{at}/_anycable")), "rpc (http)", HTTP_LIMIT),
        (swap(0, "--redis_url", format!("redis://{at}")), "redis (broker, pubsub, redisx broadcasts)", REDIS_LIMIT),
        (
            swap(1, "--redis_url", format!("redis://{at},redis://127.0.0.1:{}", other.get())),
            "redis (redisx broadcasts)",
            REDIS_LIMIT,
        ),
        (
            swap(2, "--redis_url", format!("redis://{at}?master_set=mymaster")),
            "redis (broker, pubsub, redisx broadcasts)",
            REDIS_LIMIT,
        ),
        (swap(1, "--postgres_url", format!("postgres://cabby:secret@{at}/cabby")), "postgres (broker)", POSTGRES_LIMIT),
        (swap(1, "--nats_servers", format!("nats://{at}")), "nats (pubsub)", NATS_LIMIT),
    ];
    for (run, subject, limit) in cases {
        let (code, out, took) = doctor(&run);
        assert_eq!(Some(1), code, "{subject}:\n{out}");
        let failed: Vec<&str> = out.lines().filter(|l| l.starts_with("fail")).collect();
        assert_eq!(1, failed.len(), "{subject}: one check fails:\n{out}");
        assert!(failed[0].starts_with(&format!("fail  {subject}: ")), "{subject}:\n{out}");
        assert!(failed[0].contains(&closed.get().to_string()), "the reason names the port:\n{out}");
        assert!(took < limit + SLACK, "{subject}: {took:?}, limit {limit:?}");
        assert!(out.lines().last().is_some_and(|l| l.ends_with(" 1 failed, 0 warnings")), "{out}");
        assert!(!out.contains("secret"), "no password in the report:\n{out}");
    }
}

/// regression-for: cli/cli_test.go#TestCliConfig
/// note: The startup warnings the server would log are printed as warn lines after the checks (here: Redis configured with HTTP-only broadcasts, every origin allowed); they do not fail the run, which exits with 0.
/// note: not_observable on Go: AnyCable has no doctor command.
#[test]
fn startup_warnings_are_printed_and_do_not_fail_doctor() {
    rust_only();
    let services = Services::start();
    let run = vec![
        "--rpc_impl=none".to_owned(),
        format!("--redis_url={}", services.redis.url()),
        "--pubsub=none".into(),
        "--broadcast_adapter=http".into(),
        "--broadcast_key=doctor-key".into(),
    ];
    let (code, out, _) = doctor(&run);
    assert_eq!(Some(0), code, "{out}");
    assert_eq!(
        out.lines().filter(|l| l.starts_with("warn  config: ")).collect::<Vec<_>>(),
        [
            "warn  config: Redis is configured but broadcasts are HTTP only; set CABBY_BROADCAST_ADAPTER to add redis or redisx",
            "warn  config: allowed_origins allows every origin: pages on any site can open WebSocket connections in a \
             user's browser, with the user's cookies. Set allowed_origins (--allowed_origins, CABBY_ALLOWED_ORIGINS) \
             to your application's origins to silence this warning",
        ],
        "{out}"
    );
    assert!(out.ends_with("1 check, 0 failed, 2 warnings\n"), "{out}");
}

/// A listener that accepts connections and never answers; dropped, it
/// stops accepting and closes them.
struct SilentListener {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    accepting: Option<std::thread::JoinHandle<()>>,
}

fn silent_listener() -> SilentListener {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let stop = Arc::new(AtomicBool::new(false));
    let stopped = stop.clone();
    let accepting = std::thread::spawn(move || {
        let mut held = Vec::new();
        for conn in listener.incoming() {
            match conn {
                Ok(_) if stopped.load(Ordering::SeqCst) => return,
                Ok(conn) => held.push(conn),
                Err(_) => return,
            }
        }
    });
    SilentListener { addr, stop, accepting: Some(accepting) }
}

impl Drop for SilentListener {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        // Wakes the accepting thread.
        let _ = TcpStream::connect(self.addr);
        if let Some(accepting) = self.accepting.take() {
            let _ = accepting.join();
        }
    }
}

/// regression-for: cli/cli_test.go#TestCliConfig
/// note: With the gRPC RPC host, the HTTP RPC host or the NATS servers on a listener that accepts connections and never answers, exactly that check fails at its limit: 5 s for an HTTP/2 answer from the gRPC application, the 3 s HTTP request timeout, 5 s for a NATS connection.
/// note: Each run takes at least the limit and ends within the limit plus two seconds.
/// note: not_observable on Go: AnyCable has no doctor command.
#[test]
fn a_service_that_never_answers_fails_at_its_limit() {
    rust_only();
    let services = Services::start();
    let runs = services.runs();
    let silent = silent_listener();
    let at = silent.addr.to_string();
    let swap = |run: usize, flag: &str, value: String| -> Vec<String> {
        runs[run]
            .iter()
            .map(|a| if a.starts_with(&format!("{flag}=")) { format!("{flag}={value}") } else { a.clone() })
            .collect()
    };
    let cases = [
        (swap(0, "--rpc_host", at.clone()), "rpc (grpc)", "no HTTP/2 answer from", GRPC_LIMIT),
        (swap(1, "--rpc_host", format!("http://{at}/_anycable")), "rpc (http)", "no HTTP answer within 3s", HTTP_LIMIT),
        (swap(1, "--nats_servers", format!("nats://{at}")), "nats (pubsub)", "no answer within 5s", NATS_LIMIT),
    ];
    for (run, subject, reason, limit) in cases {
        let (code, out, took) = doctor(&run);
        assert_eq!(Some(1), code, "{subject}:\n{out}");
        let failed: Vec<&str> = out.lines().filter(|l| l.starts_with("fail")).collect();
        assert_eq!(1, failed.len(), "{subject}: one check fails:\n{out}");
        assert!(failed[0].starts_with(&format!("fail  {subject}: ")), "{subject}:\n{out}");
        assert!(failed[0].contains(reason), "{subject}: {reason:?} in:\n{out}");
        assert!(took >= limit && took < limit + SLACK, "{subject}: {took:?}, limit {limit:?}");
    }
}

/// The flags of two listeners of the server's own, which its start waits
/// for, from their reserved ports.
type TwoListeners = fn([u16; 2]) -> Vec<String>;

/// regression-for: cli/cli_test.go#TestCliConfig
/// note: For configurations with many startup warnings (an HTTP broadcast endpoint and an API without authorization, a non-positive RPC concurrency, WebSocket compression, with Pusher enabled too, Redis settings with HTTP-only broadcasts, the public mode, an --http_broadcast_host ignored on a port shared with the metrics endpoint, Turbo Streams with the application secret, an allowed_origins entry that never matches), the warn lines the server logs until it listens are the warn lines doctor prints for the same flags, one for one.
/// note: not_observable on Go: AnyCable has no doctor command.
#[test]
fn doctor_prints_the_warnings_the_server_logs() {
    rust_only();
    let rpc = FakeRpc::start();
    let grpc = format!("--rpc_host={}", rpc.grpc_target());
    let api_and_metrics: TwoListeners = |[api, metrics]| {
        vec![format!("--api_port={api}"), format!("--metrics_port={metrics}"), "--metrics_http=/metrics".into()]
    };
    let configs: [(Vec<&str>, TwoListeners); 4] = [
        (vec![&grpc, "--rpc_concurrency=0", "--enable_ws_compression", "--broadcast_adapter=http"], api_and_metrics),
        (
            vec![
                "--rpc_impl=none",
                "--broadcast_adapter=http",
                "--pusher_app_id=doctor",
                "--pusher_app_key=doctor-key",
                "--pusher_secret=s3cr3t",
                "--enable_ws_compression",
                "--allowed_origins=app.example.com",
            ],
            api_and_metrics,
        ),
        (
            vec![
                "--rpc_impl=none",
                "--public",
                "--broker=memory",
                "--pubsub=none",
                "--redis_url=redis://redis.invalid:6379",
                "--broadcast_adapter=http",
                "--max_subscriptions_per_session=-1",
            ],
            api_and_metrics,
        ),
        (
            vec![
                "--rpc_impl=none",
                "--broadcast_adapter=http",
                "--http_broadcast_host=10.0.0.5",
                "--secret=s3cr3t",
                "--turbo_streams",
                "--allowed_origins=FTP://files.example.com",
            ],
            |[shared, api]| {
                vec![
                    format!("--http_broadcast_port={shared}"),
                    format!("--metrics_port={shared}"),
                    "--metrics_http=/metrics".into(),
                    format!("--api_port={api}"),
                ]
            },
        ),
    ];
    for (args, extra) in configs {
        let (mut sut, ports) = Sut::try_start_with_ports(&args, &[], SutOptions::default(), |ports| Listeners {
            args: extra(ports),
            env: Vec::new(),
        })
        .unwrap_or_else(|e| panic!("{e:#}"));
        sut.process.stop(Duration::from_secs(10)).expect("the server stops");
        let output = sut.process.output();
        let started = output.split(" INF Shutting down").next().unwrap_or_default();
        let logged: Vec<&str> = started.lines().filter(|l| l.contains(" WRN ")).collect();

        let mut run = vec![
            "--host=127.0.0.1".to_owned(),
            format!("--port={}", sut.port),
            format!("--http_broadcast_port={}", sut.broadcast_port),
        ];
        run.extend(args.iter().map(|&a| a.to_owned()));
        run.extend(extra(ports));
        let (_, out, _) = doctor(&run);
        let printed: Vec<&str> = out.lines().filter_map(|l| l.strip_prefix("warn  config: ")).collect();
        assert!(!printed.is_empty(), "{out}");
        assert_eq!(logged.len(), printed.len(), "{args:?}\nserver:\n{}\ndoctor:\n{out}", logged.join("\n"));
        for warning in &printed {
            assert!(
                logged.iter().any(|l| l.contains(&format!(" WRN {warning}"))),
                "{warning:?} not logged by the server:\n{}",
                logged.join("\n")
            );
        }
    }
}

/// The server's lines until it stops, without timestamps or node ids, its
/// ports as `PORT1` (main) and `PORT2` (HTTP broadcasts), and without the
/// start line (pid and limits vary).
fn startup_lines(args: &[&str]) -> Vec<String> {
    let mut sut = Sut::start(args);
    sut.process.stop(Duration::from_secs(10)).expect("the server stops");
    let output = sut.process.output();
    let started = output.split(" INF Shutting down").next().unwrap_or_default().to_owned();
    started
        .lines()
        .filter_map(|l| l.get(24..))
        .filter(|l| !l.starts_with("INF Starting Cabby "))
        .map(|l| {
            let l = l.split(' ').filter(|word| !word.starts_with("nodeid=")).collect::<Vec<_>>().join(" ");
            l.replace(&format!(":{}/", sut.port), ":PORT1/").replace(&format!(":{}/", sut.broadcast_port), ":PORT2/")
        })
        .collect()
}

/// regression-for: cli/cli_test.go#TestCliConfig
/// note: The server logs its startup records where each component starts: the HTTP broadcast endpoint's secret derived from --secret, then its announcement when it starts (after the broadcasters before it in --broadcast_adapter); the WebSocket compression warning when the WebSocket handler is built, just before the WebSocket endpoint's announcement; the API's when it is mounted.
/// note: not_observable on Go: the records are Cabby's (D-211 and its own warnings).
///
/// The list is the server's whole start-up output for that configuration: a
/// change that adds, removes or moves a start-up line is expected to update
/// it, and the failure shows where the order changed.
#[test]
fn the_server_logs_its_startup_records_in_order() {
    rust_only();
    let lines = startup_lines(&[
        "--rpc_impl=none",
        "--secret=s3cr3t",
        "--broadcast_adapter=http",
        "--enable_ws_compression",
        "--allowed_origins=app.example.com",
    ]);
    assert_eq!(
        lines,
        [
            "INF JWT authentication is enabled (param: jid, enforced: false)",
            "INF Using channels router: $pubsub",
            "INF Using no-op (legacy) broker",
            "INF auto-generated authorization secret from the application secret context=broadcast provider=http",
            "INF Accept broadcast requests at http://127.0.0.1:PORT2/_broadcast (authorization required) \
             context=broadcast provider=http",
            "INF no RPC configured context=rpc impl=null",
            "WRN WebSocket compression is not supported; connections are not compressed context=ws",
            "INF Handle WebSocket connections at http://127.0.0.1:PORT1/cable",
            "INF Handle health requests at http://127.0.0.1:PORT1/health",
            "INF Handle API requests at http://127.0.0.1:PORT1/api (authorization required) context=api",
        ],
    );

    let redis = services::redis().scope("doctor-order");
    let (url, stream) = (format!("--redis_url={}", redis.url()), format!("--redisx_stream={}", redis.name("stream")));
    let lines = startup_lines(&[
        "--rpc_impl=none",
        "--broadcast_adapter=redisx,http",
        "--pubsub=none",
        &url,
        &stream,
        "--broadcast_key=doctor-key",
        "--allowed_origins=app.example.com",
    ]);
    let at =
        |start: &str| lines.iter().position(|l| l.starts_with(start)).unwrap_or_else(|| panic!("{start}: {lines:#?}"));
    assert!(at("INF Starting Redis broadcaster ") < at("INF Accept broadcast requests "), "{lines:#?}");
}
