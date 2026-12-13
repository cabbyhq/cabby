//! The start of a graceful shutdown, before the server stops (see
//! `docs/configuration.md`, "Shutdown"). From the signal on, health answers
//! `503`; connections are still accepted for `--shutdown_delay`; then, with a
//! `--shutdown_drain_window`, the listener closes and the sessions close one
//! by one, each at a uniformly random time within the window. The shutdown
//! steps after it (long-running responses, the node and its Disconnect calls)
//! get the time left.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use cabby_core::utils::go_duration;
use tokio_util::sync::CancellationToken;

use super::CliError;
use super::session_options::secs;
use crate::node::Node;
use crate::rpc::Context;
use crate::server::HttpServer;

/// What the timeline acts on.
pub(super) trait Target {
    /// Health answers `503` from now on.
    fn stop_reporting_healthy(&self);
    /// No new connection is accepted on the main port from now on (by any
    /// of its handlers: health, and `/metrics`, HTTP broadcasts or the API
    /// when they share it).
    fn stop_accepting(&self);
    /// Closes the sessions over `window`, until `ctx` ends; whether every
    /// one was closed and detached in time.
    fn drain(&self, window: Duration, ctx: &Context) -> impl Future<Output = bool> + Send;
}

/// `--shutdown_delay` and `--shutdown_drain_window` (0 or less: none).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Timeline {
    delay: Duration,
    window: Duration,
}

impl Timeline {
    pub(super) fn new(delay_secs: i64, window_secs: i64) -> Self {
        Self { delay: secs(delay_secs), window: secs(window_secs) }
    }

    /// Runs the timeline until the drain is over, or until `ctx` ends (a
    /// second signal, or the shutdown timeout). Fails when `ctx` cut it
    /// short, or the drain left sessions to the shutdown.
    pub(super) async fn run(self, target: &impl Target, ctx: &Context) -> Result<(), CliError> {
        target.stop_reporting_healthy();
        if ctx.until_done(tokio::time::sleep(self.delay)).await.is_none() {
            return Err(cut_short(ctx));
        }
        if self.window.is_zero() {
            return Ok(());
        }
        target.stop_accepting();
        if target.drain(self.window, ctx).await { Ok(()) } else { Err(cut_short(ctx)) }
    }
}

/// Why the timeline did not finish: `ctx` ended (`context canceled`, `context
/// deadline exceeded`), or else the window did with sessions left.
fn cut_short(ctx: &Context) -> CliError {
    CliError(ctx.err().map_or_else(|| DRAIN_UNFINISHED.to_owned(), |e| e.to_string()))
}

/// The timeline's error when the window ends with sessions left to detach.
const DRAIN_UNFINISHED: &str = "drain window over with closed sessions left to detach";

/// The least time the delay and the drain window leave the shutdown steps
/// after them: 20 % of `timeout`, and at least 5 s.
fn reserve(timeout: Duration) -> Duration {
    (timeout / 5).max(Duration::from_secs(5))
}

/// Fails when a drain window is set and `--shutdown_delay` plus
/// `--shutdown_drain_window` exceeds `--shutdown_timeout` less its
/// [`reserve`]. Without a window, any delay is accepted.
pub(super) fn validate(delay_secs: i64, window_secs: i64, timeout_secs: i64) -> Result<(), CliError> {
    let Timeline { delay, window } = Timeline::new(delay_secs, window_secs);
    if window.is_zero() {
        return Ok(());
    }
    let timeout = secs(timeout_secs);
    let allowed = timeout.saturating_sub(reserve(timeout));
    let total = delay.saturating_add(window);
    if total <= allowed {
        return Ok(());
    }
    Err(CliError(format!(
        "--shutdown_delay ({}) plus --shutdown_drain_window ({}) is {}, more than the {} that --shutdown_timeout ({}) \
         allows: the shutdown keeps 20% of its timeout, and at least 5s, for the steps after the drain. Raise \
         --shutdown_timeout or shorten the delay or the window",
        go_duration(delay),
        go_duration(window),
        go_duration(total),
        go_duration(allowed),
        go_duration(timeout),
    )))
}

/// The main server, its health endpoint's switch and the node.
pub(super) struct Server {
    pub(super) stopping: CancellationToken,
    pub(super) http: Arc<HttpServer>,
    pub(super) node: Arc<Node>,
}

impl Target for Server {
    fn stop_reporting_healthy(&self) {
        self.stopping.cancel();
    }

    fn stop_accepting(&self) {
        self.http.stop_accepting();
    }

    fn drain(&self, window: Duration, ctx: &Context) -> impl Future<Output = bool> + Send {
        self.node.drain(window, ctx)
    }
}

#[cfg(test)]
mod tests {
    use std::io::{BufRead as _, BufReader, Read as _, Write as _};
    use std::net::{SocketAddr, TcpStream};
    use std::sync::Mutex;

    use cabby_core::broker::Broker as _;
    use tokio::time::Instant;

    use super::*;

    const DELAY: Duration = Duration::from_secs(10);
    const WINDOW: Duration = Duration::from_secs(20);
    const TIMEOUT: Duration = Duration::from_secs(60);

    /// A target recording, on the paused clock, when each step happened; its
    /// drain lasts the window.
    #[derive(Default)]
    struct Recorded(Mutex<Vec<(&'static str, Instant)>>);

    impl Recorded {
        fn record(&self, step: &'static str) {
            self.0.lock().unwrap().push((step, Instant::now()));
        }

        /// The steps, with their times from `start`.
        fn steps(&self, start: Instant) -> Vec<(&'static str, Duration)> {
            self.0.lock().unwrap().iter().map(|(step, at)| (*step, *at - start)).collect()
        }
    }

    impl Target for Recorded {
        fn stop_reporting_healthy(&self) {
            self.record("unhealthy");
        }

        fn stop_accepting(&self) {
            self.record("listener closed");
        }

        async fn drain(&self, window: Duration, ctx: &Context) -> bool {
            self.record("drain");
            let drained = ctx.until_done(tokio::time::sleep(window)).await.is_some();
            self.record("drained");
            drained
        }
    }

    /// A target whose drain leaves sessions to the shutdown.
    struct LeavesSessions;

    impl Target for LeavesSessions {
        fn stop_reporting_healthy(&self) {}
        fn stop_accepting(&self) {}
        async fn drain(&self, _: Duration, _: &Context) -> bool {
            false
        }
    }

    /// The shutdown context a signal sets: the shutdown timeout from now.
    fn signalled() -> Context {
        Context::default().with_timeout(TIMEOUT)
    }

    /// Pins D-201: health answers 503 at the signal, the listener closes after the
    /// delay, the drain lasts the window; the steps after it get the timeout
    /// less the delay and the window.
    #[tokio::test(start_paused = true)]
    async fn the_steps_follow_the_delay_and_the_window() {
        let (target, ctx, start) = (Recorded::default(), signalled(), Instant::now());

        assert_eq!(Ok(()), Timeline::new(10, 20).run(&target, &ctx).await);

        let expected = vec![
            ("unhealthy", Duration::ZERO),
            ("listener closed", DELAY),
            ("drain", DELAY),
            ("drained", DELAY + WINDOW),
        ];
        assert_eq!(expected, target.steps(start));
        assert_eq!(start + DELAY + WINDOW, Instant::now());
        let budget = ctx.deadline.expect("a deadline") - Instant::now();
        assert_eq!(TIMEOUT - DELAY - WINDOW, budget, "the time left for the Disconnect calls");
    }

    /// Pins D-201: without a window, health answers 503 from the signal, the delay is
    /// waited as before, and nothing else happens: the listener closes in
    /// the server's shutdown step, as before.
    #[tokio::test(start_paused = true)]
    async fn without_a_window_only_health_changes() {
        for (delay, window) in [(10, 0), (10, -5), (0, 0)] {
            let (target, ctx, start) = (Recorded::default(), signalled(), Instant::now());

            assert_eq!(Ok(()), Timeline::new(delay, window).run(&target, &ctx).await, "{delay}, {window}");

            assert_eq!(vec![("unhealthy", Duration::ZERO)], target.steps(start), "{delay}, {window}");
            assert_eq!(start + secs(delay), Instant::now());
        }
    }

    /// A second signal during the delay ends the timeline at once, without a
    /// drain; so does the shutdown timeout. Either fails the step.
    #[tokio::test(start_paused = true)]
    async fn a_second_signal_or_the_timeout_ends_the_delay() {
        let (target, ctx, start) = (Recorded::default(), signalled(), Instant::now());
        let cancel = ctx.cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(3)).await;
            cancel.cancel();
        });
        let cancelled = Timeline::new(10, 20).run(&target, &ctx).await;
        assert_eq!(Err(CliError("context canceled".into())), cancelled);
        assert_eq!(vec![("unhealthy", Duration::ZERO)], target.steps(start));
        assert_eq!(start + Duration::from_secs(3), Instant::now());

        let (target, start) = (Recorded::default(), Instant::now());
        let timed_out =
            Timeline::new(10, 20).run(&target, &Context::default().with_timeout(Duration::from_secs(4))).await;
        assert_eq!(Err(CliError("context deadline exceeded".into())), timed_out);
        assert_eq!(vec![("unhealthy", Duration::ZERO)], target.steps(start));
        assert_eq!(start + Duration::from_secs(4), Instant::now());
    }

    /// A drain that the shutdown timeout ends, or that leaves sessions to
    /// the shutdown, fails the step. Before, the step returned `Ok`.
    #[tokio::test(start_paused = true)]
    async fn a_drain_that_does_not_finish_fails_the_step() {
        let ctx = Context::default().with_timeout(Duration::from_secs(15));
        let timed_out = Timeline::new(10, 20).run(&Recorded::default(), &ctx).await;
        assert_eq!(Err(CliError("context deadline exceeded".into())), timed_out);

        let left = Timeline::new(10, 20).run(&LeavesSessions, &signalled()).await;
        assert_eq!(Err(CliError("drain window over with closed sessions left to detach".into())), left);
    }

    /// Pins D-201: the delay plus the window may take the shutdown timeout less 20 % of
    /// it, and less 5 s at least; more fails, naming the three values. Without
    /// a window any delay is accepted, as before.
    #[test]
    fn the_delay_and_the_window_must_leave_time_for_the_steps_after_them() {
        // 20 % of 60 s is 12 s: 48 s are allowed.
        assert_eq!(Ok(()), validate(18, 30, 60));
        assert_eq!(Ok(()), validate(0, 48, 60));
        assert_eq!(
            Err(CliError(
                "--shutdown_delay (19s) plus --shutdown_drain_window (30s) is 49s, more than the 48s that \
                 --shutdown_timeout (1m0s) allows: the shutdown keeps 20% of its timeout, and at least 5s, for the \
                 steps after the drain. Raise --shutdown_timeout or shorten the delay or the window"
                    .into()
            )),
            validate(19, 30, 60)
        );
        // 20 % of 27 s is 5.4 s: 21.6 s are allowed.
        assert_eq!(Ok(()), validate(1, 20, 27));
        assert!(
            validate(2, 20, 27).unwrap_err().0.contains("is 22s, more than the 21.6s that --shutdown_timeout (27s)")
        );
        // 20 % of 20 s is 4 s, less than 5 s: 15 s are allowed.
        assert_eq!(Ok(()), validate(5, 10, 20));
        assert!(validate(6, 10, 20).unwrap_err().0.contains("is 16s, more than the 15s"));
        // A timeout of 5 s or less leaves no room for a window.
        assert!(validate(0, 1, 5).unwrap_err().0.contains("more than the 0s that --shutdown_timeout (5s)"));
        // Without a window: any delay, as before.
        for (delay, window) in [(30, 0), (100, 0), (100, -1)] {
            assert_eq!(Ok(()), validate(delay, window, 30));
        }
        assert_eq!(Ok(()), validate(i64::MAX, 0, 30));
        assert!(validate(i64::MAX, i64::MAX, i64::MAX).is_err());
    }

    // --- Over real sockets ---------------------------------------------------

    /// The status line and body of a request on a new connection.
    fn get(addr: SocketAddr, target: &str) -> String {
        let mut s = TcpStream::connect(addr).expect("the server accepts");
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        write!(s, "GET {target} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").unwrap();
        let mut out = String::new();
        let _ = s.read_to_string(&mut out);
        out
    }

    fn health_server(stopping: &CancellationToken) -> Arc<HttpServer> {
        let srv = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
        srv.setup_handler("/health", crate::server::health_endpoint_until(stopping.clone()));
        srv.start().unwrap();
        srv
    }

    /// Pins D-201: health answers 200 until the server is stopping, then 503 with a
    /// plain-text body.
    #[test]
    fn health_answers_503_once_stopping() {
        let stopping = CancellationToken::new();
        let srv = health_server(&stopping);
        let addr = srv.local_addr().unwrap();
        let ok = get(addr, "/health");
        assert!(ok.starts_with("HTTP/1.1 200 OK\r\n"), "{ok}");
        assert!(ok.ends_with("stayin' alive."), "{ok}");

        stopping.cancel();
        let stopped = get(addr, "/health");
        assert!(stopped.starts_with("HTTP/1.1 503 Service Unavailable\r\n"), "{stopped}");
        assert!(stopped.contains("Content-Type: text/plain; charset=utf-8\r\n"), "{stopped}");
        assert!(stopped.ends_with("\r\n\r\nShutting down\n"), "{stopped}");
        srv.shutdown();
    }

    /// The node of [`Served`], with metrics, and a Durable Streams endpoint
    /// with public streams and one message in `s`, on a started server with
    /// health.
    struct Served {
        node: Arc<Node>,
        metrics: Arc<crate::metrics::Metrics>,
        srv: Arc<HttpServer>,
        stopping: CancellationToken,
        addr: SocketAddr,
    }

    impl Served {
        fn new() -> Self {
            let mut sconf = cabby_core::streams::Config::new();
            sconf.public = true;
            let streams = Arc::new(cabby_core::streams::StreamsController::for_config(&sconf));
            let metrics = Arc::new(crate::metrics::Metrics::new(Vec::new(), 0));
            let node = Node::new(
                crate::node::Config::new(),
                vec![
                    crate::node::NodeOption::Controller(streams.clone()),
                    crate::node::NodeOption::Instrumenter(metrics.clone()),
                ],
            );
            let subscriber = Arc::new(crate::node::LegacySubscriber::new(node.clone()));
            let memory = Arc::new(cabby_core::broker::Memory::new(
                Some(subscriber as Arc<dyn cabby_core::broker::Broadcaster>),
                None,
                &cabby_core::broker::Config::new(),
                Arc::new(cabby_core::broker::SystemClock),
            ));
            memory.set_epoch("ep");
            node.set_broker(memory.clone());
            memory.start().unwrap();
            node.start().unwrap();
            let msg = cabby_core::common::StreamMessage { stream: "s".into(), data: "1".into(), ..Default::default() };
            memory.handle_broadcast(&msg).unwrap();

            let mut conf = crate::ds::Config::new();
            conf.skip_auth = true;
            let stopping = CancellationToken::new();
            let srv = health_server(&stopping);
            let ds = crate::ds::handler(node.clone(), memory, Some(streams), None, srv.shutdown_token(), None, &conf);
            srv.setup_handler("/ds/*", ds.unwrap());
            let addr = srv.local_addr().unwrap();
            Self { node, metrics, srv, stopping, addr }
        }

        fn target(&self) -> Server {
            Server { stopping: self.stopping.clone(), http: self.srv.clone(), node: self.node.clone() }
        }

        /// A live read of `s` after its message (`live` is `sse` or
        /// `long-poll`), its response head read.
        fn live(&self, live: &str) -> BufReader<TcpStream> {
            let mut s = TcpStream::connect(self.addr).unwrap();
            s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
            write!(s, "GET /ds/s?offset=1::ep&live={live} HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
            BufReader::new(s)
        }
    }

    /// The rest of a response: until the server closes the connection or ends
    /// the chunked body.
    fn rest(r: &mut BufReader<TcpStream>) -> String {
        let mut out = String::new();
        loop {
            let mut line = String::new();
            match r.read_line(&mut line) {
                Ok(0) => return out,
                Ok(_) => {
                    out.push_str(&line);
                    if out.ends_with("\r\n0\r\n\r\n") || out.ends_with("content-length: 0\r\n\r\n") {
                        return out;
                    }
                }
                Err(e) => panic!("reading {out:?}: {e}"),
            }
        }
    }

    /// Pins D-201: the whole timeline on a server with live Durable Streams reads (an
    /// SSE response and a long poll), in real time: health answers 503 at
    /// once while connections are still accepted for the delay; then the
    /// listener closes and each read ends within the window (the long poll
    /// with `410`), counting one `server_restart` each, while the server's
    /// shutdown token, for the step after the drain, is not cancelled.
    #[test]
    fn the_drain_ends_live_responses_within_the_window() {
        let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        let served = Served::new();
        let mut reads = [served.live("sse"), served.live("long-poll")];
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while served.node.hub().streams_size() == 0 || served.node.size() < 2 {
            assert!(std::time::Instant::now() < deadline, "the reads are live");
            std::thread::sleep(Duration::from_millis(5));
        }

        let started = std::time::Instant::now();
        let target = served.target();
        let ctx = signalled();
        let timeline = std::thread::spawn({
            let handle = runtime.handle().clone();
            move || handle.block_on(Timeline::new(1, 1).run(&target, &ctx))
        });
        std::thread::sleep(Duration::from_millis(300));
        assert!(get(served.addr, "/health").starts_with("HTTP/1.1 503 "), "unhealthy during the delay");

        assert_eq!(Ok(()), timeline.join().unwrap(), "every session was closed and detached");
        let took = started.elapsed();
        // The delay and the window take 2 s; the rest is headroom for a busy machine.
        assert!(took >= Duration::from_secs(1) && took < Duration::from_secs(10), "the timeline took {took:?}");
        assert!(TcpStream::connect(served.addr).is_err(), "the listener is closed");
        assert!(!served.srv.shutdown_token().is_cancelled(), "long-running responses are for the drain");
        let ended: Vec<String> = reads.iter_mut().map(|r| rest(r).to_lowercase()).collect();
        assert!(ended[0].starts_with("http/1.1 200"), "{}", ended[0]);
        assert!(ended[1].starts_with("http/1.1 410"), "{}", ended[1]);
        assert_eq!(0, served.node.size());

        let restarts = served.metrics.labeled_counter(crate::node::METRICS_DISCONNECTS).unwrap();
        let counted: Vec<_> =
            restarts.series().map(|(reason, c)| (reason, c.value())).filter(|(_, n)| *n > 0).collect();
        assert_eq!(vec![("server_restart", 2)], counted);
        served.srv.shutdown();
    }
}
