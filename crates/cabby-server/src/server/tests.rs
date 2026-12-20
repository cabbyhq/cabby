//! End-to-end tests of the HTTP server over real sockets (shared with the
//! WebSocket and broadcast tests through [`support`]).

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpStream};
use std::sync::Arc;
use std::time::Duration;

use super::http_server::TestConn;
use super::*;

pub(crate) mod support {
    use super::*;

    pub(crate) const IO_DEADLINE: Duration = Duration::from_secs(5);

    /// Whether this host has IPv6 (an IPv6 loopback socket binds); prints why
    /// `test` skips its IPv6 half when it has not.
    pub(crate) fn ipv6_available(test: &str) -> bool {
        let available = std::net::TcpListener::bind((Ipv6Addr::LOCALHOST, 0)).is_ok();
        if !available {
            println!("{test}: skipping the IPv6 half: this host cannot bind [::1]");
        }
        available
    }

    /// Whether a client on `ip` reaches `listener`, seen from the listener:
    /// another socket may listen on the same port of the other address
    /// family, so a connection that succeeds may be that socket's.
    pub(crate) fn reaches(listener: &std::net::TcpListener, ip: impl Into<IpAddr>) -> bool {
        let addr = SocketAddr::new(ip.into(), listener.local_addr().unwrap().port());
        let Ok(_client) = TcpStream::connect_timeout(&addr, IO_DEADLINE) else {
            return false;
        };
        listener.set_nonblocking(true).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(1);
        loop {
            match listener.accept() {
                Ok(_) => return true,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock && std::time::Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => return false,
                Err(e) => panic!("accept: {e}"),
            }
        }
    }

    /// Whether this host has dual-stack sockets: the IPv6 wildcard address,
    /// opened as the server opens it, is not IPv6-only and IPv4 and IPv6
    /// loopback clients reach it. A host may have IPv6 loopback yet make
    /// IPv6 sockets IPv6-only, and `0.0.0.0` then listens on IPv4 only.
    /// Prints why `test` skips its dual-stack half when it has not.
    pub(crate) fn dual_stack_available(test: &str) -> bool {
        use crate::tcp_keepalive::socket2::SockRef;
        let listen = |port: &str| {
            super::http_server::listen(SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), port.parse().unwrap()))
        };
        let missing = match listen("0") {
            Err(e) => Some(format!("[::] does not bind: {e}")),
            Ok(_) => {
                let listener = on_spare_port(listen);
                if SockRef::from(&listener).only_v6().unwrap_or(true) {
                    Some("IPv6 sockets are IPv6-only here".to_owned())
                } else if !reaches(&listener, Ipv4Addr::LOCALHOST) {
                    Some("an IPv4 client does not reach [::]".to_owned())
                } else if !reaches(&listener, Ipv6Addr::LOCALHOST) {
                    Some("an IPv6 client does not reach [::]".to_owned())
                } else {
                    None
                }
            }
        };
        if let Some(missing) = &missing {
            println!("{test}: skipping the dual-stack half: {missing}");
        }
        missing.is_none()
    }

    /// Listen hosts with the addresses of clients that reach them:
    /// `127.0.0.1` from IPv4, `0.0.0.0` from IPv4 and, on a host with
    /// dual-stack sockets, from IPv6.
    pub(crate) fn hosts_and_clients(test: &str) -> Vec<(&'static str, IpAddr)> {
        let mut cases =
            vec![("127.0.0.1", IpAddr::V4(Ipv4Addr::LOCALHOST)), ("0.0.0.0", IpAddr::V4(Ipv4Addr::LOCALHOST))];
        if dual_stack_available(test) {
            cases.push(("0.0.0.0", IpAddr::V6(Ipv6Addr::LOCALHOST)));
        }
        cases
    }

    /// What `open` returns for the first port it succeeds on, from ports the
    /// system never assigns for port 0 (below the ephemeral ranges: Linux
    /// 32768-60999, macOS 49152-65535). Listeners on `0.0.0.0` (and an empty
    /// host) that IPv6 clients connect to take one: on macOS an IPv6 bind on
    /// port 0 by another test (`[::1]:0`, with `SO_REUSEADDR`) may be given a
    /// port such a listener holds, and IPv6 clients then reach that more
    /// specific socket. IPv4 binds on port 0 are never given a port in use,
    /// so `127.0.0.1` listeners keep port 0.
    pub(crate) fn on_spare_port<T, E: std::fmt::Debug>(open: impl Fn(&str) -> Result<T, E>) -> T {
        use std::sync::atomic::{AtomicU32, Ordering};
        const FIRST: u32 = 20_000;
        const COUNT: u32 = 12_000;
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let seed = std::process::id() % COUNT;
        let mut failed = None;
        for _ in 0..100 {
            let port = FIRST + (seed + NEXT.fetch_add(1, Ordering::Relaxed)) % COUNT;
            match open(&port.to_string()) {
                Ok(opened) => return opened,
                Err(e) => failed = Some(e),
            }
        }
        panic!("no spare port: {:?}", failed.expect("ports were tried"));
    }

    /// A started server on `host` with `ssl` and `max_conn`, set up by
    /// `configure` before it starts, and its port: a spare one for `0.0.0.0`
    /// (see [`on_spare_port`]), one the system picks otherwise.
    pub(crate) fn start_server(
        host: &str,
        ssl: Option<&SslConfig>,
        max_conn: usize,
        configure: impl Fn(&HttpServer),
    ) -> (Arc<HttpServer>, u16) {
        let started = |port: &str| {
            let server = HttpServer::new(host, port, ssl, max_conn).expect("server");
            configure(&server);
            server.start().map(|()| server)
        };
        let server = if host == "0.0.0.0" { on_spare_port(started) } else { started("0").expect("server starts") };
        let port = server.local_addr().expect("bound address").port();
        (server, port)
    }

    /// A started server on an ephemeral port.
    pub(crate) fn start(server: &Arc<HttpServer>) -> SocketAddr {
        server.start().expect("server starts");
        server.local_addr().expect("bound address")
    }

    /// A parsed HTTP/1.1 response.
    #[derive(Debug)]
    pub(crate) struct RawResponse {
        pub status: u16,
        pub headers: Vec<(String, String)>,
        pub body: Vec<u8>,
    }

    impl RawResponse {
        pub(crate) fn header(&self, name: &str) -> Option<&str> {
            self.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str())
        }
    }

    /// Reads one response (body by `Content-Length`; none for 101).
    pub(crate) fn read_response(stream: &mut impl Read) -> RawResponse {
        let mut reader = BufReader::new(stream);
        let mut line = String::new();
        reader.read_line(&mut line).expect("status line");
        let status = line.split_whitespace().nth(1).and_then(|c| c.parse().ok()).expect("status code");
        let mut headers = Vec::new();
        loop {
            line.clear();
            reader.read_line(&mut line).expect("header line");
            let trimmed = line.trim_end();
            if trimmed.is_empty() {
                break;
            }
            let (k, v) = trimmed.split_once(':').expect("header");
            headers.push((k.to_owned(), v.trim().to_owned()));
        }
        let mut resp = RawResponse { status, headers, body: Vec::new() };
        if let Some(len) = resp.header("content-length").and_then(|l| l.parse::<usize>().ok()) {
            let mut body = vec![0; len];
            reader.read_exact(&mut body).expect("body");
            resp.body = body;
        }
        resp
    }

    pub(crate) fn connect(addr: SocketAddr) -> TcpStream {
        let stream = TcpStream::connect_timeout(&addr, IO_DEADLINE).expect("connect");
        stream.set_read_timeout(Some(IO_DEADLINE)).unwrap();
        stream.set_write_timeout(Some(IO_DEADLINE)).unwrap();
        stream
    }

    /// Sends a raw request (`head` without the final blank line) and reads the response.
    pub(crate) fn request(addr: SocketAddr, head: &str, body: &[u8]) -> RawResponse {
        let mut stream = connect(addr);
        write!(stream, "{head}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).unwrap();
        stream.write_all(body).unwrap();
        read_response(&mut stream)
    }

    pub(crate) fn get(addr: SocketAddr, path: &str) -> RawResponse {
        request(addr, &format!("GET {path} HTTP/1.1\r\nHost: {addr}"), b"")
    }

    /// Sends a request head (`head` without the final blank line) announcing a
    /// body of `len` bytes, then only `part` of it, and reads the response: with
    /// the time from the part to the response.
    pub(crate) fn stalled_body(addr: SocketAddr, head: &str, len: usize, part: &[u8]) -> (RawResponse, Duration) {
        let mut stream = connect(addr);
        write!(stream, "{head}\r\nContent-Length: {len}\r\n\r\n").unwrap();
        stream.write_all(part).unwrap();
        let sent = std::time::Instant::now();
        let resp = read_response(&mut stream);
        (resp, sent.elapsed())
    }

    /// Sends a request head, then `body` in three parts `pause` apart, and reads
    /// the response.
    pub(crate) fn slow_body(addr: SocketAddr, head: &str, body: &[u8], pause: Duration) -> RawResponse {
        let mut stream = connect(addr);
        write!(stream, "{head}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).unwrap();
        let third = body.len() / 3;
        for part in [&body[..third], &body[third..2 * third], &body[2 * third..]] {
            std::thread::sleep(pause);
            stream.write_all(part).unwrap();
        }
        read_response(&mut stream)
    }

    /// The body timeout of the D-119 tests, and how long after it the response
    /// may come.
    pub(crate) const SHORT_BODY_TIMEOUT: Duration = Duration::from_millis(300);
    pub(crate) const PROMPTLY: Duration = Duration::from_secs(1);

    /// A response to a body that stopped arriving: Go's answer to a failed body
    /// read (`status`, the connection closed), sent when the body timeout passes.
    pub(crate) fn assert_answered_at_the_deadline(resp: &RawResponse, elapsed: Duration, status: u16) {
        assert_eq!(status, resp.status);
        assert_eq!(Some("close"), resp.header("connection"));
        assert!(elapsed >= SHORT_BODY_TIMEOUT && elapsed < SHORT_BODY_TIMEOUT + PROMPTLY, "answered after {elapsed:?}");
    }

    /// Reads until the server closes the connection: how long that took and what
    /// was received, or `None` if it stays open for `within`. A socket the
    /// server already reset counts as closed.
    pub(crate) fn closed_within(stream: &mut TcpStream, within: Duration) -> Option<(Duration, Vec<u8>)> {
        let started = std::time::Instant::now();
        if stream.set_read_timeout(Some(Duration::from_millis(100))).is_err() {
            return Some((started.elapsed(), Vec::new()));
        }
        let mut data = Vec::new();
        let mut buf = [0u8; 4096];
        while started.elapsed() < within {
            match stream.read(&mut buf) {
                Ok(0) => return Some((started.elapsed(), data)),
                Ok(n) => data.extend_from_slice(&buf[..n]),
                Err(e) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) => {}
                Err(_) => return Some((started.elapsed(), data)),
            }
        }
        None
    }

    /// A connection to `addr` with a receive buffer of `rcvbuf` bytes (the
    /// system's own when `None`) that sent `GET target` and has read nothing.
    pub(crate) fn stream_request(addr: SocketAddr, target: &str, rcvbuf: Option<usize>) -> TcpStream {
        use crate::tcp_keepalive::socket2::{Domain, Socket, Type};
        let socket = Socket::new(Domain::for_address(addr), Type::STREAM, None).expect("a socket");
        if let Some(size) = rcvbuf {
            socket.set_recv_buffer_size(size).expect("a receive buffer size");
        }
        socket.connect_timeout(&addr.into(), IO_DEADLINE).expect("connect");
        let mut stream = TcpStream::from(socket);
        stream.set_read_timeout(Some(IO_DEADLINE)).unwrap();
        write!(stream, "GET {target} HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
        stream
    }

    /// Reads `stream` at about `rate` bytes a second, in reads of a hundredth
    /// of that, until `done` holds for what was read, the server closes the
    /// connection, or `within` passes: what was read.
    pub(crate) fn read_at_rate(
        stream: &mut TcpStream,
        rate: usize,
        within: Duration,
        mut done: impl FnMut(&[u8]) -> bool,
    ) -> Vec<u8> {
        let started = std::time::Instant::now();
        stream.set_read_timeout(Some(Duration::from_millis(100))).unwrap();
        let mut data = Vec::new();
        let mut buf = vec![0u8; (rate / 100).max(1)];
        while !done(&data) && started.elapsed() < within {
            let due = started + Duration::from_secs_f64(data.len() as f64 / rate as f64);
            if let Some(ahead) = due.checked_duration_since(std::time::Instant::now()) {
                std::thread::sleep(ahead);
            }
            match stream.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => data.extend_from_slice(&buf[..n]),
                Err(e) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) => {}
                Err(_) => break,
            }
        }
        data
    }

    /// A stream endpoint (SSE, Durable Streams) served with a write timeout of
    /// [`STALL_TEST_WRITE_TIMEOUT`], for the D-202 tests.
    pub(crate) struct StreamEndpoint<'a> {
        pub addr: SocketAddr,
        /// A request whose response streams the messages of [`Self::publish`].
        pub target: &'a str,
        /// The number of sessions of the node.
        pub sessions: &'a dyn Fn() -> usize,
        /// The number of HTTP connections the server has open.
        pub connections: &'a dyn Fn() -> usize,
        /// Publishes a message carrying `data`.
        pub publish: &'a (dyn Fn(&str) + Sync),
        /// The node's metrics.
        pub metrics: &'a crate::metrics::Metrics,
    }

    /// The write timeout of the D-202 tests over a server: the stall limit of
    /// a finished response is
    /// [`STALL_WRITE_TIMEOUTS`](crate::server::STALL_WRITE_TIMEOUTS)
    /// of them. A reader is seen taking bytes only when its kernel opens its
    /// receive window again, in steps of up to about half its receive buffer.
    pub(crate) const STALL_TEST_WRITE_TIMEOUT: Duration = Duration::from_secs(1);

    /// The `stream_stall_timeout` of the D-202 tests that set one: one write
    /// timeout, two below the stall limit of a finished response, so a
    /// failure at it is told from one at that limit with room to spare.
    pub(crate) const STALL_TEST_STREAM_STALL_TIMEOUT: Duration = STALL_TEST_WRITE_TIMEOUT;

    /// The end of every message of [`StreamEndpoint::publish`] in these tests.
    const MESSAGE_END: &str = "@@";

    impl StreamEndpoint<'_> {
        /// The write timeouts counted (`timeout_server_msg_total`).
        fn write_timeouts(&self) -> u64 {
            self.metrics.counter(crate::node::METRICS_WRITE_TIMEOUT).map_or(0, |c| c.value())
        }

        fn wait_for_sessions(&self, n: usize, within: Duration) {
            let started = std::time::Instant::now();
            while (self.sessions)() != n {
                assert!(started.elapsed() < within, "{} sessions, not {n}, after {within:?}", (self.sessions)());
                std::thread::sleep(Duration::from_millis(10));
            }
        }

        /// Publishes `n` messages of about 8 KiB, each ending in
        /// [`MESSAGE_END`], `pause` apart.
        fn publish_8_kib(publish: &(dyn Fn(&str) + Sync), n: usize, pause: Duration) {
            let data = format!("{}{MESSAGE_END}", "x".repeat(8 * 1024));
            for _ in 0..n {
                std::thread::sleep(pause);
                publish(&data);
            }
        }

        /// A client of the stream with a receive buffer of `rcvbuf`, once the
        /// stream is live: it has read a first message, so what was written
        /// before (the stream's history) has left the server, and the
        /// socket's send buffer is capped. The message is published again
        /// until it comes (one published before the subscription is lost).
        fn live_client(&self, rcvbuf: usize) -> std::net::TcpStream {
            use std::io::Read as _;
            const LIVE: &str = "live";
            let mut client = stream_request(self.addr, self.target, Some(rcvbuf));
            self.wait_for_sessions(1, IO_DEADLINE);
            client.set_read_timeout(Some(Duration::from_millis(100))).unwrap();
            let (started, mut read, mut buf) = (std::time::Instant::now(), Vec::new(), [0u8; 4096]);
            while !read.windows(LIVE.len()).any(|w| w == LIVE.as_bytes()) {
                assert!(started.elapsed() < IO_DEADLINE, "the stream is not live");
                (self.publish)(LIVE);
                match client.read(&mut buf) {
                    Ok(0) => panic!("the server ended the stream"),
                    Ok(n) => read.extend_from_slice(&buf[..n]),
                    Err(e) => assert!(
                        matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut),
                        "{e}"
                    ),
                }
            }
            client.set_read_timeout(Some(IO_DEADLINE)).unwrap();
            client
        }

        /// Publishes 800 KiB to a client that reads nothing, below the
        /// response queue's bound (nothing is refused) and more than the
        /// client's receive buffer and the socket's send buffer hold; returns
        /// the client and when publishing started (no write waited before).
        fn publish_to_a_stopped_reader(&self) -> (std::net::TcpStream, std::time::Instant) {
            let client = self.live_client(4096);
            let started = std::time::Instant::now();
            Self::publish_8_kib(self.publish, 100, Duration::ZERO);
            (client, started)
        }

        /// Pins D-202 for a stream with the stall limit `limit` (a server's
        /// `stream_stall_timeout`, or the limit of a finished response when
        /// the session has no pending limit): a client that stops reading is
        /// disconnected once data has waited in the server that long with the
        /// connection taking nothing, and its session counts a write timeout
        /// and one `too_slow` disconnect. (The limit's exact timing is pinned
        /// with a paused clock in `http_server`.)
        pub(crate) fn assert_a_stopped_reader_is_disconnected_at(&self, limit: Duration) {
            let (client, published) = self.publish_to_a_stopped_reader();
            self.wait_for_sessions(0, limit + Duration::from_secs(10));
            let gone = published.elapsed();
            // From before a write waited; with
            // [`STALL_TEST_STREAM_STALL_TIMEOUT`], before the stall limit of
            // a finished response.
            assert!(limit <= gone && gone < limit + 2 * STALL_TEST_WRITE_TIMEOUT, "disconnected after {gone:?}");
            assert_eq!(1, self.write_timeouts());
            crate::node::test_support::assert_counted(self.metrics, Some(crate::node::DisconnectReason::TooSlow));
            drop(client);
        }

        /// Pins D-202 with no `stream_stall_timeout` (the default): a client
        /// that stops reading is kept while data waits, past the stall limit
        /// of a finished response, and disconnected as too slow when what
        /// waits passes the session's pending limit (2.4 MiB more fill the
        /// response queue and the session's 1 MiB). What is left of its
        /// response then has one write timeout, which it waits out: the
        /// connection ends (and the session counts a write timeout if it
        /// still had a frame waiting).
        pub(crate) fn assert_a_stopped_reader_is_disconnected_at_the_pending_limit(&self) {
            let (client, _) = self.publish_to_a_stopped_reader();
            std::thread::sleep(STALL_TEST_WRITE_TIMEOUT * (crate::server::STALL_WRITE_TIMEOUTS + 1));
            assert_eq!((1, 0), ((self.sessions)(), self.write_timeouts()), "no stall limit");
            Self::publish_8_kib(self.publish, 300, Duration::ZERO);
            self.wait_for_sessions(0, Duration::from_secs(10));
            crate::node::test_support::assert_counted(self.metrics, Some(crate::node::DisconnectReason::TooSlow));
            // What is left of the response has one write timeout from then
            // (its timing is pinned with a paused clock in `http_server`).
            let wound_down = std::time::Instant::now();
            while (self.connections)() != 0 {
                assert!(wound_down.elapsed() < Duration::from_secs(10), "the connection stays after the wind-down");
                std::thread::sleep(Duration::from_millis(10));
            }
            assert!(self.write_timeouts() <= 1);
            drop(client);
        }

        /// Pins D-202: a client that keeps reading is kept while data waits
        /// in the server for longer than the stall limit of a finished
        /// response (a live stream has none by default). It reads 256 KiB/s
        /// while a 1.5 MiB burst waits for it (the queue holds 1 MiB, the
        /// session the rest): its receive window opens again well within
        /// each stall limit, and the last message waits about 6 s, more than
        /// the stall limit plus what the socket and the client's receive
        /// buffer can hold (checked). It gets every message, and no write
        /// timeout is counted.
        pub(crate) fn assert_a_slow_reader_is_kept(&self) {
            const MESSAGES: usize = 192;
            const RATE: usize = 256 * 1024;
            /// At least what the client's receive buffer holds: Linux gives
            /// twice the 64 KiB asked, macOS about 320 KiB whatever is asked.
            const CLIENT_BUFFER: usize = 512 * 1024;
            let mut client = self.live_client(64 * 1024);
            let published = std::time::Instant::now();
            let (mut seen, mut scanned, mut last_read) = (0, 0usize, Duration::ZERO);
            std::thread::scope(|scope| {
                let publish = self.publish;
                scope.spawn(move || Self::publish_8_kib(publish, MESSAGES, Duration::ZERO));
                read_at_rate(&mut client, RATE, Duration::from_secs(30), |data| {
                    let from = scanned.saturating_sub(MESSAGE_END.len() - 1);
                    seen += data[from..].windows(MESSAGE_END.len()).filter(|w| *w == MESSAGE_END.as_bytes()).count();
                    scanned = data.len();
                    last_read = published.elapsed();
                    seen >= MESSAGES
                });
            });
            assert_eq!(MESSAGES, seen, "messages read");
            let held =
                Duration::from_secs_f64((crate::server::STREAM_SEND_BUFFER + CLIENT_BUFFER) as f64 / RATE as f64);
            let stall_limit = STALL_TEST_WRITE_TIMEOUT * crate::server::STALL_WRITE_TIMEOUTS;
            assert!(last_read > stall_limit + held, "the last message came after {last_read:?}");
            assert_eq!(1, (self.sessions)(), "the session stays");
            assert_eq!(0, self.write_timeouts());
        }
    }

    /// CORS settings with, for each, origins and the answer to them: the
    /// `Access-Control-Allow-Origin` and whether credentials are allowed (D-186).
    pub(crate) type CorsCase = (&'static str, Option<&'static str>, bool);
    pub(crate) const CORS_CASES: &[(&str, &[CorsCase])] = &[
        ("", &[("https://app.example.com", Some("*"), false)]),
        ("*", &[("https://app.example.com", Some("https://app.example.com"), false)]),
        (
            "https://*",
            &[
                ("https://app.example.com", Some("https://app.example.com"), false),
                ("http://app.example.com", None, false),
            ],
        ),
        (
            "app.example.com",
            &[
                ("https://app.example.com", Some("https://app.example.com"), true),
                ("https://other.example.net", None, false),
            ],
        ),
        ("*.example.com", &[("https://app.example.com", Some("https://app.example.com"), true)]),
        (
            "https://app.example.com,*",
            &[
                ("https://app.example.com", Some("https://app.example.com"), true),
                ("https://other.example.net", Some("https://other.example.net"), false),
            ],
        ),
    ];

    /// Pins D-186 on an endpoint at `path`: `serve(setting)` serves it with
    /// `setting` as its CORS hosts, giving its address and what keeps it
    /// running, and its preflights answer [`CORS_CASES`].
    pub(crate) fn assert_cors_credentials_only_for_listed_origins<G>(
        path: &str,
        mut serve: impl FnMut(&str) -> (SocketAddr, G),
    ) {
        for (setting, cases) in CORS_CASES {
            let (addr, _running) = serve(setting);
            for &(origin, allow_origin, credentials) in *cases {
                let resp = request(addr, &format!("OPTIONS {path} HTTP/1.1\r\nHost: x\r\nOrigin: {origin}"), b"");
                assert_eq!(200, resp.status, "{path} {setting:?} {origin:?}");
                assert_eq!(allow_origin, resp.header("access-control-allow-origin"), "{path} {setting:?} {origin:?}");
                let want = credentials.then_some("true");
                assert_eq!(want, resp.header("access-control-allow-credentials"), "{path} {setting:?} {origin:?}");
            }
        }
    }

    /// Whether a comma-separated header value lists `item` (case-insensitively).
    pub(crate) fn lists(value: Option<&str>, item: &str) -> bool {
        value.is_some_and(|v| v.split(',').any(|t| t.trim().eq_ignore_ascii_case(item)))
    }

    /// Sends a browser's preflight for a request to `path` from `origin` with
    /// `method` and the request `headers`, and checks that the answer lets the
    /// request be sent: `200`, the origin allowed, the method listed in
    /// `Access-Control-Allow-Methods` (even one a browser does not need listed)
    /// and every header in `Access-Control-Allow-Headers` (D-208).
    pub(crate) fn assert_preflight_allows(addr: SocketAddr, path: &str, origin: &str, method: &str, headers: &[&str]) {
        let resp = request(
            addr,
            &format!(
                "OPTIONS {path} HTTP/1.1\r\nHost: x\r\nOrigin: {origin}\r\nAccess-Control-Request-Method: {method}\r\n\
                 Access-Control-Request-Headers: {}",
                headers.join(",")
            ),
            b"",
        );
        assert_eq!(200, resp.status, "{path} {method}");
        assert_eq!(Some(origin), resp.header("access-control-allow-origin"), "{path} {method}");
        let methods = resp.header("access-control-allow-methods");
        assert!(lists(methods, method), "{path}: {method} not in {methods:?}");
        let allowed = resp.header("access-control-allow-headers");
        for header in headers {
            assert!(lists(allowed, header), "{path} {method}: {header} not in {allowed:?}");
        }
    }

    /// Shuts a server down when dropped.
    pub(crate) struct ServerGuard(pub Arc<HttpServer>);

    impl Drop for ServerGuard {
        fn drop(&mut self) {
            self.0.shutdown();
        }
    }

    pub(crate) use crate::server::http_server::LARGE_HEAD_BYTES;

    /// `prefix` (a request line and headers, without the final blank line)
    /// with an `X-Pad` header that makes the whole head `len` bytes long.
    pub(crate) fn head_of_len(prefix: &str, len: usize) -> String {
        let pad = len - prefix.len() - "\r\nX-Pad: \r\n\r\n".len();
        format!("{prefix}\r\nX-Pad: {}\r\n\r\n", "a".repeat(pad))
    }

    /// The TCP keep-alive settings of the server's side of `stream` (a
    /// connection to a server with `socket_options_handler` at
    /// `/socket-options`), as one line.
    pub(crate) fn server_socket_options(stream: &mut (impl Read + Write)) -> String {
        write!(
            stream,
            "GET /socket-options HTTP/1.1\r\nHost: x\r\nConnection: upgrade\r\nUpgrade: socket-options\r\n\r\n"
        )
        .unwrap();
        assert_eq!(101, read_response(stream).status);
        stream.write_all(b"?").unwrap();
        stream.flush().unwrap();
        let mut line = String::new();
        BufReader::new(stream).read_line(&mut line).unwrap();
        line
    }

    /// What [`server_socket_options`] reads from an accepted socket: TCP
    /// keep-alive on, with Go's timings (the first probe after 15 s idle, then
    /// one every 15 s, 9 in all) where the platform lets them be read back.
    pub(crate) const ACCEPTED_KEEP_ALIVE: &str = if cfg!(any(target_os = "linux", target_os = "macos")) {
        "keepalive=true idle=15s interval=15s count=9\n"
    } else {
        "keepalive=true\n"
    };

    /// Checks the TCP keep-alive settings of a socket that the started
    /// `server` accepts.
    pub(crate) fn assert_accepted_sockets_keep_alive(server: &HttpServer) {
        server.setup_handler("/socket-options", super::super::http_server::socket_options_handler());
        let addr = server.local_addr().expect("a started server");
        assert_eq!(ACCEPTED_KEEP_ALIVE, server_socket_options(&mut connect(addr)));
    }

    /// Pins D-150 on the server at `addr`, for the request `prefix`
    /// (answered `status`): after a head of [`LARGE_HEAD_BYTES`] bytes the connection
    /// serves another request; after a head one byte longer, the response says
    /// `Connection: close` and the server closes the connection.
    pub(crate) fn assert_closes_after_a_large_head(addr: SocketAddr, prefix: &str, status: u16) {
        let mut kept = connect(addr);
        kept.write_all(head_of_len(prefix, LARGE_HEAD_BYTES).as_bytes()).unwrap();
        let resp = read_response(&mut kept);
        assert_eq!(status, resp.status, "{prefix}");
        assert_eq!(None, resp.header("connection"), "a head of {LARGE_HEAD_BYTES} bytes: {prefix}");
        write!(kept, "{prefix}\r\n\r\n").unwrap();
        assert_eq!(status, read_response(&mut kept).status, "a second request on the connection: {prefix}");

        let mut closed = connect(addr);
        closed.write_all(head_of_len(prefix, LARGE_HEAD_BYTES + 1).as_bytes()).unwrap();
        let resp = read_response(&mut closed);
        assert_eq!(status, resp.status, "{prefix}");
        assert_eq!(Some("close"), resp.header("connection"), "a head of {} bytes: {prefix}", LARGE_HEAD_BYTES + 1);
        let (_, rest) = closed_within(&mut closed, IO_DEADLINE).unwrap_or_else(|| panic!("left open: {prefix}"));
        assert!(rest.is_empty(), "nothing after the response: {rest:?}");
    }
}

use support::*;

#[test]
fn serves_routes_and_go_404() {
    let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
    server.setup_handler("/health", health_endpoint());
    server.setup_handler("/apps/1/*", |req: Request| async move {
        let path = req.uri().path().to_owned();
        let mut resp = status_response(200);
        *resp.body_mut() = full(path);
        resp
    });
    let addr = start(&server);

    let health = get(addr, "/health");
    assert_eq!(200, health.status);
    assert_eq!(HEALTH_MESSAGE, &health.body[..]);

    let wildcard = get(addr, "/apps/1/events");
    assert_eq!(200, wildcard.status);
    assert_eq!(b"/apps/1/events", &wildcard.body[..]);

    let missing = get(addr, "/health/");
    assert_eq!(404, missing.status);
    assert_eq!(b"404 page not found\n", &missing.body[..]);
    assert_eq!(Some("text/plain; charset=utf-8"), missing.header("content-type"));
    assert_eq!(404, get(addr, "/apps/1").status);

    assert!(server.running());
    server.start().expect("a second start is a no-op");
    server.shutdown();
}

#[test]
fn passes_connection_info_to_handlers() {
    let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
    server.setup_handler("/info", |req: Request| async move {
        let (parts, _) = req.into_parts();
        let info = RequestInfo::new(&HttpRequest::from_parts(&parts, &conn_info_of(&parts)), None).unwrap();
        let mut resp = status_response(200);
        *resp.body_mut() = full(format!("{}|{}", info.url, info.param("a")));
        resp
    });
    let addr = start(&server);

    let resp = get(addr, "/info?a=1&a=2");
    assert_eq!(format!("http://{addr}/info?a=1&a=2|2").as_bytes(), &resp.body[..]);
    server.shutdown();
}

fn conn_info_of(parts: &::http::request::Parts) -> ConnInfo {
    parts.extensions.get::<ConnInfo>().copied().expect("connection info")
}

/// A server on `0.0.0.0` listens on one dual-stack socket, which
/// sees an IPv4 client as an IPv4-mapped IPv6 address (`::ffff:127.0.0.1`);
/// handlers get the client's IPv4 address, and so does `REMOTE_ADDR`, the
/// header RPC gets. An IPv6 client is reported by its IPv6 address.
#[test]
fn ipv4_clients_of_the_ipv4_wildcard_are_reported_as_ipv4() {
    let (server, port) = start_server("0.0.0.0", None, 0, |_| {});
    server.setup_handler("/peer", |req: Request| async move {
        let (parts, _) = req.into_parts();
        let req = HttpRequest::from_parts(&parts, &conn_info_of(&parts));
        let headers = DefaultHeadersExtractor::default().extract_headers(&req);
        let mut resp = status_response(200);
        *resp.body_mut() = full(format!("{}|{}", req.remote_addr, headers[REMOTE_ADDR_HEADER]));
        resp
    });

    let test = "ipv4_clients_of_the_ipv4_wildcard_are_reported_as_ipv4";
    for (_, ip) in hosts_and_clients(test).into_iter().filter(|(host, _)| *host == "0.0.0.0") {
        let mut stream = connect(SocketAddr::new(ip, port));
        let client = stream.local_addr().unwrap();
        write!(stream, "GET /peer HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").unwrap();
        let resp = read_response(&mut stream);
        assert_eq!(format!("{client}|{ip}"), String::from_utf8_lossy(&resp.body));
    }
    server.shutdown();
}

/// On `0.0.0.0`, IPv4 and IPv6 clients share the cap.
#[test]
fn limits_concurrent_connections() {
    let test = "limits_concurrent_connections";
    let (v4, v6) = (IpAddr::V4(Ipv4Addr::LOCALHOST), IpAddr::V6(Ipv6Addr::LOCALHOST));
    let mut cases = vec![("127.0.0.1", v4, v4), ("0.0.0.0", v4, v4)];
    if dual_stack_available(test) {
        cases.extend([("0.0.0.0", v4, v6), ("0.0.0.0", v6, v4)]);
    }
    for (host, first_ip, second_ip) in cases {
        let (server, port) = start_server(host, None, 1, |server| server.setup_handler("/health", health_endpoint()));

        // The first connection holds the only slot (keep-alive).
        let mut first = connect(SocketAddr::new(first_ip, port));
        write!(first, "GET /health HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
        assert_eq!(200, read_response(&mut first).status);

        let mut second = connect(SocketAddr::new(second_ip, port));
        write!(second, "GET /health HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").unwrap();
        second.set_read_timeout(Some(Duration::from_millis(300))).unwrap();
        let mut byte = [0u8; 1];
        let err = second.read(&mut byte).expect_err("not served while the slot is taken");
        assert!(matches!(err.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut), "{err}");

        drop(first);
        second.set_read_timeout(Some(IO_DEADLINE)).unwrap();
        assert_eq!(200, read_response(&mut second).status, "{host} {first_ip} {second_ip}");
        server.shutdown();
    }
}

/// A connection cap above what a Tokio semaphore can count (`--max-conn`
/// up to `i64::MAX`) starts the server, which then has no practical cap.
#[test]
fn a_connection_cap_too_large_to_count_starts_the_server() {
    for max_conn in [tokio::sync::Semaphore::MAX_PERMITS + 1, usize::MAX] {
        let server = HttpServer::new("127.0.0.1", "0", None, max_conn).unwrap();
        server.setup_handler("/health", health_endpoint());
        let addr = start(&server);
        assert_eq!(200, get(addr, "/health").status);
        server.shutdown();
    }
}

#[test]
fn a_shut_down_server_lets_go_of_its_handlers() {
    for started in [false, true] {
        let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
        let handler = Arc::new(health_endpoint());
        let weak = Arc::downgrade(&handler);
        server.setup_handler_arc("/health", handler);
        if started {
            assert_eq!(200, get(start(&server), "/health").status);
        }
        assert!(weak.upgrade().is_some());
        runtime_handle().block_on(server.shutdown_graceful(IO_DEADLINE)).unwrap();
        assert!(weak.upgrade().is_none());
    }
}

#[test]
fn a_shutdown_timeout_releases_routes_and_preserves_the_current_request() {
    let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
    let (handler, entered, release) = gated_handler();
    let handler = Arc::new(handler);
    let weak = Arc::downgrade(&handler);
    server.setup_handler_arc("/slow", handler);
    let mut stream = connect(start(&server));
    write!(stream, "GET /slow HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
    entered.recv_timeout(IO_DEADLINE).unwrap();
    let result = runtime_handle().block_on(server.shutdown_graceful(Duration::from_millis(100)));
    assert!(result.is_err());
    crate::node::test_support::wait_until("routes released", || weak.upgrade().is_none());
    release.notify_one();
    assert_eq!(200, read_response(&mut stream).status);
}

#[test]
fn for_port_after_a_stop_builds_a_new_server() {
    let reserved = cabby_bench::ports::reserve();
    let port = reserved.get().to_string();
    let old = for_port(&port).unwrap();
    old.start().unwrap();
    runtime_handle().block_on(old.shutdown_graceful(IO_DEADLINE)).unwrap();
    let new = for_port(&port).unwrap();
    assert!(!Arc::ptr_eq(&old, &new));
    new.start().unwrap();
    // A separate server for the same address can finish shutting down late.
    HttpServer::new("127.0.0.1", &port, None, 0).unwrap().shutdown();
    assert!(Arc::ptr_eq(&new, &for_port(&port).unwrap()));
    runtime_handle().block_on(new.shutdown_graceful(IO_DEADLINE)).unwrap();
}

#[test]
fn mounting_a_handler_after_shutdown_does_not_retain_it() {
    let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
    server.shutdown();
    let handler = Arc::new(health_endpoint());
    let weak = Arc::downgrade(&handler);
    server.setup_handler_arc("/late", handler);
    assert!(weak.upgrade().is_none());
}

/// A graceful shutdown returns once the listener is closed: right after it,
/// a connection is refused, every time (the accept loop is not left to stop
/// at its next poll).
#[test]
fn a_graceful_shutdown_returns_once_the_listener_is_closed() {
    for _ in 0..50 {
        let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
        let addr = start(&server);
        runtime_handle().block_on(server.shutdown_graceful(IO_DEADLINE)).expect("shut down");
        assert!(TcpStream::connect(addr).is_err(), "no longer listening");
    }
}

/// A held server listens, and answers the requests waiting in its backlog
/// once every hold is dropped, with the routes mounted meanwhile; one shut
/// down while held closes its listener.
#[test]
fn a_held_server_accepts_once_every_hold_is_dropped() {
    let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
    let (first, second) = (server.hold(), server.hold());
    let addr = start(&server);
    let mut waiting = connect(addr);
    write!(waiting, "GET /a HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").unwrap();
    server.setup_handler("/a", |_req: Request| async { status_response(201) });
    drop(first);
    waiting.set_read_timeout(Some(Duration::from_millis(200))).unwrap();
    assert!(waiting.read(&mut [0; 1]).is_err(), "no answer while a hold is left");
    drop(second);
    waiting.set_read_timeout(Some(IO_DEADLINE)).unwrap();
    assert_eq!(201, read_response(&mut waiting).status);
    server.shutdown();

    let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
    let _hold = server.hold();
    let addr = start(&server);
    runtime_handle().block_on(server.shutdown_graceful(IO_DEADLINE)).expect("shut down");
    assert!(TcpStream::connect(addr).is_err(), "no longer listening");
}

#[test]
fn shuts_down_gracefully() {
    let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
    server.setup_handler("/health", health_endpoint());
    let addr = start(&server);

    // An idle keep-alive connection is closed by the shutdown.
    let mut idle = connect(addr);
    write!(idle, "GET /health HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
    assert_eq!(200, read_response(&mut idle).status);

    let token = server.shutdown_token();
    runtime_handle().block_on(server.shutdown_graceful(IO_DEADLINE)).expect("connections drained");
    assert!(server.stopped());
    assert!(token.is_cancelled());
    let mut rest = Vec::new();
    assert_eq!(0, idle.read_to_end(&mut rest).expect("closed by the server"));
    assert!(TcpStream::connect_timeout(&addr, IO_DEADLINE).is_err(), "no longer listening");
}

#[test]
fn reports_bind_errors() {
    let first = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
    let addr = start(&first);
    let second = HttpServer::new("127.0.0.1", &addr.port().to_string(), None, 0).unwrap();
    let err = second.start().expect_err("port in use");
    assert!(err.0.starts_with(&format!("listen tcp 127.0.0.1:{}: ", addr.port())), "{err}");
    first.shutdown();
}

#[test]
fn reports_ssl_errors() {
    let ssl = SslConfig { cert_path: "missing.crt".into(), key_path: "missing.key".into() };
    let err = HttpServer::new("127.0.0.1", "0", Some(&ssl), 0).expect_err("missing files");
    assert!(err.0.starts_with("failed to load SSL certificate: "), "{err}");
}

/// The certificate and key in the crate's test fixtures.
fn fixture_ssl() -> SslConfig {
    let fixtures = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures");
    SslConfig { cert_path: format!("{fixtures}/server.crt"), key_path: format!("{fixtures}/server.key") }
}

/// A TLS client for `localhost` that trusts the fixture certificate.
pub(crate) fn tls_client(ssl: &SslConfig, alpn: &[&[u8]]) -> rustls::ClientConnection {
    let mut roots = rustls::RootCertStore::empty();
    for cert in rustls::pki_types::CertificateDer::pem_file_iter(&ssl.cert_path).unwrap() {
        roots.add(cert.unwrap()).unwrap();
    }
    let mut config = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = alpn.iter().map(|p| p.to_vec()).collect();
    let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
    rustls::ClientConnection::new(Arc::new(config), name).unwrap()
}

/// Also pins proposed deviation D-022: ALPN selects HTTP/1.1 even when the client
/// offers `h2` (Go's TLS server offers HTTP/2 for plain HTTP endpoints). On
/// `0.0.0.0`, IPv4 and IPv6 clients are served over TLS alike.
#[test]
fn serves_over_tls() {
    let ssl = fixture_ssl();
    for (host, ip) in hosts_and_clients("serves_over_tls") {
        let (server, port) =
            start_server(host, Some(&ssl), 0, |server| server.setup_handler("/health", health_endpoint()));
        // `start_server` gives `0.0.0.0` a spare port and the others port 0.
        let configured = if host == "0.0.0.0" { port } else { 0 };
        assert_eq!(format!("https://{host}:{configured}"), server.address());

        let client = tls_client(&ssl, &[b"h2", b"http/1.1"]);
        let mut tls = rustls::StreamOwned::new(client, connect(SocketAddr::new(ip, port)));
        write!(tls, "GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").unwrap();
        let resp = read_response(&mut tls);
        assert_eq!(200, resp.status, "{host} {ip}");
        assert_eq!(HEALTH_MESSAGE, &resp.body[..]);
        assert_eq!(Some(&b"http/1.1"[..]), tls.conn.alpn_protocol());
        server.shutdown();
    }
}

/// A connection counts as open from the moment it is accepted, so a graceful
/// shutdown waits for a TLS handshake in progress (bounded by the 5s handshake
/// timeout), as Go's `Shutdown` waits for connections in `StateNew`.
#[test]
fn graceful_shutdown_waits_for_a_tls_handshake_in_progress() {
    let ssl = fixture_ssl();
    let server = HttpServer::new("127.0.0.1", "0", Some(&ssl), 0).unwrap();
    server.setup_handler("/health", health_endpoint());
    let addr = start(&server);

    // Send the ClientHello and read the server's first flight: the server has
    // accepted the connection and waits for the client's Finished message.
    let mut client = tls_client(&ssl, &[b"http/1.1"]);
    let mut tcp = connect(addr);
    while client.wants_write() {
        client.write_tls(&mut tcp).expect("ClientHello sent");
    }
    // Read until the client has its Finished message to send, and keep it.
    while !client.wants_write() {
        client.read_tls(&mut tcp).expect("server's first flight");
        client.process_new_packets().expect("valid server flight");
    }

    // Not done while the handshake is in progress. The window is a fixed wait
    // for something that must not happen.
    let early = runtime_handle().block_on(server.shutdown_graceful(Duration::from_millis(300)));
    assert!(early.is_err(), "shutdown returned during a TLS handshake");

    // The handshake completes; the idle connection closes and the shutdown ends.
    let mut tls = rustls::StreamOwned::new(client, tcp);
    tls.conn.complete_io(&mut tls.sock).expect("handshake completes");
    runtime_handle().block_on(server.shutdown_graceful(IO_DEADLINE)).expect("connections drained");
}

use rustls::pki_types::pem::PemObject as _;

#[test]
fn writes_cors_headers_like_go() {
    let mut any = ::http::HeaderMap::new();
    write_cors_headers(&mut any, "http://example.com", &AllowedOrigins::new(""));
    assert_eq!("*", any["access-control-allow-origin"]);
    assert!(any.get("vary").is_none());

    let mut listed = ::http::HeaderMap::new();
    write_cors_headers(&mut listed, "http://App.example.com", &AllowedOrigins::new("*.example.com"));
    assert_eq!("http://app.example.com", listed["access-control-allow-origin"]);
    assert_eq!("Origin", listed["vary"]);
    assert_eq!("POST, OPTIONS", listed["access-control-allow-methods"]);

    let mut denied = ::http::HeaderMap::new();
    write_cors_headers(&mut denied, "http://other.com", &AllowedOrigins::new("example.com"));
    assert!(denied.get("access-control-allow-origin").is_none());
}

/// Pins D-186: `Access-Control-Allow-Credentials: true` goes only with an
/// origin an entry names; an origin allowed through `*` (or an empty setting)
/// is answered without it.
#[test]
fn deviation_d186_cors_credentials_only_for_listed_origins() {
    for (setting, cases) in CORS_CASES {
        for &(origin, allow_origin, credentials) in *cases {
            let mut headers = ::http::HeaderMap::new();
            write_cors_headers(&mut headers, origin, &AllowedOrigins::new(setting));
            let header = |name: &str| headers.get(name).map(|v| v.to_str().unwrap());
            assert_eq!(allow_origin, header("access-control-allow-origin"), "{setting:?} {origin:?}");
            let want = credentials.then_some("true");
            assert_eq!(want, header("access-control-allow-credentials"), "{setting:?} {origin:?}");
        }
    }
}

/// D-186 holds for a header map that already has CORS headers: a denied
/// origin's `Access-Control-Allow-Origin` and the credentials header of an
/// origin no entry names are taken away.
#[test]
fn deviation_d186_cors_credentials_removed_unless_listed() {
    for (setting, cases) in CORS_CASES {
        for &(origin, allow_origin, credentials) in *cases {
            let mut headers = ::http::HeaderMap::new();
            headers.insert("access-control-allow-origin", ::http::HeaderValue::from_static("https://stale.example"));
            headers.insert("access-control-allow-credentials", ::http::HeaderValue::from_static("true"));
            write_cors_headers(&mut headers, origin, &AllowedOrigins::new(setting));
            let header = |name: &str| headers.get(name).map(|v| v.to_str().unwrap());
            assert_eq!(allow_origin, header("access-control-allow-origin"), "{setting:?} {origin:?}");
            let want = credentials.then_some("true");
            assert_eq!(want, header("access-control-allow-credentials"), "{setting:?} {origin:?}");
        }
    }
}

#[test]
fn mounts_metrics_and_the_api() {
    use std::sync::Mutex;

    use cabby_core::broker::{Broadcaster, Legacy};
    use cabby_core::common::{RemoteCommandMessage, StreamMessage};

    struct Noop;
    impl Broadcaster for Noop {
        fn broadcast(&self, _msg: &StreamMessage) {}
        fn broadcast_command(&self, _msg: &RemoteCommandMessage) {}
        fn subscribe(&self, _stream: &str) {}
        fn unsubscribe(&self, _stream: &str) {}
    }

    #[derive(Default)]
    struct Recorder(Mutex<Vec<Vec<u8>>>);
    impl crate::api::BroadcastHandler for Recorder {
        fn handle_broadcast(&self, payload: &[u8]) -> Result<(), crate::api::ApiError> {
            self.0.lock().unwrap().push(payload.to_vec());
            Ok(())
        }
        fn handle_pubsub(&self, _payload: &[u8]) {}
    }

    let metrics = Arc::new(crate::metrics::Metrics::new(Vec::new(), 0));
    let recorder = Arc::new(Recorder::default());
    let mut conf = crate::api::Config::new();
    conf.max_body_size = 16;
    let api = crate::api::Server::new(&mut conf, Arc::new(Legacy::new(Arc::new(Noop))), recorder.clone()).unwrap();
    api.start().unwrap();

    let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
    server.setup_handler("/metrics", metrics_handler(Arc::clone(&metrics)));
    server.setup_handler(&format!("{}/*", conf.path), api_handler(Arc::new(api), conf.max_body_size));
    let addr = start(&server);

    let resp = get(addr, "/metrics");
    assert_eq!(200, resp.status);
    assert_eq!(Some("text/plain; charset=utf-8"), resp.header("content-type"));

    let publish = |body: &[u8]| request(addr, &format!("POST /api/publish HTTP/1.1\r\nHost: {addr}"), body);
    assert_eq!(201, publish(b"{\"stream\":\"a\"}").status);
    assert_eq!(413, publish(&[b'x'; 64]).status);
    assert_eq!(1, recorder.0.lock().unwrap().len());
    assert_eq!(404, get(addr, "/api/unknown").status);
    server.shutdown();
}

// --- Go `http.Server` timeouts (independent review H5) ------------------------

/// H5: Go's `ReadHeaderTimeout` does not run between requests and upstream
/// sets no idle timeout, so a keep-alive connection idle for 12 s still
/// serves the next request. Before, hyper's header read timeout closed it
/// after 5 s (load balancers and pooled broadcast clients saw failures).
#[test]
fn idle_keep_alive_connections_stay_open() {
    let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
    server.setup_handler("/health", health_endpoint());
    let addr = start(&server);

    let mut stream = connect(addr);
    write!(stream, "GET /health HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
    assert_eq!(200, read_response(&mut stream).status);
    assert_eq!(None, closed_within(&mut stream, Duration::from_secs(12)), "idle connection closed");
    stream.set_read_timeout(Some(IO_DEADLINE)).unwrap();
    write!(stream, "GET /health HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
    assert_eq!(200, read_response(&mut stream).status);
    server.shutdown();
}

/// With an idle timeout (the dedicated metrics server's), a keep-alive
/// connection between requests is closed once it has been idle that long,
/// while one that keeps sending requests stays open.
/// On `0.0.0.0`, for IPv4 and IPv6 clients alike.
#[test]
fn an_idle_timeout_closes_idle_keep_alive_connections() {
    for (host, ip) in hosts_and_clients("an_idle_timeout_closes_idle_keep_alive_connections") {
        let (server, port) = start_server(host, None, 0, |server| {
            server.set_idle_timeout(Duration::from_millis(300));
            server.setup_handler("/health", health_endpoint());
        });
        let addr = SocketAddr::new(ip, port);

        let mut busy = connect(addr);
        for _ in 0..4 {
            write!(busy, "GET /health HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
            assert_eq!(200, read_response(&mut busy).status);
            std::thread::sleep(Duration::from_millis(100)); // inherent: less than the idle timeout
        }

        let mut idle = connect(addr);
        write!(idle, "GET /health HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
        assert_eq!(200, read_response(&mut idle).status);
        let (after, data) = closed_within(&mut idle, IO_DEADLINE).expect("the idle connection is closed");
        assert!(after >= Duration::from_millis(250), "{host} {ip}: closed after {after:?}");
        assert!(data.is_empty(), "nothing is sent: {data:?}");
        server.shutdown();
    }
}

// --- The idle timeout setting (`idle_timeout`) ---------------------------------

/// The idle timeout of the tests below.
const SHORT_IDLE: Duration = Duration::from_millis(300);

/// A server made from the [`for_port`] settings, with `idle_timeout`.
fn server_with_idle_timeout(idle_timeout: Option<Duration>) -> Arc<HttpServer> {
    let defaults = ServerDefaults { idle_timeout, ..ServerDefaults::default() };
    let server = defaults.new_server("127.0.0.1", "0").unwrap();
    server.setup_handler("/health", health_endpoint());
    server
}

/// Sends `GET /health` on `stream` and checks the answer.
fn health_check(stream: &mut TcpStream) {
    write!(stream, "GET /health HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
    assert_eq!(200, read_response(stream).status);
}

/// Servers made from the settings close a keep-alive connection after 620 s
/// between requests by default; `idle_timeout` sets the time in seconds, and
/// 0 (or less) keeps idle connections open.
#[test]
fn the_idle_timeout_is_620_seconds_by_default_and_0_turns_it_off() {
    assert_eq!(Some(Duration::from_secs(620)), ServerDefaults::default().idle_timeout);
    let mut c = super::Config::new();
    assert_eq!(620, c.idle_timeout);
    assert_eq!(Some(Duration::from_secs(620)), ServerDefaults::from(&c).idle_timeout);
    c.idle_timeout = 75;
    assert_eq!(Some(Duration::from_secs(75)), ServerDefaults::from(&c).idle_timeout);
    for off in [0, -1] {
        c.idle_timeout = off;
        assert_eq!(None, ServerDefaults::from(&c).idle_timeout, "{off}");
    }
}

/// A server made from the settings closes a keep-alive connection that waits
/// longer than the idle timeout for its next request, without a response, and
/// frees its `max_conn` slot for the next client.
#[test]
fn servers_from_the_settings_close_idle_keep_alive_connections() {
    let defaults = ServerDefaults { idle_timeout: Some(SHORT_IDLE), max_conn: 1, ..ServerDefaults::default() };
    let server = defaults.new_server("127.0.0.1", "0").unwrap();
    server.setup_handler("/health", health_endpoint());
    assert_eq!(Some(SHORT_IDLE), server.idle_timeout());
    let addr = start(&server);

    let mut idle = connect(addr);
    let asked = std::time::Instant::now();
    health_check(&mut idle);
    // The only slot is taken: the next client waits until the idle one is closed.
    let mut next = connect(addr);
    write!(next, "GET /health HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
    let (_, data) = closed_within(&mut idle, IO_DEADLINE).expect("the idle connection is closed");
    let after = asked.elapsed();
    assert!(after >= SHORT_IDLE, "closed {after:?} after the request");
    assert!(data.is_empty(), "nothing is sent: {data:?}");
    assert_eq!(200, read_response(&mut next).status);
    server.shutdown();
}

/// With the idle timeout off (`idle_timeout = 0`), an idle keep-alive
/// connection stays open and serves its next request.
#[test]
fn without_an_idle_timeout_keep_alive_connections_stay_open() {
    let mut c = super::Config::new();
    c.idle_timeout = 0;
    let server = ServerDefaults::from(&c).new_server("127.0.0.1", "0").unwrap();
    server.setup_handler("/health", health_endpoint());
    assert_eq!(None, server.idle_timeout());
    let addr = start(&server);

    let mut stream = connect(addr);
    health_check(&mut stream);
    assert_eq!(None, closed_within(&mut stream, 5 * SHORT_IDLE), "idle connection closed");
    stream.set_read_timeout(Some(IO_DEADLINE)).unwrap();
    health_check(&mut stream);
    server.shutdown();
}

/// The idle timeout does not run while a request is served: a body that
/// arrives in parts further apart than the timeout, and a response that comes
/// later than the timeout (a long poll), are answered, and the connection
/// serves another request.
#[test]
fn the_idle_timeout_does_not_close_a_connection_with_a_request_in_flight() {
    let server = server_with_idle_timeout(Some(SHORT_IDLE));
    server.setup_handler("/wait", |_req: Request| async {
        tokio::time::sleep(3 * SHORT_IDLE).await;
        status_response(200)
    });
    server.setup_handler("/body", |req: Request| async move {
        match read_body(req.into_body(), None).await {
            Ok(body) => {
                let mut resp = status_response(200);
                *resp.body_mut() = full(body);
                resp
            }
            Err(_) => status_response(400),
        }
    });
    let addr = start(&server);

    let mut stream = connect(addr);
    write!(stream, "GET /wait HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
    assert_eq!(200, read_response(&mut stream).status);
    write!(stream, "POST /body HTTP/1.1\r\nHost: x\r\nContent-Length: 6\r\n\r\n").unwrap();
    for part in [&b"ab"[..], b"cd", b"ef"] {
        std::thread::sleep(2 * SHORT_IDLE);
        stream.write_all(part).unwrap();
    }
    let resp = read_response(&mut stream);
    assert_eq!((200, &b"abcdef"[..]), (resp.status, &resp.body[..]));
    health_check(&mut stream);
    server.shutdown();
}

/// The idle timeout does not run while a response is streamed (SSE, Durable
/// Streams): chunks further apart than the timeout all arrive. Once the
/// stream ends, the connection is idle and the timeout closes it.
#[test]
fn the_idle_timeout_does_not_close_a_streaming_response() {
    use futures_util::StreamExt as _;

    let server = server_with_idle_timeout(Some(SHORT_IDLE));
    server.setup_handler("/stream", |_req: Request| async {
        let chunks = futures_util::stream::iter(["first", "second", "third"]).then(|chunk| async move {
            tokio::time::sleep(2 * SHORT_IDLE).await;
            Ok::<_, BoxError>(hyper::body::Frame::data(bytes::Bytes::from_static(chunk.as_bytes())))
        });
        let mut resp = ::http::Response::new(http_body_util::BodyExt::boxed(http_body_util::StreamBody::new(chunks)));
        resp.headers_mut().insert("content-type", ::http::HeaderValue::from_static("text/event-stream"));
        resp
    });
    let addr = start(&server);

    let mut stream = connect(addr);
    write!(stream, "GET /stream HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
    let (_, data) = closed_within(&mut stream, IO_DEADLINE).expect("closed once idle after the stream");
    let text = String::from_utf8_lossy(&data);
    assert!(text.ends_with("\r\n\r\n5\r\nfirst\r\n6\r\nsecond\r\n5\r\nthird\r\n0\r\n\r\n"), "{text}");
    server.shutdown();
}

/// The idle timeout does not apply to an upgraded connection (WebSocket),
/// however long it stays quiet.
#[test]
fn the_idle_timeout_does_not_close_an_upgraded_connection() {
    let server = server_with_idle_timeout(Some(SHORT_IDLE));
    server.setup_handler("/echo", echo_upgrade());
    let addr = start(&server);

    let mut stream = connect(addr);
    write!(stream, "GET /echo HTTP/1.1\r\nHost: x\r\nConnection: upgrade\r\nUpgrade: echo\r\n\r\n").unwrap();
    assert_eq!(101, read_response(&mut stream).status);
    let mut buf = [0u8; 4];
    for word in [b"ping", b"pong"] {
        std::thread::sleep(4 * SHORT_IDLE);
        stream.write_all(word).unwrap();
        stream.read_exact(&mut buf).unwrap();
        assert_eq!(word, &buf);
    }
    server.shutdown();
}

/// H5: the header timeout covers the first request's head from the accept,
/// and a later request's head from its first bytes; it closes the connection
/// without a response, as Go does.
#[test]
fn header_timeout_runs_while_a_head_is_read() {
    let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
    server.setup_handler("/health", health_endpoint());
    let addr = start(&server);
    let t0 = std::time::Instant::now();

    // Each socket is watched on its own thread from the moment its last bytes
    // are sent, so every close is timed against `t0` when it happens (read one
    // after another, a socket closed too early would only be seen once the
    // previous one had closed).
    let watch = |name: &'static str, mut stream: TcpStream| {
        std::thread::spawn(move || {
            let closed = closed_within(&mut stream, Duration::from_secs(10));
            (name, closed.map(|(_, data)| (t0.elapsed().as_secs_f64(), data)))
        })
    };

    // A connection that sends nothing.
    let silent = watch("silent", connect(addr));
    // A first head that never completes.
    let mut partial = connect(addr);
    write!(partial, "GET /health HTTP/1.1\r\nHost: x\r\n").unwrap();
    let partial = watch("partial", partial);
    // A second head that never completes, after 2 s of idling.
    let mut later = connect(addr);
    write!(later, "GET /health HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
    assert_eq!(200, read_response(&mut later).status);
    std::thread::sleep(Duration::from_secs(2));
    write!(later, "GET /health HTTP/1.1\r\n").unwrap();
    let later = watch("later", later);

    // Closed 5 s after the accept, or 5 s after the second head started (t0 + 2 s).
    for (watcher, min) in [(silent, 4.5), (partial, 4.5), (later, 6.5)] {
        let (name, closed) = watcher.join().expect("watcher thread");
        let (after, data) = closed.unwrap_or_else(|| panic!("{name} stays open"));
        assert!(data.is_empty(), "{name}: no response, got {data:?}");
        assert!((min..min + 2.0).contains(&after), "{name}: closed {after:.1} s after the start");
    }
    server.shutdown();
}

/// H5: an upgraded connection (WebSocket) is not subject to the header
/// timeout, however long it stays quiet.
/// A handler that upgrades the connection and echoes what it reads.
fn echo_upgrade() -> impl Handler {
    |mut req: Request| async move {
        let on_upgrade = hyper::upgrade::on(&mut req);
        tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let mut io = hyper_util::rt::TokioIo::new(on_upgrade.await.expect("upgraded"));
            let mut buf = [0u8; 64];
            while let Ok(n) = io.read(&mut buf).await {
                if n == 0 || io.write_all(&buf[..n]).await.is_err() {
                    break;
                }
            }
        });
        let mut resp = status_response(101);
        resp.headers_mut().insert("upgrade", ::http::HeaderValue::from_static("echo"));
        resp.headers_mut().insert("connection", ::http::HeaderValue::from_static("upgrade"));
        resp
    }
}

#[test]
fn upgraded_connections_have_no_header_timeout() {
    let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
    server.setup_handler("/echo", echo_upgrade());
    let addr = start(&server);

    let mut stream = connect(addr);
    write!(stream, "GET /echo HTTP/1.1\r\nHost: x\r\nConnection: upgrade\r\nUpgrade: echo\r\n\r\n").unwrap();
    assert_eq!(101, read_response(&mut stream).status);
    let mut buf = [0u8; 4];
    for _ in 0..2 {
        write!(stream, "ping").unwrap();
        stream.read_exact(&mut buf).unwrap();
        assert_eq!(b"ping", &buf);
        std::thread::sleep(Duration::from_secs(6));
    }
    write!(stream, "pong").unwrap();
    stream.read_exact(&mut buf).unwrap();
    assert_eq!(b"pong", &buf);
    server.shutdown();
}

// --- TCP keep-alive on accepted sockets -----------------------------------------

/// Accepted sockets have TCP keep-alive with Go's listener timings, so a peer
/// that vanishes without closing is noticed on a connection the server writes
/// nothing to (an idle keep-alive connection, a Pusher session): plain, with
/// a connection cap, and over TLS. The API server and the other listeners are
/// checked in their modules.
#[test]
fn accepted_sockets_have_tcp_keep_alive() {
    for max_conn in [0, 2] {
        let server = HttpServer::new("127.0.0.1", "0", None, max_conn).unwrap();
        start(&server);
        assert_accepted_sockets_keep_alive(&server);
        server.shutdown();
    }

    let ssl = fixture_ssl();
    let server = HttpServer::new("127.0.0.1", "0", Some(&ssl), 0).unwrap();
    server.setup_handler("/socket-options", super::http_server::socket_options_handler());
    let addr = start(&server);
    let mut tls = rustls::StreamOwned::new(tls_client(&ssl, &[b"http/1.1"]), connect(addr));
    assert_eq!(ACCEPTED_KEEP_ALIVE, server_socket_options(&mut tls));
    server.shutdown();
}

/// TCP keep-alive on the API server's accepted sockets.
#[test]
fn the_api_server_sets_tcp_keep_alive() {
    let (server, _, _) = api_support::api_server("sekret", crate::api::DEFAULT_MAX_BODY_SIZE);
    assert_accepted_sockets_keep_alive(&server);
    server.shutdown();
}

/// Low (HTTP framing): net/http accepts up to 1 MiB (+4 KiB) of request line
/// and headers; hyper's defaults are about 400 KiB and 100 fields.
#[test]
fn accepts_net_http_sized_headers() {
    let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
    server.setup_handler("/health", health_endpoint());
    let addr = start(&server);

    let big = "a".repeat(1_000_000);
    assert_eq!(200, request(addr, &format!("GET /health HTTP/1.1\r\nHost: x\r\nX-Big: {big}"), b"").status);
    let many: String = (0..500).map(|i| format!("\r\nX-H{i}: v")).collect();
    assert_eq!(200, request(addr, &format!("GET /health HTTP/1.1\r\nHost: x{many}"), b"").status);
    let huge = "a".repeat(1_100_000);
    let mut stream = connect(addr);
    let _ = write!(stream, "GET /health HTTP/1.1\r\nHost: x\r\nX-Big: {huge}\r\n\r\n");
    assert_eq!(431, read_response(&mut stream).status);
    server.shutdown();
}

// --- Connections after a large request head (D-150) -----------------

/// Pins D-150: a request whose head is over 64 KiB is answered,
/// then the connection is closed instead of being kept for another request;
/// smaller heads keep the connection, also when a large head is still
/// accepted. The API server and the other listeners are pinned in their
/// modules.
#[test]
fn deviation_d150_a_large_head_closes_the_connection_after_its_response() {
    let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
    server.setup_handler("/health", health_endpoint());
    let addr = start(&server);

    assert_closes_after_a_large_head(addr, "GET /health HTTP/1.1\r\nHost: x", 200);
    assert_closes_after_a_large_head(addr, "GET /missing HTTP/1.1\r\nHost: x", 404);
    // The largest head accepted is answered too, then the connection closes.
    let mut stream = connect(addr);
    stream.write_all(head_of_len("GET /health HTTP/1.1\r\nHost: x", 1 << 20).as_bytes()).unwrap();
    let resp = read_response(&mut stream);
    assert_eq!((200, Some("close")), (resp.status, resp.header("connection")));
    assert!(closed_within(&mut stream, IO_DEADLINE).is_some(), "left open");
    server.shutdown();
}

/// The size is each request's own: many requests whose heads add up to far
/// more than the limit, none of them large, keep their connection.
#[test]
fn deviation_d150_small_heads_that_add_up_past_the_limit_keep_the_connection() {
    let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
    server.setup_handler("/health", health_endpoint());
    let addr = start(&server);

    let mut stream = connect(addr);
    let head = head_of_len("GET /health HTTP/1.1\r\nHost: x", LARGE_HEAD_BYTES / 4);
    for request in 1..=12 {
        stream.write_all(head.as_bytes()).unwrap();
        let resp = read_response(&mut stream);
        assert_eq!((200, None), (resp.status, resp.header("connection")), "request {request}");
    }
    server.shutdown();
}

/// D-150 on the API server, as the CLI mounts it.
#[test]
fn deviation_d150_a_large_head_closes_the_connection_on_the_api_server() {
    let (server, addr, _) = api_support::api_server("sekret", crate::api::DEFAULT_MAX_BODY_SIZE);
    assert_closes_after_a_large_head(addr, "POST /api/publish HTTP/1.1\r\nHost: x\r\nContent-Length: 0", 401);
    server.shutdown();
}

/// A streamed response (as SSE, Durable Streams and long polls write them) to
/// a large head is written whole, as to any request, and the connection is
/// closed once it ends; after a small head it is kept, as before.
#[test]
fn deviation_d150_a_streamed_response_to_a_large_head_is_written_whole_then_closed() {
    use futures_util::StreamExt as _;

    let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
    server.setup_handler("/stream", |_req: Request| async {
        let chunks = futures_util::stream::iter(["first", "second"]).then(|chunk| async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            Ok::<_, BoxError>(hyper::body::Frame::data(bytes::Bytes::from_static(chunk.as_bytes())))
        });
        let mut resp = ::http::Response::new(http_body_util::BodyExt::boxed(http_body_util::StreamBody::new(chunks)));
        resp.headers_mut().insert("content-type", ::http::HeaderValue::from_static("text/event-stream"));
        resp
    });
    let addr = start(&server);

    let prefix = "GET /stream HTTP/1.1\r\nHost: x";
    let streamed = "\r\n\r\n5\r\nfirst\r\n6\r\nsecond\r\n0\r\n\r\n";
    let large = exchange(addr, head_of_len(prefix, LARGE_HEAD_BYTES + 1).as_bytes());
    assert!(large.contains("\r\nConnection: close\r\n"), "{large}");
    assert!(large.ends_with(&format!("{streamed}<EOF>")), "{large}");

    let small = exchange(addr, head_of_len(prefix, LARGE_HEAD_BYTES).as_bytes());
    assert!(!small.contains("Connection:"), "{small}");
    assert!(small.ends_with(streamed), "kept open: {small}");
    server.shutdown();
}

/// A WebSocket-style upgrade with a large head is upgraded as before: the
/// `101` keeps its `Connection: upgrade` and the socket is handed over.
#[test]
fn deviation_d150_an_upgrade_with_a_large_head_is_upgraded() {
    let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
    server.setup_handler("/echo", echo_upgrade());
    let addr = start(&server);

    let mut stream = connect(addr);
    let head = head_of_len("GET /echo HTTP/1.1\r\nHost: x\r\nConnection: upgrade\r\nUpgrade: echo", 1 << 20);
    stream.write_all(head.as_bytes()).unwrap();
    let resp = read_response(&mut stream);
    assert_eq!((101, Some("upgrade")), (resp.status, resp.header("connection")));
    write!(stream, "ping").unwrap();
    let mut buf = [0u8; 4];
    stream.read_exact(&mut buf).unwrap();
    assert_eq!(b"ping", &buf);
    server.shutdown();
}

// --- API body handling (independent review M3) ---------------------------------

mod api_support {
    use std::sync::Mutex;

    use cabby_core::broker::{Broadcaster, Legacy};
    use cabby_core::common::{RemoteCommandMessage, StreamMessage};

    use super::*;

    struct Noop;
    impl Broadcaster for Noop {
        fn broadcast(&self, _msg: &StreamMessage) {}
        fn broadcast_command(&self, _msg: &RemoteCommandMessage) {}
        fn subscribe(&self, _stream: &str) {}
        fn unsubscribe(&self, _stream: &str) {}
    }

    #[derive(Default)]
    pub(super) struct Recorder(pub Mutex<Vec<Vec<u8>>>);
    impl crate::api::BroadcastHandler for Recorder {
        fn handle_broadcast(&self, payload: &[u8]) -> Result<(), crate::api::ApiError> {
            self.0.lock().unwrap().push(payload.to_vec());
            Ok(())
        }
        fn handle_pubsub(&self, _payload: &[u8]) {}
    }

    /// A server with the API mounted as the CLI mounts it.
    pub(super) fn api_server(secret: &str, max_body_size: i64) -> (Arc<HttpServer>, SocketAddr, Arc<Recorder>) {
        api_server_within(secret, max_body_size, BODY_READ_TIMEOUT)
    }

    /// [`api_server`] whose body reads may take `body_timeout`.
    pub(super) fn api_server_within(
        secret: &str,
        max_body_size: i64,
        body_timeout: Duration,
    ) -> (Arc<HttpServer>, SocketAddr, Arc<Recorder>) {
        api_server_with(body_timeout, |conf| {
            conf.secret = secret.to_owned();
            conf.max_body_size = max_body_size;
        })
    }

    /// [`api_server_within`] with the API's settings changed by `configure`.
    pub(super) fn api_server_with(
        body_timeout: Duration,
        configure: impl FnOnce(&mut crate::api::Config),
    ) -> (Arc<HttpServer>, SocketAddr, Arc<Recorder>) {
        let recorder = Arc::new(Recorder::default());
        let mut conf = crate::api::Config::new();
        configure(&mut conf);
        let api = crate::api::Server::new(&mut conf, Arc::new(Legacy::new(Arc::new(Noop))), recorder.clone()).unwrap();
        api.start().unwrap();
        let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
        server.setup_handler(
            &format!("{}/*", conf.path),
            super::mounts::api_handler_within(Arc::new(api), conf.max_body_size, body_timeout),
        );
        let addr = start(&server);
        (server, addr, recorder)
    }
}

/// Pins D-186 on the API (`cors_headers` with `cors_hosts`).
#[test]
fn deviation_d186_api_cors_credentials_only_for_listed_origins() {
    assert_cors_credentials_only_for_listed_origins("/api/publish", |hosts| {
        let (server, addr, _) = api_support::api_server_with(BODY_READ_TIMEOUT, |conf| {
            conf.secret = "sekret".into();
            conf.add_cors_headers = true;
            conf.cors_hosts = hosts.to_owned();
        });
        (addr, ServerGuard(server))
    });
}

/// Pins D-208 on the API: with `cors_headers`, the presence endpoint answers
/// a preflight before authorization, and its responses carry the CORS
/// headers, as the publish endpoint's do.
#[test]
fn deviation_d208_api_presence_has_cors_headers() {
    let (server, addr, _) = api_support::api_server_with(BODY_READ_TIMEOUT, |conf| {
        conf.secret = "sekret".into();
        conf.add_cors_headers = true;
        conf.cors_hosts = "https://a.example".into();
    });
    let _running = ServerGuard(server);
    let path = "/api/presence/s/users";
    support::assert_preflight_allows(addr, path, "https://a.example", "GET", &["Authorization"]);
    let resp = request(addr, &format!("GET {path} HTTP/1.1\r\nHost: x\r\nOrigin: https://a.example"), b"");
    assert_eq!(401, resp.status);
    assert_eq!(Some("https://a.example"), resp.header("access-control-allow-origin"));
    assert_eq!(Some("true"), resp.header("access-control-allow-credentials"));
}

/// Pins D-119 for the API: a publish body that stops arriving is answered 422
/// when the body timeout passes, as Go answers a failed body read (and the
/// connection closes), with or without a body limit; nothing is published.
#[test]
fn deviation_d119_a_stalled_api_body_is_answered_at_the_deadline() {
    for limit in [crate::api::DEFAULT_MAX_BODY_SIZE, 0] {
        let (server, addr, recorder) = api_support::api_server_within("sekret", limit, SHORT_BODY_TIMEOUT);
        let (resp, elapsed) =
            stalled_body(addr, "POST /api/publish HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer sekret", 100, b"{\"st");
        assert_answered_at_the_deadline(&resp, elapsed, 422);
        assert!(recorder.0.lock().unwrap().is_empty(), "limit {limit}");
        server.shutdown();
    }
}

/// D-119: a publish body that arrives in parts, all within the body timeout,
/// is published as before.
#[test]
fn deviation_d119_a_slow_api_body_within_the_deadline_is_published() {
    let (server, addr, recorder) = api_support::api_server_within("sekret", 0, Duration::from_millis(900));
    let body = b"{\"stream\":\"a\",\"data\":\"1\"}";
    let resp = slow_body(
        addr,
        "POST /api/publish HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer sekret",
        body,
        Duration::from_millis(150),
    );
    assert_eq!(201, resp.status);
    assert!(resp.body.is_empty());
    assert_eq!(vec![body.to_vec()], *recorder.0.lock().unwrap());
    server.shutdown();
}

/// M3: as upstream, the method and authorization are checked before the
/// body is read, so an unauthorized client announcing a huge body is answered
/// at once, with or without a body limit. Before, the body was read first (up
/// to the limit, or entirely without one).
#[test]
fn api_checks_authorization_before_reading_the_body() {
    for limit in [crate::api::DEFAULT_MAX_BODY_SIZE, 0] {
        let (server, addr, recorder) = api_support::api_server("sekret", limit);
        for (head, status) in [
            ("POST /api/publish HTTP/1.1\r\nAuthorization: Bearer wrong", 401),
            ("POST /api/publish HTTP/1.1", 401),
            ("GET /api/publish HTTP/1.1\r\nAuthorization: Bearer sekret", 422),
        ] {
            let mut stream = connect(addr);
            stream.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
            // Only the head and 64 KiB: the announced 100 MiB body is never sent.
            write!(stream, "{head}\r\nHost: x\r\nContent-Length: 104857600\r\n\r\n").unwrap();
            stream.write_all(&[b'x'; 65536]).unwrap();
            assert_eq!(status, read_response(&mut stream).status, "{head} (limit {limit})");
        }
        assert!(recorder.0.lock().unwrap().is_empty());
        server.shutdown();
    }
}

/// M3: the body limit is enforced while reading: an authorized request over
/// the limit gets 413 once the limit is passed, before the whole body
/// arrives.
#[test]
fn api_enforces_the_body_limit_while_reading() {
    let (server, addr, recorder) = api_support::api_server("sekret", 16);
    let mut stream = connect(addr);
    stream.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    write!(
        stream,
        "POST /api/publish HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer sekret\r\nContent-Length: 104857600\r\n\r\n"
    )
    .unwrap();
    stream.write_all(&[b'x'; 64]).unwrap();
    assert_eq!(413, read_response(&mut stream).status);

    let ok =
        request(addr, "POST /api/publish HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer sekret", b"{\"stream\":\"a\"}");
    assert_eq!(201, ok.status);
    assert_eq!(1, recorder.0.lock().unwrap().len());
    server.shutdown();
}

/// Low (HTTP framing): paths under the API path without a handler get the
/// router's `404 page not found` (Go mounts only `/publish` and
/// `/presence/*`), not an empty 404.
#[test]
fn api_unknown_paths_get_go_404() {
    let (server, addr, _) = api_support::api_server("", 0);
    for path in ["/api/foo", "/api/", "/api/publish/"] {
        let resp = get(addr, path);
        assert_eq!(404, resp.status, "{path}");
        assert_eq!(b"404 page not found\n", &resp.body[..], "{path}");
        assert_eq!(Some("text/plain; charset=utf-8"), resp.header("content-type"), "{path}");
    }
    // A presence path the handler rejects is the handler's empty 404.
    let resp = get(addr, "/api/presence/a/b/users");
    assert_eq!(404, resp.status);
    assert!(resp.body.is_empty());
    server.shutdown();
}

// --- Go `net/http` framing (independent review, Low) ----------------------------

/// Sends raw bytes and returns everything received until the server closes
/// the connection or stays quiet for 500 ms.
fn exchange(addr: SocketAddr, raw: &[u8]) -> String {
    let mut stream = connect(addr);
    stream.write_all(raw).unwrap();
    stream.set_read_timeout(Some(Duration::from_millis(500))).unwrap();
    let mut out = Vec::new();
    let mut buf = [0u8; 4096];
    while let Ok(n) = stream.read(&mut buf) {
        if n == 0 {
            out.extend_from_slice(b"<EOF>");
            break;
        }
        out.extend_from_slice(&buf[..n]);
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Statuses, headers and lengths as Go's server writes them: Go's reason
/// phrases, `Connection: close` after a 413, no `Content-Type` on a 304, a
/// sniffed type on the health reply, `Content-Length` up to 2048 bytes and
/// chunked encoding above (unless the handler set a length).
#[test]
fn frames_responses_like_net_http() {
    let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
    server.setup_handler("/health", health_endpoint());
    server.setup_handler("/status/*", |req: Request| async move {
        let code: u16 = req.uri().path().trim_start_matches("/status/").parse().unwrap();
        let mut resp = status_response(code);
        resp.headers_mut().insert("content-type", ::http::HeaderValue::from_static("text/plain"));
        resp
    });
    server.setup_handler("/size/*", |req: Request| async move {
        let n: usize = req.uri().path().trim_start_matches("/size/").parse().unwrap();
        let mut resp = ::http::Response::new(full(vec![b'x'; n]));
        if req.headers().contains_key("x-length") {
            resp.headers_mut().insert("content-length", ::http::HeaderValue::from(n));
        }
        resp
    });
    let addr = start(&server);

    let health = get(addr, "/health");
    assert_eq!(Some("text/plain; charset=utf-8"), health.header("content-type"));

    let too_large = exchange(addr, b"GET /status/413 HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(too_large.starts_with("HTTP/1.1 413 Request Entity Too Large\r\n"), "{too_large}");
    assert!(too_large.contains("\r\nConnection: close\r\n") && too_large.ends_with("<EOF>"), "{too_large}");

    let not_modified = exchange(addr, b"GET /status/304 HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(not_modified.starts_with("HTTP/1.1 304 Not Modified\r\n"), "{not_modified}");
    assert!(!not_modified.to_ascii_lowercase().contains("content-type"), "{not_modified}");

    let small = exchange(addr, b"GET /size/2048 HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(small.contains("\r\nContent-Length: 2048\r\n"), "{small}");
    let large = exchange(addr, b"GET /size/2049 HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(large.contains("\r\nTransfer-Encoding: chunked\r\n") && !large.contains("Content-Length"), "{large}");
    let declared = exchange(addr, b"GET /size/4000 HTTP/1.1\r\nHost: x\r\nX-Length: 1\r\n\r\n");
    assert!(declared.contains("\r\nContent-Length: 4000\r\n"), "{declared}");
    server.shutdown();
}

/// Requests Go's server answers itself: `OPTIONS *`, HTTP/1.1 without
/// `Host`, a path with an invalid escape.
#[test]
fn answers_malformed_requests_like_net_http() {
    let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
    server.setup_handler("/health", health_endpoint());
    let addr = start(&server);

    let options = exchange(addr, b"OPTIONS * HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(options.starts_with("HTTP/1.1 200 OK\r\n") && options.contains("\r\nContent-Length: 0\r\n"), "{options}");

    let no_host = exchange(addr, b"GET /health HTTP/1.1\r\n\r\n");
    assert!(no_host.starts_with("HTTP/1.1 400 Bad Request: missing required Host header\r\n"), "{no_host}");
    assert!(no_host.ends_with("\r\n\r\n400 Bad Request: missing required Host header<EOF>"), "{no_host}");
    assert!(no_host.contains("\r\nConnection: close\r\n"), "{no_host}");
    // HTTP/1.0 needs no Host.
    assert!(exchange(addr, b"GET /health HTTP/1.0\r\n\r\n").starts_with("HTTP/1.0 200 OK\r\n"));

    let bad_escape = exchange(addr, b"GET /health%zz HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(bad_escape.starts_with("HTTP/1.1 400 Bad Request\r\n"), "{bad_escape}");
    assert!(bad_escape.ends_with("\r\n\r\n400 Bad Request<EOF>"), "{bad_escape}");
    server.shutdown();
}

/// A server with the health endpoint and `/echo`, which answers the request
/// URL a session's application would get (`RequestInfo::url`).
fn host_echo_server() -> Arc<HttpServer> {
    let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
    server.setup_handler("/health", health_endpoint());
    server.setup_handler("/echo", |req: Request| async move {
        let conn = conn_info(&req);
        let (parts, _) = req.into_parts();
        let info = RequestInfo::new(&HttpRequest::from_parts(&parts, &conn), None).unwrap();
        let mut resp = status_response(200);
        *resp.body_mut() = full(info.url);
        resp
    });
    server
}

/// Pins D-187: a `Host` header that is not `host[:port]` is answered
/// `400 Bad Request: malformed Host header` before any handler sees the
/// request, on every path and for upgrade requests too; so are several `Host`
/// headers. Before, the value reached the handlers, and the URL given to the
/// application was built from it.
#[test]
fn deviation_d187_a_malformed_host_is_answered_400() {
    let server = host_echo_server();
    let addr = start(&server);
    let malformed: &[&[u8]] = &[
        b"a b",
        b"exa mple.com:80x",
        b"exa\tmple.com",
        b"example.com:80x",
        b"example.com:http",
        b"example.com:+80",
        b"example.com:99999",
        b"example.com:8080:80",
        b"a:b",
        b"[::1",
        b"[::1]x",
        b"[::1]:80x",
        b"[]",
        b"::1",
        b"[::1%zz",
        b"[example.com]",
        b"[1::2::3]",
        b"[127.0.0.1]",
        b"[fe80::1%]",
        b"[fe80::1%25en%zz]",
        b"[fe80::1%a=b&c]",
        b"[fe80::1%a,b]",
        b"[fe80::1%%25]",
        b"[fe80::1%eth%30]",
        b"ex[ample.com",
        b"example.com]",
        b"example.com/path",
        b"example.com?q",
        b"example.com#f",
        b"user@example.com",
        b"exa%zzmple.com",
        b"<example.com>",
        b"\"example.com\"",
        b"b\xc3\xbccher.example",
        b"ex\xffample.com",
    ];
    for host in malformed {
        for target in ["/health", "/echo", "/missing"] {
            let mut raw = format!("GET {target} HTTP/1.1\r\nHost: ").into_bytes();
            raw.extend_from_slice(host);
            raw.extend_from_slice(b"\r\n\r\n");
            let resp = exchange(addr, &raw);
            let shown = String::from_utf8_lossy(host);
            assert!(
                resp.starts_with("HTTP/1.1 400 Bad Request: malformed Host header\r\n"),
                "{shown:?} {target}: {resp}"
            );
            assert!(
                resp.ends_with("\r\n\r\n400 Bad Request: malformed Host header<EOF>"),
                "{shown:?} {target}: {resp}"
            );
            assert!(resp.contains("\r\nConnection: close\r\n"), "{shown:?} {target}: {resp}");
        }
    }
    let upgrade = exchange(
        addr,
        b"GET /echo HTTP/1.1\r\nHost: a b\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\n\
Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n",
    );
    assert!(upgrade.starts_with("HTTP/1.1 400 Bad Request: malformed Host header\r\n"), "{upgrade}");
    let several = exchange(addr, b"GET /health HTTP/1.1\r\nHost: example.com\r\nHost: example.com\r\n\r\n");
    assert!(several.starts_with("HTTP/1.1 400 Bad Request: too many Host headers\r\n"), "{several}");
    server.shutdown();
}

/// D-187 turns away no valid `Host`: names (upper case, a trailing dot,
/// punycode, underscores), IPv4 and IPv6 addresses (with a zone, escaped or
/// not; `[fe80::1%25]` is the zone `25`), ports, an empty port or host, also with an absolute-form request target; the URL
/// given to the application keeps the host as sent.
#[test]
fn deviation_d187_valid_hosts_reach_the_handlers() {
    let server = host_echo_server();
    let addr = start(&server);
    for host in [
        "example.com",
        "EXAMPLE.com",
        "example.com.",
        "app.example.com:8080",
        "xn--bcher-kva.example",
        "my_host.local",
        "localhost:3000",
        "127.0.0.1",
        "127.0.0.1:65535",
        "[::1]",
        "[::1]:8080",
        "[2001:DB8::1]:443",
        "[fe80::1%25en0]:80",
        "[fe80::1%eth0]:8080",
        "[fe80::1%5]",
        "[fe80::1%25eth0]",
        "[fe80::1%25]",
        "[fe80::1%25en%30]",
        "[fe80::1%en-0.1_~]",
        "[::ffff:192.0.2.1]:80",
        "example.com:",
        "example.com:0080",
        "",
    ] {
        let echo = request(addr, &format!("GET /echo?x=1 HTTP/1.1\r\nHost: {host}"), b"");
        assert_eq!(200, echo.status, "{host:?}");
        assert_eq!(format!("http://{host}/echo?x=1").as_bytes(), &echo.body[..], "{host:?}");
        assert_eq!(200, request(addr, &format!("GET /health HTTP/1.1\r\nHost: {host}"), b"").status, "{host:?}");
    }
    let absolute = request(addr, "GET http://app.example.com:8080/echo HTTP/1.1\r\nHost: app.example.com:8080", b"");
    assert_eq!(200, absolute.status);
    assert_eq!(b"http://app.example.com:8080/echo", &absolute.body[..]);
    // HTTP/1.0 needs no Host.
    assert!(exchange(addr, b"GET /health HTTP/1.0\r\n\r\n").starts_with("HTTP/1.0 200 OK\r\n"));
    server.shutdown();
}

/// A client that shuts down its side after sending a request still gets the
/// response of a long-running handler, which sees the client go away (Go
/// cancels the request context). Before, hyper closed the connection without
/// a response.
#[test]
fn responds_after_a_client_half_close() {
    let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
    server.setup_handler("/wait", |req: Request| async move {
        let (mut writer, gone, response) = channel_response_for(&req, crate::server::WRITE_TIMEOUT);
        std::thread::spawn(move || {
            let seen = runtime_handle()
                .block_on(async { tokio::time::timeout(Duration::from_secs(3), gone.cancelled()).await.is_ok() });
            writer.write_header(200);
            let _ = writer.write(if seen { b"client went away" } else { b"timed out" });
            writer.finish();
        });
        response.await
    });
    let addr = start(&server);

    let mut stream = connect(addr);
    write!(stream, "GET /wait HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
    stream.shutdown(std::net::Shutdown::Write).unwrap();
    let resp = read_response(&mut stream);
    assert_eq!(200, resp.status);
    assert_eq!(b"client went away", &resp.body[..]);
    server.shutdown();
}

/// Deviation D-045: requests hyper's parser rejects or limits where net/http
/// accepts them (obs-fold, a request target over 64 KiB, more than 1024
/// header fields), and hyper's own error responses (empty body).
#[test]
fn deviation_d045_hyper_parser_limits() {
    let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
    server.setup_handler("/health", health_endpoint());
    server.setup_handler("/echo", |req: Request| async move {
        let mut resp = status_response(200);
        *resp.body_mut() = full(req.uri().to_string());
        resp
    });
    let addr = start(&server);

    // hyper's URI parser drops a `#` and what follows (Go keeps it in the query).
    assert_eq!(b"/echo?a=1", &request(addr, "GET /echo?a=1#frag HTTP/1.1\r\nHost: x", b"").body[..]);

    let folded = exchange(addr, b"GET /health HTTP/1.1\r\nHost: x\r\nX-A: a\r\n b\r\n\r\n");
    assert!(folded.starts_with("HTTP/1.1 400 Bad Request\r\n") && folded.contains("Content-Length: 0"), "{folded}");
    let long_uri = format!("GET /health?{} HTTP/1.1\r\nHost: x\r\n\r\n", "a".repeat(70_000));
    assert!(exchange(addr, long_uri.as_bytes()).starts_with("HTTP/1.1 414 "));
    let many: String = (0..1100).map(|i| format!("X-H{i}: v\r\n")).collect();
    let many = format!("GET /health HTTP/1.1\r\nHost: x\r\n{many}\r\n");
    assert!(exchange(addr, many.as_bytes()).starts_with("HTTP/1.1 431 "));
    server.shutdown();
}

/// Deviation D-046: a response to a request whose body was not read is sent
/// at once, and the connection is kept only if the server can finish the
/// body in one step (Go first reads and discards up to 256 KiB of the body
/// and keeps the connection), and a client that
/// half-closes after sending a request with a body gets no response (Go
/// answers it; a request without a body is answered, see
/// `responds_after_a_client_half_close`).
#[test]
fn deviation_d046_unread_bodies_and_half_closed_posts() {
    let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
    server.setup_handler("/ignore", |_req: Request| async { status_response(401) });
    server.setup_handler("/slow", |_req: Request| async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        status_response(200)
    });
    let addr = start(&server);

    // Half of the body: answered at once, then closed.
    let started = std::time::Instant::now();
    let unread = exchange(addr, b"POST /ignore HTTP/1.1\r\nHost: x\r\nContent-Length: 10\r\n\r\nabcde");
    assert!(unread.starts_with("HTTP/1.1 401 Unauthorized\r\n") && unread.ends_with("<EOF>"), "{unread}");
    assert!(started.elapsed() < Duration::from_secs(1));

    // A whole body that came with its head: answered, and the connection kept.
    let mut stream = connect(addr);
    for _ in 0..2 {
        stream.write_all(post("/ignore", "abcde", false).as_bytes()).unwrap();
        assert_eq!(401, read_response(&mut stream).status);
    }

    // A chunked body with more than its last chunk left: answered, then closed.
    let chunked = exchange(addr, post("/ignore", "abcde", true).as_bytes());
    assert!(chunked.starts_with("HTTP/1.1 401 Unauthorized\r\n") && chunked.ends_with("<EOF>"), "{chunked}");

    // A body larger than the server takes in one step: answered, then closed.
    let mut stream = connect(addr);
    let mut writer = stream.try_clone().unwrap();
    let large = post("/ignore", &"a".repeat(300_000), false);
    let sender = std::thread::spawn(move || {
        let _ = writer.write_all(large.as_bytes());
    });
    assert_eq!(401, read_response(&mut stream).status);
    assert!(closed_within(&mut stream, IO_DEADLINE).is_some(), "a 300 KB unread body keeps the connection");
    sender.join().unwrap();

    let mut stream = connect(addr);
    stream.write_all(b"POST /slow HTTP/1.1\r\nHost: x\r\nContent-Length: 2\r\n\r\nab").unwrap();
    stream.shutdown(std::net::Shutdown::Write).unwrap();
    let mut rest = Vec::new();
    let _ = stream.read_to_end(&mut rest);
    assert!(rest.is_empty(), "{:?}", String::from_utf8_lossy(&rest));
    server.shutdown();
}

// --- Pipelined heads ------------------------------------------------------------

/// A handler that answers once `release` is called, and reports when it
/// starts, with its connection.
fn gated_handler() -> (impl Handler, std::sync::mpsc::Receiver<TestConn>, Arc<tokio::sync::Notify>) {
    let (entered_tx, entered) = std::sync::mpsc::channel();
    let entered_tx = std::sync::Mutex::new(entered_tx);
    let release = Arc::new(tokio::sync::Notify::new());
    let gate = release.clone();
    let handler = move |req: Request| {
        let _ = entered_tx.lock().unwrap().send(TestConn::of(&req));
        let gate = gate.clone();
        async move {
            gate.notified().await;
            status_response(200)
        }
    };
    (handler, entered, release)
}

/// The head of a request that arrives while the previous request (without a
/// body) is served counts toward the large head limit (D-150), as one sent
/// after the response does.
#[test]
fn a_large_head_sent_while_the_previous_request_is_served_closes_the_connection() {
    let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
    let (handler, entered, release) = gated_handler();
    server.setup_handler("/slow", handler);
    server.setup_handler("/health", health_endpoint());
    let addr = start(&server);

    let mut stream = connect(addr);
    write!(stream, "GET /slow HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
    entered.recv_timeout(IO_DEADLINE).expect("the first request is served");
    let head = head_of_len("GET /health HTTP/1.1\r\nHost: x", LARGE_HEAD_BYTES + 1);
    let (most, last) = head.split_at(head.len() - 2);
    stream.write_all(most.as_bytes()).unwrap();
    std::thread::sleep(Duration::from_millis(200));
    release.notify_one();
    assert_eq!((200, None), {
        let resp = read_response(&mut stream);
        (resp.status, resp.header("connection").map(str::to_owned))
    });
    stream.write_all(last.as_bytes()).unwrap();
    let resp = read_response(&mut stream);
    assert_eq!((200, Some("close")), (resp.status, resp.header("connection")));
    server.shutdown();
}

/// Runs `check` on each case, each on its own thread (the cases take seconds
/// of real time).
fn each_in_parallel<C: Send + 'static>(cases: impl IntoIterator<Item = C>, check: fn(C)) {
    let threads: Vec<_> = cases.into_iter().map(|case| std::thread::spawn(move || check(case))).collect();
    for thread in threads {
        thread.join().expect("a case failed");
    }
}

/// Waits until the server has read `n` bytes since hyper's buffer was last
/// empty on `conn`.
fn await_head_bytes(conn: &TestConn, n: usize) {
    let deadline = std::time::Instant::now() + IO_DEADLINE;
    while conn.head_bytes() != n {
        assert!(std::time::Instant::now() < deadline, "{} bytes read, not {n}", conn.head_bytes());
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// The start of a request head.
const PARTIAL_HEAD: &str = "GET /health HTTP/1.1\r\n";

/// A `POST` of `body` to `path`, with a `Content-Length` or chunked.
fn post(path: &str, body: &str, chunked: bool) -> String {
    if chunked {
        format!(
            "POST {path} HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{body}\r\n0\r\n\r\n",
            body.len()
        )
    } else {
        format!("POST {path} HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\n\r\n{body}", body.len())
    }
}

/// A server with `/health`, `/echo` (reads its body, and reports that it
/// started), `/slow` (reads its body, answers after `slow`) and `/hold`
/// (answers 401 without reading its body, which it drops as it answers).
fn pipelining_server(
    idle_timeout: Option<Duration>,
    slow: Duration,
) -> (Arc<HttpServer>, std::sync::mpsc::Receiver<()>) {
    async fn read_then_answer(req: Request, after: Duration) -> Response {
        let read = read_body(req.into_body(), None).await;
        tokio::time::sleep(after).await;
        status_response(if read.is_ok() { 200 } else { 400 })
    }
    let server = server_with_idle_timeout(idle_timeout);
    let (entered_tx, entered) = std::sync::mpsc::channel();
    server.setup_handler("/echo", move |req: Request| {
        let _ = entered_tx.send(());
        read_then_answer(req, Duration::ZERO)
    });
    server.setup_handler("/slow", move |req: Request| read_then_answer(req, slow));
    server.setup_handler("/hold", |req: Request| async move {
        tokio::task::yield_now().await;
        let _req = req;
        status_response(401)
    });
    (server, entered)
}

/// Writes `bytes` at once on a new connection to `server`, reads one response
/// for each of `statuses` and checks it, then waits up to `within` for the
/// server to close the connection: how long after the last response, and
/// what it sent then.
fn after_one_write(
    server: &Arc<HttpServer>,
    bytes: &str,
    statuses: &[u16],
    within: Duration,
) -> (TcpStream, Option<(Duration, Vec<u8>)>) {
    let mut stream = connect(start(server));
    stream.set_read_timeout(Some(3 * IO_DEADLINE)).unwrap();
    stream.write_all(bytes.as_bytes()).unwrap();
    for &status in statuses {
        // Pipelined responses can come in one segment: each is read without
        // taking any of the next.
        assert_eq!(status, read_response(&mut ByteAtATime(&mut stream)).status, "{bytes:?}");
    }
    let closed = closed_within(&mut stream, within);
    (stream, closed)
}

/// Reads one byte at a time, so a buffered reader on top of it takes nothing
/// past what it parses.
struct ByteAtATime<'a>(&'a mut TcpStream);

impl Read for ByteAtATime<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let len = buf.len().min(1);
        self.0.read(&mut buf[..len])
    }
}

/// A connection closed by the header timeout (`closed` counted from when it
/// starts): after about 5 s, without a response.
fn assert_header_timeout(closed: Option<(Duration, Vec<u8>)>, case: &str) {
    let (after, data) = closed.unwrap_or_else(|| panic!("{case}: stays open"));
    assert!(data.is_empty(), "{case}: no response, got {data:?}");
    let secs = after.as_secs_f64();
    assert!((4.5..7.0).contains(&secs), "{case}: closed after {secs:.1} s");
}

/// A connection that stays open for 7 s (longer than the header timeout)
/// after its last response, then serves a request.
fn assert_stays_idle(server: &Arc<HttpServer>, bytes: &str, statuses: &[u16]) {
    let (mut stream, closed) = after_one_write(server, bytes, statuses, Duration::from_secs(7));
    assert_eq!(None, closed, "{bytes:?}: the idle connection is closed");
    stream.set_read_timeout(Some(IO_DEADLINE)).unwrap();
    health_check(&mut stream);
}

/// A client sends `GET /wait` and, while it is served, `next` (the start of
/// the next request's head), which the server reads before it answers; then
/// nothing more. When the connection was closed, counted from when the
/// handler was let answer, and what came after the response; `None` if it
/// stays open for 10 s.
fn closed_after_a_pipelined_start(idle_timeout: Option<Duration>, next: &str) -> Option<(Duration, Vec<u8>)> {
    let server = server_with_idle_timeout(idle_timeout);
    let (handler, entered, release) = gated_handler();
    server.setup_handler("/wait", handler);
    let addr = start(&server);

    let mut stream = connect(addr);
    write!(stream, "GET /wait HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
    let conn = entered.recv_timeout(IO_DEADLINE).expect("the request is served");
    stream.write_all(next.as_bytes()).unwrap();
    await_head_bytes(&conn, next.len());
    let released = std::time::Instant::now();
    release.notify_one();
    assert_eq!(200, read_response(&mut stream).status);
    let closed = closed_within(&mut stream, Duration::from_secs(10)).map(|(_, data)| (released.elapsed(), data));
    server.shutdown();
    closed
}

/// The head of a pipelined request whose first bytes came while the previous
/// request was served gets the header timeout from the previous response, as
/// in Go (whose `bufr.Peek(4)` returns at once): a client that stalls in the
/// middle of it is closed after 5 s without a response, with or without an
/// idle timeout.
#[test]
fn a_stalled_pipelined_head_is_closed_by_the_header_timeout() {
    each_in_parallel([None, Some(Duration::from_secs(60))], |idle| {
        assert_header_timeout(closed_after_a_pipelined_start(idle, PARTIAL_HEAD), &format!("idle timeout {idle:?}"));
    });
}

/// After a pipelined request, a connection with fewer than 4 bytes of the
/// next head (Go's `bufr.Peek(4)`) read while the request was served is
/// still between requests: the idle timeout closes it, not the header
/// timeout.
#[test]
fn without_the_start_of_a_next_head_a_pipelined_request_leaves_the_connection_idle() {
    each_in_parallel(["", "GET"], |next| {
        let (after, data) =
            closed_after_a_pipelined_start(Some(SHORT_IDLE), next).unwrap_or_else(|| panic!("{next:?}: stays open"));
        assert!(data.is_empty(), "{next:?}: no response, got {data:?}");
        assert!(after >= SHORT_IDLE && after < SHORT_IDLE + PROMPTLY, "{next:?}: closed after {after:?}");
    });
}

/// The start of a head written with the previous request, in the same write
/// (after a request without a body, a `Content-Length` body or a chunked
/// body), gets the header timeout from the response: closed after 5 s
/// without a response, with or without an idle timeout.
#[test]
fn a_partial_head_written_with_the_previous_request_is_closed_by_the_header_timeout() {
    let cases = [
        format!("GET /health HTTP/1.1\r\nHost: x\r\n\r\n{PARTIAL_HEAD}"),
        post("/echo", "hello", false) + PARTIAL_HEAD,
        post("/echo", "hello", true) + PARTIAL_HEAD,
    ];
    let cases =
        cases.into_iter().flat_map(|bytes| [None, Some(Duration::from_secs(60))].map(|idle| (bytes.clone(), idle)));
    each_in_parallel(cases, |(bytes, idle)| {
        let (server, _) = pipelining_server(idle, Duration::ZERO);
        let (_, closed) = after_one_write(&server, &bytes, &[200], Duration::from_secs(10));
        assert_header_timeout(closed, &format!("{bytes:?}, idle timeout {idle:?}"));
        server.shutdown();
    });
}

/// The start of a head written with the body of the previous request, after
/// its head: closed by the header timeout 5 s after the response.
#[test]
fn a_partial_head_written_with_a_later_body_is_closed_by_the_header_timeout() {
    each_in_parallel([false, true], |chunked| {
        let (server, entered) = pipelining_server(None, Duration::ZERO);
        let request = post("/echo", "hello", chunked);
        let (head, body) = request.split_at(request.find("\r\n\r\n").unwrap() + 4);
        let mut stream = connect(start(&server));
        stream.write_all(head.as_bytes()).unwrap();
        entered.recv_timeout(IO_DEADLINE).expect("the request is served");
        write!(stream, "{body}{PARTIAL_HEAD}").unwrap();
        assert_eq!(200, read_response(&mut stream).status);
        assert_header_timeout(closed_within(&mut stream, Duration::from_secs(10)), &format!("chunked: {chunked}"));
        server.shutdown();
    });
}

/// The start of a head held through a response slower than the header
/// timeout gets a timeout of its own from that response: closed 5 s after
/// it, not at once.
#[test]
fn a_partial_head_held_through_a_slow_response_gets_its_own_header_timeout() {
    let (server, _) = pipelining_server(None, Duration::from_secs(6));
    let bytes = format!("GET /slow HTTP/1.1\r\nHost: x\r\n\r\n{PARTIAL_HEAD}");
    let (_, closed) = after_one_write(&server, &bytes, &[200], Duration::from_secs(10));
    assert_header_timeout(closed, "a 6 s response");
    server.shutdown();
}

/// Whole pipelined requests written at once, behind a response slower than
/// the header timeout, are all answered, and the connection is then idle.
#[test]
fn whole_pipelined_requests_in_one_write_are_answered_and_leave_the_connection_idle() {
    let get = "GET /health HTTP/1.1\r\nHost: x\r\n\r\n";
    let cases = [
        format!("GET /slow HTTP/1.1\r\nHost: x\r\n\r\n{get}"),
        post("/slow", "hello", false) + get,
        post("/slow", "hello", true) + get,
    ];
    each_in_parallel(cases, |bytes| {
        let (server, _) = pipelining_server(None, Duration::from_millis(5500));
        assert_stays_idle(&server, &bytes, &[200, 200]);
        server.shutdown();
    });
}

/// A request with a body and nothing after it leaves the connection idle.
#[test]
fn a_request_with_a_body_and_nothing_after_it_leaves_the_connection_idle() {
    each_in_parallel([false, true], |chunked| {
        let (server, _) = pipelining_server(None, Duration::ZERO);
        assert_stays_idle(&server, &post("/echo", "hello", chunked), &[200]);
        server.shutdown();
    });
}

/// A body that the handler drops unread as it answers, once received whole,
/// is drained: the connection is idle after the response.
#[test]
fn unread_bodies_dropped_late_leave_the_connection_idle() {
    each_in_parallel([(5, false), (12_000, false), (5, true)], |(len, chunked)| {
        let (server, _) = pipelining_server(None, Duration::ZERO);
        assert_stays_idle(&server, &post("/hold", &"a".repeat(len), chunked), &[401]);
        server.shutdown();
    });
}

/// Pins D-150: a head over 64 KiB whose start came in the same read as the
/// previous request is answered with `Connection: close`.
#[test]
fn deviation_d150_a_large_head_started_in_the_read_of_the_previous_request_closes_the_connection() {
    let (server, _) = pipelining_server(None, Duration::ZERO);
    let mut stream = connect(start(&server));
    let large = head_of_len("GET /health HTTP/1.1\r\nHost: x", LARGE_HEAD_BYTES + 4096);
    write!(stream, "GET /health HTTP/1.1\r\nHost: x\r\n\r\n{large}").unwrap();
    let first = read_response(&mut ByteAtATime(&mut stream));
    assert_eq!((200, None), (first.status, first.header("connection")));
    let second = read_response(&mut ByteAtATime(&mut stream));
    assert_eq!((200, Some("close")), (second.status, second.header("connection")));
    server.shutdown();
}

/// Pins D-160: 1 to 3 bytes read with the end of a request (here a CRLF after
/// a body, in the same write) start the next head's header timeout, where Go
/// waits for a fourth byte: the connection is closed 5 s after the response,
/// with or without an idle timeout.
#[test]
fn deviation_d160_a_few_bytes_read_with_a_request_start_the_header_timeout() {
    each_in_parallel([None, Some(Duration::from_secs(60))], |idle| {
        let (server, _) = pipelining_server(idle, Duration::ZERO);
        let bytes = post("/echo", "hello", false) + "\r\n";
        let (_, closed) = after_one_write(&server, &bytes, &[200], Duration::from_secs(10));
        assert_header_timeout(closed, &format!("idle timeout {idle:?}"));
        server.shutdown();
    });
}

/// A `GET /health` of `len` bytes.
fn get_of_len(len: usize) -> String {
    let pad = len - "GET /health HTTP/1.1\r\nHost: x\r\nX-P: \r\n\r\n".len();
    format!("GET /health HTTP/1.1\r\nHost: x\r\nX-P: {}\r\n\r\n", "a".repeat(pad))
}

/// Writes `count` copies of `request` pipelined, in writes of `piece` bytes
/// `gap` apart (not aligned with the requests), to a [`pipelining_server`],
/// and reads the answers: how many were 200s, and whether one of them
/// carried `Connection: close`.
fn pipeline(request: &str, count: usize, piece: usize, gap: Duration) -> (usize, bool) {
    let (server, _) = pipelining_server(None, Duration::ZERO);
    let mut stream = connect(start(&server));
    let requests = request.repeat(count);
    let mut writer = stream.try_clone().unwrap();
    let sender = std::thread::spawn(move || {
        for part in requests.as_bytes().chunks(piece) {
            if writer.write_all(part).is_err() {
                break;
            }
            std::thread::sleep(gap);
        }
    });
    // Each read is searched with the end of the previous one (one byte
    // short of a marker), so a marker split across reads is found once.
    const OK: &[u8] = b"HTTP/1.1 200";
    const CLOSE: &[u8] = b"Connection: close";
    let found = |data: &[u8], marker: &[u8]| data.windows(marker.len()).filter(|w| *w == marker).count();
    let (mut answered, mut closing) = (0, false);
    let mut data = Vec::new();
    let mut buf = [0u8; 65536];
    while answered < count {
        match stream.read(&mut buf) {
            Ok(n) if n > 0 => {
                let before = data.len();
                data.extend_from_slice(&buf[..n]);
                answered += found(&data[before.saturating_sub(OK.len() - 1)..], OK);
                closing |= found(&data[before.saturating_sub(CLOSE.len() - 1)..], CLOSE) > 0;
                data.drain(..data.len().saturating_sub(CLOSE.len() - 1));
            }
            _ => break,
        }
    }
    sender.join().unwrap();
    server.shutdown();
    (answered, closing)
}

/// D-150: pipelined requests with small heads that add up past 64 KiB, in
/// reads that do not end where requests do, are all answered and keep the
/// connection: `GET`s of 41 B written at once, 110 KB to 1 MB of them, 1 MB
/// of 500 B `GET`s, 100 KB of 337 B `GET`s in writes of 1000 B, and 1 MB of
/// `POST`s with 2000 B bodies.
#[test]
fn deviation_d150_pipelined_small_heads_adding_up_past_the_limit_keep_the_connection() {
    const AT_ONCE: (usize, Duration) = (usize::MAX, Duration::ZERO);
    let gets = [(41, 110_000, AT_ONCE), (41, 100_000, AT_ONCE), (41, 150_000, AT_ONCE), (41, 400_000, AT_ONCE)]
        .into_iter()
        .chain([(41, 1_000_000, AT_ONCE), (500, 1_000_000, AT_ONCE), (337, 100_000, (1000, Duration::from_millis(2)))])
        .map(|(len, total, (piece, gap))| (get_of_len(len), total / len, piece, gap));
    let posts = std::iter::once(post("/echo", &"b".repeat(2000), false)).map(|p| {
        let count = 1_000_000 / p.len();
        (p, count, AT_ONCE.0, AT_ONCE.1)
    });
    each_in_parallel(gets.chain(posts), |(request, count, piece, gap)| {
        let case = format!("{count} x {} B", request.len());
        assert_eq!((count, false), pipeline(&request, count, piece, gap), "{case}");
    });
}

/// D-150: large uploads one after another on a connection (`Content-Length`
/// bodies of 256 KB and 1 MB, read whole by the handler) get no
/// `Connection: close`.
#[test]
fn deviation_d150_sequential_large_uploads_keep_the_connection() {
    each_in_parallel([256_000, 1_000_000], |len| {
        let (server, _) = pipelining_server(None, Duration::ZERO);
        let mut stream = connect(start(&server));
        let request = post("/echo", &"b".repeat(len), false);
        for i in 0..3 {
            stream.write_all(request.as_bytes()).unwrap();
            let resp = read_response(&mut stream);
            assert_eq!((200, None), (resp.status, resp.header("connection")), "upload {i} of {len} B");
        }
        server.shutdown();
    });
}
