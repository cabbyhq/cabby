//! End-to-end tests of the WebSocket endpoint and connection over real sockets.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tungstenite::protocol::frame::coding::CloseCode;
use tungstenite::{ClientRequestBuilder, Message, WebSocket};

use super::*;
use crate::node::{Connection, ConnectionError};
use crate::server::tests::support::{IO_DEADLINE, connect, read_response, request, start};
use crate::server::{HttpServer, RequestInfo, SslConfig};

type Client = WebSocket<TcpStream>;

/// What a test session handler reports back.
enum Event {
    Session(WsConnection, RequestInfo),
}

/// A server with the WebSocket endpoint at `/cable`; each session is sent to the
/// returned channel.
fn ws_server(config: &Config) -> (Arc<HttpServer>, SocketAddr, mpsc::Receiver<Event>) {
    ws_server_with(config, None)
}

fn ws_server_with(config: &Config, ssl: Option<&SslConfig>) -> (Arc<HttpServer>, SocketAddr, mpsc::Receiver<Event>) {
    let (tx, rx) = mpsc::channel();
    let tx = Mutex::new(tx);
    let handler: SessionHandler = Arc::new(move |conn, info, _callback| {
        tx.lock().unwrap().send(Event::Session(conn, info)).map_err(|e| e.to_string())
    });
    let protocols = vec!["actioncable-v1-json".to_owned(), "actioncable-v1-ext-json".to_owned()];
    let server = HttpServer::new("127.0.0.1", "0", ssl, 0).unwrap();
    server.setup_handler(
        "/cable",
        websocket_handler(protocols, None, config, Arc::new(crate::metrics::NoopMetrics), handler),
    );
    let addr = start(&server);
    (server, addr, rx)
}

fn session(rx: &mpsc::Receiver<Event>) -> (WsConnection, RequestInfo) {
    match rx.recv_timeout(IO_DEADLINE).expect("a session") {
        Event::Session(conn, info) => (conn, info),
    }
}

fn client(addr: SocketAddr, protocols: &str) -> Client {
    let uri: tungstenite::http::Uri = format!("ws://{addr}/cable?token=abc").parse().unwrap();
    let mut req = ClientRequestBuilder::new(uri);
    if !protocols.is_empty() {
        req = req.with_header("Sec-WebSocket-Protocol", protocols);
    }
    let (ws, _resp) = tungstenite::client(req, connect(addr)).expect("handshake");
    ws
}

fn deadline() -> Instant {
    Instant::now() + IO_DEADLINE
}

fn handshake_status(addr: SocketAddr, method: &str, extra: &str) -> u16 {
    request(
        addr,
        &format!(
            "{method} /cable HTTP/1.1\r\nHost: {addr}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
             Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13{extra}"
        ),
        b"",
    )
    .status
}

#[test]
fn negotiates_subprotocols_and_exchanges_messages() {
    let (server, addr, rx) = ws_server(&Config::new());

    let mut stream = connect(addr);
    write!(
        stream,
        "GET /cable?token=abc HTTP/1.1\r\nHost: {addr}\r\nUpgrade: websocket\r\nConnection: keep-alive, Upgrade\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\
         Sec-WebSocket-Protocol: actioncable-v1-ext-json, actioncable-v1-json\r\nX-AnyCable-Sid: 42\r\n\r\n"
    )
    .unwrap();
    let resp = read_response(&mut stream);
    assert_eq!(101, resp.status);
    assert_eq!(Some("s3pPLMBiTxaQ9kYGzzhZRbK+xOo="), resp.header("sec-websocket-accept"));
    assert_eq!(Some("actioncable-v1-json"), resp.header("sec-websocket-protocol"));
    assert_eq!(Some(crate::version::ANYCABLE_COMPAT), resp.header("x-anycable-version"));

    let (conn, info) = session(&rx);
    assert_eq!("actioncable-v1-json", conn.subprotocol());
    assert_eq!(format!("http://{addr}/cable?token=abc"), info.url);
    assert_eq!("abc", info.param("token"));
    assert_eq!("42", info.anycable_header("X-AnyCable-SID"));
    assert_eq!(21, info.uid.len());

    let mut ws = WebSocket::from_raw_socket(stream, tungstenite::protocol::Role::Client, None);
    ws.send(Message::text("{\"command\":\"subscribe\"}")).unwrap();
    assert_eq!(b"{\"command\":\"subscribe\"}".to_vec(), conn.read().unwrap());
    ws.send(Message::binary(vec![1, 2, 3])).unwrap();
    assert_eq!(vec![1, 2, 3], conn.read().unwrap());

    conn.write(b"{\"type\":\"welcome\"}", deadline()).unwrap();
    assert_eq!(Message::text("{\"type\":\"welcome\"}"), ws.read().unwrap());
    conn.write_binary(&[9, 8], deadline()).unwrap();
    assert_eq!(Message::binary(vec![9, 8]), ws.read().unwrap());

    let shared = Arc::new(SentFrame::text(b"{\"message\":1}".to_vec()));
    conn.write_frame(&shared, deadline()).unwrap();
    assert_eq!(Message::text("{\"message\":1}"), ws.read().unwrap());
    server.shutdown();
}

#[test]
fn negotiates_no_subprotocol_when_none_matches() {
    let (server, addr, rx) = ws_server(&Config::new());
    let mut stream = connect(addr);
    write!(
        stream,
        "GET /cable HTTP/1.1\r\nHost: {addr}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\
         Sec-WebSocket-Protocol: graphql-ws\r\n\r\n"
    )
    .unwrap();
    let resp = read_response(&mut stream);
    assert_eq!(101, resp.status);
    assert_eq!(None, resp.header("sec-websocket-protocol"));
    let mut ws = WebSocket::from_raw_socket(stream, tungstenite::protocol::Role::Client, None);
    let (conn, _) = session(&rx);
    assert_eq!("", conn.subprotocol());
    conn.write(b"hi", deadline()).unwrap();
    assert_eq!(Message::text("hi"), ws.read().unwrap());
    server.shutdown();
}

/// Pins D-130 over a real upgrade: `cabby-token.<jwt>` in the client's
/// subprotocols reaches the session's headers as the JWT header, and the server
/// answers the subprotocol it answers for `anycable-token.<jwt>`: the Action
/// Cable protocol the client offers, or none (a token protocol is never
/// echoed).
#[test]
fn deviation_d130_cabby_token_subprotocol_upgrades_as_anycable_token() {
    let (tx, rx) = mpsc::channel();
    let tx = Mutex::new(tx);
    let handler: SessionHandler = Arc::new(move |conn, info, _callback| {
        tx.lock().unwrap().send(Event::Session(conn, info)).map_err(|e| e.to_string())
    });
    let protocols = vec!["actioncable-v1-json".to_owned(), "actioncable-v1-ext-json".to_owned()];
    let extractor = crate::server::DefaultHeadersExtractor { auth_header: "x-jid".into(), ..Default::default() };
    let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
    server.setup_handler(
        "/cable",
        websocket_handler(
            protocols,
            Some(Arc::new(extractor)),
            &Config::new(),
            Arc::new(crate::metrics::NoopMetrics),
            handler,
        ),
    );
    let addr = start(&server);

    let upgrade = |offered: &str| {
        let mut stream = connect(addr);
        write!(
            stream,
            "GET /cable HTTP/1.1\r\nHost: {addr}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
             Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\
             Sec-WebSocket-Protocol: {offered}\r\n\r\n"
        )
        .unwrap();
        let resp = read_response(&mut stream);
        let (conn, info) = session(&rx);
        let jwt = info.headers.unwrap_or_default().get("x-jid").cloned();
        let answered = resp.header("sec-websocket-protocol").map(str::to_owned);
        (resp.status, answered, conn.subprotocol().to_owned(), jwt)
    };

    for prefix in ["anycable-token.", "cabby-token."] {
        let with_protocol = upgrade(&format!("actioncable-v1-json, {prefix}t0k3n"));
        assert_eq!(
            (101, Some("actioncable-v1-json".to_owned()), "actioncable-v1-json".to_owned(), Some("t0k3n".to_owned())),
            with_protocol,
            "{prefix}"
        );
        let token_only = upgrade(&format!("{prefix}t0k3n"));
        assert_eq!((101, None, String::new(), Some("t0k3n".to_owned())), token_only, "{prefix}");
    }
    server.shutdown();
}

/// Several `Sec-WebSocket-Protocol` lines count as one list (RFC 6455, section
/// 11.3.4): the subprotocol and the token on later lines are taken as on one.
#[test]
fn subprotocols_on_several_header_lines_are_one_list() {
    let (tx, rx) = mpsc::channel();
    let tx = Mutex::new(tx);
    let handler: SessionHandler = Arc::new(move |conn, info, _callback| {
        tx.lock().unwrap().send(Event::Session(conn, info)).map_err(|e| e.to_string())
    });
    let protocols = vec!["actioncable-v1-json".to_owned()];
    let extractor = crate::server::DefaultHeadersExtractor { auth_header: "x-jid".into(), ..Default::default() };
    let server = HttpServer::new("127.0.0.1", "0", None, 0).unwrap();
    server.setup_handler(
        "/cable",
        websocket_handler(
            protocols,
            Some(Arc::new(extractor)),
            &Config::new(),
            Arc::new(crate::metrics::NoopMetrics),
            handler,
        ),
    );
    let addr = start(&server);

    let mut stream = connect(addr);
    write!(
        stream,
        "GET /cable HTTP/1.1\r\nHost: {addr}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\
         Sec-WebSocket-Protocol: graphql-ws\r\nSec-WebSocket-Protocol: actioncable-v1-json, cabby-token.t0k3n\r\n\r\n"
    )
    .unwrap();
    let resp = read_response(&mut stream);
    let (conn, info) = session(&rx);
    assert_eq!((101, Some("actioncable-v1-json")), (resp.status, resp.header("sec-websocket-protocol")));
    assert_eq!("actioncable-v1-json", conn.subprotocol());
    assert_eq!(Some("t0k3n"), info.headers.unwrap_or_default().get("x-jid").map(String::as_str));
    server.shutdown();
}

/// Pins D-131: the 101 response carries `x-cabby-version` (Cabby's version)
/// next to `x-anycable-version`, which is unchanged.
#[test]
fn deviation_d131_upgrade_carries_the_cabby_version() {
    let (server, addr, rx) = ws_server(&Config::new());
    let mut stream = connect(addr);
    write!(
        stream,
        "GET /cable HTTP/1.1\r\nHost: {addr}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"
    )
    .unwrap();
    let resp = read_response(&mut stream);
    assert_eq!(101, resp.status);
    assert_eq!(Some("1.6.23"), resp.header("x-anycable-version"));
    assert_eq!(Some(env!("CARGO_PKG_VERSION")), resp.header("x-cabby-version"));
    let _ = session(&rx);
    server.shutdown();
}

#[test]
fn rejects_bad_handshakes_like_gorilla() {
    let mut config = Config::new();
    config.allowed_origins = "secure.origin".into();
    let (server, addr, _rx) = ws_server(&config);

    assert_eq!(403, handshake_status(addr, "GET", ""));
    assert_eq!(403, handshake_status(addr, "GET", "\r\nOrigin: http://evil.origin"));
    assert_eq!(101, handshake_status(addr, "GET", "\r\nOrigin: http://SECURE.origin"));
    assert_eq!(405, handshake_status(addr, "POST", "\r\nOrigin: http://secure.origin"));

    let plain = request(addr, &format!("GET /cable HTTP/1.1\r\nHost: {addr}"), b"");
    assert_eq!(400, plain.status);
    assert_eq!(b"Bad Request\n", &plain.body[..]);
    assert_eq!(Some("13"), plain.header("sec-websocket-version"));

    let bad_version = request(
        addr,
        &format!(
            "GET /cable HTTP/1.1\r\nHost: {addr}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
             Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 8\r\nOrigin: http://secure.origin"
        ),
        b"",
    );
    assert_eq!(400, bad_version.status);

    let bad_key = request(
        addr,
        &format!(
            "GET /cable HTTP/1.1\r\nHost: {addr}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
             Sec-WebSocket-Key: c2hvcnQ=\r\nSec-WebSocket-Version: 13\r\nOrigin: http://secure.origin"
        ),
        b"",
    );
    assert_eq!(400, bad_key.status);
    server.shutdown();
}

#[test]
fn closes_with_code_and_reason() {
    let (server, addr, rx) = ws_server(&Config::new());
    let mut ws = client(addr, "actioncable-v1-json");
    let (conn, _) = session(&rx);

    conn.write(b"{\"type\":\"disconnect\"}", deadline()).unwrap();
    conn.close(CLOSE_TRY_AGAIN_LATER, "Try again later");
    assert!(conn.is_closed(), "close waits until the frame is written");

    assert_eq!(Message::text("{\"type\":\"disconnect\"}"), ws.read().unwrap());
    match ws.read().unwrap() {
        Message::Close(Some(frame)) => {
            assert_eq!(CloseCode::from(1013), frame.code);
            assert_eq!("Try again later", frame.reason.as_str());
        }
        other => panic!("expected a close frame, got {other:?}"),
    }
    assert_eq!(Err(ConnectionError("websocket: close sent".into())), conn.write(b"late", deadline()));
    assert!(conn.read().is_err());
    server.shutdown();
}

#[test]
fn reports_client_closures_like_gorilla() {
    let (server, addr, rx) = ws_server(&Config::new());
    let mut ws = client(addr, "actioncable-v1-json");
    let (conn, _) = session(&rx);

    ws.close(Some(tungstenite::protocol::CloseFrame { code: CloseCode::Away, reason: "bye".into() })).unwrap();
    let err = conn.read().expect_err("closed by the client");
    assert_eq!("websocket: close 1001 (going away): bye", err.0);
    assert!(is_close_error(&err));
    // The server answered the close handshake.
    assert!(matches!(ws.read(), Ok(Message::Close(_)) | Err(_)));
    server.shutdown();
}

#[test]
fn reports_dropped_connections_as_abnormal() {
    let (server, addr, rx) = ws_server(&Config::new());
    let ws = client(addr, "actioncable-v1-json");
    let (conn, _) = session(&rx);

    drop(ws);
    let err = conn.read().expect_err("connection dropped");
    assert_eq!("websocket: close 1006 (abnormal closure): unexpected EOF", err.0);
    assert!(!is_close_error(&err));
    server.shutdown();
}

#[test]
fn closes_oversized_messages_with_1009() {
    let mut config = Config::new();
    config.max_message_size = 16;
    let (server, addr, rx) = ws_server(&config);
    let mut ws = client(addr, "actioncable-v1-json");
    let (conn, _) = session(&rx);

    ws.send(Message::text("x".repeat(100))).unwrap();
    assert_eq!(Err(ConnectionError("websocket: read limit exceeded".into())), conn.read());
    match ws.read().unwrap() {
        Message::Close(Some(frame)) => assert_eq!(CloseCode::Size, frame.code),
        other => panic!("expected a close frame, got {other:?}"),
    }
    server.shutdown();
}

#[test]
fn sends_pings_and_reports_pongs() {
    let (server, addr, rx) = ws_server(&Config::new());
    let mut ws = client(addr, "actioncable-v1-json");
    let (conn, _) = session(&rx);

    let (pong_tx, pong_rx) = mpsc::channel();
    let pong_tx = Mutex::new(pong_tx);
    conn.set_pong_handler(move || {
        let _ = pong_tx.lock().unwrap().send(());
    });

    conn.write_ping(deadline()).unwrap();
    // The client answers while reading.
    assert!(matches!(ws.read().unwrap(), Message::Ping(_)));
    ws.flush().unwrap();
    pong_rx.recv_timeout(IO_DEADLINE).expect("pong handled");

    // Client pings are answered by the server.
    ws.send(Message::Ping("p".into())).unwrap();
    assert_eq!(Message::Pong("p".into()), ws.read().unwrap());
    server.shutdown();
}

/// While a message waits to be read from the connection, the server reads
/// nothing more from the socket: a client that sends while nothing is read
/// is held back by TCP once the socket buffers are full, and every message
/// then arrives, in order.
#[test]
fn reading_applies_back_pressure() {
    // 32 MiB in all, several times what loopback socket buffers hold.
    const MESSAGES: usize = 1024;
    let payload = |i: usize| format!("{i:08}").repeat(4096);
    let (server, addr, rx) = ws_server(&Config::new());
    let mut ws = client(addr, "actioncable-v1-json");
    let (conn, _) = session(&rx);

    let sent = Arc::new(AtomicUsize::new(0));
    let sender = {
        let sent = Arc::clone(&sent);
        std::thread::spawn(move || {
            for i in 0..MESSAGES {
                ws.send(Message::text(payload(i))).unwrap();
                sent.fetch_add(1, Ordering::SeqCst);
            }
            ws
        })
    };

    // Nothing is read: the client stops sending once the buffers are full.
    let started = Instant::now();
    let mut last = usize::MAX;
    loop {
        std::thread::sleep(Duration::from_millis(100));
        let now = sent.load(Ordering::SeqCst);
        assert!(now < MESSAGES, "the client sent every message while none was read");
        if now == last {
            break;
        }
        assert!(started.elapsed() < IO_DEADLINE, "the client kept sending");
        last = now;
    }

    for i in 0..MESSAGES {
        assert_eq!(payload(i).into_bytes(), conn.read().unwrap(), "message {i}");
    }
    let _ws = sender.join().unwrap();
    server.shutdown();
}

#[test]
fn concurrent_writers_keep_per_writer_order() {
    let (server, addr, rx) = ws_server(&Config::new());
    let mut ws = client(addr, "actioncable-v1-json");
    let (conn, _) = session(&rx);

    let total = Arc::new(AtomicUsize::new(0));
    let writers: Vec<_> = (0..4)
        .map(|w| {
            let conn = conn.clone();
            let total = Arc::clone(&total);
            std::thread::spawn(move || {
                for i in 0..200 {
                    conn.write(format!("{w}:{i}").as_bytes(), deadline()).unwrap();
                    total.fetch_add(1, Ordering::Relaxed);
                }
            })
        })
        .collect();

    let mut next = [0usize; 4];
    for _ in 0..800 {
        let Message::Text(text) = ws.read().unwrap() else { panic!("text expected") };
        let (w, i) = text.as_str().split_once(':').unwrap();
        let (w, i): (usize, usize) = (w.parse().unwrap(), i.parse().unwrap());
        assert_eq!(next[w], i, "writer {w} out of order");
        next[w] += 1;
    }
    for writer in writers {
        writer.join().unwrap();
    }
    assert_eq!(800, total.load(Ordering::Relaxed));
    server.shutdown();
}

#[test]
fn writes_time_out_when_the_client_does_not_read() {
    let (server, addr, rx) = ws_server(&Config::new());
    let _ws = client(addr, "actioncable-v1-json");
    let (conn, _) = session(&rx);

    // Fill the socket buffers and the queue: some write must hit its deadline.
    let payload = vec![b'x'; 64 * 1024];
    let started = Instant::now();
    let err = loop {
        match conn.write(&payload, Instant::now() + Duration::from_millis(200)) {
            Ok(()) => assert!(started.elapsed() < Duration::from_secs(30), "writes never blocked"),
            Err(e) => break e,
        }
    };
    assert_eq!("i/o timeout", err.0);
    // The io loop failed the connection.
    assert!(conn.read().is_err());
    server.shutdown();
}

#[test]
fn dropping_every_handle_closes_the_socket() {
    let (server, addr, rx) = ws_server(&Config::new());
    let mut ws = client(addr, "actioncable-v1-json");
    let (conn, _) = session(&rx);
    drop(conn);
    ws.get_mut().set_read_timeout(Some(IO_DEADLINE)).unwrap();
    assert!(ws.read().is_err(), "socket closed");
    server.shutdown();
}

#[test]
fn releases_the_pong_handler_when_the_connection_ends() {
    let (server, addr, rx) = ws_server(&Config::new());
    let ws = client(addr, "actioncable-v1-json");
    let (conn, _) = session(&rx);

    // Stands for the session the handler usually captures (which holds `conn`).
    let session_ref = Arc::new(());
    let held = Arc::clone(&session_ref);
    conn.set_pong_handler(move || {
        let _ = &held;
    });
    assert_eq!(2, Arc::strong_count(&session_ref));

    drop(ws);
    assert!(conn.read().is_err());
    assert_eq!(1, Arc::strong_count(&session_ref), "no reference cycle through the connection");
    server.shutdown();
}

/// Proposed deviation D-020: compression is accepted in the configuration but
/// never negotiated (Go negotiates permessage-deflate).
#[test]
fn deviation_d020_compression_is_not_negotiated() {
    let mut config = Config::new();
    config.enable_compression = true;
    let (server, addr, _rx) = ws_server(&config);
    let mut stream = connect(addr);
    write!(
        stream,
        "GET /cable HTTP/1.1\r\nHost: {addr}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\
         Sec-WebSocket-Extensions: permessage-deflate; client_max_window_bits\r\n\r\n"
    )
    .unwrap();
    let resp = read_response(&mut stream);
    assert_eq!(101, resp.status);
    assert_eq!(None, resp.header("sec-websocket-extensions"));
    server.shutdown();
}

/// Proposed deviation D-021: a text frame with invalid UTF-8 fails the connection
/// with 1007 (Go hands the bytes to the session, whose decoding then fails).
#[test]
fn deviation_d021_invalid_utf8_text_closes_with_1007() {
    use tungstenite::protocol::frame::Frame;
    use tungstenite::protocol::frame::coding::{Data, OpCode};

    let (server, addr, rx) = ws_server(&Config::new());
    let mut ws = client(addr, "actioncable-v1-json");
    let (conn, _) = session(&rx);

    ws.send(Message::Frame(Frame::message(vec![0xff, 0xfe], OpCode::Data(Data::Text), true))).unwrap();
    let err = conn.read().expect_err("invalid UTF-8");
    assert!(err.0.starts_with("websocket: invalid UTF-8"), "{err}");
    match ws.read().unwrap() {
        Message::Close(Some(frame)) => assert_eq!(CloseCode::Invalid, frame.code),
        other => panic!("expected a close frame, got {other:?}"),
    }
    server.shutdown();
}

type Delivery = (Vec<u8>, ReadPermit);

/// Records push-mode deliveries.
struct Pushed {
    messages: Mutex<mpsc::Sender<Delivery>>,
    ends: Mutex<mpsc::Sender<String>>,
}

impl InboundHandler for Pushed {
    fn on_message(self: Arc<Self>, msg: bytes::Bytes, permit: ReadPermit) {
        let _ = self.messages.lock().unwrap().send((msg.to_vec(), permit));
    }

    fn on_end(self: Arc<Self>, err: ConnectionError) {
        let _ = self.ends.lock().unwrap().send(err.0);
    }
}

fn pushed() -> (Arc<Pushed>, mpsc::Receiver<Delivery>, mpsc::Receiver<String>) {
    let (mtx, messages) = mpsc::channel();
    let (etx, ends) = mpsc::channel();
    (Arc::new(Pushed { messages: Mutex::new(mtx), ends: Mutex::new(etx) }), messages, ends)
}

#[test]
fn push_mode_delivers_one_message_at_a_time_then_the_end() {
    let (server, addr, rx) = ws_server(&Config::new());
    let mut ws = client(addr, "actioncable-v1-json");
    let (conn, _info) = session(&rx);

    // Received before the handler is set: delivered when it is.
    ws.send(Message::text("one")).unwrap();
    std::thread::sleep(Duration::from_millis(50));
    let (handler, messages, ends) = pushed();
    conn.set_inbound_handler(handler);
    ws.send(Message::text("two")).unwrap();
    ws.send(Message::binary(vec![3])).unwrap();

    let (first, permit) = messages.recv_timeout(IO_DEADLINE).expect("the first message");
    assert_eq!(b"one".to_vec(), first);
    assert!(messages.recv_timeout(Duration::from_millis(200)).is_err(), "the next message waits for the permit");
    drop(permit);
    let (second, permit) = messages.recv_timeout(IO_DEADLINE).expect("the second message");
    assert_eq!(b"two".to_vec(), second);
    drop(permit);
    let (third, permit) = messages.recv_timeout(IO_DEADLINE).expect("the third message");
    assert_eq!(vec![3], third);
    drop(permit);

    ws.close(None).unwrap();
    let _ = ws.flush();
    let end = ends.recv_timeout(IO_DEADLINE).expect("the end");
    assert!(is_close_error(&ConnectionError(end.clone())), "{end}");
    assert!(ends.recv_timeout(Duration::from_millis(100)).is_err(), "the end is reported once");

    // A handler set after the end gets it right away.
    let (late, _messages, late_ends) = pushed();
    conn.set_inbound_handler(late);
    assert_eq!(end, late_ends.recv_timeout(IO_DEADLINE).unwrap());
    server.shutdown();
}

// --- gorilla close and protocol-error frames (independent review, Low) ---------

/// A raw socket past the handshake, with its session.
fn raw_session(addr: SocketAddr, rx: &mpsc::Receiver<Event>) -> (TcpStream, WsConnection) {
    let mut stream = connect(addr);
    write!(
        stream,
        "GET /cable HTTP/1.1\r\nHost: {addr}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"
    )
    .unwrap();
    assert_eq!(101, read_response(&mut stream).status);
    let (conn, _) = session(rx);
    (stream, conn)
}

/// A client frame: masked unless `unmasked`; `b0` is FIN/RSV/opcode.
fn raw_frame(b0: u8, payload: &[u8], unmasked: bool) -> Vec<u8> {
    let mut out = vec![b0];
    let mask = [0x11, 0x22, 0x33, 0x44];
    let len = u8::try_from(payload.len()).expect("short payload");
    if unmasked {
        out.push(len);
        out.extend_from_slice(payload);
    } else {
        out.push(0x80 | len);
        out.extend_from_slice(&mask);
        out.extend(payload.iter().enumerate().map(|(i, b)| b ^ mask[i % 4]));
    }
    out
}

/// Reads the server's next frame: `(opcode, payload)`.
fn read_raw_frame(stream: &mut TcpStream) -> (u8, Vec<u8>) {
    let mut head = [0u8; 2];
    stream.read_exact(&mut head).unwrap();
    assert_eq!(0, head[1] & 0x80, "server frames are not masked");
    let mut payload = vec![0; usize::from(head[1] & 0x7f)];
    stream.read_exact(&mut payload).unwrap();
    (head[0] & 0x0f, payload)
}

/// gorilla's default close handler answers a close frame with its code and
/// no reason (an empty payload for none). Before, the reason was echoed.
#[test]
fn echoes_close_codes_without_the_reason() {
    let (server, addr, rx) = ws_server(&Config::new());
    for (payload, echo, end) in [
        (&b"\x03\xe8bye"[..], &b"\x03\xe8"[..], "websocket: close 1000 (normal): bye"),
        (b"\x0f\xa0custom", b"\x0f\xa0", "websocket: close 4000: custom"),
        (b"", b"", "websocket: close 1005 (no status)"),
        (b"\x03", b"", "websocket: close 1005 (no status)"),
    ] {
        let (mut stream, conn) = raw_session(addr, &rx);
        stream.write_all(&raw_frame(0x88, payload, false)).unwrap();
        assert_eq!(Err(ConnectionError(end.into())), conn.read(), "{payload:?}");
        assert_eq!((8, echo.to_vec()), read_raw_frame(&mut stream), "{payload:?}");
    }
    server.shutdown();
}

/// The first close frame ends the reading: one that follows it in the same
/// read is not looked at, so the first frame's code is reported and echoed,
/// also when what follows would be a protocol error.
#[test]
fn the_first_close_frame_of_a_read_counts() {
    let (server, addr, rx) = ws_server(&Config::new());
    for second in [raw_frame(0x88, b"\x0f\xa1second", false), raw_frame(0x88, b"\x03\xed", false)] {
        let (mut stream, conn) = raw_session(addr, &rx);
        stream.write_all(&[raw_frame(0x88, b"\x0f\xa0first", false), second].concat()).unwrap();
        assert_eq!(Err(ConnectionError("websocket: close 4000: first".into())), conn.read());
        assert_eq!((8, b"\x0f\xa0".to_vec()), read_raw_frame(&mut stream));
    }
    server.shutdown();
}

/// Protocol errors close with 1002 and gorilla's texts. Before, the close
/// reasons were tungstenite's error messages.
#[test]
fn closes_protocol_errors_with_gorilla_texts() {
    let (server, addr, rx) = ws_server(&Config::new());
    let cases: [(Vec<u8>, &str); 9] = [
        (raw_frame(0x81, b"{}", true), "bad MASK"),
        (raw_frame(0xC1, b"{}", false), "RSV1 set"),
        (raw_frame(0xF1, b"{}", true), "RSV1 set, RSV2 set, RSV3 set, bad MASK"),
        (raw_frame(0x83, b"x", false), "bad opcode 3"),
        (raw_frame(0x80, b"x", false), "continuation after FIN"),
        (raw_frame(0x09, b"", false), "FIN not set on control"),
        ([raw_frame(0x01, b"a", false), raw_frame(0x81, b"b", false)].concat(), "data before FIN"),
        (raw_frame(0x88, b"\x03\xed", false), "bad close code 1005"),
        (raw_frame(0x88, b"\x03\xe8\xff", false), "invalid utf8 payload in close frame"),
    ];
    for (bytes, text) in cases {
        let (mut stream, conn) = raw_session(addr, &rx);
        stream.write_all(&bytes).unwrap();
        assert_eq!(Err(ConnectionError(format!("websocket: {text}"))), conn.read());
        let mut expected = 1002u16.to_be_bytes().to_vec();
        expected.extend_from_slice(text.as_bytes());
        assert_eq!((8, expected), read_raw_frame(&mut stream), "{text}");
    }

    // A control frame over 125 bytes (gorilla checks the 7-bit length).
    let (mut stream, conn) = raw_session(addr, &rx);
    stream.write_all(&[0x89, 0x80 | 126, 0, 200, 1, 2, 3, 4]).unwrap();
    assert_eq!(Err(ConnectionError("websocket: len > 125 for control".into())), conn.read());
    assert_eq!(8, read_raw_frame(&mut stream).0);

    // Valid frames before an invalid one in the same read are delivered.
    let (mut stream, conn) = raw_session(addr, &rx);
    stream.write_all(&[raw_frame(0x81, b"ok", false), raw_frame(0x83, b"x", false)].concat()).unwrap();
    assert_eq!(Ok(b"ok".to_vec()), conn.read());
    assert_eq!(Err(ConnectionError("websocket: bad opcode 3".into())), conn.read());
    server.shutdown();
}

/// Frames are failed in order: a frame whose payload fails (invalid UTF-8,
/// 1007) before a frame with a protocol error in the same read closes the
/// connection for the first, not with the later frame's 1002.
#[test]
fn the_first_failing_frame_of_a_read_decides_the_close() {
    let (server, addr, rx) = ws_server(&Config::new());
    let (mut stream, conn) = raw_session(addr, &rx);
    stream.write_all(&[raw_frame(0x81, &[0xff, 0xfe], false), raw_frame(0x83, b"x", false)].concat()).unwrap();
    let err = conn.read().expect_err("invalid UTF-8");
    assert!(err.0.starts_with("websocket: invalid UTF-8"), "{err}");
    assert_eq!((8, 1007u16.to_be_bytes().to_vec()), read_raw_frame(&mut stream));
    server.shutdown();
}

// --- Vectored, pre-framed writes -----------------------------------------------

type TlsStream = rustls::StreamOwned<rustls::ClientConnection, TcpStream>;

/// A stream that [`HttpServer`] did not accept is served as it is: here an HTTP
/// connection in memory. A frame sent along with the request is read too.
#[test]
fn serves_a_stream_of_another_server() {
    use hyper::server::conn::http1;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let (tx, rx) = mpsc::channel();
    let handler: SessionHandler =
        Arc::new(move |conn, info, _callback| tx.send(Event::Session(conn, info)).map_err(|e| e.to_string()));
    let endpoint = websocket_handler(Vec::new(), None, &Config::new(), Arc::new(crate::metrics::NoopMetrics), handler);
    let service = hyper::service::service_fn(move |req| {
        let resp = crate::server::Handler::call(&endpoint, req);
        async move { Ok::<_, std::convert::Infallible>(resp.await) }
    });

    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
    let (mut client, io) = tokio::io::duplex(4096);
    rt.spawn(http1::Builder::new().serve_connection(hyper_util::rt::TokioIo::new(io), service).with_upgrades());
    let exchange = |sent: Vec<u8>, client: &mut tokio::io::DuplexStream, end: &[u8]| {
        rt.block_on(async {
            client.write_all(&sent).await.unwrap();
            let mut got = Vec::new();
            while !got.ends_with(end) {
                let read = tokio::time::timeout(IO_DEADLINE, client.read_buf(&mut got)).await;
                assert!(read.expect("an answer").unwrap() > 0, "closed after {got:?}");
            }
            got
        })
    };
    let request = "GET /cable HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
                   Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";
    let sent = [request.as_bytes(), &raw_frame(0x81, b"early", false)].concat();
    let head = exchange(sent, &mut client, b"\r\n\r\n");
    assert!(head.starts_with(b"HTTP/1.1 101 "), "{}", String::from_utf8_lossy(&head));
    let (conn, _info) = session(&rx);
    assert_eq!(b"early".to_vec(), conn.read().unwrap());

    let pong = exchange(raw_frame(0x89, b"hi", false), &mut client, b"hi");
    assert_eq!(b"\x8a\x02hi".to_vec(), pong);
    conn.write(b"late", deadline()).unwrap();
    assert_eq!(b"\x81\x04late".to_vec(), exchange(Vec::new(), &mut client, b"late"));
}

/// An upgraded connection keeps its place among the server's connections
/// (`max_conn`) until its socket is closed, over TCP and TLS.
#[test]
fn a_connection_keeps_its_slot_until_its_socket_is_closed() {
    trait Stream: Read + Write + Send {}
    impl<T: Read + Write + Send> Stream for T {}

    for ssl in [None, Some(ssl())] {
        let (tx, rx) = mpsc::channel();
        let handler: SessionHandler =
            Arc::new(move |conn, info, _callback| tx.send(Event::Session(conn, info)).map_err(|e| e.to_string()));
        let server = HttpServer::new("127.0.0.1", "0", ssl.as_ref(), 1).unwrap();
        server.setup_handler(
            "/cable",
            websocket_handler(Vec::new(), None, &Config::new(), Arc::new(crate::metrics::NoopMetrics), handler),
        );
        let addr = start(&server);
        let connect = || -> Box<dyn Stream> {
            match &ssl {
                None => Box::new(connect(addr)),
                Some(_) => Box::new(connect_tls(addr)),
            }
        };
        let mut first = connect();
        upgrade(&mut first, "/cable");
        let (conn, _info) = session(&rx);

        let next = std::thread::spawn({
            let mut next = connect();
            move || upgrade(&mut next, "/cable")
        });
        assert!(rx.recv_timeout(Duration::from_millis(200)).is_err(), "the only slot is taken");
        drop(conn);
        session(&rx);
        next.join().unwrap();
        server.shutdown();
    }
}

fn ssl() -> SslConfig {
    let fixtures = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures");
    SslConfig { cert_path: format!("{fixtures}/server.crt"), key_path: format!("{fixtures}/server.key") }
}

fn connect_tls(addr: SocketAddr) -> TlsStream {
    use rustls::pki_types::pem::PemObject;

    let mut roots = rustls::RootCertStore::empty();
    for cert in rustls::pki_types::CertificateDer::pem_file_iter(ssl().cert_path).unwrap() {
        roots.add(cert.unwrap()).unwrap();
    }
    let config = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
    rustls::StreamOwned::new(rustls::ClientConnection::new(Arc::new(config), name).unwrap(), connect(addr))
}

/// The handshake and one request on `stream`, which must be answered with 101.
fn upgrade(stream: &mut (impl Read + Write), path: &str) {
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"
    )
    .unwrap();
    assert_eq!(101, read_response(stream).status);
}

/// The io loop writes to the accepted socket itself, with and without TLS, and the
/// socket takes vectored writes: a batch is one system call, or one TLS write.
#[test]
fn upgraded_sockets_take_vectored_writes() {
    use crate::server::UpgradedSocket;
    use tokio::io::AsyncWrite;

    let ssl = ssl();
    for tls in [false, true] {
        let (tx, rx) = mpsc::channel();
        let server = HttpServer::new("127.0.0.1", "0", tls.then_some(&ssl), 0).unwrap();
        server.setup_handler("/probe", move |mut req: crate::server::Request| {
            let on_upgrade = hyper::upgrade::on(&mut req);
            let tx = tx.clone();
            tokio::spawn(async move {
                let vectored = match UpgradedSocket::new(on_upgrade.await.expect("upgraded")).0 {
                    UpgradedSocket::Plain(io) => !tls && io.is_write_vectored(),
                    UpgradedSocket::Tls(io) => tls && io.is_write_vectored(),
                    UpgradedSocket::Other(_) => false,
                };
                tx.send(vectored).unwrap();
            });
            let mut resp = http::Response::new(crate::server::empty());
            *resp.status_mut() = http::StatusCode::SWITCHING_PROTOCOLS;
            std::future::ready(resp)
        });
        let addr = start(&server);
        if tls {
            upgrade(&mut connect_tls(addr), "/probe");
        } else {
            upgrade(&mut connect(addr), "/probe");
        }
        assert!(rx.recv_timeout(IO_DEADLINE).expect("an upgraded socket"), "tls={tls}");
        server.shutdown();
    }
}

/// The server's next frame (`None` at the end of the stream), which must be
/// complete, final, unmasked and have the shortest length encoding.
fn read_server_frame(stream: &mut impl Read) -> Option<(u8, Vec<u8>)> {
    let mut head = [0u8; 2];
    if stream.read(&mut head[..1]).expect("a frame or the end") == 0 {
        return None;
    }
    stream.read_exact(&mut head[1..]).unwrap();
    assert_eq!(0x80, head[0] & 0xf0, "FIN and no extension bits: {head:x?}");
    let len = match head[1] {
        126 => {
            let mut ext = [0; 2];
            stream.read_exact(&mut ext).unwrap();
            let len = u64::from(u16::from_be_bytes(ext));
            assert!(len > 125);
            len
        }
        127 => {
            let mut ext = [0; 8];
            stream.read_exact(&mut ext).unwrap();
            let len = u64::from_be_bytes(ext);
            assert!((65_536..1 << 20).contains(&len), "{len}");
            len
        }
        len => {
            assert_eq!(0, len & 0x80, "server frames are not masked");
            u64::from(len)
        }
    };
    let mut payload = vec![0; usize::try_from(len).unwrap()];
    stream.read_exact(&mut payload).unwrap();
    Some((head[0] & 0x0f, payload))
}

/// Data frame `i` of a load: its number, then filler of varying length.
fn load_frame(i: usize) -> Arc<SentFrame> {
    const FILLER: [usize; 7] = [0, 1, 115, 121, 300, 1500, 9000];
    let len = if i % 100 == 99 { 70_000 } else { FILLER[i % FILLER.len()] };
    let mut payload = format!("{i}:").into_bytes();
    payload.extend((0..len).map(|k| b'a' + ((i + k) % 26) as u8));
    let frame_type = if i.is_multiple_of(3) { FrameType::Binary } else { FrameType::Text };
    Arc::new(SentFrame::new(frame_type, payload, 0, String::new()))
}

fn assert_load_frame(i: usize, opcode: u8, payload: &[u8]) {
    let expected = load_frame(i);
    let expected_opcode = if expected.frame_type == FrameType::Text { 1 } else { 2 };
    assert!(opcode == expected_opcode && expected.payload == payload, "data frame {i} is not intact");
}

/// Data frames, server pings, answers to client pings and the close frame, all at
/// once: every frame arrives intact and in order, and nothing follows the close.
#[test]
fn frames_stay_intact_and_in_order_under_load() {
    const FRAMES: usize = 2000;
    /// Written with the close frame right behind them.
    const LAST: usize = 100;
    const CLIENT_PINGS: usize = 400;

    let (server, addr, rx) = ws_server(&Config::new());
    let (mut stream, conn) = raw_session(addr, &rx);

    let mut sender = stream.try_clone().unwrap();
    let pings = std::thread::spawn(move || {
        for i in 0..CLIENT_PINGS {
            // In bursts, so that the server reads several at once.
            sender.write_all(&raw_frame(0x89, format!("ping {i}").as_bytes(), false)).unwrap();
            if i % 8 == 7 {
                std::thread::sleep(Duration::from_millis(2));
            }
        }
    });
    let (pongs_tx, pongs_seen) = mpsc::channel();
    let pinger = {
        let conn = conn.clone();
        std::thread::spawn(move || {
            let mut sent = 0;
            while conn.write_ping(deadline()).is_ok() {
                sent += 1;
                std::thread::sleep(Duration::from_millis(1));
            }
            sent
        })
    };
    let writer = std::thread::spawn(move || {
        for i in 0..FRAMES - LAST {
            conn.write_frame(&load_frame(i), deadline()).unwrap();
        }
        // No client ping may be unread when the server closes the socket (the
        // reset would discard frames).
        pongs_seen.recv_timeout(Duration::from_secs(30)).expect("every ping is answered");
        for i in FRAMES - LAST..FRAMES {
            conn.write_frame(&load_frame(i), deadline()).unwrap();
        }
        conn.close(CLOSE_NORMAL_CLOSURE, "done");
    });

    let (mut data, mut pongs, mut server_pings) = (0, 0, 0);
    loop {
        let (opcode, payload) = read_server_frame(&mut stream).expect("a close frame before the end");
        match opcode {
            1 | 2 => {
                assert_load_frame(data, opcode, &payload);
                data += 1;
            }
            8 => {
                assert_eq!(b"\x03\xe8done".to_vec(), payload);
                break;
            }
            9 => {
                assert!(payload.is_empty());
                server_pings += 1;
            }
            10 => {
                assert_eq!(format!("ping {pongs}").into_bytes(), payload);
                pongs += 1;
                if pongs == CLIENT_PINGS {
                    pongs_tx.send(()).unwrap();
                }
            }
            other => panic!("unexpected opcode {other}"),
        }
    }
    assert_eq!(None, read_server_frame(&mut stream), "nothing follows the close frame");
    assert_eq!((FRAMES, CLIENT_PINGS), (data, pongs));
    let sent = pinger.join().unwrap();
    // The last pings may have been queued after the close frame was requested.
    assert!(server_pings > 0 && server_pings <= sent, "{server_pings} of {sent}");
    pings.join().unwrap();
    writer.join().unwrap();
    server.shutdown();
}

/// The same write path over TLS, end to end.
#[test]
fn frames_stay_intact_over_tls() {
    const FRAMES: usize = 300;

    let (server, addr, rx) = ws_server_with(&Config::new(), Some(&ssl()));
    let mut tls = connect_tls(addr);
    upgrade(&mut tls, "/cable");
    let (conn, _) = session(&rx);
    tls.write_all(&raw_frame(0x89, b"hello", false)).unwrap();
    assert_eq!(Some((10, b"hello".to_vec())), read_server_frame(&mut tls));

    let writer = std::thread::spawn(move || {
        for i in 0..FRAMES {
            conn.write_frame(&load_frame(i), deadline()).unwrap();
            if i % 10 == 9 {
                conn.write_ping(deadline()).unwrap();
            }
        }
        conn.close(CLOSE_NORMAL_CLOSURE, "done");
    });
    let mut data = 0;
    for _ in 0..FRAMES + FRAMES / 10 {
        let (opcode, payload) = read_server_frame(&mut tls).expect("a frame");
        if opcode == 9 {
            assert!(payload.is_empty());
            assert_eq!(0, data % 10, "the ping keeps its place");
            continue;
        }
        assert_load_frame(data, opcode, &payload);
        data += 1;
    }
    assert_eq!(FRAMES, data);
    assert_eq!(Some((8, b"\x03\xe8done".to_vec())), read_server_frame(&mut tls));
    writer.join().unwrap();
    server.shutdown();
}

/// Offers `frame` without blocking until the connection takes it, as a session does
/// when the transport is writable again. Panics if the connection neither takes it nor
/// fails for a long time.
fn offer(conn: &WsConnection, frame: &Arc<SentFrame>, timeout: Duration) -> Result<(), ConnectionError> {
    let deadline = Instant::now() + timeout + Duration::from_secs(20);
    while !conn.try_write_frame(frame, timeout)? {
        assert!(Instant::now() < deadline, "the write timeout ({timeout:?}) did not end the connection");
        std::thread::sleep(Duration::from_millis(1));
    }
    Ok(())
}

#[test]
fn a_client_that_stops_reading_is_dropped_after_the_write_timeout() {
    let (server, addr, rx) = ws_server(&Config::new());
    let _client = client(addr, "");
    let (conn, _) = session(&rx);

    let timeout = Duration::from_millis(500);
    let frame = Arc::new(SentFrame::text(vec![b'x'; 64 * 1024]));
    let started = Instant::now();
    let err = loop {
        if let Err(e) = offer(&conn, &frame, timeout) {
            break e;
        }
        assert!(started.elapsed() < Duration::from_secs(30), "writes never blocked");
    };
    assert_eq!("i/o timeout", err.0);
    assert!(started.elapsed() >= timeout, "dropped after {:?}", started.elapsed());
    assert_eq!(Err(err), conn.read());
    server.shutdown();
}

/// Over a real socket, a client that reads steadily but slower than the server writes
/// stays, and gets every frame, although the whole transfer takes longer than one
/// write timeout: the timeout is not one for the connection's backlog. Socket buffers
/// sit between its reads and the batches, so it says nothing about when a batch's
/// timeout starts or how a batch is bounded (`ws::connection::tests` does).
#[test]
fn a_slow_reader_is_not_dropped() {
    const FRAMES: usize = 125;
    let (server, addr, rx) = ws_server(&Config::new());
    let (mut stream, conn) = raw_session(addr, &rx);

    let timeout = Duration::from_secs(2);
    let started = Instant::now();
    let writer = std::thread::spawn(move || {
        let frame = Arc::new(SentFrame::text(vec![b'x'; 64 * 1024]));
        for i in 0..FRAMES {
            offer(&conn, &frame, timeout).unwrap_or_else(|e| panic!("frame {i}: {e}"));
        }
        conn
    });
    for _ in 0..FRAMES {
        std::thread::sleep(Duration::from_millis(20));
        let (opcode, payload) = read_server_frame(&mut stream).expect("a frame");
        assert!(opcode == 1 && payload.len() == 64 * 1024);
    }
    assert!(started.elapsed() > timeout);
    assert!(!writer.join().unwrap().is_closed());
    server.shutdown();
}

/// The node's commands, recording those with an identifier and how many frames the
/// client had read by then.
struct Recorder {
    node: Arc<crate::node::Node>,
    frames_read: Arc<AtomicUsize>,
    commands: Mutex<Vec<(String, usize)>>,
}

impl crate::node::Executor for Recorder {
    fn handle_command(
        &self,
        session: &Arc<crate::node::Session>,
        msg: &cabby_core::common::Message,
    ) -> Result<(), crate::node::NodeError> {
        if msg.identifier.is_empty() {
            return self.node.handle_command(session, msg);
        }
        let read = self.frames_read.load(Ordering::SeqCst);
        self.commands.lock().unwrap().push((msg.identifier.clone(), read));
        Ok(())
    }

    fn disconnect(&self, _session: &Arc<crate::node::Session>) -> Result<(), crate::node::NodeError> {
        Ok(())
    }
}

/// A client that reads steadily but is behind for several seconds (much longer than the
/// pong timeout): its commands run meanwhile, in order, and its pongs are seen.
#[test]
fn a_slow_reader_with_a_backlog_is_still_read() {
    use crate::node::{Node, Session, SessionOption};

    const FRAMES: usize = 400;
    const FRAME: usize = 64 * 1024;
    let (server, addr, rx) = ws_server(&Config::new());
    // A small receive buffer: the backlog stays on the server.
    let runtime = tokio::runtime::Builder::new_current_thread().enable_io().build().unwrap();
    let mut stream = runtime.block_on(async {
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.set_recv_buffer_size(16 * 1024).unwrap();
        socket.connect(addr).await.unwrap().into_std().unwrap()
    });
    stream.set_nonblocking(false).unwrap();
    stream.set_read_timeout(Some(IO_DEADLINE)).unwrap();
    upgrade(&mut stream, "/cable");
    let (conn, _) = session(&rx);

    let node = Node::new(crate::node::Config::new(), Vec::new());
    let ping = Duration::from_millis(200);
    let opts = vec![SessionOption::PingInterval(ping), SessionOption::PongTimeout(5 * ping)];
    let session = Session::new(&node, Arc::new(conn.clone()), "/cable", None, "slow", opts);
    let frames_read = Arc::new(AtomicUsize::new(0));
    let recorder =
        Arc::new(Recorder { node: node.clone(), frames_read: frames_read.clone(), commands: Mutex::default() });
    session.set_executor(recorder.clone());
    session.set_connected(true);
    conn.set_inbound_handler(Arc::new(session.reader(Box::new(|| {}))));

    let message = format!("\"{}\"", "x".repeat(FRAME));
    for _ in 0..FRAMES {
        session.send_json_transmission(&message);
    }
    let mut sender = stream.try_clone().unwrap();
    let done = frames_read.clone();
    let pongs = std::thread::spawn(move || {
        for i in 0..3 {
            let command = format!("{{\"command\":\"message\",\"identifier\":\"{i}\"}}");
            sender.write_all(&raw_frame(0x81, command.as_bytes(), false)).unwrap();
        }
        while done.load(Ordering::SeqCst) < FRAMES {
            sender.write_all(&raw_frame(0x81, b"{\"command\":\"pong\"}", false)).unwrap();
            std::thread::sleep(ping / 2);
        }
    });
    let started = Instant::now();
    while frames_read.load(Ordering::SeqCst) < FRAMES {
        let (opcode, payload) = read_server_frame(&mut stream).expect("a frame");
        assert_eq!(1, opcode);
        if payload.len() > FRAME {
            frames_read.fetch_add(1, Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(8));
        } else {
            assert!(payload.starts_with(b"{\"type\":\"ping\""), "{}", String::from_utf8_lossy(&payload));
        }
    }
    assert!(started.elapsed() > 10 * ping, "behind for longer than the pong timeout");
    assert!(!session.is_closed(), "its pongs were read");
    pongs.join().unwrap();

    let commands = recorder.commands.lock().unwrap().clone();
    assert_eq!(vec!["0", "1", "2"], commands.iter().map(|(id, _)| id.as_str()).collect::<Vec<_>>());
    assert!(
        commands.iter().all(|(_, read)| *read < FRAMES / 2),
        "executed only once the client caught up: {commands:?}"
    );
    server.shutdown();
}

/// The request info of a session opened with `X-Request-ID: <request_id>`.
fn info_with_request_id(config: &Config, request_id: &str) -> RequestInfo {
    let (_server, addr, rx) = ws_server(config);
    let uri: tungstenite::http::Uri = format!("ws://{addr}/cable").parse().unwrap();
    let req = ClientRequestBuilder::new(uri).with_header("X-Request-ID", request_id);
    let (_ws, _resp) = tungstenite::client(req, connect(addr)).expect("handshake");
    session(&rx).1
}

/// Pins D-137: by default the session id is generated and a valid
/// `X-Request-ID` is passed on as the request id; with
/// `request_id_as_session_id` it is the session id.
#[test]
fn deviation_d137_the_endpoint_generates_session_ids() {
    let info = info_with_request_id(&Config::new(), "req-ws-1");
    assert_eq!((21, "req-ws-1"), (info.uid.len(), info.request_id.as_str()));
    assert_ne!("req-ws-1", info.uid);

    let config = Config { request_id_as_session_id: true, ..Config::new() };
    let info = info_with_request_id(&config, "req-ws-1");
    assert_eq!(("req-ws-1", ""), (info.uid.as_str(), info.request_id.as_str()));
}

/// An HTTP/1.0 upgrade request is answered `400`, as RFC 6455 asks for
/// HTTP/1.1 at least; before, it got a `101` and the connection closed.
#[test]
fn an_http10_upgrade_is_answered_400() {
    let (server, addr, rx) = ws_server(&Config::new());
    let mut stream = connect(addr);
    write!(
        stream,
        "GET /cable HTTP/1.0\r\nHost: {addr}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"
    )
    .unwrap();
    let resp = read_response(&mut stream);
    assert_eq!((400, Some("13")), (resp.status, resp.header("sec-websocket-version")));
    assert!(rx.recv_timeout(Duration::from_millis(200)).is_err(), "no session");
    server.shutdown();
}
