//! Session options from the connection request and the configuration
//! (upstream `cli/session_options.go`), and the default WebSocket handler
//! (upstream `Runner.defaultWebSocketHandler`).

use std::sync::Arc;
use std::time::Duration;

use cabby_core::encoders::{Encoder, MsgpackEncoder, ProtobufEncoder, ProtobufExtEncoder};
use cabby_core::logger::{Attr, Level, LogValue};

use crate::config::Config;
use crate::node::{Connection, Node, Session, SessionOption, ping_interval_from_seconds};
use crate::server::{DefaultHeadersExtractor, RequestInfo};
use crate::ws::{self, SessionCallback, SessionHandler, WsConnection};

const PING_INTERVAL_PARAMETER: &str = "pi";
const PING_PRECISION_PARAMETER: &str = "ptp";
const PREV_SESSION_HEADER: &str = "X-ANYCABLE-RESTORE-SID";
const PREV_SESSION_PARAM: &str = "sid";

/// Upstream `common.ActionCableV1JSON`.
pub const ACTION_CABLE_V1_JSON: &str = "actioncable-v1-json";
/// Upstream `common.ActionCableV1ExtJSON`.
pub const ACTION_CABLE_V1_EXT_JSON: &str = "actioncable-v1-ext-json";

/// MessagePack Action Cable v1 WebSocket subprotocol.
pub const ACTION_CABLE_V1_MSGPACK: &str = "actioncable-v1-msgpack";
/// Extended MessagePack Action Cable v1 WebSocket subprotocol.
pub const ACTION_CABLE_V1_EXT_MSGPACK: &str = "actioncable-v1-ext-msgpack";
/// Protobuf Action Cable v1 WebSocket subprotocol.
pub const ACTION_CABLE_V1_PROTOBUF: &str = "actioncable-v1-protobuf";
/// Extended Protobuf Action Cable v1 WebSocket subprotocol.
pub const ACTION_CABLE_V1_EXT_PROTOBUF: &str = "actioncable-v1-ext-protobuf";

/// WebSocket subprotocols in server preference order.
pub fn action_cable_protocols() -> Vec<String> {
    [
        ACTION_CABLE_V1_JSON,
        ACTION_CABLE_V1_EXT_JSON,
        ACTION_CABLE_V1_MSGPACK,
        ACTION_CABLE_V1_EXT_MSGPACK,
        ACTION_CABLE_V1_PROTOBUF,
        ACTION_CABLE_V1_EXT_PROTOBUF,
    ]
    .into_iter()
    .map(str::to_owned)
    .collect()
}

/// Upstream `common.IsExtendedActionCableProtocol`.
pub fn is_extended_action_cable_protocol(protocol: &str) -> bool {
    matches!(protocol, ACTION_CABLE_V1_EXT_JSON | ACTION_CABLE_V1_EXT_MSGPACK | ACTION_CABLE_V1_EXT_PROTOBUF)
}

/// Seconds as a duration; 0 or less is none.
pub(super) fn secs(v: i64) -> Duration {
    Duration::from_secs(u64::try_from(v).unwrap_or(0))
}

/// The encoders of the binary subprotocols. They are the same for every session, so that
/// the sessions can share their settings (the JSON encoder is the default one).
#[derive(Clone)]
struct Encoders {
    msgpack: Arc<dyn Encoder + Send + Sync>,
    protobuf: Arc<dyn Encoder + Send + Sync>,
    protobuf_ext: Arc<dyn Encoder + Send + Sync>,
}

impl Default for Encoders {
    fn default() -> Self {
        Self {
            msgpack: Arc::new(MsgpackEncoder),
            protobuf: Arc::new(ProtobufEncoder),
            protobuf_ext: Arc::new(ProtobufExtEncoder),
        }
    }
}

impl std::fmt::Debug for Encoders {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Encoders").finish_non_exhaustive()
    }
}

/// The settings session options are derived from (a copy, so the handler does
/// not hold the whole configuration).
#[derive(Debug, Clone)]
pub(crate) struct SessionSettings {
    encoders: Encoders,
    ws: ws::Config,
    sessions_ttl: i64,
    presence_ttl: i64,
    pong_timeout: i64,
    enable_native_ping: bool,
}

impl SessionSettings {
    pub(crate) fn new(c: &Config) -> Self {
        Self {
            encoders: Encoders::default(),
            ws: c.ws.clone(),
            sessions_ttl: c.broker.sessions_ttl,
            presence_ttl: c.broker.presence_ttl,
            pong_timeout: c.app.pong_timeout,
            enable_native_ping: c.app.enable_native_ping,
        }
    }

    /// Upstream `sessionOptionsFromProtocol`.
    fn protocol_options(&self, protocol: &str) -> Vec<SessionOption> {
        let mut opts = Vec::new();
        let encoder = match protocol {
            ACTION_CABLE_V1_MSGPACK | ACTION_CABLE_V1_EXT_MSGPACK => Some(&self.encoders.msgpack),
            ACTION_CABLE_V1_PROTOBUF => Some(&self.encoders.protobuf),
            ACTION_CABLE_V1_EXT_PROTOBUF => Some(&self.encoders.protobuf_ext),
            _ => None,
        };
        if let Some(encoder) = encoder {
            opts.push(SessionOption::Encoder(Arc::clone(encoder)));
        }
        if is_extended_action_cable_protocol(protocol) {
            // Session cache and presence keepalive intervals, slightly less than
            // the corresponding TTLs.
            opts.push(SessionOption::KeepaliveIntervals {
                sessions_ttl: Duration::from_millis(u64::try_from(self.sessions_ttl.saturating_mul(500)).unwrap_or(0)),
                presence_ttl: Duration::from_millis(u64::try_from(self.presence_ttl.saturating_mul(500)).unwrap_or(0)),
            });
            if self.pong_timeout > 0 {
                opts.push(SessionOption::PongTimeout(secs(self.pong_timeout)));
            }
        }
        if self.enable_native_ping && self.pong_timeout > 0 {
            opts.push(SessionOption::PongTimeout(secs(self.pong_timeout)));
        }
        opts
    }

    /// Extended JSON sessions with liveness controlled by the poll lease.
    pub(crate) fn poll_options(&self, info: &RequestInfo) -> Vec<SessionOption> {
        let mut opts = Vec::from(self.ws.session_options());
        opts.extend(self.protocol_options(ACTION_CABLE_V1_EXT_JSON));
        opts.extend(Self::params_options(info));
        opts.extend(info.request_id_option());
        opts.push(SessionOption::PingInterval(Duration::ZERO));
        opts.push(SessionOption::PongTimeout(Duration::ZERO));
        opts
    }

    /// Upstream `sessionOptionsFromParams`.
    fn params_options(info: &RequestInfo) -> Vec<SessionOption> {
        let mut opts = Vec::new();
        let raw = info.param(PING_INTERVAL_PARAMETER);
        if !raw.is_empty() {
            match super::flags::atoi(&raw).ok().filter(|val| *val > 0) {
                // Values over a day are a day.
                Some(val) => opts.push(SessionOption::PingInterval(ping_interval_from_seconds(val))),
                None => crate::metrics::log(
                    Level::Warn,
                    "invalid ping interval value, must be a positive integer",
                    &[Attr::new("val", LogValue::String(raw))],
                ),
            }
        }
        let precision = info.param(PING_PRECISION_PARAMETER);
        if !precision.is_empty() {
            opts.push(SessionOption::PingPrecision(precision.as_str().into()));
        }
        let header = info.anycable_header(PREV_SESSION_HEADER);
        if !header.is_empty() {
            opts.push(SessionOption::PrevSid(header));
        } else {
            let param = info.param(PREV_SESSION_PARAM);
            if !param.is_empty() {
                opts.push(SessionOption::PrevSid(param));
            }
        }
        opts
    }
}

/// Upstream `Runner.sessionOptionsFromParams`: the session options a
/// connection request asks for (`?pi=`, `?ptp=`, the previous session id).
pub fn session_options_from_params(info: &RequestInfo) -> Vec<SessionOption> {
    SessionSettings::params_options(info)
}

/// The headers extractor of the client endpoints (upstream
/// `DefaultHeadersExtractor{Headers: RPC.ProxyHeaders, Cookies: RPC.ProxyCookies}`
/// plus the JWT header).
pub(crate) fn headers_extractor(c: &Config) -> DefaultHeadersExtractor {
    DefaultHeadersExtractor {
        auth_header: if c.jwt.enabled() { c.jwt.header_key() } else { String::new() },
        headers: c.rpc.proxy_headers.clone(),
        cookies: c.rpc.proxy_cookies.clone(),
    }
}

/// Upstream `Runner.defaultWebSocketHandler`: an Action Cable session per
/// connection, authenticated on connect, then served without a thread of its
/// own (the connection pushes messages to the session's reader).
pub(super) fn default_websocket_handler(node: Arc<Node>, c: &Config) -> ws::WebsocketHandler {
    let settings = SessionSettings::new(c);
    let metrics = node.instrumenter();
    let handler: SessionHandler = Arc::new(move |conn: WsConnection, info: RequestInfo, callback: SessionCallback| {
        let mut opts = Vec::from(settings.ws.session_options());
        opts.extend(settings.protocol_options(conn.subprotocol()));
        opts.extend(SessionSettings::params_options(&info));
        opts.extend(info.request_id_option());

        let headers = info.headers.clone().unwrap_or_default();
        let session = Session::new(
            &node,
            Arc::new(conn.clone()) as Arc<dyn Connection>,
            &info.url,
            Some(headers),
            &info.uid,
            opts,
        );

        let callback = ws::session_callback(&info.uid, &info.request_id, callback);
        if session.authenticate_on_connect() {
            node.authenticate(&session, &[]).map_err(|e| e.0)?;
        }

        let pong = Arc::downgrade(&session);
        conn.set_pong_handler(move || {
            if let Some(session) = pong.upgrade() {
                session.handle_native_pong();
            }
        });

        conn.set_inbound_handler(Arc::new(session.reader(callback)));
        Ok(())
    });
    ws::websocket_handler(action_cable_protocols(), Some(Arc::new(headers_extractor(c))), &c.ws, metrics, handler)
}

#[cfg(test)]
mod binary_tests;

#[cfg(test)]
mod tests {
    use super::*;

    fn ping_interval_from(query: &str) -> Vec<Duration> {
        let req = crate::server::HttpRequest { target: format!("/cable?{query}"), ..Default::default() };
        let info = RequestInfo::new(&req, None).expect("request info");
        SessionSettings::params_options(&info)
            .into_iter()
            .filter_map(|o| match o {
                SessionOption::PingInterval(d) => Some(d),
                _ => None,
            })
            .collect()
    }

    /// `?pi=` values over a day are a day; zero, negative and non-integer
    /// values are ignored (the server's interval applies), as in AnyCable 1.6.23.
    #[test]
    fn client_ping_intervals_are_clamped() {
        assert_eq!(vec![Duration::from_secs(3)], ping_interval_from("pi=3"));
        assert_eq!(vec![Duration::from_secs(86_400)], ping_interval_from("pi=86400"));
        assert_eq!(vec![Duration::from_secs(86_400)], ping_interval_from("pi=86401"));
        assert_eq!(vec![Duration::from_secs(86_400)], ping_interval_from("pi=9223372036854775807"));
        assert!(ping_interval_from("pi=0").is_empty());
        assert!(ping_interval_from("pi=-1").is_empty());
        assert!(ping_interval_from("pi=99999999999999999999").is_empty());
    }

    /// Pins D-122 for the client parameters of a connection (`pi`, `ptp`,
    /// `sid`): a value that is not valid UTF-8 once decoded is converted lossily
    /// and the connection goes on, as in Go, where the bytes are no integer, no
    /// precision and no session id either.
    #[test]
    fn deviation_d122_connection_parameters_that_are_not_utf8_are_decoded_lossily() {
        assert!(ping_interval_from("pi=%ff").is_empty(), "not an integer");
        let req = crate::server::HttpRequest { target: "/cable?ptp=%ff&sid=%fe".into(), ..Default::default() };
        let info = RequestInfo::new(&req, None).expect("request info");
        let opts = SessionSettings::params_options(&info);
        let values: Vec<&str> = opts
            .iter()
            .map(|o| match o {
                // No precision upstream knows: seconds.
                SessionOption::PingPrecision(crate::node::PingPrecision::Sec) => "seconds",
                SessionOption::PrevSid(sid) => sid.as_str(),
                _ => "another option",
            })
            .collect();
        assert_eq!(vec!["seconds", "\u{FFFD}"], values);
    }

    fn prev_sid(target: &str, headers: &[(&str, &str)]) -> Vec<String> {
        let headers = headers.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect();
        let req = crate::server::HttpRequest { target: target.into(), headers, ..Default::default() };
        let info = RequestInfo::new(&req, None).expect("request info");
        SessionSettings::params_options(&info)
            .into_iter()
            .filter_map(|o| match o {
                SessionOption::PrevSid(sid) => Some(sid),
                _ => None,
            })
            .collect()
    }

    /// Pins D-129: the previous session id is read from `X-Cabby-Restore-Sid`,
    /// then `X-AnyCable-Restore-Sid`, then `?sid=`.
    #[test]
    fn deviation_d129_x_cabby_restore_sid_names_the_previous_session() {
        assert_eq!(vec!["c1"], prev_sid("/cable", &[("X-Cabby-Restore-Sid", "c1")]));
        assert_eq!(
            vec!["c1"],
            prev_sid("/cable?sid=p1", &[("X-AnyCable-Restore-Sid", "a1"), ("X-Cabby-Restore-Sid", "c1")])
        );
        assert_eq!(vec!["a1"], prev_sid("/cable?sid=p1", &[("X-AnyCable-Restore-Sid", "a1")]));
        assert_eq!(vec!["p1"], prev_sid("/cable?sid=p1", &[("X-Cabby-Restore-Sid", "")]));
        assert!(prev_sid("/cable", &[]).is_empty());
    }

    #[test]
    fn extended_protocol_sets_keepalive_and_pong_timeout() {
        let mut c = Config::new();
        c.app.pong_timeout = 6;
        let opts = SessionSettings::new(&c).protocol_options(ACTION_CABLE_V1_EXT_JSON);
        assert_eq!(2, opts.len());
        assert!(SessionSettings::new(&c).protocol_options(ACTION_CABLE_V1_JSON).is_empty());
    }

    /// D-199 over real sockets: the disconnects the WebSocket transport decides.
    mod disconnect_metrics {
        use std::io::{Read, Write};
        use std::net::SocketAddr;

        use cabby_core::broker::{Broker, Config as BrokerConfig, Memory, SystemClock};
        use cabby_core::common::Status;

        use super::*;
        use crate::metrics::Metrics;
        use crate::node::test_support::{Auth, assert_counted};
        use crate::node::{DisconnectReason, NodeOption};
        use crate::server::HttpServer;
        use crate::server::tests::support::{connect, read_response, start};

        /// A node whose application answers authentication with `status`,
        /// behind the WebSocket endpoint at `/cable`, which allows the origin
        /// `allowed.test` only.
        fn served(status: Status) -> (Arc<Node>, Arc<Metrics>, Arc<HttpServer>, SocketAddr) {
            served_with(status, 0)
        }

        /// [`served`] on a server that holds at most `max_conn` connections
        /// (0: no cap).
        fn served_with(status: Status, max_conn: usize) -> (Arc<Node>, Arc<Metrics>, Arc<HttpServer>, SocketAddr) {
            let metrics = Arc::new(Metrics::new(Vec::new(), 0));
            let node = Node::new(
                crate::node::Config::new(),
                vec![NodeOption::Controller(Auth::new(Some(status))), NodeOption::Instrumenter(metrics.clone())],
            );
            let broker: Arc<dyn Broker> =
                Arc::new(Memory::new(None, Some(node.clone()), &BrokerConfig::new(), Arc::new(SystemClock)));
            broker.start().expect("broker");
            node.set_broker(broker);
            node.start().expect("node");
            let mut c = Config::new();
            c.ws.allowed_origins = "allowed.test".into();
            let server = HttpServer::new("127.0.0.1", "0", None, max_conn).expect("server");
            server.setup_handler("/cable", default_websocket_handler(node.clone(), &c));
            let addr = start(&server);
            (node, metrics, server, addr)
        }

        /// A connection upgraded with `origin`, and the handshake's status.
        fn upgrade(addr: SocketAddr, origin: &str) -> (std::net::TcpStream, u16) {
            let mut stream = connect(addr);
            ask_upgrade(&mut stream, addr, origin);
            let status = read_response(&mut stream).status;
            (stream, status)
        }

        /// Sends the WebSocket upgrade request with `origin` on `stream`.
        fn ask_upgrade(stream: &mut std::net::TcpStream, addr: SocketAddr, origin: &str) {
            write!(
                stream,
                "GET /cable HTTP/1.1\r\nHost: {addr}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
                 Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\
                 Sec-WebSocket-Protocol: actioncable-v1-json\r\nOrigin: {origin}\r\n\r\n"
            )
            .unwrap();
        }

        /// Pins D-199: with `--max-conn`, a client over the cap waits for a
        /// free slot, then connects: it is not refused, and no `max_conn`
        /// disconnect is counted.
        #[test]
        fn deviation_d199_a_client_over_max_conn_waits() {
            let (_node, metrics, server, addr) = served_with(Status::Success, 1);
            let (first, status) = upgrade(addr, "http://allowed.test");
            assert_eq!(101, status);
            let mut second = connect(addr);
            ask_upgrade(&mut second, addr, "http://allowed.test");
            second.set_read_timeout(Some(Duration::from_millis(300))).unwrap();
            let mut byte = [0u8; 1];
            let waited = second.read(&mut byte).expect_err("no answer while the slot is taken");
            assert!(matches!(waited.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut), "{waited}");
            second.set_read_timeout(None).unwrap();
            drop(first);
            assert_eq!(101, read_response(&mut second).status);
            assert_counted(&metrics, None);
            server.shutdown();
        }

        /// Pins D-199: a handshake from an origin that is not allowed counts
        /// one `origin` disconnect and one rejected client.
        #[test]
        fn deviation_d199_origin() {
            let (_node, metrics, server, addr) = served(Status::Success);
            assert_eq!(403, upgrade(addr, "http://other.test").1);
            assert_counted(&metrics, Some(DisconnectReason::Origin));
            server.shutdown();
        }

        /// Pins D-199: a frame the WebSocket protocol does not allow (RSV1
        /// set) counts one `invalid_frame`; a client that closes counts
        /// nothing.
        #[test]
        fn deviation_d199_invalid_frame() {
            let (_node, metrics, server, addr) = served(Status::Success);
            let (stream, status) = upgrade(addr, "http://allowed.test");
            assert_eq!(101, status);
            let mut ws = tungstenite::WebSocket::from_raw_socket(stream, tungstenite::protocol::Role::Client, None);
            ws.close(None).expect("a close frame");
            while ws.read().is_ok() {}
            assert_counted(&metrics, None);

            let (mut stream, status) = upgrade(addr, "http://allowed.test");
            assert_eq!(101, status);
            // A masked, empty text frame with RSV1 set.
            stream.write_all(&[0xC1, 0x80, 0, 0, 0, 0]).unwrap();
            let mut rest = Vec::new();
            let _ = stream.read_to_end(&mut rest);
            assert_counted(&metrics, Some(DisconnectReason::InvalidFrame));
            server.shutdown();
        }

        /// Pins D-199: a connection the application refuses counts one
        /// `auth_failed`.
        #[test]
        fn deviation_d199_auth_failed_over_a_websocket() {
            let (_node, metrics, server, addr) = served(Status::Failure);
            let (mut stream, status) = upgrade(addr, "http://allowed.test");
            assert_eq!(101, status);
            let mut rest = Vec::new();
            let _ = stream.read_to_end(&mut rest);
            assert_counted(&metrics, Some(DisconnectReason::AuthFailed));
            server.shutdown();
        }
    }
}
