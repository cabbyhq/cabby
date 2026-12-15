//! Deviation D-137: the server chooses each session's id. Cabby generates every
//! session id and keeps a valid `X-Request-ID` (ASCII letters, digits and `._:=+/-`,
//! at most 128 bytes) for its log lines (`request_id=`), unless
//! `CABBY_REQUEST_ID_AS_SESSION_ID=true` (`--request_id_as_session_id`) makes it
//! the session id (not a Pusher socket id, D-206). Observed on the WebSocket,
//! SSE, Durable Streams and Pusher endpoints, through the id the application sees (and welcomes the
//! client with), the Pusher socket id, session restore and the debug log.

use std::time::{Duration, Instant};

use cabby_testkit::cable_client::{CableClient, Options};
use cabby_testkit::fake_rpc::{FakeRpc, Method};
use cabby_testkit::raw_http::{self, EventStream};
use cabby_testkit::sqlite_broker::session_app;
use cabby_testkit::sut::{REQUEST_ID_AS_SESSION_ID, Sut};
use cabby_testkit::text_ws::TextWs;
use serde_json::Value;

const DEADLINE: Duration = Duration::from_secs(5);

/// Whether the backend is Cabby (generated session ids by default).
fn cabby() -> bool {
    matches!(cabby_testkit::backend(), cabby_testkit::Backend::Rust)
}

/// A server authenticating over `fake`'s HTTP RPC, at debug level.
fn start(fake: &FakeRpc, extra: &[&str], env: &[(&str, &str)]) -> Sut {
    let rpc = format!("--rpc_host={}", fake.http_url());
    let mut args =
        vec![rpc.as_str(), "--public_streams", "--disconnect_mode=never", "--broadcast_adapter=http", "--debug"];
    args.extend_from_slice(extra);
    Sut::try_start(&args, env).unwrap_or_else(|e| panic!("{e:#}"))
}

/// Asserts that `sid` is a generated session id (21 ASCII letters and digits).
fn assert_generated(sid: &str, request_id: &str) {
    assert_ne!(request_id, sid);
    assert_eq!(21, sid.len(), "{sid}");
    assert!(sid.bytes().all(|b| b.is_ascii_alphanumeric()), "{sid}");
}

/// Asserts the session id the server picks for a request with
/// `X-Request-ID: <request_id>` (D-137).
fn assert_session_id(sid: &str, request_id: &str, opt_out: bool) {
    if !cabby() || !opt_out {
        assert_generated(sid, request_id);
    } else {
        assert_eq!(request_id, sid);
    }
}

/// Opens a WebSocket session (Action Cable JSON protocol, or `protocol`) with
/// `headers`; returns the client and its welcome.
fn connect(sut: &Sut, protocol: &str, headers: &[(&str, &str)]) -> (CableClient, Value) {
    let headers = headers.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect();
    let opts = Options { ignore: vec!["ping".into()], headers, protocol: protocol.into(), ..Options::default() };
    let mut client = CableClient::connect(&format!("ws://{}/cable", sut.addr()), opts).unwrap_or_else(|e| {
        sut.process.propagate_pending();
        panic!("connecting failed: {e:?}\nSUT output:\n{}", sut.process.output())
    });
    let welcome = client.receive_within(DEADLINE).expect("welcome");
    assert_eq!(Some("welcome"), welcome["type"].as_str(), "unexpected first message {welcome}");
    (client, welcome)
}

/// The session id the application welcomed a WebSocket client with.
fn websocket_sid(sut: &Sut, headers: &[(&str, &str)]) -> String {
    let (client, welcome) = connect(sut, "actioncable-v1-json", headers);
    client.close(true);
    welcome["sid"].as_str().expect("sid in the welcome").to_owned()
}

/// The server's output once a line naming `sid=<sid>` holds `marker` (bounded).
fn log_lines_of(sut: &Sut, sid: &str, marker: &str) -> Vec<String> {
    let needle = format!("sid={sid}");
    let deadline = Instant::now() + DEADLINE;
    loop {
        let out = sut.process.output();
        let lines: Vec<String> = out.lines().filter(|l| l.contains(&needle)).map(str::to_owned).collect();
        if lines.iter().any(|l| l.contains(marker)) {
            return lines;
        }
        sut.process.propagate_pending();
        assert!(Instant::now() < deadline, "no line with {needle} and {marker:?}. Output:\n{out}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The log lines of session `sid` name `request_id=<request_id>` on Cabby when
/// the server chose the id (those that are written after the session id is
/// chosen: all of them here), and no `request_id` otherwise.
fn assert_request_id_logged(sut: &Sut, sid: &str, marker: &str, request_id: &str, logged: bool) {
    let lines = log_lines_of(sut, sid, marker);
    let attr = format!("request_id={request_id}");
    if logged {
        let line = lines.iter().find(|l| l.contains(marker)).expect("marker line");
        assert!(line.contains(&attr), "{line}");
    } else {
        assert!(lines.iter().all(|l| !l.contains(&attr)), "{lines:#?}");
    }
    let out = sut.process.output();
    assert_eq!(logged, out.contains(&attr), "{out}");
}

/// regression-for: server/request_info_test.go#TestFetchRequestID/With_request_id
/// note: Deviation D-137: a WebSocket connection with a valid `X-Request-ID` gets a session id the server generates (21 characters) on Cabby. The application's Connect call carries that id (`sid` metadata), and welcomes the client with it.
/// note: Cabby's debug lines of the session (`WebSocket session established`) name the header as `request_id=` next to `sid=`.
#[test]
fn deviation_d137_websocket_session_id_is_chosen_by_the_server() {
    let fake = session_app();
    let sut = start(&fake, &[], &[]);
    let sid = websocket_sid(&sut, &[("X-Request-ID", "req-d137-ws")]);
    assert_session_id(&sid, "req-d137-ws", false);
    let calls = fake.calls_of(Method::Connect);
    assert_eq!(1, calls.len());
    assert_eq!(Some(sid.as_str()), calls[0].meta("sid").or_else(|| calls[0].meta("x-anycable-meta-sid")));
    assert_request_id_logged(&sut, &sid, "WebSocket session established", "req-d137-ws", true);
}

/// regression-for: server/request_info_test.go#TestFetchRequestID/With_request_id
/// note: Deviation D-137: with `CABBY_REQUEST_ID_AS_SESSION_ID=true`, a valid `X-Request-ID` is the session id on Cabby; no `request_id=` is logged, since it is the `sid`.
#[test]
fn deviation_d137_request_id_as_session_id_keeps_the_header_as_the_session_id() {
    let fake = session_app();
    let sut = start(&fake, &[], &[REQUEST_ID_AS_SESSION_ID]);
    let sid = websocket_sid(&sut, &[("X-Request-ID", "req-d137-opt-out")]);
    assert_session_id(&sid, "req-d137-opt-out", true);
    assert_request_id_logged(&sut, &sid, "WebSocket session established", "req-d137-opt-out", !cabby());
}

/// regression-for: server/request_info_test.go#TestFetchRequestID/With_invalid_request_id
/// regression-for: server/request_info_test.go#TestFetchRequestID/Without_request_id
/// note: Deviation D-137: an `X-Request-ID` over 128 bytes is not the session id and is not logged, on Cabby with or without the opt-out; without the header the session id is generated.
#[test]
fn deviation_d137_an_invalid_or_missing_request_id_is_not_used() {
    let long = "r".repeat(129);
    for env in [&[][..], &[REQUEST_ID_AS_SESSION_ID][..]] {
        let fake = session_app();
        let sut = start(&fake, &[], env);
        let sid = websocket_sid(&sut, &[("X-Request-ID", &long)]);
        assert_generated(&sid, &long);
        assert_request_id_logged(&sut, &sid, "WebSocket session established", &long, false);
        let other = websocket_sid(&sut, &[]);
        assert_generated(&other, "");
        assert_ne!(sid, other);
    }
}

/// regression-for: sse/handler_test.go#TestSSEHandler/when_authentication_fails
/// note: Deviation D-137: an SSE request (`--sse`) with a valid `X-Request-ID` gets a generated session id on Cabby (the header is kept with the opt-out). The application welcomes the client with the id it was called with, and Cabby's `session established` line (`transport=sse`) names the header as `request_id=`.
#[test]
fn deviation_d137_sse_session_id_is_chosen_by_the_server() {
    for opt_out in [false, true] {
        let fake = session_app();
        let env: &[(&str, &str)] = if opt_out { &[REQUEST_ID_AS_SESSION_ID] } else { &[] };
        let sut = start(&fake, &["--sse"], env);
        let mut events =
            EventStream::open(sut.addr(), "GET", "/events?stream=d137", &[("X-Request-ID", "req-d137-sse")], None)
                .unwrap_or_else(|e| panic!("SSE request failed: {e:#}\nSUT output:\n{}", sut.process.output()));
        assert_eq!(200, events.status);
        let welcome = events.next_event(DEADLINE).expect("event").expect("stream still open");
        let data = welcome.lines().find_map(|l| l.strip_prefix("data: ")).expect("data field");
        let welcome: Value = serde_json::from_str(data).expect("welcome JSON");
        let sid = welcome["sid"].as_str().expect("sid in the welcome").to_owned();
        assert_session_id(&sid, "req-d137-sse", opt_out);
        assert_request_id_logged(&sut, &sid, "session established", "req-d137-sse", !cabby() || !opt_out);
    }
}

/// regression-for: ds/integration_test.go#TestDSIntegration_Authenticate
/// note: Deviation D-137: a Durable Streams read (`--ds`) with a valid `X-Request-ID` is authenticated with a generated session id on Cabby (the header with the opt-out). Cabby's session lines (`context=node sid=... ds=<stream>`) name the header as `request_id=`.
#[test]
fn deviation_d137_durable_streams_session_id_is_chosen_by_the_server() {
    for opt_out in [false, true] {
        let fake = session_app();
        let env: &[(&str, &str)] = if opt_out { &[REQUEST_ID_AS_SESSION_ID] } else { &[] };
        let sut = start(&fake, &["--ds", "--broker=memory"], env);
        let headers = [("X-Request-ID", "req-d137-ds"), ("Connection", "close")];
        let res = raw_http::request(sut.addr(), "GET", "/ds/d137?offset=-1", &headers, None)
            .unwrap_or_else(|e| panic!("request failed: {e:#}\nSUT output:\n{}", sut.process.output()));
        assert_eq!(200, res.status, "{}", res.text());
        let calls = fake.calls_of(Method::Connect);
        assert_eq!(1, calls.len());
        let sid = calls[0].meta("sid").or_else(|| calls[0].meta("x-anycable-meta-sid")).expect("sid").to_owned();
        assert_session_id(&sid, "req-d137-ds", opt_out);
        assert_request_id_logged(&sut, &sid, "session established", "req-d137-ds", !cabby() || !opt_out);
    }
}

/// regression-for: features/pusher-private.testfile#scenario
/// regression-for: pusher/controller_test.go#TestPusherController/Subscribe_private_(success)
/// note: Deviation D-137: a Pusher connection with `X-Request-ID` in Pusher's socket id format (`1234.5678`) gets a socket id the server generates in that format on Cabby. Deviation D-206: on Cabby also with the opt-out, which does not apply to the Pusher endpoint. `pusher:connection_established` carries it.
#[test]
fn deviation_d137_pusher_socket_id_is_chosen_by_the_server() {
    for opt_out in [false, true] {
        let env: &[(&str, &str)] = if opt_out { &[REQUEST_ID_AS_SESSION_ID] } else { &[] };
        let args = [
            "--debug",
            "--pusher_app_id=d137",
            "--pusher_app_key=d137key",
            "--pusher_secret=d137secret",
            "--broadcast_adapter=http",
        ];
        let sut = Sut::try_start(&args, env).unwrap_or_else(|e| panic!("{e:#}"));
        let mut ws = TextWs::connect(sut.addr(), "/app/d137key", &[("X-Request-ID", "1234.5678")])
            .unwrap_or_else(|e| panic!("connecting failed: {e:#}\nSUT output:\n{}", sut.process.output()));
        let established: Value = serde_json::from_str(&ws.recv_text(DEADLINE).expect("frame")).expect("JSON");
        assert_eq!("pusher:connection_established", established["event"], "{established}");
        let data: Value = serde_json::from_str(established["data"].as_str().expect("data")).expect("data JSON");
        let socket_id = data["socket_id"].as_str().expect("socket_id").to_owned();
        assert_request_id_logged(&sut, &socket_id, "WebSocket session established", "1234.5678", true);
        drop(ws);
        assert_request_id_logged(&sut, &socket_id, "WebSocket session completed", "1234.5678", true);
        assert_ne!("1234.5678", socket_id);
        let (a, b) = socket_id.split_once('.').expect("<digits>.<digits>");
        assert!([a, b].iter().all(|p| !p.is_empty() && p.bytes().all(|c| c.is_ascii_digit())), "{socket_id}");
    }
}

/// The value of the counter `anycable_go_<name>` on the metrics endpoint.
fn counter(sut: &Sut, name: &str) -> Option<u64> {
    let r = raw_http::request(sut.addr(), "GET", "/metrics", &[], None).expect("metrics request");
    let prefix = format!("anycable_go_{name} ");
    String::from_utf8_lossy(&r.body).lines().find_map(|l| l.strip_prefix(&prefix)?.trim().parse().ok())
}

/// The restore counters (D-145), once they equal `want` (bounded).
fn restore_counters(sut: &Sut, want: [Option<u64>; 2]) -> [Option<u64>; 2] {
    let deadline = Instant::now() + DEADLINE;
    loop {
        let got = ["restored_sessions_total", "failed_session_restores_total"].map(|name| counter(sut, name));
        if got == want || Instant::now() >= deadline {
            return got;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// regression-for: node/broker_integration_test.go#TestIntegrationRestore_Memory/Restore_session_connection_and_channels_state
/// note: Deviation D-137: a session restores (`X-AnyCable-Restore-Sid` with the previous session's id, extended protocol, `--broker=memory`) without an RPC Connect call on both backends. On Cabby both sessions have generated ids although each request has a valid `X-Request-ID`.
/// note: On Cabby the restore counts in `restored_sessions_total` (D-145), and a restore asked for with the second request's `X-Request-ID`, which is not a session id there, does not happen and counts in `failed_session_restores_total`; Go has no such metrics.
#[test]
fn deviation_d137_a_session_with_a_generated_id_restores() {
    let fake = session_app();
    let sut = start(&fake, &["--broker=memory", "--metrics_http=/metrics"], &[]);
    let ext = "actioncable-v1-ext-json";
    let (client, welcome) = connect(&sut, ext, &[("X-Request-ID", "req-d137-first")]);
    let first = welcome["sid"].as_str().expect("sid in the welcome").to_owned();
    assert_session_id(first.rsplit_once("--").unwrap().0, "req-d137-first", false);
    client.close(true);
    let connects = fake.call_count(Method::Connect);

    let restore = [("X-AnyCable-Restore-Sid", first.as_str()), ("X-Request-ID", "req-d137-second")];
    let (_restored, welcome) = connect(&sut, ext, &restore);
    assert_eq!(Some(true), welcome["restored"].as_bool(), "the session is restored: {welcome}");
    assert_eq!(connects, fake.call_count(Method::Connect), "restoring the session called the application");
    let second = welcome["sid"].as_str().expect("sid in the welcome").to_owned();
    assert_session_id(second.rsplit_once("--").unwrap().0, "req-d137-second", false);
    assert_ne!(first, second);

    if cabby() {
        assert_eq!([Some(1), Some(0)], restore_counters(&sut, [Some(1), Some(0)]));
        let (_new, welcome) = connect(&sut, ext, &[("X-AnyCable-Restore-Sid", "req-d137-second")]);
        assert_eq!(None, welcome["restored"].as_bool(), "the request id is not a session id: {welcome}");
        assert_eq!([Some(1), Some(1)], restore_counters(&sut, [Some(1), Some(1)]));
    }
}

/// regression-for: node/node_test.go#TestRestoreSessionWithToken
/// regression-for: hub/hub_test.go#TestBroadcastMessage/Broadcast_with_exclude_socket
/// note: D-238. Debug logs and RPC requests use bare session IDs. Cabby's log and RPC filtering are not observable on Go.
#[test]
fn restore_tokens_stay_out_of_logs() {
    if !cabby() {
        unimplemented!("not_observable: Cabby's restore credential filtering");
    }
    let fake = session_app();
    let sut = start(&fake, &["--broker=memory", "--headers=x-anycable-restore-sid,x-cabby-restore-sid"], &[]);
    let protocol = "actioncable-v1-ext-json";
    let (mut client, welcome) = connect(&sut, protocol, &[("X-Request-ID", "foo--bar")]);
    let signed = welcome["sid"].as_str().unwrap();
    let (bare, token) = signed.rsplit_once("--").unwrap();
    assert_generated(bare, "foo--bar");
    cabby_testkit::sqlite_broker::subscribe(&mut client, "exclude");
    let msg = serde_json::json!({"stream":"exclude","data":"1","meta":{"exclude_socket":signed}});
    let batch = serde_json::json!([msg]);
    let whisper = serde_json::json!({"command":"whisper","payload":msg});
    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], sut.broadcast_port));
    for body in [msg, batch, whisper] {
        let response = raw_http::request(
            addr,
            "POST",
            "/_broadcast",
            &[("Content-Type", "application/json")],
            Some(body.to_string().as_bytes()),
        )
        .unwrap();
        assert_eq!(201, response.status);
    }
    let (restored, welcome) = connect(&sut, protocol, &[("X-AnyCable-Restore-Sid", signed)]);
    assert_eq!(true, welcome["restored"]);
    let (new_sid, new_token) = welcome["sid"].as_str().unwrap().rsplit_once("--").unwrap();
    log_lines_of(&sut, new_sid, "session restored");
    let opts = Options {
        protocol: protocol.into(),
        ignore: vec!["ping".into()],
        headers: vec![("X-Cabby-Restore-Sid".into(), signed.into()), ("X-AnyCable-Restore-Sid".into(), signed.into())],
        ..Options::default()
    };
    let mut replay = CableClient::connect(&format!("ws://{}/cable?sid={signed}&keep=1", sut.addr()), opts).unwrap();
    let fresh = replay.receive_within(DEADLINE).unwrap();
    assert_eq!(None, fresh.get("restored"));
    let calls = fake.calls_of(Method::Connect);
    assert_eq!(2, calls.len());
    assert_eq!(Some(bare), calls[0].meta("sid").or_else(|| calls[0].meta("x-anycable-meta-sid")));
    assert!(!format!("{calls:?}").contains(token));
    assert!(format!("{calls:?}").contains("keep=1"));
    drop((restored, client, replay));
    log_lines_of(&sut, new_sid, "WebSocket session completed");
    let out = sut.process.output();
    for secret in [token, new_token] {
        assert_eq!(0, out.matches(secret).count(), "credential in debug output");
    }
}
