//! `fuzz_sse_ds`: NUL-separated fields `<request target>`, `<Last-Event-ID>`,
//! `<POST body>`, `<data>`, `<offset or cursor>`, `<If-None-Match>`,
//! `<ETag>`, `<frame>`, `<headers>` (`name: value` lines) and `<remote
//! address>`.
//!
//! SSE output never carries a CR or an unprefixed line, Durable Streams
//! cursors never overflow, names that are not UTF-8 are errors, and the URL
//! an application gets keeps no restore credential.

use cabby_core::common::StreamMessage;
use cabby_core::encoders::Encoder as _;
use cabby_core::gourl::path_unescape;
use cabby_server::ds::{
    self, Stream, StreamParams, decode_offset, encode_sse_control_event, encode_sse_data_event, etag_matches,
    stream_params_from_req,
};
use cabby_server::fuzzing::{
    ds_frame_position, ds_split_frame, parse_uint, sse_subscribe_command, sse_subscribe_commands, write_sse_data,
};
use cabby_server::server::{DefaultHeadersExtractor, HttpRequest, RequestInfo};
use cabby_server::sse;

use crate::input::{Fields, carries_restore_credential};

pub(crate) fn run(data: &[u8]) {
    let mut fields = Fields::new(data);
    let target = fields.text();
    let last_event_id = fields.bytes();
    let body = fields.bytes();
    let payload = fields.bytes();
    let offset = fields.text();
    let if_none_match = fields.text();
    let etag = fields.text();
    let frame = fields.bytes();
    let headers = fields.text();
    let remote_addr = fields.text();

    sse_get(&target, last_event_id);
    sse_post(body);
    uint(&offset);
    sse_data(payload);
    sse_encoder(&String::from_utf8_lossy(payload));

    let headers: Vec<(String, String)> = headers
        .split('\n')
        .filter_map(|line| line.split_once(':'))
        .map(|(name, value)| (name.trim().to_owned(), value.trim_start().to_owned()))
        .collect();
    let req = HttpRequest {
        method: "GET".to_owned(),
        target: target.clone().into_owned(),
        host: "example.com".to_owned(),
        headers,
        remote_addr: remote_addr.into_owned(),
        tls: false,
    };
    ds_request(&req);
    ds_offsets(&offset);
    ds_etags(&if_none_match, &etag);
    ds_cursor(&offset);
    ds_events(&String::from_utf8_lossy(payload), &offset, &if_none_match);
    ds_frames(frame, &offset);
    request_info(&req);
}

/// The subscribe command of an SSE `GET`: an offset that is not a `uint64`,
/// or a stream name that is not UTF-8, in `Last-Event-ID` is an error.
fn sse_get(target: &str, last_event_id: &[u8]) {
    let mut builder = http::Request::builder().method("GET");
    builder = match http::Uri::try_from(target) {
        Ok(uri) => builder.uri(uri),
        Err(_) => builder.uri("/events"),
    };
    let header = http::HeaderValue::from_bytes(last_event_id).ok().filter(|v| !v.is_empty());
    if let Some(value) = &header {
        builder = builder.header("last-event-id", value.clone());
    }
    let req = builder.body(Vec::new()).expect("a valid request");
    for streams_channel in ["$pubsub", ""] {
        let Ok(Some(command)) = sse_subscribe_command(&req, streams_channel) else { continue };
        assert_eq!("subscribe", command.command);
        assert!(!command.identifier.is_empty());
        let Some(value) = &header else { continue };
        let parts: Vec<&[u8]> = value.as_bytes().splitn(3, |b| *b == b'/').collect();
        if let [offset, _, stream] = parts[..] {
            let offset = std::str::from_utf8(offset).ok().and_then(|o| parse_uint(o).ok());
            assert!(offset.is_some(), "an invalid Last-Event-ID offset was accepted");
            assert!(std::str::from_utf8(stream).is_ok(), "a Last-Event-ID stream that is not UTF-8 was accepted");
            assert_eq!(1, command.history.streams.len());
        }
    }
}

/// An SSE `POST` body: one command per non-empty line, or an error.
fn sse_post(body: &[u8]) {
    if let Ok(commands) = sse_subscribe_commands(body) {
        assert_eq!(body.split(|b| *b == b'\n').filter(|l| !l.is_empty()).count(), commands.len());
    }
}

/// Go `strconv.ParseUint`: digits only, within `u64`.
fn uint(s: &str) {
    let digits = !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    match parse_uint(s) {
        Ok(n) => assert!(digits && s.parse::<u64>() == Ok(n), "parse_uint({s:?}) = {n}"),
        Err(_) => assert!(!digits || s.parse::<u64>().is_err(), "parse_uint({s:?}) failed"),
    }
}

/// Checks SSE text: no CR, and every line is a field or comment.
fn assert_sse_lines(out: &[u8], prefixes: &[&str], what: &str) {
    assert!(!out.contains(&b'\r'), "{what}: a CR in {:?}", String::from_utf8_lossy(out));
    for line in out.split(|b| *b == b'\n') {
        assert!(
            prefixes.iter().any(|p| line.starts_with(p.as_bytes())),
            "{what}: unprefixed line {:?}",
            String::from_utf8_lossy(line)
        );
    }
}

/// `data:` fields: every line terminator starts a field, and the client
/// reads the data back with its terminators as LF.
fn sse_data(data: &[u8]) {
    let mut out = b"data: ".to_vec();
    write_sse_data(&mut out, data);
    assert_sse_lines(&out, &["data: "], "write_sse_data");
    let read: Vec<&[u8]> = out.split(|b| *b == b'\n').map(|line| &line[b"data: ".len()..]).collect();
    let mut expected = Vec::with_capacity(data.len());
    let mut bytes = data.iter().peekable();
    while let Some(&b) = bytes.next() {
        if b == b'\r' {
            bytes.next_if_eq(&&b'\n');
            expected.push(b'\n');
        } else {
            expected.push(b);
        }
    }
    assert_eq!(expected, read.join(&b'\n'), "the data read back differs");
}

/// The SSE encoder, in every mode, for a transmission.
fn sse_encoder(transmission: &str) {
    for mode in 0..8u8 {
        let encoder =
            sse::Encoder { raw_data: mode & 1 != 0, unwrap_data: mode & 2 != 0, comment_pings: mode & 4 != 0 };
        if let Ok(Some(frame)) = encoder.encode_transmission_optional(transmission) {
            assert_sse_lines(&frame.payload, &["data: ", "event: ", "id: ", "retry: ", ": "], "sse::Encoder");
        }
    }
}

/// Durable Streams request parameters: a path that is not UTF-8 once decoded
/// names no stream.
fn ds_request(req: &HttpRequest) {
    let config = ds::Config::new();
    let result = stream_params_from_req(req, &config);
    let path = req.target.split(['?', '#']).next().unwrap_or_default();
    if path.starts_with('/') && path_unescape(path).is_ok_and(|p| String::from_utf8(p).is_err()) {
        assert!(result.is_err(), "a path that is not UTF-8 named a stream");
    }
    if let Ok(params) = result {
        assert!(!params.name.is_empty());
        if !params.live_mode.is_empty() {
            assert!(!params.raw_offset.is_empty());
        }
        let _ = params.to_subscribe_command(config.streams_channel());
    }
}

/// Offsets: the reserved ones are the start; others are `<uint64>::<epoch>`.
fn ds_offsets(offset: &str) {
    let Ok((number, epoch)) = decode_offset(offset) else { return };
    if offset.is_empty() || offset == "0" || offset == "-1" || offset == "now" {
        assert_eq!((0, String::new()), (number, epoch));
    } else {
        let first = offset.split("::").next().unwrap_or_default();
        assert_eq!(parse_uint(first), Ok(number));
    }
}

fn ds_etags(if_none_match: &str, etag: &str) {
    let matches = etag_matches(if_none_match, etag);
    if if_none_match.is_empty() {
        assert!(!matches);
    }
    assert!(etag_matches("*", etag));
    // Server ETags are strong (never `W/`-prefixed); a weak candidate
    // compares by its opaque part.
    if !etag.is_empty() && !etag.contains(',') && etag.trim() == etag && !etag.starts_with("W/") {
        assert!(etag_matches(etag, etag), "an ETag does not match itself: {etag:?}");
        assert!(etag_matches(&format!("W/{etag}"), etag), "a weak candidate does not match: {etag:?}");
    }
}

/// The CDN cursor: an integer, memoized, greater than the client's when the
/// client's leaves room, and never an overflow.
fn ds_cursor(cursor: &str) {
    let stream = Stream::new(StreamParams { cursor: cursor.to_owned(), ..Default::default() });
    let next = stream.next_cursor();
    assert_eq!(next, stream.next_cursor(), "the cursor is not memoized");
    let next: i64 = next.parse().expect("an integer cursor");
    if let Ok(client) = cursor.parse::<i64>()
        && client <= i64::MAX - 61
    {
        assert!(next > client, "cursor {next} does not follow the client's {client}");
    }
}

fn ds_events(data: &str, offset: &str, cursor: &str) {
    let messages = [StreamMessage { data: data.to_owned(), ..Default::default() }, StreamMessage::default()];
    assert_sse_lines(&encode_sse_data_event(&messages), &["event: ", "data:"], "encode_sse_data_event");
    for up_to_date in [false, true] {
        let event = encode_sse_control_event(offset, cursor, up_to_date);
        assert!(!event.contains(&b'\r'), "a CR in a control event");
        assert_eq!(1, event.iter().filter(|b| **b == b'\n').count(), "a line break in a control event");
    }
}

fn ds_frames(frame: &[u8], offset: &str) {
    if let Some((offset, rest)) = ds_split_frame(frame) {
        assert!(!offset.contains('\n'));
        assert_eq!(frame.len(), offset.len() + 1 + rest.len());
    }
    let _ = ds_frame_position(offset);
}

/// Connection request info: the URL and headers an application gets keep no
/// restore credential.
fn request_info(req: &HttpRequest) {
    let extractor = DefaultHeadersExtractor {
        auth_header: "x-api-token".to_owned(),
        headers: ["cookie", "x-api-token", "origin", "x-anycable-restore-sid", "x-cabby-restore-sid"]
            .map(str::to_owned)
            .to_vec(),
        cookies: vec!["sid".to_owned(), "token".to_owned()],
    };
    for request_id_as_session_id in [false, true] {
        let Ok(info) = RequestInfo::for_session(req, Some(&extractor), request_id_as_session_id) else { continue };
        assert!(!carries_restore_credential(&info.url), "restore credential in {:?}", info.url);
        let headers = info.headers.as_ref().expect("headers");
        assert!(
            !headers
                .keys()
                .any(|k| k.eq_ignore_ascii_case("x-anycable-restore-sid")
                    || k.eq_ignore_ascii_case("x-cabby-restore-sid")),
            "a restore header was passed on"
        );
        let _ = info.param("sid");
    }
}
