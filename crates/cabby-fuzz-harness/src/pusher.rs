//! `fuzz_pusher`: mode `0` reads NUL-separated fields `<client message>`,
//! `<transmission>`, `<channel_data>`, `<REST body>`, `<REST query>`,
//! `<signature>`; mode `1` sends a correctly signed REST request built from
//! `<flags>`, `<body>`, `<extra query>`, `<timestamp skew>` and `<channel>`.
//!
//! Flags (mode `1`): bits 0-1 the endpoint (`events`, `batch_events`, the
//! users of `<channel>`, the users of `presence-room`), bit 2 leaves out
//! `body_md5`, bit 3 sends a wrong one, bit 4 a second `auth_signature`, bit 5
//! an `AUTH_SIGNATURE` too, bit 6 asks an API whose secret is empty, bit 7
//! sends `auth_version=2.0`. The skew byte moves `auth_timestamp` by
//! `(skew - 128) * 6` seconds.
//!
//! Empty secrets and bad signatures fail closed, nothing is broadcast without
//! a valid signature, and the batch and channel limits hold.

use std::io::{Cursor, Read};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use cabby_core::broadcast::{BroadcastError, Handler as BroadcastHandler};
use cabby_core::broker::{Config as BrokerConfig, Memory, SystemClock};
use cabby_core::common::{Controller as _, Status};
use cabby_core::encoders::Encoder as _;
use cabby_core::gojson;
use cabby_core::gourl::parse_query;
use cabby_server::fuzzing::{decode_user_presence, pusher_event_targets, pusher_string_to_sign};
use cabby_server::pusher::{
    CACHE_CHANNEL_PREFIXES, Config, Controller, Encoder, MAX_BATCH_EVENTS, MAX_EVENT_CHANNELS, RestApi, Verifier,
    channel_to_identifier, requires_authorization,
};

use crate::input::{Fields, hex, hmac_sha256, mode, percent_encode};

const APP_ID: &str = "app";
const APP_KEY: &str = "key";
const SECRET: &str = "secret";

pub(crate) fn run(data: &[u8]) {
    let Some((mode, rest)) = mode(data, 2) else { return };
    let mut fields = Fields::new(rest);
    match mode {
        0 => raw(&mut fields),
        _ => signed_rest(&mut fields),
    }
}

fn raw(fields: &mut Fields<'_>) {
    let client_message = fields.bytes();
    let transmission = fields.text();
    let channel_data = fields.text();
    let body = fields.bytes();
    let query = fields.text();
    let signature = fields.text();

    let encoder = Encoder::new();
    let _ = encoder.decode_message(client_message);
    let _ = encoder.decode(client_message);
    let _ = encoder.encode_raw_transmission(&transmission);

    if let Ok(presence) = decode_user_presence(&channel_data) {
        assert!(!presence.id.is_empty(), "presence data without a user id");
    }
    if let Ok(targets) = pusher_event_targets(body) {
        let _ = targets;
    }

    // Channel signatures: an empty secret verifies nothing.
    let socket = String::from_utf8_lossy(client_message);
    let empty = Verifier::new(APP_KEY, "");
    let verifier = Verifier::new(APP_KEY, SECRET);
    assert!(!empty.verify_channel(&socket, &channel_data, &signature));
    assert!(!empty.verify_presence_channel(&socket, &channel_data, &transmission, &signature));
    assert!(!empty.verify_user(&socket, &channel_data, &signature));
    assert!(!empty.verify(&query, &signature));
    let _ = verifier.verify_presence_channel(&socket, &channel_data, &transmission, &signature);
    let _ = verifier.verify_user(&socket, &channel_data, &signature);
    let expected =
        format!("{APP_KEY}:{}", hex(&hmac_sha256(SECRET.as_bytes(), format!("{socket}:{channel_data}").as_bytes())));
    assert!(verifier.verify_channel(&socket, &channel_data, &expected), "a correct channel signature refused");
    assert_eq!(signature == expected, verifier.verify_channel(&socket, &channel_data, &signature));

    // The signed string.
    let (pairs, _) = parse_query(&query);
    for method in [http::Method::GET, http::Method::POST] {
        let signed = pusher_string_to_sign(&method, body, &pairs);
        assert_eq!(string_to_sign(&method, body, &pairs), signed, "string to sign for {query:?}");
    }

    subscribe(&String::from_utf8_lossy(client_message));
    subscribe(&channel_to_identifier(&channel_data));

    // A REST request with whatever query it has: never authorized.
    let query = percent_encode_query(&query);
    for (method, path) in [
        ("POST", "/apps/app/events"),
        ("POST", "/apps/app/batch_events"),
        ("GET", "/apps/app/channels/presence-room/users"),
    ] {
        let (status, broadcasts) = rest_request(SECRET, method, &format!("{path}?{query}"), body);
        assert_eq!(401, status, "{method} {path}?{query} answered {status}");
        assert_eq!(0, broadcasts);
    }
}

/// The channel subscription controller: a cache channel is refused, and so
/// is a private or presence channel whose signature was not verified.
fn subscribe(identifier: &str) {
    let controller = Controller::new(None, Config::new());
    let outcome = controller.subscribe("sid", None, "", identifier);
    let Ok([_, stream]) = gojson::decode_string_fields(identifier, "T", &["channel", "stream"]) else { return };
    let status = outcome.result.as_ref().map(|r| r.status);
    if CACHE_CHANNEL_PREFIXES.iter().any(|p| stream.starts_with(p)) || requires_authorization(&stream) {
        assert_eq!(Some(Status::Failure), status, "subscribed to {stream:?}");
    }
}

/// The string a REST signature covers, computed here: method, path, then
/// every pair but `auth_signature`, keys lowercased, sorted by key (stable).
fn string_to_sign(method: &http::Method, path: &[u8], pairs: &[(Vec<u8>, Vec<u8>)]) -> Vec<u8> {
    let mut params: Vec<(Vec<u8>, &[u8])> = pairs
        .iter()
        .map(|(k, v)| (k.to_ascii_lowercase(), v.as_slice()))
        .filter(|(k, _)| k != b"auth_signature")
        .collect();
    params.sort_by(|a, b| a.0.cmp(&b.0));
    let mut out = format!("{method}\n").into_bytes();
    out.extend_from_slice(path);
    out.push(b'\n');
    let joined: Vec<Vec<u8>> = params.iter().map(|(k, v)| [k.as_slice(), b"=", v].concat()).collect();
    out.extend_from_slice(&joined.join(&b'&'));
    out
}

/// A query with its pairs re-encoded (pairs that do not decode left out).
fn percent_encode_query(query: &str) -> String {
    parse_query(query)
        .0
        .iter()
        .map(|(k, v)| format!("{}={}", percent_encode(k), percent_encode(v)))
        .collect::<Vec<_>>()
        .join("&")
}

fn signed_rest(fields: &mut Fields<'_>) {
    let flags = fields.byte();
    let body = fields.bytes();
    let extra = fields.text();
    let skew = (i64::from(fields.byte()) - 128) * 6;
    let channel = fields.bytes();

    let (method, path) = match flags & 3 {
        0 => (http::Method::POST, "/apps/app/events".to_owned()),
        1 => (http::Method::POST, "/apps/app/batch_events".to_owned()),
        2 => (http::Method::GET, format!("/apps/app/channels/{}/users", percent_encode(channel))),
        _ => (http::Method::GET, "/apps/app/channels/presence-room/users".to_owned()),
    };
    let post = method == http::Method::POST;
    let omit_md5 = flags & 4 != 0;
    let wrong_md5 = flags & 8 != 0;
    let duplicate_signature = flags & 16 != 0;
    let uppercase_signature = flags & 32 != 0;
    let empty_secret = flags & 64 != 0;
    let wrong_version = flags & 128 != 0;

    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_secs() as i64);
    let mut pairs: Vec<(Vec<u8>, Vec<u8>)> = vec![
        (b"auth_key".to_vec(), APP_KEY.into()),
        (b"auth_timestamp".to_vec(), (now + skew).to_string().into_bytes()),
        (b"auth_version".to_vec(), if wrong_version { "2.0" } else { "1.0" }.into()),
    ];
    let md5 = {
        use md5::Digest as _;
        hex(&md5::Md5::digest(body))
    };
    if post && !omit_md5 {
        let md5 = if wrong_md5 { md5.replace(|c: char| c != '0', "0") + "1" } else { md5.clone() };
        pairs.push((b"body_md5".to_vec(), md5.into_bytes()));
    }
    // Pairs that do not decode are left out (the query is written encoded).
    pairs.extend(parse_query(&extra).0);
    if uppercase_signature {
        pairs.push((b"AUTH_SIGNATURE".to_vec(), b"x".to_vec()));
    }
    let decoded_path = cabby_core::gourl::path_unescape(&path).expect("an encoded path");
    let signature = hex(&hmac_sha256(SECRET.as_bytes(), &string_to_sign(&method, &decoded_path, &pairs)));
    pairs.push((b"auth_signature".to_vec(), signature.clone().into_bytes()));
    if duplicate_signature {
        pairs.push((b"auth_signature".to_vec(), signature.into_bytes()));
    }
    let query =
        pairs.iter().map(|(k, v)| format!("{}={}", percent_encode(k), percent_encode(v))).collect::<Vec<_>>().join("&");

    let secret = if empty_secret { "" } else { SECRET };
    let (status, broadcasts) = rest_request(secret, method.as_str(), &format!("{path}?{query}"), body);

    let value = |key: &[u8]| pairs.iter().find(|(k, _)| k == key).map(|(_, v)| v.clone());
    let signatures = pairs.iter().filter(|(k, _)| k.eq_ignore_ascii_case(b"auth_signature")).count();
    let refused = empty_secret
        || signatures != 1
        || value(b"auth_key").as_deref() != Some(APP_KEY.as_bytes())
        || value(b"auth_version").as_deref() != Some(b"1.0")
        || skew.abs() > 610
        || (post && value(b"body_md5").as_deref() != Some(md5.as_bytes()));
    // The route is checked first: a users path needs a channel without `/`.
    let routed = flags & 3 != 2 || (!channel.is_empty() && !channel.contains(&b'/'));
    if !routed {
        assert_eq!(404, status, "an unknown path answered {status}");
    } else if refused {
        assert_eq!(401, status, "a request that must fail closed answered {status}");
    } else if skew.abs() < 590 {
        assert_ne!(401, status, "a correctly signed request was refused");
    }
    if status != 200 || !post {
        assert_eq!(0, broadcasts, "{broadcasts} broadcasts for status {status}");
    }
    if status == 200 && post {
        assert!(broadcasts <= MAX_BATCH_EVENTS * MAX_EVENT_CHANNELS, "{broadcasts} broadcasts");
        if flags & 3 == 0 {
            let targets = pusher_event_targets(body).expect("a broadcast event decodes");
            assert!(targets.len() <= MAX_EVENT_CHANNELS, "an event to {} channels", targets.len());
            assert_eq!(targets.len(), broadcasts);
        }
    }
}

/// Counts broadcasts.
#[derive(Default)]
struct Counter(AtomicUsize);

impl BroadcastHandler for Counter {
    fn handle_broadcast(&self, _json: &[u8]) -> Result<(), BroadcastError> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn handle_pubsub(&self, _json: &[u8]) {}
}

/// Sends a REST request to an API with `secret`: its status, and how many
/// broadcasts it made.
fn rest_request(secret: &str, method: &str, target: &str, body: &[u8]) -> (u16, usize) {
    let mut conf = Config::new();
    conf.app_id = APP_ID.into();
    conf.app_key = APP_KEY.into();
    conf.secret = secret.into();
    let broker = Arc::new(Memory::new(None, None, &BrokerConfig::new(), Arc::new(SystemClock)));
    let counter = Arc::new(Counter::default());
    let api = RestApi::new(counter.clone(), broker, conf);
    let Ok(req) = http::Request::builder()
        .method(method)
        .uri(target)
        .body(Box::new(Cursor::new(body.to_vec())) as Box<dyn Read + Send>)
    else {
        return (401, 0);
    };
    let status = api.handle(req).status().as_u16();
    (status, counter.0.load(Ordering::Relaxed))
}
