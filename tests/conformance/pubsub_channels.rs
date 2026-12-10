//! Deviation D-212: what a server takes from each pub/sub channel. A
//! stream's channel (Redis, NATS) or its shard's channel (Postgres) carries
//! the messages and whispers of the streams it belongs to; the internal
//! channel carries remote commands and messages for any stream. A message
//! for another stream, or a remote command, that arrives on a stream's
//! channel is dropped, logged at debug level and counted in
//! `failed_broadcast_msg_total`. Each case publishes straight to the pub/sub
//! service, as another server does, then a marker on the same channel: a
//! channel's messages arrive in the order they were published, so the
//! marker comes after whatever the server took from the channel before it.

use cabby_core::common::{RemoteCommandMessage, StreamMessage};
use cabby_core::gojson;
use cabby_server::postgres::pubsub::encode;
use cabby_server::postgres::shard;
use cabby_testkit::backend::{Backend, backend};
use cabby_testkit::cable_client::CableClient;
use cabby_testkit::fake_rpc::FakeRpc;
use cabby_testkit::postgres::PgScope;
use cabby_testkit::publish::nats_publish;
use cabby_testkit::services::{self, RedisScope};
use cabby_testkit::sqlite_broker::{self as ext, DEADLINE};
use cabby_testkit::sut::Sut;
use serde_json::{Value, json};

use crate::revocations::{app, identifiers, metric};

fn rust_only() {
    if backend() == Backend::Go {
        unimplemented!("not_observable: a Cabby deviation (D-212)");
    }
}

/// The pub/sub service of a case and the server's settings for it.
enum PubSub {
    /// Redis, with a channel prefix of the test's own.
    Redis {
        scope: RedisScope,
        prefix: String,
    },
    Nats,
    Postgres(PgScope),
}

impl PubSub {
    fn args(&self) -> Vec<String> {
        match self {
            PubSub::Redis { scope, prefix } => vec![
                "--pubsub=redis".to_owned(),
                format!("--redis_url={}", scope.url()),
                format!("--redis_pubsub_channel_prefix={prefix}"),
            ],
            PubSub::Nats => vec!["--pubsub=nats".to_owned(), format!("--nats_servers={}", services::nats().url)],
            PubSub::Postgres(scope) => {
                let config = scope.config();
                vec![
                    "--pubsub=postgres".to_owned(),
                    format!("--postgres_url={}", config.url),
                    format!("--postgres_schema={}", config.schema),
                    format!("--postgres_channel={}", config.channel),
                ]
            }
        }
    }

    /// The channel `stream`'s messages travel on.
    fn stream_channel(&self, stream: &str) -> String {
        match self {
            PubSub::Redis { prefix, .. } => format!("{prefix}:{stream}"),
            PubSub::Nats => stream.to_owned(),
            PubSub::Postgres(scope) => format!("{}_{}", scope.config().channel, shard(stream)),
        }
    }

    /// The internal channel (remote commands).
    fn internal_channel(&self) -> String {
        match self {
            PubSub::Redis { prefix, .. } => format!("{prefix}:__anycable_internal__"),
            PubSub::Nats => "__anycable_internal__".to_owned(),
            PubSub::Postgres(scope) => format!("{}_cmd", scope.config().channel),
        }
    }

    /// Publishes `json`, a stream message (`command: false`) or a remote
    /// command, on `channel`.
    fn publish(&self, channel: &str, json: &str, command: bool) {
        match self {
            PubSub::Redis { scope, .. } => {
                scope.command(&["PUBLISH", channel, json]).expect("PUBLISH");
            }
            PubSub::Nats => nats_publish(services::nats().addr, channel, json).expect("NATS publish"),
            PubSub::Postgres(scope) => scope.notify(channel, &encode(if command { "c" } else { "s" }, json.as_bytes())),
        }
    }
}

fn start(pubsub: &PubSub, fake: &FakeRpc) -> Sut {
    let mut args = pubsub.args();
    args.extend([
        format!("--rpc_host={}", fake.http_url()),
        "--broadcast_adapter=http".to_owned(),
        "--public_streams".to_owned(),
        "--metrics_http=/metrics".to_owned(),
        "--debug".to_owned(),
    ]);
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    Sut::try_start(&args, &[]).unwrap_or_else(|e| panic!("{e:#}"))
}

fn message(stream: &str, text: &str) -> String {
    gojson::to_string(&StreamMessage { stream: stream.into(), data: json!(text).to_string(), ..Default::default() })
}

fn disconnect(identifiers: &str) -> String {
    let payload = json!({"identifier": identifiers, "reconnect": false}).to_string();
    gojson::to_string(&RemoteCommandMessage { command: "disconnect".into(), payload })
}

/// Asserts that the next message the client gets is `text` for the
/// subscription `identifier`.
fn assert_next(client: &mut CableClient, identifier: &str, text: &str) {
    let m: Value = client.receive_within(DEADLINE).expect("a message");
    assert_eq!((json!(identifier), json!(text)), (m["identifier"].clone(), m["message"].clone()), "got {m}");
}

/// Two streams whose channels differ (on Postgres, their shards too).
fn two_streams(tag: &str) -> (String, String) {
    let a = services::unique(&format!("{tag}_a"));
    let b = std::iter::repeat_with(|| services::unique(&format!("{tag}_b"))).find(|b| shard(b) != shard(&a)).unwrap();
    (a, b)
}

/// A client subscribed to streams `a` and `b`. On `a`'s channel: a remote
/// disconnect of the client's identifiers, then a marker for `a`; a message
/// for `b`, then another marker. The client gets each marker first and stays
/// connected; the server executed no remote command and counted the two
/// drops. A message for `b`
/// on the internal channel reaches the client.
fn assert_bound_to_the_channel(pubsub: &PubSub, tag: &str) {
    let ids = identifiers(tag);
    let fake = app(&ids);
    let sut = start(pubsub, &fake);
    let (a, b) = two_streams(tag);
    let (mut client, _) = ext::connect(&sut, None);
    let (id_a, id_b) = (ext::subscribe(&mut client, &a), ext::subscribe(&mut client, &b));

    let on_a = pubsub.stream_channel(&a);
    pubsub.publish(&on_a, &disconnect(&ids), true);
    pubsub.publish(&on_a, &message(&a, "marker 1"), false);
    assert_next(&mut client, &id_a, "marker 1");
    assert_eq!(Some(0), metric(&sut, "remote_commands_total"), "no remote command executed");

    pubsub.publish(&on_a, &message(&b, "on a's channel"), false);
    pubsub.publish(&on_a, &message(&a, "marker 2"), false);
    assert_next(&mut client, &id_a, "marker 2");
    assert_eq!(Some(2), metric(&sut, "failed_broadcast_msg_total"), "both drops counted");

    pubsub.publish(&pubsub.internal_channel(), &message(&b, "on the internal channel"), false);
    assert_next(&mut client, &id_b, "on the internal channel");
}

/// regression-for: pubsub/redis_test.go#TestRedisCommon/Subscribe_-_Broadcast
/// note: Deviation D-212: Redis pub/sub with a channel prefix of the test's own; a message for another stream and a remote disconnect published on a stream's channel are dropped and counted in failed_broadcast_msg_total; the internal channel still carries messages for any stream.
/// note: not_observable on Go: a Cabby deviation.
#[test]
fn deviation_d212_redis_a_stream_channel_carries_its_stream_only() {
    rust_only();
    let scope = services::redis().scope("d212");
    let prefix = services::unique("d212");
    assert_bound_to_the_channel(&PubSub::Redis { scope, prefix }, "d212-redis");
}

/// regression-for: pubsub/nats_test.go#TestNATSCommon/Subscribe_-_Broadcast
/// note: Deviation D-212: as `deviation_d212_redis_a_stream_channel_carries_its_stream_only`, with NATS pub/sub on the shared NATS server (stream subjects of the test's own).
/// note: not_observable on Go: a Cabby deviation.
#[test]
fn deviation_d212_nats_a_stream_channel_carries_its_stream_only() {
    rust_only();
    assert_bound_to_the_channel(&PubSub::Nats, "d212-nats");
}

/// regression-for: pubsub/subscriber_test.go#TestLegacySubscriber/Broadcast
/// note: Deviation D-212: as `deviation_d212_redis_a_stream_channel_carries_its_stream_only`, with Postgres pub/sub: a shard's channel carries the streams of that shard, the command channel carries remote commands and messages for any stream.
/// note: not_observable on Go: a Cabby deviation.
#[test]
fn deviation_d212_postgres_a_shard_channel_carries_its_streams_only() {
    rust_only();
    cabby_testkit::postgres::rust_only();
    assert_bound_to_the_channel(&PubSub::Postgres(PgScope::new("d212")), "d212-postgres");
}
