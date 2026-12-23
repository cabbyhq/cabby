//! D-250 on a real Redis, `CABBY_TEST_REDIS_URL`, and a real Redis Cluster,
//! `CABBY_TEST_REDIS_CLUSTER_URL`. A test is skipped without either.

use cabby_core::broker::{Broker as _, Config};

use super::*;
use crate::broker::{RedisBroker, RedisBrokerConfig};
use crate::pusher::cluster::tests::{self as scenarios, Backend, TIMING};
use crate::redis::RedisConfig;

impl RedisBroker {
    /// Ends the broker's threads as a crash of the node would: nothing is
    /// taken back.
    pub(crate) fn stop_without_a_word(&self) {
        self.presence.stop();
        self.pusher.get().expect("a cluster").stop();
    }
}

struct Server {
    broker: RedisBroker,
}

impl Backend for Server {
    fn store(&self, node: &str) -> Arc<dyn Store> {
        Arc::new(RedisStore::new(self.broker.inner.clone(), node.to_owned(), TIMING))
    }

    fn lose_data(&self) {
        let keys =
            ["nodes", "counts", "index", "n:a", "n:b", "r:a", "r:b"].map(|key| self.broker.inner.keys.occupancy(key));
        let calls = vec![keys.iter().fold(Call::keyed("DEL", keys[0].clone()), |call, key| call.arg(key)).into()];
        self.broker.inner.op(|| "DEL".into(), calls, Mode::RETRY, |_| Ok(())).unwrap();
    }
}

/// Runs `test` on every server the environment names, with keys of its own.
fn on_redis(test: impl Fn(&Server)) {
    for var in ["CABBY_TEST_REDIS_URL", "CABBY_TEST_REDIS_CLUSTER_URL"] {
        let Some(url) = std::env::var(var).ok().filter(|url| !url.is_empty()) else { continue };
        let mut redis = RedisConfig::new();
        redis.url = url;
        let options = RedisBrokerConfig {
            key_prefix: format!("cabby_test_{}", super::super::token()),
            ..RedisBrokerConfig::new()
        };
        let broker = RedisBroker::new(None, None, &Config::new(), &redis, &options, None).unwrap();
        broker.start().unwrap();
        let server = Server { broker };
        test(&server);
        server.broker.shutdown().unwrap();
    }
}

#[test]
fn deviation_d250_redis_two_nodes_share_occupancy() {
    on_redis(|server| scenarios::two_nodes_share_occupancy(server));
}

#[test]
fn deviation_d250_redis_a_stopped_node_expires_once() {
    on_redis(|server| scenarios::a_stopped_node_expires_once(server));
}

#[test]
fn deviation_d250_redis_lost_data_is_restored() {
    on_redis(|server| scenarios::lost_data_is_restored(server));
}

#[test]
fn deviation_d250_redis_applies_each_call_once() {
    on_redis(|server| scenarios::a_store_applies_each_call_once(server));
}

#[test]
fn deviation_d250_the_keys_of_a_script_share_a_slot() {
    let keys = Keys::new("p");
    assert_eq!(
        ["nodes", "counts", "index", "n:a", "r:a"].map(|key| format!("p:{{pusher:occ}}:{key}")),
        *keys.pusher_node("a")
    );
    let members = keys.ack_members("presence-room", "a");
    assert_eq!(keys.presence("presence-room"), members[..8]);
    assert_eq!(["p:{s:presence-room}:pmem", "p:{s:presence-room}:pack:a"], members[8..]);
}

#[test]
fn deviation_d250_replies() {
    let bulk = |s: &str| Value::BulkString(s.as_bytes().to_vec());
    let reply = |what, left, changes: &[&str]| {
        let changes = Value::Array(changes.iter().map(|c| bulk(c)).collect());
        Value::Array(vec![bulk(what), bulk("7"), Value::Int(left), changes, Value::Array(vec![bulk("b")])])
    };
    assert_eq!(
        Some(Synced::Applied {
            epoch: "7".into(),
            changes: vec![("+a".into(), Transition::Occupied), ("b".into(), Transition::Vacated)],
            expired: vec!["b".into()],
        }),
        parse_synced(&reply("applied", 0, &["++a", "-b"]))
    );
    let left = Duration::from_millis(5);
    assert_eq!(Some(Synced::Held { epoch: "7".into(), left }), parse_synced(&reply("held", 5, &[])));
    assert_eq!(Some(Synced::Lost { left }), parse_synced(&reply("lost", 5, &[])));
    assert_eq!(Some(Synced::Expired), parse_synced(&reply("expired", 0, &[])));
    for bad in [reply("other", 0, &[]), reply("lost", -1, &[]), reply("applied", 0, &["a"]), Value::Nil] {
        assert_eq!(None, parse_synced(&bad));
    }
    assert_eq!(None, parse_swept(&Value::Nil));
    assert_eq!("7", parse_epoch(&bulk("7:0")));
    assert_eq!("", parse_epoch(&Value::Nil));
}
