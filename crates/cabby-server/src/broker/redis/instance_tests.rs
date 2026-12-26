//! How the broker learns that the Redis instance of a stream changed
//! (D-069): on a fake Redis, and on the real ones `CABBY_TEST_REDIS_URL`,
//! `CABBY_TEST_REDIS62_URL` and `CABBY_TEST_REDIS_CLUSTER_URL` name (skipped
//! without any).

use super::pusher_cluster::tests::on_redis;
use super::*;
use crate::redis::sentinel_tests::{Fake, Script, bulk};

fn message(data: &str) -> StreamMessage {
    StreamMessage { stream: "room".into(), data: data.into(), ..Default::default() }
}

fn run(broker: &RedisBroker, call: impl Into<Call>) -> Value {
    broker.inner.op(|| "a test".into(), vec![call.into()], Mode::RETRY, |v| Ok(v[0].clone())).unwrap()
}

/// The stream's `(epoch, instance)` in Redis.
fn stored(broker: &RedisBroker) -> (String, String) {
    let call = Call::keyed("HMGET", broker.inner.keys.meta("room")).arg("epoch").arg("instance");
    match run(broker, call) {
        Value::Array(fields) => (text(&fields[0]).unwrap(), text(&fields[1]).unwrap()),
        other => panic!("{other:?}"),
    }
}

/// Pins D-069 on a single node, Redis 6.2 and a Redis Cluster: a stream keeps
/// its epoch while the stored instance is its node's, and gets a new one
/// after a failover or restart (another `master_replid`, here rewritten in
/// Redis). Until then no position in it is known. Both a read and a broadcast
/// notice, and the broadcast stores the node's whole instance.
#[test]
fn deviation_d069_an_instance_change_is_noticed_on_every_server() {
    on_redis(|server| {
        let broker = &server.broker;
        broker.handle_broadcast(&message("a")).unwrap();
        let (first, instance) = stored(broker);
        let (run_id, replid) = instance.split_once(':').expect("run_id:master_replid");
        assert_eq!((40, 40), (run_id.len(), replid.len()), "{instance}");

        broker.handle_broadcast(&message("b")).unwrap();
        assert_eq!((first.clone(), instance.clone()), stored(broker));
        assert_eq!(1, broker.history_from("room", &first, 1).unwrap().len());

        let other: String = replid.chars().map(|c| if c == '0' { '1' } else { '0' }).collect();
        for changed in [format!("{run_id}:{other}"), format!("{run_id}:"), String::new()] {
            let (epoch, _) = stored(broker);
            run(broker, Call::keyed("HSET", broker.inner.keys.meta("room")).arg("instance").arg(&changed));
            let e = broker.history_from("room", &epoch, 1).unwrap_err();
            assert!(e.message.ends_with("(the Redis instance changed)"), "{changed:?}: {e}");
            broker.handle_broadcast(&message("c")).unwrap();
            let (rotated, now) = stored(broker);
            assert_ne!(epoch, rotated, "{changed:?}");
            assert_eq!(instance, now, "{changed:?}");
        }
        run(broker, Call::keyed("DEL", broker.inner.keys.meta("room")));
        run(broker, Call::keyed("DEL", broker.inner.keys.hist("room")));
    });
}

/// Once the instance of a single-node connection is due, one operation reads
/// it for all that need it, which wait for that read; those that do not need
/// it neither read it nor make it due again. Each operation used to read it
/// until the first one had it.
#[test]
fn one_operation_reads_the_instance_for_all() {
    let node = Fake::scripted(Script {
        replies: vec![
            ("CLUSTER SLOTS", "-ERR This instance has cluster support disabled\r\n".to_owned()),
            ("INFO", bulk("run_id:r1\nmaster_replid:m1\n")),
            ("EVAL", format!("*3\r\n:1\r\n{}:0\r\n", bulk("epoch1"))),
            ("GET", bulk("session")),
        ],
        // So that every broadcast comes while the instance is read.
        delayed: Some(("INFO replication", Duration::from_millis(200))),
        ..Script::default()
    });
    let mut redis = RedisConfig::new();
    redis.url = format!("redis://{}", node.addr);
    let broker = RedisBroker::new(None, None, &Config::new(), &redis, &RedisBrokerConfig::new(), None).unwrap();
    assert!(broker.inner.open(Duration::from_secs(5)).is_ok(), "the connection opens");
    let reads = || node.count("INFO server");
    assert_eq!(1, reads());

    broker.handle_broadcast(&message("a")).unwrap();
    assert_eq!(1, reads(), "read when the connection opened");
    std::thread::sleep(INSTANCE_REFRESH);
    broker.restore_session("sid").unwrap();
    assert_eq!(1, reads(), "a session needs no instance");

    std::thread::scope(|s| {
        for _ in 0..16 {
            s.spawn(|| broker.handle_broadcast(&message("b")).unwrap());
        }
    });
    assert_eq!(2, reads(), "one read for 16 broadcasts");
    assert!(node.arguments("EVAL").iter().all(|args| args.last().is_some_and(|i| i == "r1:m1")));
    let _ = broker.shutdown();
}

/// The JSON that the broadcast script completes is the message's without its
/// position, whether it has one or not.
#[test]
fn a_position_the_message_came_with_is_not_stored() {
    let new = message("<a & \"b\">");
    let resent = StreamMessage { offset: 7, epoch: "old".into(), ..new.clone() };
    let head = json_head(&new);
    assert_eq!(head, json_head(&resent));
    let whole = String::from_utf8(cabby_core::gojson::to_vec(&new)).unwrap();
    assert_eq!(whole.strip_suffix('}').unwrap().as_bytes(), head);
}
