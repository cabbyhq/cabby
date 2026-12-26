//! The touches of the sessions of a stream, which share calls of
//! [`TOUCH_LUA`], on the servers `CABBY_TEST_REDIS_URL`,
//! `CABBY_TEST_REDIS62_URL` and `CABBY_TEST_REDIS_CLUSTER_URL` name (skipped
//! without any).

use super::super::pusher_cluster::tests::on_redis;
use super::super::{Keyed, RedisBroker};
use super::*;
use cabby_core::broker::Broker as _;

const ROOM: &str = "room";

fn run(broker: &RedisBroker, call: impl Into<Call>) -> Value {
    broker.inner.op(|| "a test".into(), vec![call.into()], Mode::RETRY, |v| Ok(v[0].clone())).unwrap()
}

/// The command `name` on the room's presence key `key`, counted from 1 as in
/// the scripts.
fn on_key(broker: &RedisBroker, name: &'static str, key: usize) -> Keyed {
    Call::keyed(name, broker.inner.keys.presence(ROOM).swap_remove(key - 1))
}

fn deadline(broker: &RedisBroker, sid: &str) -> Option<i64> {
    text(&run(broker, on_key(broker, "ZSCORE", 4).arg(sid)))?.parse().ok()
}

fn join(broker: &RedisBroker, sid: &str, pid: &str) {
    broker.presence_add(ROOM, sid, pid, serde_json::json!({"id": pid})).unwrap();
}

/// One call answers for each of its sessions, in their order, and touches
/// only those in the stream.
#[test]
fn a_touch_answers_for_each_session() {
    on_redis(|server| {
        let broker = &server.broker;
        for (sid, pid) in [("here", "a"), ("no-info", "b"), ("other", "c")] {
            join(broker, sid, pid);
        }
        run(broker, on_key(broker, "HDEL", 1).arg("b"));
        run(broker, on_key(broker, "ZADD", 8).arg("99999999999999").arg("moved"));
        run(broker, on_key(broker, "ZADD", 8).arg("1").arg("moved-long-ago"));
        let other = deadline(broker, "other");

        let ttl = 3_600_000;
        let mut a = vec![arg(ttl), arg(ttl), arg(broker.presence.timing.lease_ms)];
        a.extend(args(&["gone", "here", "moved", "no-info", "moved-long-ago"]));
        let keys = broker.presence.keys(&broker.inner.keys, ROOM);
        let answers = run(broker, Presence::script(Lua::Touch, keys, a));
        let answers: Vec<_> = items(&answers).unwrap().iter().map(int).collect();
        assert_eq!([0, 1, 3, 2, 0].map(Some).as_slice(), answers);

        assert!(deadline(broker, "here") > other.map(|at| at + ttl / 2), "touched");
        assert_eq!(other, deadline(broker, "other"), "not named");
        for sid in ["gone", "moved", "moved-long-ago"] {
            assert_eq!(None, deadline(broker, sid), "{sid} is not added");
        }
    });
}

/// More sessions than one call takes are all touched, and those Redis lost
/// are added again.
#[test]
fn every_session_of_a_large_stream_is_touched() {
    on_redis(|server| {
        let broker = &server.broker;
        let sids: Vec<String> = (0..2 * TOUCH_LIMIT + 1).map(|i| format!("sid-{i}")).collect();
        for (i, sid) in sids.iter().enumerate() {
            join(broker, sid, &format!("user-{i}"));
        }
        let lost = [&sids[0], &sids[TOUCH_LIMIT], &sids[2 * TOUCH_LIMIT]];
        for sid in lost {
            run(broker, on_key(broker, "ZREM", 4).arg(sid));
            run(broker, on_key(broker, "HDEL", 3).arg(sid));
        }
        let joined = deadline(broker, &sids[1]);
        std::thread::sleep(Duration::from_millis(5));
        assert!(broker.presence.touch_all(&broker.inner));
        for sid in &sids {
            assert!(deadline(broker, sid) > joined, "{sid}");
        }
    });
}

/// A call that fails because of one of its sessions touches the others all
/// the same: each is then touched on its own. Here the stream's `pmoved` key,
/// read only for a session the stream does not have, is of another type. The
/// node goes on expiring presence: only that session's touch failed.
#[test]
fn a_session_whose_touch_fails_does_not_keep_the_others_from_theirs() {
    on_redis(|server| {
        let broker = &server.broker;
        let sids = ["lost", "healthy", "healthy-too"].map(str::to_owned);
        for sid in &sids {
            join(broker, sid, sid);
        }
        run(broker, on_key(broker, "ZREM", 4).arg("lost"));
        run(broker, on_key(broker, "HDEL", 3).arg("lost"));
        run(broker, on_key(broker, "DEL", 8));
        run(broker, on_key(broker, "SET", 8).arg("not a sorted set"));
        let joined = deadline(broker, "healthy");
        std::thread::sleep(Duration::from_millis(5));

        assert!(broker.presence.touch_batch(&broker.inner, &sids));
        for sid in &sids[1..] {
            assert!(deadline(broker, sid) > joined, "{sid}");
        }
        assert_eq!(None, deadline(broker, "lost"));
        assert!(!broker.presence.troubled.load(Ordering::SeqCst));

        run(broker, on_key(broker, "DEL", 8));
        assert!(broker.presence.touch_batch(&broker.inner, &sids));
        assert!(deadline(broker, "lost") > joined, "added back once its touch works");
    });
}

#[test]
fn a_touch_has_an_answer_for_each_session() {
    let reply = |answers: &[i64]| Value::Array(answers.iter().copied().map(Value::Int).collect());
    assert_eq!(Some(vec![1, 0]), touch_answers(&reply(&[1, 0]), 2));
    assert_eq!(None, touch_answers(&reply(&[1]), 2));
    assert_eq!(None, touch_answers(&reply(&[1, 0, 1]), 2));
    assert_eq!(None, touch_answers(&Value::Array(vec![Value::Int(1), Value::Nil]), 2));
    assert_eq!(None, touch_answers(&Value::Nil, 2));
}
