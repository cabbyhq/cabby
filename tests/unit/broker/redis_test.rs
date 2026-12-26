//! Deviation D-069: the Redis broker (`--broker=redis`), a Cabby addition.
//!
//! The memory and NATS broker tests of this package are the contract: the
//! same history, session and epoch scenarios run here against a real Redis
//! (`CABBY_TEST_REDIS_URL`, required: no silent skip), plus what is specific
//! to sharing one Redis between nodes (per-stream epochs that rotate when a
//! stream's state is lost or its Redis instance changes, key TTLs, failures).
//! Each test has its own Redis scope: an ACL user and a key prefix.
//!
//! History and session TTLs are enforced on the Redis server's clock, which a
//! test cannot control: TTL tests use 2 s TTLs and wait for the expiry by
//! polling, with a deadline. AnyCable rejects `--broker=redis`, so these cases
//! are not observable on Go.

use std::net::TcpListener;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use cabby_core::broker::{Broker, Config, revocation_key};
use cabby_core::common::{StreamMessage, StreamMessageMetadata};
use cabby_core::gojson;
use cabby_testkit::clock::ManualClock;
use cabby_testkit::jwt::unix_from_now;
use cabby_testkit::redis_broker::{self as rb, Recorder, RedisBroker};
use cabby_testkit::redis_topology::Topology;
use cabby_testkit::reference::broker::{MockPresenter, PresenterMethod, TestCacheable, new_memory_broker};
use cabby_testkit::services::{self, RedisScope};
use cabby_testkit::{latest_message, revocations, session_take};

/// The longest a test waits for Redis to expire a key.
const EXPIRY_DEADLINE: Duration = Duration::from_secs(10);

fn scope() -> RedisScope {
    services::redis().scope("rbroker")
}

fn msg(stream: &str, data: &str) -> StreamMessage {
    StreamMessage { stream: stream.into(), data: data.into(), ..Default::default() }
}

fn started(scope: &RedisScope, config: &Config) -> RedisBroker {
    let broker = rb::new_broker(scope, config, None);
    broker.start().expect("start");
    broker
}

/// A started broker that records what it fans out.
fn recorded(scope: &RedisScope, config: &Config) -> (RedisBroker, Arc<Recorder>) {
    let recorder = Recorder::new();
    let broker = rb::new_broker(scope, config, Some(recorder.clone()));
    broker.start().expect("start");
    (broker, recorder)
}

/// Broadcasts `data` and returns the message as it was fanned out.
fn send(broker: &RedisBroker, recorder: &Recorder, stream: &str, data: &str) -> StreamMessage {
    broker.handle_broadcast(&msg(stream, data)).expect("broadcast");
    recorder.messages().pop().expect("fanned out")
}

/// Waits (polling, with a deadline) until `done` holds.
fn eventually(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + EXPIRY_DEADLINE;
    while !done() {
        assert!(Instant::now() < deadline, "{what} within {EXPIRY_DEADLINE:?}");
        thread::sleep(Duration::from_millis(50));
    }
}

fn offsets_and_data(history: &[StreamMessage]) -> Vec<(u64, &str)> {
    history.iter().map(|m| (m.offset, m.data.as_str())).collect()
}

fn with_epochs(history: &[StreamMessage]) -> Vec<(u64, &str, &str)> {
    history.iter().map(|m| (m.offset, m.data.as_str(), m.epoch.as_str())).collect()
}

fn ttl(scope: &RedisScope, key: &str) -> i64 {
    scope.command(&["TTL", key]).expect("TTL").as_int().expect("TTL reply")
}

fn hist_key(scope: &RedisScope, stream: &str) -> String {
    format!("{}:{{s:{stream}}}:hist", scope.prefix)
}

fn meta_key(scope: &RedisScope, stream: &str) -> String {
    format!("{}:{{s:{stream}}}:meta", scope.prefix)
}

fn meta_field(scope: &RedisScope, stream: &str, field: &str) -> Option<String> {
    scope.command(&["HGET", &meta_key(scope, stream), field]).expect("HGET").as_text()
}

/// The stream's current epoch, as `peak` reports it.
fn epoch_of(broker: &RedisBroker, stream: &str) -> String {
    broker.peak(stream).expect("peak").expect("position").epoch
}

mod history_from {
    use super::*;

    /// Upstream's NATS fixture: y z a b c d e on stream `test`.
    fn fixture(scope: &RedisScope) -> (RedisBroker, String) {
        let (broker, recorder) = recorded(scope, &Config::new());
        for data in ["y", "z", "a", "b", "c", "d", "e"] {
            broker.handle_broadcast(&msg("test", data)).expect("broadcast");
        }
        let sent = recorder.messages();
        assert_eq!(vec![1, 2, 3, 4, 5, 6, 7], sent.iter().map(|m| m.offset).collect::<Vec<_>>());
        let epoch = sent[0].epoch.clone();
        assert!(sent.iter().all(|m| m.epoch == epoch), "one epoch: {sent:?}");
        assert_eq!(epoch, epoch_of(&broker, "test"));
        (broker, epoch)
    }

    /// regression-for: broker/nats_test.go#TestNATSBroker_HistoryFrom/With_current_epoch
    /// regression-for: broker/memory_test.go#TestMemory_FromOffset/With_current_epoch
    /// note: Deviation D-069: the Redis broker on a real Redis (Cabby only); not_observable on Go: AnyCable rejects --broker=redis.
    #[test]
    fn with_current_epoch() {
        rb::rust_only();
        let scope = scope();
        let (broker, epoch) = fixture(&scope);

        let history = broker.history_from("test", &epoch, 4).expect("history");

        assert_eq!(vec![(5, "c"), (6, "d"), (7, "e")], offsets_and_data(&history));
        assert!(history.iter().all(|m| m.epoch == epoch && m.stream == "test" && m.meta.is_none()));
    }

    /// regression-for: broker/nats_test.go#TestNATSBroker_HistoryFrom/When_no_new_messages
    /// note: Deviation D-069: the Redis broker on a real Redis (Cabby only); not_observable on Go: AnyCable rejects --broker=redis.
    #[test]
    fn when_no_new_messages() {
        rb::rust_only();
        let scope = scope();
        let (broker, epoch) = fixture(&scope);
        assert_eq!(Ok(vec![]), broker.history_from("test", &epoch, 7));
    }

    /// regression-for: broker/nats_test.go#TestNATSBroker_HistoryFrom/When_no_stream
    /// note: Deviation D-069: the Redis broker on a real Redis (Cabby only); not_observable on Go: AnyCable rejects --broker=redis.
    #[test]
    fn when_no_stream() {
        rb::rust_only();
        let scope = scope();
        let (broker, epoch) = fixture(&scope);
        assert_eq!("stream not found", broker.history_from("unknown", &epoch, 4).unwrap_err().message);
    }

    /// regression-for: broker/nats_test.go#TestNATSBroker_HistoryFrom/With_unknown_epoch
    /// regression-for: broker/memory_test.go#TestMemory_FromOffset/With_unknown_epoch
    /// note: Deviation D-069: the Redis broker on a real Redis (Cabby only); not_observable on Go: AnyCable rejects --broker=redis.
    #[test]
    fn with_unknown_epoch() {
        rb::rust_only();
        let scope = scope();
        let (broker, epoch) = fixture(&scope);
        let e = broker.history_from("test", "unknown", 4).unwrap_err();
        assert_eq!(format!("unknown epoch: unknown, current: {epoch}"), e.message);
    }

    /// regression-for: broker/memory_test.go#TestMemory_Limit
    /// regression-for: broker/memory_test.go#TestMemstream_filterByOffset
    /// note: Deviation D-069: an offset trimmed out of the history (or not reached yet) is unavailable, with the memory broker's errors; not_observable on Go: AnyCable rejects --broker=redis.
    #[test]
    fn trimmed_and_future_offsets_are_unavailable() {
        rb::rust_only();
        let scope = scope();
        let mut config = Config::new();
        config.history_limit = 2;
        let broker = started(&scope, &config);
        for data in ["a", "b", "c", "d", "e"] {
            broker.handle_broadcast(&msg("test", data)).expect("broadcast");
        }
        let epoch = epoch_of(&broker, "test");

        let error = |offset| broker.history_from("test", &epoch, offset).unwrap_err().message;
        assert_eq!("requested offset couldn't be found: 2, lowest: 4", error(2));
        assert_eq!("requested offset couldn't be found: 3, lowest: 4", error(3));
        assert_eq!(vec![(5, "e")], offsets_and_data(&broker.history_from("test", &epoch, 4).expect("history")));
        assert_eq!("requested offset couldn't be found: 6, latest: 5", error(6));
    }
}

/// regression-for: broker/memory_test.go#TestMemory_FromOffset/With_current_epoch
/// regression-for: broker/memory_test.go#TestMemstream_filterByOffset
/// note: Deviation D-069: for every history limit and offset, the Redis broker answers history_from as the memory broker does (the same messages or the same error); not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn history_from_matches_the_memory_broker() {
    rb::rust_only();
    let scope = scope();
    for limit in [1usize, 2, 3, 10] {
        let mut config = Config::new();
        config.history_limit = limit;
        let memory = new_memory_broker(None, &config, Arc::new(ManualClock::new()));
        let redis = started(&scope, &config);
        let stream = format!("limit{limit}");
        for data in ["a", "b", "c", "d", "e"] {
            memory.add(&stream, data);
            redis.handle_broadcast(&msg(&stream, data)).expect("broadcast");
        }
        let epoch = epoch_of(&redis, &stream);
        for offset in 0..8 {
            let simplify = |h: Vec<StreamMessage>| h.into_iter().map(|m| (m.offset, m.data)).collect::<Vec<_>>();
            let expected = memory.history_from(&stream, &memory.epoch(), offset).map(simplify);
            let actual = redis.history_from(&stream, &epoch, offset).map(simplify);
            assert_eq!(expected, actual, "limit {limit}, offset {offset}");
        }
    }
}

/// regression-for: broker/nats_test.go#TestNATSBroker_HistorySince_with_limit
/// regression-for: broker/memory_test.go#TestMemory_Limit
/// note: Deviation D-069: the Redis broker on a real Redis (Cabby only); not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn history_since_with_limit() {
    rb::rust_only();
    let scope = scope();
    let mut config = Config::new();
    config.history_limit = 2;
    let broker = started(&scope, &config);

    let start = unix_from_now(-10);
    for data in ["a", "b", "c"] {
        broker.handle_broadcast(&msg("test", data)).expect("broadcast");
    }

    let history = broker.history_since("test", start).expect("history").unwrap_or_default();
    assert_eq!(vec![(2, "b"), (3, "c")], offsets_and_data(&history));
    assert_eq!(Ok(None), broker.history_since("unknown", start), "no stream: nothing, as the memory broker");
}

/// regression-for: broker/memory_test.go#TestMemory_Limit
/// note: Deviation D-069: `MAXLEN ~` trims approximately (whole stream nodes); reads still return exactly history_limit messages; not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn history_limit_is_exact_despite_approximate_trimming() {
    rb::rust_only();
    let scope = scope();
    let mut config = Config::new();
    config.history_limit = 2;
    let broker = started(&scope, &config);
    for i in 1..=300 {
        broker.handle_broadcast(&msg("test", &format!("m{i}"))).expect("broadcast");
    }

    let xlen = scope.command(&["XLEN", &hist_key(&scope, "test")]).expect("XLEN").as_int().unwrap_or(0);
    assert!(xlen > 2, "Redis kept {xlen} entries");
    let history = broker.history_since("test", unix_from_now(-10)).expect("history").unwrap_or_default();
    assert_eq!(vec![(299, "m299"), (300, "m300")], offsets_and_data(&history));
    let epoch = epoch_of(&broker, "test");
    assert_eq!(
        "requested offset couldn't be found: 290, lowest: 299",
        broker.history_from("test", &epoch, 290).unwrap_err().message
    );
}

/// regression-for: broker/nats_test.go#TestNATSBroker_HistorySince_expiration
/// regression-for: broker/memory_test.go#TestMemory_Expire
/// regression-for: broker/memory_test.go#TestMemstream_filterByOffset
/// note: Deviation D-069: entries expire after history_ttl on the Redis server's clock; the stream's offsets and epoch outlive them (10 x history_ttl), as in the memory broker; 2 s TTLs, expiry awaited by polling; not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn history_since_expiration() {
    rb::rust_only();
    let scope = scope();
    let mut config = Config::new();
    config.history_ttl = 2;
    let broker = started(&scope, &config);

    let start = unix_from_now(-10);
    broker.handle_broadcast(&msg("test", "a")).expect("broadcast");
    broker.handle_broadcast(&msg("test", "b")).expect("broadcast");
    let epoch = epoch_of(&broker, "test");

    eventually("a and b expire", || broker.history_since("test", start) == Ok(Some(vec![])));

    broker.handle_broadcast(&msg("test", "c")).expect("broadcast");
    broker.handle_broadcast(&msg("test", "d")).expect("broadcast");

    let history = broker.history_since("test", start).expect("history").unwrap_or_default();
    assert_eq!(vec![(3, "c"), (4, "d")], offsets_and_data(&history));
    assert_eq!(epoch, epoch_of(&broker, "test"), "the epoch outlives the entries");
    assert_eq!(
        "requested offset couldn't be found: 1, lowest: 3",
        broker.history_from("test", &epoch, 1).unwrap_err().message
    );

    eventually("c and d expire", || broker.history_since("test", start) == Ok(Some(vec![])));

    // The entries are gone, the stream (its offsets and epoch) is not.
    assert_eq!("stream is empty", broker.history_from("test", &epoch, 4).unwrap_err().message);
    assert_eq!(Ok(None), broker.peak("test"));
    broker.handle_broadcast(&msg("test", "e")).expect("broadcast");
    let peak = broker.peak("test").expect("peak").expect("position");
    assert_eq!((5, epoch), (peak.offset, peak.epoch), "offsets continue in the same epoch");
}

/// regression-for: broker/memory_test.go#TestMemory_Peak
/// note: Deviation D-069: the Redis broker on a real Redis (Cabby only); not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn peak_reports_the_latest_position() {
    rb::rust_only();
    let scope = scope();
    let (broker, sent) = recorded(&scope, &Config::new());

    assert_eq!(Ok(None), broker.peak("test"));

    broker.handle_broadcast(&msg("test", "a")).expect("broadcast");
    broker.handle_broadcast(&msg("test", "b")).expect("broadcast");

    let peak = broker.peak("test").expect("peak").expect("position");
    assert_eq!(2, peak.offset);
    assert_eq!(sent.messages()[1].epoch, peak.epoch);

    assert_eq!(Ok(None), broker.peak("unknown"));
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Sessions
/// regression-for: broker/memory_test.go#TestMemory_RestoreSession
/// note: Deviation D-069: sessions are shared through Redis and expire after sessions_ttl on its clock (2 s here, expiry awaited by polling); not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn sessions() {
    rb::rust_only();
    let scope = scope();
    let mut config = Config::new();
    config.sessions_ttl = 2;

    let broker = started(&scope, &config);
    broker.commit_session("test123", &TestCacheable("cache-me".into())).expect("commit");

    let another_broker = started(&scope, &config);
    let restored = another_broker.restore_session("test123").expect("restore");
    assert_eq!(Some(b"cache-me".to_vec()), restored, "Expected to restore session data");

    eventually("the session expires", || broker.restore_session("test123") == Ok(None));

    broker.commit_session("test345", &TestCacheable("cache-me-again".into())).expect("commit");
    assert_eq!(Ok(Some(b"cache-me-again".to_vec())), another_broker.restore_session("test345"));

    // Touched after 1 s, the session outlives its first 2 s.
    let committed = Instant::now();
    thread::sleep(Duration::from_secs(1));
    broker.touch_session("test345").expect("touch");
    thread::sleep(Duration::from_secs(2).saturating_sub(committed.elapsed()) + Duration::from_millis(300));
    assert_eq!(Ok(Some(b"cache-me-again".to_vec())), another_broker.restore_session("test345"));

    eventually("the touched session expires", || another_broker.restore_session("test345") == Ok(None));

    // Unknown sessions: nothing to restore, nothing to touch.
    assert_eq!(Ok(None), broker.restore_session("unknown"));
    assert_eq!(Ok(()), broker.touch_session("unknown"));

    // Deletion (as in AnyCable 1.6.23's NATS broker): gone for every node.
    broker.commit_session("test567", &TestCacheable("delete-me".into())).expect("commit");
    assert_eq!(Ok(()), broker.delete_session("test567"));
    assert_eq!(Ok(()), broker.delete_session("unknown"));
    assert_eq!(Ok(None), another_broker.restore_session("test567"));
}

/// regression-for: broker/nats_test.go#TestNATSBroker_HistorySince_expiration
/// note: Deviation D-252: `Broker::latest_message` on a real Redis: a node that has not subscribed to a stream reads its newest stored message with its position, not a transient one, and none once it is older than `history_ttl` (2 s here). not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d252_redis_latest_message() {
    rb::rust_only();
    let scope = scope();
    let config = Config { history_ttl: 2, ..Config::new() };
    let (a, b) = (started(&scope, &Config::new()), started(&scope, &Config::new()));
    latest_message::newest_without_a_subscription(&a, &b, "latest");
    latest_message::gone_once_expired(&started(&scope, &config), "expiring", Duration::from_secs(2));
}

/// regression-for: broker/memory_test.go#TestMemory_RestoreSession
/// note: A session's state is taken once for a restore: two brokers on one Redis, the take returns the state and removes it (no broker restores or takes it again), a take the caller refuses leaves it as it was, and of 8 takes at the same moment exactly one gets it. Cabby only (session restore is single use); not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn a_session_state_is_taken_once() {
    rb::rust_only();
    let scope = scope();
    let config = Config::new();
    let (a, b) = (started(&scope, &config), started(&scope, &config));
    session_take::taken_once(&a, &b, "take");
    session_take::taken_once_at_the_same_moment(&a, &b, "take", 8);
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Sessions
/// note: Deviation D-069: several sessions are touched in one operation (the node's background touches); an unknown one is skipped; not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn several_sessions_are_touched_in_one_operation() {
    rb::rust_only();
    let scope = scope();
    let mut config = Config::new();
    config.sessions_ttl = 30;
    let broker = started(&scope, &config);
    let keys = ["a", "b"].map(|sid| {
        broker.commit_session(sid, &TestCacheable(sid.into())).expect("commit");
        let key = format!("{}:sess:{sid}", scope.prefix);
        scope.command(&["EXPIRE", &key, "5"]).expect("EXPIRE");
        key
    });

    broker.touch_sessions(&["a".into(), "unknown".into(), "b".into()]).expect("touch");

    for key in &keys {
        let sess = ttl(&scope, key);
        assert!((25..=30).contains(&sess), "session TTL {sess} of {key}");
    }
    assert_eq!(-2, ttl(&scope, &format!("{}:sess:unknown", scope.prefix)), "nothing is created");
    assert_eq!(Ok(vec![]), broker.touch_sessions(&[]));
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Sessions
/// regression-for: broker/nats_test.go#TestNATSBroker_HistorySince_expiration
/// note: Deviation D-069: the key layout and its TTLs (history_ttl for the history, 10 x history_ttl for the stream's offset and epoch, sessions_ttl); not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn keys_and_their_ttls() {
    rb::rust_only();
    let scope = scope();
    let mut config = Config::new();
    config.history_ttl = 60;
    config.sessions_ttl = 30;
    let (broker, sent) = recorded(&scope, &config);

    let m = send(&broker, &sent, "chat/1", "a");
    broker.commit_session("sid1", &TestCacheable("state".into())).expect("commit");

    let hist = ttl(&scope, &hist_key(&scope, "chat/1"));
    assert!((55..=60).contains(&hist), "history TTL {hist}");
    let meta = ttl(&scope, &meta_key(&scope, "chat/1"));
    assert!((595..=600).contains(&meta), "offset and epoch TTL {meta}");
    let sess = ttl(&scope, &format!("{}:sess:sid1", scope.prefix));
    assert!((25..=30).contains(&sess), "session TTL {sess}");
    assert_eq!(Some("1".to_owned()), meta_field(&scope, "chat/1", "offset"));
    assert_eq!(Some(m.epoch.clone()), meta_field(&scope, "chat/1", "epoch"));
    assert_eq!(6, m.epoch.len());
    let instance = meta_field(&scope, "chat/1", "instance").expect("instance");
    let (run_id, replid) = instance.split_once(':').expect("run_id:master_replid");
    assert_eq!((40, 40), (run_id.len(), replid.len()), "{instance}");
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Epoch
/// regression-for: broker/nats_test.go#TestNATSBroker_Sessions
/// note: Deviation D-069: two brokers on one Redis share each stream's epoch and offsets, the history and the sessions; not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn two_brokers_share_one_redis() {
    rb::rust_only();
    let scope = scope();
    let config = Config::new();
    let (a, sent) = recorded(&scope, &config);
    let b = started(&scope, &config);

    for data in ["a", "b", "c"] {
        a.handle_broadcast(&msg("test", data)).expect("broadcast");
    }
    let epoch = sent.messages()[0].epoch.clone();

    assert_eq!(vec![(2, "b"), (3, "c")], offsets_and_data(&b.history_from("test", &epoch, 1).expect("history")));
    let since = b.history_since("test", unix_from_now(-10)).expect("history").unwrap_or_default();
    assert_eq!(3, since.len());
    assert_eq!(Some((3, epoch.clone())), b.peak("test").expect("peak").map(|m| (m.offset, m.epoch)));

    b.handle_broadcast(&msg("test", "d")).expect("broadcast");
    assert_eq!(vec![(4, "d")], offsets_and_data(&a.history_from("test", &epoch, 3).expect("history")));

    a.commit_session("s1", &TestCacheable("from-a".into())).expect("commit");
    assert_eq!(Ok(Some(b"from-a".to_vec())), b.restore_session("s1"));
}

/// regression-for: broker/nats_test.go#TestNATSBroker_HistoryFrom
/// note: Deviation D-069: concurrent broadcasts from two brokers to one stream get distinct, gap-free offsets in one epoch; not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn concurrent_broadcasts_from_two_brokers_get_distinct_offsets() {
    rb::rust_only();
    let scope = scope();
    let mut config = Config::new();
    config.history_limit = 1000;
    let (a, sent_a) = recorded(&scope, &config);
    let (b, sent_b) = recorded(&scope, &config);

    thread::scope(|s| {
        for (broker, tag) in [(&a, "a"), (&b, "b")] {
            s.spawn(move || {
                for i in 0..100 {
                    broker.handle_broadcast(&msg("test", &format!("{tag}{i}"))).expect("broadcast");
                }
            });
        }
    });

    let mut all: Vec<StreamMessage> = sent_a.messages().into_iter().chain(sent_b.messages()).collect();
    all.sort_by_key(|m| m.offset);
    assert_eq!((1..=200).collect::<Vec<u64>>(), all.iter().map(|m| m.offset).collect::<Vec<_>>());
    assert!(all.iter().all(|m| m.epoch == all[0].epoch), "one epoch");
    let history = a.history_since("test", 0).expect("history").unwrap_or_default();
    let stored: Vec<(u64, String)> = history.into_iter().map(|m| (m.offset, m.data)).collect();
    assert_eq!(all.into_iter().map(|m| (m.offset, m.data)).collect::<Vec<_>>(), stored);
}

/// A stream after node A broadcast a, b, c on it, and the fields of its state.
fn three_messages(scope: &RedisScope) -> (RedisBroker, Arc<Recorder>, String) {
    let (broker, sent) = recorded(scope, &Config::new());
    for data in ["a", "b", "c"] {
        broker.handle_broadcast(&msg("test", data)).expect("broadcast");
    }
    let epoch = sent.messages()[2].epoch.clone();
    (broker, sent, epoch)
}

/// Rewrites the Redis instance stored with the stream, as if it had been
/// written by another Redis process (`run_id`) or replication history
/// (`master_replid`).
fn change_instance(scope: &RedisScope, stream: &str, run_id: bool) {
    let instance = meta_field(scope, stream, "instance").expect("instance");
    let (r, replid) = instance.split_once(':').expect("run_id:master_replid");
    let other = |s: &str| s.chars().map(|c| if c == '0' { '1' } else { '0' }).collect::<String>();
    let changed = if run_id { format!("{}:{replid}", other(r)) } else { format!("{r}:{}", other(replid)) };
    scope.command(&["HSET", &meta_key(scope, stream), "instance", &changed]).expect("HSET");
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Epoch
/// regression-for: broker/memory_test.go#TestMemory_FromOffset/With_unknown_epoch
/// note: Deviation D-069: after Redis restarts from a snapshot (a new run_id, the offset counter back at the snapshot), every position in the stream gets unknown epoch until the next broadcast gives it a new epoch, so reissued offsets never pair with the old epoch and a client never misses the lost messages; history_since returns every kept message with its own epoch.
/// note: The restart is simulated on the shared test Redis: the stream's keys are copied after b and copied back after c (COPY ... REPLACE), and the stored instance gets another run_id; not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn a_restart_from_a_snapshot_rotates_the_stream_epoch() {
    rb::rust_only();
    let scope = scope();
    let metrics = rb::metrics();
    let sent = Recorder::new();
    let broker = rb::try_new_broker(
        &scope.url(),
        &Config::new(),
        &rb::options(&scope),
        Some(sent.clone()),
        Some(metrics.clone()),
    )
    .expect("broker");
    broker.start().expect("start");
    broker.handle_broadcast(&msg("test", "a")).expect("broadcast");
    broker.handle_broadcast(&msg("test", "b")).expect("broadcast");
    // A snapshot of the stream's keys after b.
    let (meta, hist) = (meta_key(&scope, "test"), hist_key(&scope, "test"));
    let (snap_meta, snap_hist) = (format!("{}:snapshot:meta", scope.prefix), format!("{}:snapshot:hist", scope.prefix));
    scope.command(&["COPY", &meta, &snap_meta]).expect("COPY");
    scope.command(&["COPY", &hist, &snap_hist]).expect("COPY");
    broker.handle_broadcast(&msg("test", "c")).expect("broadcast");
    let old = sent.messages()[2].epoch.clone();

    // Redis restarts from the snapshot: c is gone, the counter is back at 2,
    // and the process (run_id) is new.
    scope.command(&["COPY", &snap_meta, &meta, "REPLACE"]).expect("COPY");
    scope.command(&["COPY", &snap_hist, &hist, "REPLACE"]).expect("COPY");
    change_instance(&scope, "test", true);

    let d = send(&broker, &sent, "test", "d");
    assert_eq!(3, d.offset, "the counter continues from the snapshot");
    assert_ne!(old, d.epoch, "a new epoch for the reissued offset");
    assert_eq!(1, metrics.counter("redis_broker_epoch_rotations_total").unwrap().value());

    let e = broker.history_from("test", &old, 2).unwrap_err();
    assert_eq!(format!("unknown epoch: {old}, current: {}", d.epoch), e.message);
    let since = broker.history_since("test", 0).expect("history").unwrap_or_default();
    assert_eq!(vec![(1, "a", old.as_str()), (2, "b", old.as_str()), (3, "d", d.epoch.as_str())], with_epochs(&since));
    assert_eq!(Ok(vec![]), broker.history_from("test", &d.epoch, 3));

    let e2 = send(&broker, &sent, "test", "e");
    assert_eq!((4, d.epoch.clone()), (e2.offset, e2.epoch), "the new epoch stays");
    assert_eq!(1, metrics.counter("redis_broker_epoch_rotations_total").unwrap().value());
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Epoch
/// note: Deviation D-069: after a failover (a new master_replid), the stream's next broadcast gets a new epoch; simulated by changing the stored replication ID; not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn a_failover_rotates_the_stream_epoch() {
    rb::rust_only();
    let scope = scope();
    let (broker, sent, old) = three_messages(&scope);
    change_instance(&scope, "test", false);

    let d = send(&broker, &sent, "test", "d");
    assert_eq!(4, d.offset);
    assert_ne!(old, d.epoch);
    assert!(broker.history_from("test", &old, 3).unwrap_err().message.starts_with("unknown epoch"));
    let since = broker.history_since("test", 0).expect("history").unwrap_or_default();
    assert_eq!(
        vec![(1, old.as_str()), (2, &old), (3, &old), (4, &d.epoch)],
        since.iter().map(|m| (m.offset, m.epoch.as_str())).collect::<Vec<_>>()
    );
}

/// regression-for: broker/nats_test.go#TestNATSBroker_HistoryFrom/With_unknown_epoch
/// regression-for: broker/memory_test.go#TestMemory_FromOffset/With_unknown_epoch
/// note: Deviation D-069: between a restart or failover and the stream's next broadcast, a position in the stream (even one at or below the restored offset) gets unknown epoch, so the client resyncs instead of confirming a history that may miss lost messages; the instance change is simulated by changing the stored instance; not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn positions_are_unknown_after_an_instance_change_until_the_next_broadcast() {
    rb::rust_only();
    let scope = scope();
    let (broker, sent, epoch) = three_messages(&scope);
    change_instance(&scope, "test", true);

    for offset in [1, 3] {
        let e = broker.history_from("test", &epoch, offset).unwrap_err();
        assert_eq!(format!("unknown epoch: {epoch}, current: {epoch} (the Redis instance changed)"), e.message);
    }
    assert_eq!(3, broker.history_since("test", 0).expect("history").unwrap_or_default().len());

    let d = send(&broker, &sent, "test", "d");
    assert_ne!(epoch, d.epoch);
    assert_eq!(Ok(vec![]), broker.history_from("test", &d.epoch, 4));
}

/// regression-for: broker/nats_test.go#TestNATSBroker_HistoryFrom
/// note: Deviation D-069: the broadcast script is idempotent per broadcast token: a resend (as a Redis Cluster client does after a dropped connection) returns the first offset and epoch and stores nothing twice; not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn a_resent_broadcast_is_stored_once() {
    rb::rust_only();
    resent_broadcasts_are_stored_once(&scope());
}

/// Runs the broadcast script itself, twice with one token, then with another.
/// It is given no instance, as on Redis Cluster, so it reads `INFO`.
fn resent_broadcasts_are_stored_once(scope: &RedisScope) {
    let (meta, hist) = (meta_key(scope, "test"), hist_key(scope, "test"));
    let add = |token: &str| {
        let reply = scope
            .command(&[
                "EVAL",
                rb::ADD_LUA,
                "2",
                &meta,
                &hist,
                "data",
                "100",
                "300",
                "3000",
                "E1new",
                token,
                "",
                "",
                "",
            ])
            .expect("EVAL");
        reply
            .items()
            .iter()
            .map(|v| v.as_text().unwrap_or_else(|| v.as_int().unwrap_or(-1).to_string()))
            .collect::<Vec<_>>()
    };
    let first = add("token-1");
    assert_eq!(vec!["1", "E1new", "1"], first);
    assert_eq!(vec!["1", "E1new", "0"], add("token-1"), "the same offset and epoch, nothing changed");
    assert_eq!(Some(1), scope.command(&["XLEN", &hist]).expect("XLEN").as_int());
    assert_eq!(vec!["2", "E1new", "0"], add("token-2"));
    assert_eq!(Some(2), scope.command(&["XLEN", &hist]).expect("XLEN").as_int());
}

/// A scope on Redis 6.2 that replicates scripts as scripts.
fn scope62() -> RedisScope {
    let scope = services::redis62().scope("rbroker62");
    let setting = scope.command(&["CONFIG", "GET", "lua-replicate-commands"]).expect("CONFIG GET");
    assert_eq!(Some("no".to_owned()), setting.items().get(1).and_then(|v| v.as_text()), "lua-replicate-commands");
    scope
}

/// regression-for: broker/nats_test.go#TestNATSBroker_HistoryFrom/With_current_epoch
/// regression-for: broker/nats_test.go#TestNATSBroker_HistorySince_with_limit
/// note: Deviation D-069: Redis 6.2 started with `lua-replicate-commands no` (`CABBY_TEST_REDIS62_URL`) refuses a script's write after a command it counts as nondeterministic (`TIME`, `INFO`, `XINFO`, `XADD`) unless the script calls `redis.replicate_commands()` first, as the broadcast script does: broadcasts are stored, published and read by another broker, also with the instance read by the script and after the stream's state was lost; not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn broadcasts_are_stored_and_read_on_redis_6_2() {
    rb::rust_only();
    let scope = scope62();
    let (broker, sent, epoch) = three_messages(&scope);
    let other = started(&scope, &Config::new());

    let history = other.history_from("test", &epoch, 1).expect("history");
    assert_eq!(vec![(2, "b"), (3, "c")], offsets_and_data(&history));
    let since = other.history_since("test", 0).expect("history").unwrap_or_default();
    assert_eq!(vec![(1, "a"), (2, "b"), (3, "c")], offsets_and_data(&since));
    assert_eq!(Some((3, epoch.clone())), other.peak("test").expect("peak").map(|m| (m.offset, m.epoch)));
    latest_message::newest_without_a_subscription(&broker, &other, "latest");

    // The history stayed: the script reads the last offset with `XINFO`.
    scope.command(&["DEL", &meta_key(&scope, "test")]).expect("DEL");
    let d = send(&broker, &sent, "test", "d");
    assert_eq!(4, d.offset);
    assert_ne!(epoch, d.epoch);

    // The script publishes what it stores.
    let stream = scope.name("published");
    let mut subscriber = scope.subscriber(&stream).expect("subscriber");
    let publishing = rb::new_broker(&scope, &Config::new(), None).publishing();
    publishing.start().expect("start");
    publishing.handle_broadcast(&msg(&stream, "e")).expect("broadcast");
    let stored = other.latest_message(&stream).expect("latest").expect("a message");
    assert_eq!((1, "e"), (stored.offset, stored.data.as_str()));
    let push = subscriber.read().expect("a published message");
    let payload = push.items().get(2).and_then(|v| v.as_text()).expect("a payload");
    assert_eq!(String::from_utf8_lossy(&gojson::to_vec(&stored)), payload);

    // The script reads the instance with `INFO`.
    resent_broadcasts_are_stored_once(&scope62());
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Sessions
/// regression-for: broker/memory_test.go#TestMemory_RestoreSession
/// note: Deviation D-069: sessions and remote disconnects (D-084) on Redis 6.2 started with `lua-replicate-commands no` (`CABBY_TEST_REDIS62_URL`), between two brokers: a session is committed, touched, restored and moved once, and the later time of a remote disconnect stays; not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn sessions_and_revocations_are_kept_on_redis_6_2() {
    rb::rust_only();
    let scope = scope62();
    let config = Config { sessions_ttl: 30, ..Config::new() };
    let (a, b) = (started(&scope, &config), started(&scope, &config));

    a.commit_session("sid", &TestCacheable("state".into())).expect("commit");
    let key = format!("{}:sess:sid", scope.prefix);
    scope.command(&["EXPIRE", &key, "5"]).expect("EXPIRE");
    b.touch_session("sid").expect("touch");
    let touched = ttl(&scope, &key);
    assert!((25..=30).contains(&touched), "session TTL {touched}");
    assert_eq!(Ok(Some(b"state".to_vec())), b.restore_session("sid"));
    assert_eq!(Ok(true), b.move_session("sid"));
    assert_eq!(Ok(false), a.move_session("sid"), "moved once");
    session_take::taken_once(&a, &b, "take");

    revocations::keeps_the_later_time(&a, &b, "redis62");
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Epoch
/// regression-for: broker/memory_test.go#TestMemory_Store
/// note: Deviation D-069: a stream whose offset and epoch were lost while its history stayed (an eviction) gets a new epoch and continues after the newest offset Redis generated; positions in the old epoch are unknown, and history_since returns every kept message with its own epoch; not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn a_lost_stream_state_gets_a_new_epoch() {
    rb::rust_only();
    let scope = scope();
    let (broker, sent, old) = three_messages(&scope);
    scope.command(&["DEL", &meta_key(&scope, "test")]).expect("DEL");

    assert_eq!(Ok(None), broker.history_since("test", 0), "no state: no stream");
    let d = send(&broker, &sent, "test", "d");
    assert_eq!(4, d.offset);
    assert_ne!(old, d.epoch);
    let since = broker.history_since("test", 0).expect("history").unwrap_or_default();
    assert_eq!(vec![(3, "c", old.as_str()), (4, "d", d.epoch.as_str())], with_epochs(&since)[2..]);
    assert!(broker.history_from("test", &old, 3).unwrap_err().message.starts_with("unknown epoch"));
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Epoch
/// note: Deviation D-069: a stream lost entirely (offset, epoch and history, as after an eviction or a restart without persistence) starts again at offset 1 under a new epoch, so old offsets never match; not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn a_stream_lost_entirely_starts_over_in_a_new_epoch() {
    rb::rust_only();
    let scope = scope();
    let (broker, sent, old) = three_messages(&scope);
    for key in [meta_key(&scope, "test"), hist_key(&scope, "test")] {
        scope.command(&["DEL", &key]).expect("DEL");
    }

    let d = send(&broker, &sent, "test", "d");
    assert_eq!(1, d.offset);
    assert_ne!(old, d.epoch);
    assert!(broker.history_from("test", &old, 3).unwrap_err().message.starts_with("unknown epoch"));
}

/// regression-for: broker/memory_test.go#TestMemory_Limit
/// note: Deviation D-069: with history_limit 0 nothing is stored and broadcasts still get offsets; a counter lost next to an emptied history continues after the newest offset Redis generated; not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn an_empty_history_never_fails_a_broadcast() {
    rb::rust_only();
    let scope = scope();
    let mut config = Config::new();
    config.history_limit = 0;
    let (none, sent) = recorded(&scope, &config);
    assert_eq!(1, send(&none, &sent, "nothing", "a").offset);
    assert_eq!(2, send(&none, &sent, "nothing", "b").offset);
    assert_eq!(Ok(None), none.peak("nothing"));
    assert_eq!(Ok(Some(vec![])), none.history_since("nothing", 0));

    let (broker, sent, _) = three_messages(&scope);
    scope.command(&["XTRIM", &hist_key(&scope, "test"), "MAXLEN", "0"]).expect("XTRIM");
    scope.command(&["DEL", &meta_key(&scope, "test")]).expect("DEL");
    assert_eq!(4, send(&broker, &sent, "test", "d").offset);
}

/// regression-for: broker/nats_test.go#TestNATSBroker_HistoryFrom
/// note: Deviation D-069: after Redis forgets its scripts (SCRIPT FLUSH, a restart), operations send the script body again (NOSCRIPT fallback); not_observable on Go: AnyCable rejects --broker=redis.
//
// The broker talks to the shared Redis through a private proxy that answers
// every EVALSHA with NOSCRIPT once told to: a SCRIPT FLUSH on the shared Redis
// would hit every test using it, and another test's broker could load the
// scripts again before this one sends its EVALSHA.
#[test]
fn a_flushed_script_cache_is_refilled() {
    rb::rust_only();
    let scope = scope();
    let proxy = NoScriptProxy::start(services::redis().addr());
    let sent = Recorder::new();
    let broker =
        rb::try_new_broker(&scope.url_via(proxy.addr), &Config::new(), &rb::options(&scope), Some(sent.clone()), None)
            .expect("broker");
    broker.start().expect("start");
    for data in ["a", "b", "c"] {
        broker.handle_broadcast(&msg("test", data)).expect("broadcast");
    }
    let epoch = sent.messages()[2].epoch.clone();
    proxy.forget_scripts();
    let evals = proxy.evals();

    assert_eq!(vec![(3, "c")], offsets_and_data(&broker.history_from("test", &epoch, 2).expect("history")));
    assert_eq!(4, send(&broker, &sent, "test", "d").offset);
    assert_eq!(5, send(&broker, &sent, "test", "e").offset);
    assert_eq!((3, evals + 3), (proxy.refused(), proxy.evals()), "each call: EVALSHA (NOSCRIPT), then EVAL");
}

/// A proxy to the shared Redis that, after [`NoScriptProxy::forget_scripts`],
/// answers every `EVALSHA` with `NOSCRIPT` itself, as a Redis whose script
/// cache was flushed does; everything else is forwarded. Commands are relayed
/// one at a time, so replies stay in order.
struct NoScriptProxy {
    addr: std::net::SocketAddr,
    forgotten: Arc<std::sync::atomic::AtomicBool>,
    refused: Arc<std::sync::atomic::AtomicUsize>,
    evals: Arc<std::sync::atomic::AtomicUsize>,
}

/// Reads a CRLF-terminated line into `raw`; returns it without the CRLF.
fn resp_line(r: &mut impl std::io::BufRead, raw: &mut Vec<u8>) -> Option<Vec<u8>> {
    let start = raw.len();
    if r.read_until(b'\n', raw).ok()? == 0 {
        return None;
    }
    let line = &raw[start..];
    Some(line.strip_suffix(b"\r\n").unwrap_or(line).to_vec())
}

fn resp_len(line: &[u8]) -> Option<i64> {
    std::str::from_utf8(&line[1..]).ok()?.parse().ok()
}

/// Reads one command (an array of bulk strings) into `raw`; returns its name.
fn resp_command(r: &mut impl std::io::BufRead, raw: &mut Vec<u8>) -> Option<String> {
    let head = resp_line(r, raw)?;
    let mut name = None;
    for _ in 0..resp_len(&head).filter(|_| head.first() == Some(&b'*'))? {
        let len = usize::try_from(resp_len(&resp_line(r, raw)?)?).ok()?;
        let start = raw.len();
        raw.resize(start + len + 2, 0);
        r.read_exact(&mut raw[start..]).ok()?;
        name.get_or_insert_with(|| String::from_utf8_lossy(&raw[start..start + len]).to_uppercase());
    }
    name
}

/// Reads one reply (RESP2 or RESP3) into `raw`.
fn resp_reply(r: &mut impl std::io::BufRead, raw: &mut Vec<u8>) -> Option<()> {
    let line = resp_line(r, raw)?;
    match line.first()? {
        b'$' | b'!' | b'=' => {
            if let Ok(len) = usize::try_from(resp_len(&line)?) {
                let start = raw.len();
                raw.resize(start + len + 2, 0);
                r.read_exact(&mut raw[start..]).ok()?;
            }
        }
        kind @ (b'*' | b'~' | b'>' | b'%' | b'|') => {
            let per = if matches!(kind, b'%' | b'|') { 2 } else { 1 };
            for _ in 0..resp_len(&line)?.max(0) * per {
                resp_reply(r, raw)?;
            }
            // An attribute comes before the reply it describes.
            if *kind == b'|' {
                resp_reply(r, raw)?;
            }
        }
        _ => {}
    }
    Some(())
}

impl NoScriptProxy {
    fn start(upstream: std::net::SocketAddr) -> Self {
        use std::io::{BufReader, Write};
        use std::sync::atomic::Ordering::SeqCst;
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("addr");
        let proxy = Self { addr, forgotten: Arc::default(), refused: Arc::default(), evals: Arc::default() };
        let (forgotten, refused, evals) = (proxy.forgotten.clone(), proxy.refused.clone(), proxy.evals.clone());
        thread::spawn(move || {
            for client in listener.incoming().flatten() {
                let Ok(server) = std::net::TcpStream::connect(upstream) else { continue };
                let (forgotten, refused, evals) = (forgotten.clone(), refused.clone(), evals.clone());
                thread::spawn(move || {
                    let (mut to_client, mut to_server) =
                        (client.try_clone().expect("clone"), server.try_clone().expect("clone"));
                    let (mut from_client, mut from_server) = (BufReader::new(client), BufReader::new(server));
                    loop {
                        let mut command = Vec::new();
                        let Some(name) = resp_command(&mut from_client, &mut command) else { return };
                        let mut reply = Vec::new();
                        if name == "EVALSHA" && forgotten.load(SeqCst) {
                            refused.fetch_add(1, SeqCst);
                            reply.extend_from_slice(b"-NOSCRIPT No matching script. Please use EVAL.\r\n");
                        } else {
                            if name == "EVAL" {
                                evals.fetch_add(1, SeqCst);
                            }
                            if to_server.write_all(&command).is_err()
                                || resp_reply(&mut from_server, &mut reply).is_none()
                            {
                                return;
                            }
                        }
                        if to_client.write_all(&reply).is_err() {
                            return;
                        }
                    }
                });
            }
        });
        proxy
    }

    /// From now on, every EVALSHA gets NOSCRIPT.
    fn forget_scripts(&self) {
        self.forgotten.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// The EVALSHA calls answered with NOSCRIPT.
    fn refused(&self) -> usize {
        self.refused.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// The EVAL calls forwarded.
    fn evals(&self) -> usize {
        self.evals.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// regression-for: broker/nats_test.go#TestNATSBroker_HistoryFrom
/// note: Deviation D-069: broadcasts fan out with their offset and epoch, transient ones without being stored; streams are (un)subscribed on the broadcaster on the first and last reference; not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn fan_out_transient_messages_and_subscriptions() {
    rb::rust_only();
    let scope = scope();
    let (broker, recorder) = recorded(&scope, &Config::new());

    broker.handle_broadcast(&msg("test", "a")).expect("broadcast");
    let transient = StreamMessage {
        meta: Some(StreamMessageMetadata { transient: true, ..Default::default() }),
        ..msg("whispers", "w")
    };
    broker.handle_broadcast(&transient).expect("broadcast");

    let sent = recorder.messages();
    assert_eq!((1, epoch_of(&broker, "test")), (sent[0].offset, sent[0].epoch.clone()));
    assert_eq!(transient, sent[1], "fanned out as is");
    assert_eq!(Ok(None), broker.history_since("whispers", 0), "not stored");

    assert_eq!("test", broker.subscribe("test"));
    broker.subscribe("test");
    broker.unsubscribe("test");
    assert!(recorder.unsubscribed.lock().unwrap().is_empty());
    broker.unsubscribe("test");
    assert_eq!(vec!["test".to_owned()], *recorder.subscribed.lock().unwrap());
    assert_eq!(vec!["test".to_owned()], *recorder.unsubscribed.lock().unwrap());

    broker.shutdown().expect("shutdown");
    assert_eq!("Redis broker is shut down", broker.handle_broadcast(&msg("test", "b")).unwrap_err().message);
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Sessions
/// note: Deviation D-069: a Redis user limited to the broker's keys (~<prefix>:*) and the documented commands runs every broker operation; not_observable on Go: AnyCable rejects --broker=redis.
/// note: Deviation D-143: presence included (join, list, touch, leave and the expiry pass with a 1 s presence TTL).
#[test]
fn the_documented_acl_is_enough() {
    rb::rust_only();
    let scope = scope();
    let user = format!("{}_acl", scope.prefix);
    let pattern = format!("~{}:*", scope.prefix);
    let mut acl = vec!["ACL", "SETUSER", &user, "reset", "on", ">pw", &pattern, "resetchannels"];
    acl.extend(rb::ACL_COMMANDS.split(' '));
    scope.command(&acl).expect("ACL SETUSER");
    let url = format!("redis://{user}:pw@{}/", services::redis().addr());

    let sent = Recorder::new();
    let presenter = MockPresenter::new();
    let mut config = Config::new();
    config.presence_ttl = 1;
    let broker = rb::try_new_broker_with_presenter(
        &url,
        &config,
        &rb::options(&scope),
        Some(sent.clone()),
        Some(presenter.clone()),
        None,
    )
    .expect("broker");
    let checked = (|| {
        broker.start()?;
        broker.handle_broadcast(&msg("test", "a"))?;
        broker.handle_broadcast(&msg("test", "b"))?;
        let epoch = sent.messages()[0].epoch.clone();
        assert_eq!(1, broker.history_from("test", &epoch, 1)?.len());
        assert_eq!(2, broker.history_since("test", 0)?.unwrap_or_default().len());
        assert!(broker.peak("test")?.is_some());
        broker.commit_session("s1", &TestCacheable("x".into()))?;
        broker.touch_session("s1")?;
        assert_eq!(Some(b"x".to_vec()), broker.restore_session("s1")?);
        // Presence (D-143): join, list, touch, leave, and an expiry pass.
        assert!(broker.presence_add("room", "s1", "u1", serde_json::json!("one"))?.is_some());
        assert!(broker.presence_add("room", "s2", "u2", serde_json::json!("two"))?.is_some());
        assert_eq!(2, broker.presence_info("room", None)?.total);
        broker.touch_presence("s1")?;
        assert!(broker.presence_remove("room", "s1")?.is_some());
        eventually("u2 expires", || broker.presence_info("room", None).is_ok_and(|i| i.total == 0));
        // The expiry pass reports the leave after its script removed u2.
        eventually("u2's leave", || presenter.number_of_calls(PresenterMethod::HandleLeave) >= 2);
        presenter.assert_number_of_calls(PresenterMethod::HandleLeave, 2);
        Ok::<_, cabby_core::broker::BrokerError>(())
    })();
    let _ = scope.command(&["CLIENT", "KILL", "USER", &user]);
    let _ = scope.command(&["ACL", "DELUSER", &user]);
    checked.expect("broker operations with the documented ACL");
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Sessions
/// note: Deviation D-069: with Redis unreachable, start fails and every operation returns an error (counted in redis_broker_errors_total) instead of panicking; not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn an_unreachable_redis_fails_operations() {
    rb::rust_only();
    let port = {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        listener.local_addr().expect("addr").port()
    };
    let metrics = rb::metrics();
    let options = rb::RedisBrokerConfig { key_prefix: "unreachable".into(), timeout: 1 };
    let url = format!("redis://127.0.0.1:{port}");
    let broker = rb::try_new_broker(&url, &Config::new(), &options, None, Some(metrics.clone())).expect("broker");

    let e = broker.start().unwrap_err();
    assert!(e.message.starts_with("failed to start the Redis broker, cause: "), "{e}");
    let e = broker.handle_broadcast(&msg("test", "a")).unwrap_err();
    assert!(e.message.starts_with("failed to add message to Redis stream: stream=test, cause: "), "{e}");
    assert!(broker.history_from("test", "e", 1).is_err());
    assert!(broker.restore_session("s1").unwrap_err().message.starts_with("failed to restore session from Redis"));
    assert!(broker.commit_session("s1", &TestCacheable("x".into())).is_err());
    assert_eq!(5, metrics.counter("redis_broker_errors_total").unwrap().value());
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Sessions
/// note: Deviation D-069: an operation on a Redis that accepts connections and never answers fails after the broker timeout (--redis_broker_timeout), counted in redis_broker_timeouts_total; not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn a_stalled_redis_times_out() {
    rb::rust_only();
    // Accepts connections and never answers.
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let url = format!("redis://{}", listener.local_addr().expect("addr"));
    let metrics = rb::metrics();
    let options = rb::RedisBrokerConfig { key_prefix: "stalled".into(), timeout: 1 };
    let broker = rb::try_new_broker(&url, &Config::new(), &options, None, Some(metrics.clone())).expect("broker");

    let started = Instant::now();
    let e = broker.handle_broadcast(&msg("test", "a")).unwrap_err();
    assert!(started.elapsed() < Duration::from_secs(4), "took {:?}", started.elapsed());
    assert!(e.message.ends_with("cause: operation timed out after 1s"), "{e}");
    assert_eq!(1, metrics.counter("redis_broker_timeouts_total").unwrap().value());
    assert_eq!(1, metrics.counter("redis_broker_errors_total").unwrap().value());
    drop(listener);
}

/// Accepts connections, keeps them open and never answers; counts them.
struct SilentRedis {
    url: String,
    accepted: Arc<std::sync::atomic::AtomicUsize>,
}

impl SilentRedis {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let url = format!("redis://{}", listener.local_addr().expect("addr"));
        let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = accepted.clone();
        thread::spawn(move || {
            let mut held = Vec::new();
            for conn in listener.incoming().flatten() {
                count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                held.push(conn);
            }
        });
        Self { url, accepted }
    }

    fn accepted(&self) -> usize {
        self.accepted.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Sessions
/// note: Deviation D-069: concurrent operations on a Redis that doesn't answer share one connection attempt, which goes on after their timeout; operations then fail at once until it ends, and for the 1 s back-off after it failed, instead of waiting the full timeout again; not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn concurrent_callers_share_one_connection_attempt_and_then_fail_fast() {
    rb::rust_only();
    let redis = SilentRedis::start();
    let metrics = rb::metrics();
    let options = rb::RedisBrokerConfig { key_prefix: "silent".into(), timeout: 1 };
    let broker = rb::try_new_broker(&redis.url, &Config::new(), &options, None, Some(metrics.clone())).expect("broker");

    let started = Instant::now();
    thread::scope(|s| {
        for i in 0..8 {
            let broker = &broker;
            s.spawn(move || {
                let e = broker.handle_broadcast(&msg("test", &format!("m{i}"))).unwrap_err();
                assert!(e.message.ends_with("cause: operation timed out after 1s"), "{e}");
            });
        }
    });
    assert!(started.elapsed() < Duration::from_secs(4), "took {:?}", started.elapsed());
    assert_eq!(1, redis.accepted(), "one connection attempt for all callers");

    let fast = Instant::now();
    let e = broker.history_since("test", 0).unwrap_err();
    assert!(fast.elapsed() < Duration::from_millis(500), "took {:?}", fast.elapsed());
    assert!(
        e.message.ends_with(
            "cause: Redis is unavailable after a failure; a new connection is being opened or will be shortly"
        ),
        "{e}"
    );
    assert_eq!(1, redis.accepted(), "no new attempt during the back-off");
    assert_eq!(8, metrics.counter("redis_broker_timeouts_total").unwrap().value());
    assert_eq!(9, metrics.counter("redis_broker_errors_total").unwrap().value());

    eventually("a new attempt after the back-off", || {
        let _ = broker.history_since("test", 0);
        redis.accepted() == 2
    });
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Sessions
/// note: Deviation D-069: an established connection that stops answering fails the operation after the broker timeout (timeouts_total), and the broker reconnects after the back-off; the stall is a fault proxy that holds all traffic; not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn a_stall_on_an_established_connection_times_out() {
    rb::rust_only();
    let scope = scope();
    let proxy = cabby_testkit::fault_proxy::FaultProxy::start(services::redis().addr());
    let metrics = rb::metrics();
    let options = rb::RedisBrokerConfig { timeout: 1, ..rb::options(&scope) };
    let broker =
        rb::try_new_broker(&scope.url_via(proxy.addr()), &Config::new(), &options, None, Some(metrics.clone()))
            .expect("broker");
    broker.start().expect("start");
    broker.handle_broadcast(&msg("test", "a")).expect("broadcast");

    proxy.freeze();
    let started = Instant::now();
    let e = broker.handle_broadcast(&msg("test", "b")).unwrap_err();
    assert!(started.elapsed() < Duration::from_secs(3), "took {:?}", started.elapsed());
    assert!(e.message.ends_with("cause: operation timed out after 1s"), "{e}");
    assert_eq!(1, metrics.counter("redis_broker_timeouts_total").unwrap().value());
    proxy.thaw();

    eventually("the broker works again", || broker.handle_broadcast(&msg("test", "c")).is_ok());
    assert_eq!(1, metrics.counter("redis_broker_reconnects_total").unwrap().value());
}

/// A Redis Cluster in its own container (`replica`: with a replica of the
/// first master, the one that is frozen), a started broker on it (operation
/// timeout 1 s), and hash tags whose slots are on the frozen master and on
/// each other master.
struct FrozenMaster {
    topology: Topology,
    frozen: u16,
    broker: RedisBroker,
    metrics: Arc<cabby_server::metrics::Metrics>,
    frozen_tag: String,
    healthy_tags: Vec<String>,
}

impl FrozenMaster {
    fn start(tag: &str, replica: bool, options: &str) -> Self {
        let topology = Topology::cluster_with(tag, replica, options).unwrap_or_else(|e| panic!("{e:#}"));
        let frozen = topology.ports[0];
        let tag_on = |port: u16| {
            (0..).map(|i| format!("t{i}")).find(|t| topology.master_of(&format!("{{{t}}}")) == Some(port)).unwrap()
        };
        let (frozen_tag, healthy_tags) = (tag_on(frozen), topology.ports[1..3].iter().map(|p| tag_on(*p)).collect());
        let metrics = rb::metrics();
        let options = rb::RedisBrokerConfig { key_prefix: tag.into(), timeout: 1 };
        let broker = rb::try_new_broker(&topology.cluster_url(), &Config::new(), &options, None, Some(metrics.clone()))
            .expect("broker");
        broker.start().expect("start");
        Self { topology, frozen, broker, metrics, frozen_tag, healthy_tags }
    }

    fn count(&self, name: &str) -> u64 {
        self.metrics.counter(name).unwrap().value()
    }

    /// Operations on the other masters' slots (every 20 ms, each must
    /// succeed within the operation timeout) and, on another thread, on the
    /// frozen master's (every 200 ms), until `limit` passes or `enough`
    /// operations on the frozen master's slots succeeded. Returns the
    /// operations on the other masters' slots and the outcomes on the frozen
    /// master's.
    fn traffic(&self, limit: Duration, enough: usize) -> (usize, Vec<Result<(), String>>) {
        let started = Instant::now();
        let frozen_outcomes = std::sync::Mutex::new(Vec::new());
        let stop = std::sync::atomic::AtomicBool::new(false);
        let done = || {
            stop.load(std::sync::atomic::Ordering::SeqCst)
                || started.elapsed() >= limit
                || frozen_outcomes.lock().unwrap().iter().filter(|r: &&Result<(), String>| r.is_ok()).count() >= enough
        };
        let healthy = thread::scope(|s| {
            s.spawn(|| {
                for i in 0.. {
                    if done() {
                        break;
                    }
                    let op = Instant::now();
                    let outcome =
                        self.broker.delete_session(&format!("{{{}}}{i}", self.frozen_tag)).map_err(|e| e.message);
                    assert!(op.elapsed() < Duration::from_secs(2), "{:?}", op.elapsed());
                    frozen_outcomes.lock().unwrap().push(outcome);
                    thread::sleep(Duration::from_millis(200));
                }
            });
            let mut healthy = 0;
            while !done() {
                let tag = &self.healthy_tags[healthy % self.healthy_tags.len()];
                let op = Instant::now();
                let outcome = self.broker.delete_session(&format!("{{{tag}}}{healthy}"));
                let elapsed = op.elapsed();
                if outcome.is_err() || elapsed >= Duration::from_secs(1) {
                    stop.store(true, std::sync::atomic::Ordering::SeqCst);
                    panic!("operation {healthy} at {:?}: {outcome:?} in {elapsed:?}", started.elapsed());
                }
                healthy += 1;
                thread::sleep(Duration::from_millis(20));
            }
            healthy
        });
        (healthy, frozen_outcomes.into_inner().unwrap())
    }
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Sessions
/// note: Deviation D-069: one master of a Redis Cluster frozen for 30 s (SIGSTOP, its connections open and silent; the cluster set not to mark it failed, and with cluster-require-full-coverage no): every operation on the other masters' slots succeeds within the broker timeout the whole time, while candidate connections without the frozen master are checked and dropped; operations on its slot time out, or fail at once within a second of a timeout on it, one that timed out runs when the master answers again, and its slots recover; not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn a_frozen_cluster_master_holds_up_only_its_own_slots() {
    rb::rust_only();
    // A cluster that does not mark the frozen master as failed.
    let cluster =
        FrozenMaster::start("frozen", false, "--cluster-node-timeout 600000 --cluster-require-full-coverage no");
    // Prime the commit script on this master. A first EVALSHA on a cold
    // master could return NOSCRIPT after the caller has already timed out.
    let warm = format!("{{{}}}warm", cluster.frozen_tag);
    cluster.broker.commit_session(&warm, &TestCacheable("warm".into())).unwrap();
    cluster.topology.freeze(cluster.frozen).expect("freeze");
    let late = format!("{{{}}}late", cluster.frozen_tag);
    let e = cluster.broker.commit_session(&late, &TestCacheable("late".into())).unwrap_err();
    assert!(e.message.ends_with("cause: operation timed out after 1s"), "{e}");

    let (healthy, frozen) = cluster.traffic(Duration::from_secs(30), usize::MAX);
    assert!(healthy > 100, "{healthy} operations in 30 s");
    // All on one slot: those within a second of a timeout on it fail at once.
    let (mut timed_out, mut at_once) = (0, 0);
    for outcome in &frozen {
        match outcome.as_ref().map_err(String::as_str) {
            Err(e) if e.ends_with("cause: operation timed out after 1s") => timed_out += 1,
            Err(e) if e.ends_with("of the operation's slot timed out less than 1s ago") => at_once += 1,
            other => panic!("{other:?}"),
        }
    }
    assert!(timed_out > 0 && at_once > 0, "{timed_out} timed out, {at_once} failed at once");
    assert_eq!(0, cluster.count("redis_broker_reconnects_total"), "no candidate replaced the connection");

    cluster.topology.thaw(cluster.frozen).expect("thaw");
    eventually("the timed-out write runs once the master answers", || {
        cluster.broker.restore_session(&late) == Ok(Some(b"late".to_vec()))
    });
    eventually("the frozen master's slots recover", || {
        cluster.broker.delete_session(&format!("{{{}}}after", cluster.frozen_tag)).is_ok()
    });
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Sessions
/// note: Deviation D-069: a Redis Cluster master frozen (SIGSTOP) and replaced by its replica: the connection to it stays silent, a candidate connection that serves its slots replaces it, and they recover; operations on the other masters' slots succeed within the broker timeout throughout; not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn a_cluster_master_replaced_behind_a_silent_connection_is_replaced_by_its_replica() {
    rb::rust_only();
    let cluster =
        FrozenMaster::start("replaced", true, "--cluster-node-timeout 2000 --cluster-require-full-coverage no");
    cluster.topology.freeze(cluster.frozen).expect("freeze");

    let (healthy, frozen) = cluster.traffic(Duration::from_secs(60), 5);
    let recovered = frozen.iter().filter(|r| r.is_ok()).count();
    assert!(
        recovered >= 5,
        "the replaced master's slots recovered: {recovered} of {} ({healthy} others)",
        frozen.len()
    );
    assert!(cluster.count("redis_broker_reconnects_total") >= 1, "a candidate replaced the connection");
    cluster.topology.thaw(cluster.frozen).expect("thaw");
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Sessions
/// note: Deviation D-069: a killed connection is noticed by the next operation, which (being a read) runs again on a new connection; each incident counts one reconnect; not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn each_killed_connection_counts_one_reconnect() {
    rb::rust_only();
    let scope = scope();
    let metrics = rb::metrics();
    let broker = rb::try_new_broker(&scope.url(), &Config::new(), &rb::options(&scope), None, Some(metrics.clone()))
        .expect("broker");
    broker.start().expect("start");
    broker.handle_broadcast(&msg("test", "a")).expect("broadcast");

    for kill in 1..=2 {
        scope.command(&["CLIENT", "KILL", "USER", scope.user()]).expect("CLIENT KILL");
        assert_eq!(1, broker.history_since("test", 0).expect("history").unwrap_or_default().len(), "kill {kill}");
        assert_eq!(kill, metrics.counter("redis_broker_reconnects_total").unwrap().value());
    }
    assert_eq!(0, metrics.counter("redis_broker_errors_total").unwrap().value());
}

/// A node that answers like a read-only replica: the handshake, `INFO` and
/// `SCRIPT LOAD` work, every script gets `READONLY`. Counts connections.
struct ReadOnlyRedis {
    url: String,
    accepted: Arc<std::sync::atomic::AtomicUsize>,
}

impl ReadOnlyRedis {
    fn start() -> Self {
        use std::io::{BufRead, BufReader, Write};
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let url = format!("redis://{}", listener.local_addr().expect("addr"));
        let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = accepted.clone();
        thread::spawn(move || {
            for conn in listener.incoming().flatten() {
                count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                thread::spawn(move || {
                    let mut writer = conn.try_clone().expect("clone");
                    let mut reader = BufReader::new(conn);
                    let mut line = String::new();
                    // One RESP array of bulk strings per command.
                    while reader.read_line(&mut line).is_ok_and(|n| n > 0) {
                        let n: usize = line.trim().trim_start_matches('*').parse().unwrap_or(0);
                        let mut args = Vec::new();
                        for _ in 0..n {
                            line.clear();
                            let _ = reader.read_line(&mut line);
                            let len: usize = line.trim().trim_start_matches('$').parse().unwrap_or(0);
                            let mut buf = vec![0; len + 2];
                            let _ = std::io::Read::read_exact(&mut reader, &mut buf);
                            args.push(String::from_utf8_lossy(&buf[..len]).to_uppercase());
                        }
                        line.clear();
                        let reply = match args.first().map(String::as_str) {
                            Some("INFO") => {
                                let info = format!("run_id:{}\r\nmaster_replid:{}\r\n", "a".repeat(40), "b".repeat(40));
                                format!("${}\r\n{info}\r\n", info.len())
                            }
                            Some("SCRIPT") => format!("$40\r\n{}\r\n", "c".repeat(40)),
                            Some("EVAL" | "EVALSHA") => {
                                "-READONLY You can't write against a read only replica.\r\n".to_owned()
                            }
                            Some("CLUSTER") => "-ERR This instance has cluster support disabled\r\n".to_owned(),
                            _ => "+OK\r\n".to_owned(),
                        };
                        if writer.write_all(reply.as_bytes()).is_err() {
                            return;
                        }
                    }
                });
            }
        });
        Self { url, accepted }
    }

    fn accepted(&self) -> usize {
        self.accepted.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Sessions
/// note: Deviation D-069: a node that stays read-only (READONLY: Redis ran nothing) gets one retry on a new connection, then the back-off: 20 broadcasts open at most 3 connections and count at most 2 reconnects; the node is a fake that answers every script with READONLY; not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn a_node_that_stays_read_only_starts_the_back_off() {
    rb::rust_only();
    let redis = ReadOnlyRedis::start();
    let metrics = rb::metrics();
    let options = rb::RedisBrokerConfig { key_prefix: "readonly".into(), timeout: 1 };
    let broker = rb::try_new_broker(&redis.url, &Config::new(), &options, None, Some(metrics.clone())).expect("broker");
    broker.start().expect("start");

    let e = broker.handle_broadcast(&msg("test", "m0")).unwrap_err();
    assert!(e.message.contains("read only replica"), "{e}");
    for i in 1..20 {
        let e = broker.handle_broadcast(&msg("test", &format!("m{i}"))).unwrap_err();
        assert!(e.message.contains("read only replica") || e.message.contains("Redis is unavailable"), "{e}");
    }
    assert!(redis.accepted() <= 3, "{} connections", redis.accepted());
    assert!(metrics.counter("redis_broker_reconnects_total").unwrap().value() <= 2);
    assert_eq!(20, metrics.counter("redis_broker_errors_total").unwrap().value());
}

/// Deviation D-143: presence in the Redis broker, one list for every node on
/// the same Redis. The memory broker's presence tests are the contract (the
/// same calls, the same events, the same errors); on top of them, what is
/// specific to sharing: members and events across brokers, a broker that
/// stops touching (as a killed node does), several brokers expiring the same
/// sessions, keys that go away, presence lost in Redis. Presence TTLs run on
/// the Redis server's clock: expiry is awaited by polling, with a deadline.
mod presence {
    use std::sync::Mutex;

    use cabby_core::broker::{PresenceInfoOptions, Presenter};
    use cabby_core::common::{PRESENCE_JOIN_TYPE, PRESENCE_LEAVE_TYPE, PresenceEvent};
    use serde_json::json;

    use super::*;

    fn event(kind: &str, id: &str, info: Option<serde_json::Value>) -> PresenceEvent {
        PresenceEvent { kind: kind.into(), id: id.into(), info }
    }

    /// Records the events a broker reports, in order.
    #[derive(Default)]
    struct Events(Mutex<Vec<(String, PresenceEvent)>>);

    impl Events {
        fn new() -> Arc<Self> {
            Arc::new(Self::default())
        }

        fn of(&self, kind: &str) -> Vec<(String, String)> {
            let calls = self.0.lock().unwrap_or_else(|e| e.into_inner());
            calls.iter().filter(|(_, e)| e.kind == kind).map(|(s, e)| (s.clone(), e.id.clone())).collect()
        }

        fn joins(&self) -> Vec<(String, String)> {
            self.of(PRESENCE_JOIN_TYPE)
        }

        fn leaves(&self) -> Vec<(String, String)> {
            self.of(PRESENCE_LEAVE_TYPE)
        }
    }

    impl Presenter for Events {
        fn handle_join(&self, stream: &str, msg: &PresenceEvent) {
            self.0.lock().unwrap_or_else(|e| e.into_inner()).push((stream.to_owned(), msg.clone()));
        }
        fn handle_leave(&self, stream: &str, msg: &PresenceEvent) {
            self.0.lock().unwrap_or_else(|e| e.into_inner()).push((stream.to_owned(), msg.clone()));
        }
    }

    fn config(ttl: i64) -> Config {
        let mut config = Config::new();
        config.presence_ttl = ttl;
        config
    }

    /// A started broker on the scope reporting to `presenter`.
    fn broker(scope: &RedisScope, config: &Config, presenter: Arc<dyn Presenter>) -> RedisBroker {
        let broker = rb::new_broker_with_presenter(scope, config, presenter);
        broker.start().expect("start");
        broker
    }

    fn ids(broker: &RedisBroker, stream: &str) -> Vec<String> {
        let mut ids: Vec<String> =
            broker.presence_info(stream, None).expect("presence info").records.into_iter().map(|r| r.id).collect();
        ids.sort();
        ids
    }

    /// The keys a stream's presence uses (see the module docs of the broker).
    fn presence_keys(scope: &RedisScope, stream: &str) -> Vec<String> {
        ["pinfo", "prefs", "psids", "pdl", "pout", "pdue", "pseq"]
            .iter()
            .map(|k| format!("{}:{{s:{stream}}}:{k}", scope.prefix))
            .collect()
    }

    fn exists(scope: &RedisScope, keys: &[String]) -> i64 {
        let mut args = vec!["EXISTS"];
        args.extend(keys.iter().map(String::as_str));
        scope.command(&args).expect("EXISTS").as_int().expect("EXISTS reply")
    }

    fn index_keys(scope: &RedisScope) -> Vec<String> {
        ["due", "ver", "seq"].iter().map(|k| format!("{}:{{presence}}:{k}", scope.prefix)).collect()
    }

    /// Touches `sids` every 200 ms until `done` holds (with a deadline).
    fn touching_until(broker: &RedisBroker, sids: &[&str], what: &str, mut done: impl FnMut() -> bool) {
        let deadline = Instant::now() + EXPIRY_DEADLINE;
        while !done() {
            assert!(Instant::now() < deadline, "{what} within {EXPIRY_DEADLINE:?}");
            for sid in sids {
                broker.touch_presence(sid).expect("touch");
            }
            thread::sleep(Duration::from_millis(200));
        }
    }

    /// Records each announcement with its number: `(kind, id, seq)`.
    #[derive(Default)]
    struct Numbered(Mutex<Vec<(String, String, u64)>>);

    impl Numbered {
        fn take(&self) -> Vec<(String, String, u64)> {
            std::mem::take(&mut *self.0.lock().unwrap_or_else(|e| e.into_inner()))
        }
    }

    impl Presenter for Numbered {
        fn handle_join(&self, _: &str, _: &PresenceEvent) {}
        fn handle_leave(&self, _: &str, _: &PresenceEvent) {}
        fn handle_announcement(&self, _: &str, msg: &PresenceEvent, seq: u64) {
            self.0.lock().unwrap_or_else(|e| e.into_inner()).push((msg.kind.clone(), msg.id.clone(), seq));
        }
    }

    /// regression-for: broker/memory_test.go#TestMemory_Presence
    /// note: A replace (the application's first join over presence the client set) removes the session's presence under another ID and joins it, in one script: on two brokers on one Redis, replacing one of alice's two sessions announces only bob's join; replacing her last one, on the other broker, announces her leave, then carol's join, numbered in that order; both brokers list bob and carol; the replaced presence leaves as usual; with the same ID nothing is announced. not_observable on Go: AnyCable rejects --broker=redis.
    #[test]
    fn a_replace_removes_the_other_id_then_joins() {
        rb::rust_only();
        let scope = scope();
        let (on_a, on_b) = (Arc::new(Numbered::default()), Arc::new(Numbered::default()));
        let a = broker(&scope, &Config::new(), on_a.clone());
        let b = broker(&scope, &Config::new(), on_b.clone());
        a.presence_add("room", "s1", "alice", json!("a")).expect("add");
        b.presence_add("room", "s2", "alice", json!("a")).expect("add");
        on_a.take();

        let joined = a.presence_replace("room", "s1", "bob", json!("b")).expect("replace");
        assert_eq!(Some(event(PRESENCE_JOIN_TYPE, "bob", Some(json!("b")))), joined);
        let bob = on_a.take();
        assert_eq!(
            vec![("join".to_owned(), "bob".to_owned())],
            bob.iter().map(|(k, i, _)| (k.clone(), i.clone())).collect::<Vec<_>>()
        );

        b.presence_replace("room", "s2", "carol", json!("c")).expect("replace");
        let announced = on_b.take();
        let kinds: Vec<(&str, &str)> = announced.iter().map(|(k, i, _)| (k.as_str(), i.as_str())).collect();
        assert_eq!(vec![("leave", "alice"), ("join", "carol")], kinds);
        assert!(bob[0].2 < announced[0].2 && announced[0].2 < announced[1].2, "{bob:?} {announced:?}");
        assert_eq!(vec!["bob", "carol"], ids(&a, "room"));
        assert_eq!(vec!["bob", "carol"], ids(&b, "room"));

        assert_eq!(Ok(None), a.presence_replace("room", "s1", "bob", json!("b2")));
        assert_eq!(Ok(Some("carol".to_owned())), b.presence_remove("room", "s2").map(|e| e.map(|e| e.id)));
        assert_eq!(vec!["bob"], ids(&a, "room"));
    }

    /// regression-for: broker/memory_test.go#TestMemory_Presence
    /// note: Deviation D-143: upstream's memory broker scenario against the Redis broker: the first session of a presence ID joins (reported through the presenter and returned), another session of it adds nobody, a different ID for the same session in a stream fails with `presence ID mismatch`, another stream is another list, the latest info is listed, a leave is reported when the ID's last session leaves; not_observable on Go: AnyCable rejects --broker=redis.
    #[test]
    fn presence_matches_the_memory_broker() {
        rb::rust_only();
        let scope = scope();
        let presenter = MockPresenter::new();
        let broker = broker(&scope, &Config::new(), presenter.clone());

        let ev = broker.presence_add("a", "s1", "user_1", json!({"name": "John"})).expect("presence add");
        presenter.assert_called(
            PresenterMethod::HandleJoin,
            "a",
            &event(PRESENCE_JOIN_TYPE, "user_1", Some(json!({"name": "John"}))),
        );
        assert_eq!(Some(event(PRESENCE_JOIN_TYPE, "user_1", Some(json!({"name": "John"})))), ev);

        let res = broker.presence_add("a", "s1", "user_2", json!({"name": "Boo"}));
        assert_eq!("presence ID mismatch", res.unwrap_err().message);

        assert_eq!(Ok(None), broker.presence_add("a", "s2", "user_1", json!({"name": "Jack"})));
        presenter.assert_number_of_calls(PresenterMethod::HandleJoin, 1);

        let ev = broker.presence_add("a", "s3", "user_2", json!({"name": "Alice"})).expect("presence add");
        assert_eq!("user_2", ev.expect("join event").id);
        presenter.assert_number_of_calls(PresenterMethod::HandleJoin, 2);

        let ev = broker.presence_add("b", "s3", "user_2", json!({"name": "Alice"})).expect("presence add");
        assert_eq!("user_2", ev.expect("join event").id);
        presenter.assert_number_of_calls(PresenterMethod::HandleJoin, 3);
        presenter.assert_called(
            PresenterMethod::HandleJoin,
            "b",
            &event(PRESENCE_JOIN_TYPE, "user_2", Some(json!({"name": "Alice"}))),
        );

        let info = broker.presence_info("a", None).expect("presence info");
        assert_eq!((2, 2), (info.total, info.records.len()));
        assert!(
            info.records.iter().any(|r| r.id == "user_1" && r.info == Some(json!({"name": "Jack"}))),
            "the latest info is listed: {:?}",
            info.records
        );
        let counted = broker
            .presence_info("a", Some(&PresenceInfoOptions { return_records: false, include_info: false }))
            .expect("info");
        assert_eq!((2, 0), (counted.total, counted.records.len()));
        let ids_only = broker
            .presence_info("a", Some(&PresenceInfoOptions { return_records: true, include_info: false }))
            .expect("ids only");
        assert_eq!((2, 2), (ids_only.total, ids_only.records.len()));
        assert!(
            ids_only.records.iter().all(|r| r.info.is_none()),
            "include_info=false omits info: {:?}",
            ids_only.records
        );
        let mut ids: Vec<&str> = ids_only.records.iter().map(|r| r.id.as_str()).collect();
        ids.sort_unstable();
        assert_eq!(vec!["user_1", "user_2"], ids);

        assert_eq!(Ok(None), broker.presence_remove("a", "s1"));
        presenter.assert_number_of_calls(PresenterMethod::HandleLeave, 0);
        assert_eq!(2, broker.presence_info("a", None).expect("presence info").total);

        let ev = broker.presence_remove("a", "s2").expect("presence remove");
        assert_eq!(Some(event(PRESENCE_LEAVE_TYPE, "user_1", None)), ev);
        presenter.assert_number_of_calls(PresenterMethod::HandleLeave, 1);
        presenter.assert_called(PresenterMethod::HandleLeave, "a", &event(PRESENCE_LEAVE_TYPE, "user_1", None));
        assert_eq!(1, broker.presence_info("a", None).expect("presence info").total);
    }

    /// regression-for: broker/memory_test.go#TestMemory_Presence
    /// note: Deviation D-143: removing presence that is not there answers with the memory broker's errors. A session that holds no presence in the stream on its broker gets `presence info not found` (it holds some in other streams) or `presence record not found` (none) without a round trip to Redis; `stream not found` comes from Redis, when the session holds presence there on its broker but nobody is in the stream any more. A JSON null info is listed and announced without info; not_observable on Go: AnyCable rejects --broker=redis.
    #[test]
    fn removing_missing_presence_fails_as_with_the_memory_broker() {
        rb::rust_only();
        let scope = scope();
        let events = Events::new();
        let broker = broker(&scope, &Config::new(), events.clone());

        assert_eq!("presence record not found", broker.presence_remove("a", "s1").unwrap_err().message);
        let ev = broker.presence_add("a", "s1", "user_1", serde_json::Value::Null).expect("presence add");
        assert_eq!(Some(event(PRESENCE_JOIN_TYPE, "user_1", None)), ev);
        assert_eq!(vec![event("", "user_1", None)], broker.presence_info("a", None).expect("info").records);
        broker.presence_add("b", "s2", "user_2", json!(1)).expect("presence add");

        assert_eq!("presence info not found", broker.presence_remove("b", "s1").unwrap_err().message);
        assert_eq!("presence record not found", broker.presence_remove("a", "s9").unwrap_err().message);
        assert_eq!(Ok(Some(event(PRESENCE_LEAVE_TYPE, "user_1", None))), broker.presence_remove("a", "s1"));
        assert_eq!("presence record not found", broker.presence_remove("a", "s1").unwrap_err().message);
        assert_eq!(vec![("a".to_owned(), "user_1".to_owned())], events.leaves());
        assert_eq!(0, broker.presence_info("a", None).expect("info").total);

        // The session holds presence on its broker, Redis holds nobody in the stream.
        broker.presence_add("c", "s3", "user_3", json!(3)).expect("presence add");
        let mut del = vec!["DEL"];
        let keys = presence_keys(&scope, "c");
        del.extend(keys.iter().map(String::as_str));
        scope.command(&del).expect("DEL");
        assert_eq!("stream not found", broker.presence_remove("c", "s3").unwrap_err().message);
    }

    /// regression-for: broker/memory_test.go#TestMemory_expirePresence
    /// note: Deviation D-143: upstream's expiry scenario with a 2 s presence TTL on the Redis server's clock: the session that keeps being touched stays, the other expires and its leave is reported once; a new session of the remaining ID updates its info; not_observable on Go: AnyCable rejects --broker=redis.
    #[test]
    fn expired_presence_leaves_once() {
        rb::rust_only();
        let scope = scope();
        let events = Events::new();
        let broker = broker(&scope, &config(2), events.clone());

        broker.presence_add("a", "s1", "user_1", json!("john")).expect("presence add");
        broker.presence_add("a", "s2", "user_2", json!("kate")).expect("presence add");
        assert_eq!(2, broker.presence_info("a", None).expect("presence info").total);

        touching_until(&broker, &["s1"], "user_2 expires", || ids(&broker, "a") == ["user_1"]);
        assert_eq!(vec![("a".to_owned(), "user_2".to_owned())], events.leaves());

        broker.presence_add("a", "s3", "user_1", json!("jack")).expect("presence add");
        let info = broker.presence_info("a", None).expect("presence info");
        assert_eq!(1, info.total);
        assert_eq!(("user_1", Some(json!("jack"))), (info.records[0].id.as_str(), info.records[0].info.clone()));
        assert_eq!(vec![("a".to_owned(), "user_2".to_owned())], events.leaves(), "one leave");
    }

    /// regression-for: broker/memory_test.go#TestMemory_Presence
    /// note: Deviation D-143: two brokers on one Redis keep one list per stream: each lists the other's members, a second session of a user through the other broker adds nobody (no join anywhere), removing one of the two sessions removes nobody, and the leave is reported once, by the broker that removed the last session; not_observable on Go: AnyCable rejects --broker=redis.
    #[test]
    fn two_brokers_keep_one_list() {
        rb::rust_only();
        let scope = scope();
        let (events_a, events_b) = (Events::new(), Events::new());
        let a = broker(&scope, &Config::new(), events_a.clone());
        let b = broker(&scope, &Config::new(), events_b.clone());

        assert!(a.presence_add("room", "sa1", "alice", json!({"name": "Alice"})).expect("add").is_some());
        assert!(b.presence_add("room", "sb1", "bob", json!({"name": "Bob"})).expect("add").is_some());
        assert_eq!(vec!["alice", "bob"], ids(&a, "room"));
        assert_eq!(vec!["alice", "bob"], ids(&b, "room"));

        // alice's second session, through b: nobody new.
        assert_eq!(Ok(None), b.presence_add("room", "sb2", "alice", json!({"name": "Alice 2"})));
        assert_eq!(vec![("room".to_owned(), "alice".to_owned())], events_a.joins());
        assert_eq!(vec![("room".to_owned(), "bob".to_owned())], events_b.joins());
        assert_eq!(2, a.presence_info("room", None).expect("info").total);

        // Her first session leaves: she is still there.
        assert_eq!(Ok(None), a.presence_remove("room", "sa1"));
        assert_eq!(vec!["alice", "bob"], ids(&a, "room"));

        // Her last session leaves, through b: one leave, reported by b.
        assert_eq!(Ok(Some(event(PRESENCE_LEAVE_TYPE, "alice", None))), b.presence_remove("room", "sb2"));
        assert_eq!(Vec::<(String, String)>::new(), events_a.leaves());
        assert_eq!(vec![("room".to_owned(), "alice".to_owned())], events_b.leaves());
        assert_eq!(vec!["bob"], ids(&a, "room"));
    }

    /// regression-for: broker/memory_test.go#TestMemory_expirePresence
    /// note: Deviation D-143: a broker that stops touching its sessions (shut down without removing them, as a node that is killed) has its members expire after the presence TTL (2 s); with two surviving brokers expiring the same Redis, each leave is reported once in all, and the members the survivors keep touching stay; not_observable on Go: AnyCable rejects --broker=redis.
    #[test]
    fn a_stopped_brokers_members_leave_once_with_two_survivors() {
        rb::rust_only();
        let scope = scope();
        let conf = config(2);
        let (gone, events_b, events_c) = (Events::new(), Events::new(), Events::new());
        let dead = broker(&scope, &conf, gone.clone());
        let b = broker(&scope, &conf, events_b.clone());
        let c = broker(&scope, &conf, events_c.clone());

        for (stream, sid, pid) in [("r1", "d1", "dora"), ("r2", "d1", "dora"), ("r1", "d2", "dan")] {
            dead.presence_add(stream, sid, pid, json!(pid)).expect("add");
        }
        b.presence_add("r1", "b1", "bob", json!("bob")).expect("add");
        c.presence_add("r2", "c1", "cleo", json!("cleo")).expect("add");
        // dan is also on c: his entry stays.
        c.presence_add("r1", "c2", "dan", json!("dan")).expect("add");
        dead.shutdown().expect("shutdown");

        let all_leaves = || {
            let mut l: Vec<(String, String)> = events_b.leaves().into_iter().chain(events_c.leaves()).collect();
            l.sort();
            l
        };
        let expected = vec![("r1".to_owned(), "dora".to_owned()), ("r2".to_owned(), "dora".to_owned())];
        touching_until(&b, &["b1"], "dora leaves both rooms", || {
            c.touch_presence("c1").expect("touch");
            c.touch_presence("c2").expect("touch");
            all_leaves().len() >= 2
        });
        // Every expired session is gone from Redis: nothing is left to report.
        let dead_sessions = || {
            ["r1", "r2"].iter().any(|s| {
                let key = format!("{}:{{s:{s}}}:psids", scope.prefix);
                ["d1", "d2"]
                    .iter()
                    .any(|sid| scope.command(&["HEXISTS", &key, sid]).ok().and_then(|r| r.as_int()) == Some(1))
            })
        };
        touching_until(&b, &["b1"], "the stopped broker's sessions are expired", || {
            c.touch_presence("c1").expect("touch");
            c.touch_presence("c2").expect("touch");
            !dead_sessions()
        });
        assert_eq!(expected, all_leaves(), "each leave once, in all");
        assert_eq!(vec!["bob", "dan"], ids(&b, "r1"));
        assert_eq!(vec!["cleo"], ids(&c, "r2"));
        assert!(gone.leaves().is_empty());
    }

    /// regression-for: broker/memory_test.go#TestMemory_Presence
    /// note: Deviation D-143: when the last member leaves, the stream's presence keys are gone (its announcement once acknowledged), and the expiry index forgets the stream at its next pass; every presence key has a TTL (2 x presence_ttl + 60 s), so nothing outlives the nodes that wrote it; the number of the stream's latest announcement (`pseq`) stays for an hour; not_observable on Go: AnyCable rejects --broker=redis.
    #[test]
    fn presence_keys_go_away_and_expire() {
        rb::rust_only();
        let scope = scope();
        let broker = broker(&scope, &config(2), Events::new());
        let keys = presence_keys(&scope, "chat/1");

        broker.presence_add("chat/1", "s1", "u1", json!({"a": 1})).expect("add");
        assert_eq!(4, exists(&scope, &keys[..4]));
        for key in keys[..4].iter().chain(&index_keys(&scope)) {
            let ttl = scope.command(&["PTTL", key]).expect("PTTL").as_int().expect("PTTL reply");
            assert!((60_000..=64_000).contains(&ttl), "{key}: PTTL {ttl}");
        }
        let due = format!("{}:{{presence}}:due", scope.prefix);
        assert!(scope.command(&["ZSCORE", &due, "chat/1"]).expect("ZSCORE").as_text().is_some(), "indexed");

        broker.presence_remove("chat/1", "s1").expect("remove");
        assert_eq!(0, exists(&scope, &keys[..4]));
        eventually("the leave's announcement is acknowledged", || exists(&scope, &keys[4..6]) == 0);
        // The announcement number outlives the stream's presence for an hour.
        let ttl = scope.command(&["PTTL", &keys[6]]).expect("PTTL").as_int().expect("PTTL reply");
        assert!((1..=3_600_000).contains(&ttl), "{}: PTTL {ttl}", keys[6]);
        eventually("the index forgets the stream", || {
            scope.command(&["ZSCORE", &due, "chat/1"]).ok().and_then(|r| r.as_text()).is_none()
        });
    }

    /// regression-for: broker/memory_test.go#TestMemory_expirePresence
    /// note: Deviation D-143: presence lost in Redis (here deleted; a failover can lose recent writes, a restart without persistence loses everything) comes back with the sessions' next touches: each session still connected is added again and its join reported again; not_observable on Go: AnyCable rejects --broker=redis.
    #[test]
    fn lost_presence_is_added_again_by_the_next_touch() {
        rb::rust_only();
        let scope = scope();
        let events = Events::new();
        let broker = broker(&scope, &config(2), events.clone());

        broker.presence_add("room", "s1", "u1", json!("one")).expect("add");
        broker.presence_add("room", "s2", "u2", json!("two")).expect("add");
        let mut del = vec!["DEL"];
        let keys = presence_keys(&scope, "room");
        del.extend(keys.iter().map(String::as_str));
        scope.command(&del).expect("DEL");
        assert_eq!(0, broker.presence_info("room", None).expect("info").total);

        touching_until(&broker, &["s1", "s2"], "both are added again", || ids(&broker, "room") == ["u1", "u2"]);
        let mut joins = events.joins();
        joins.sort();
        let room = |id: &str| ("room".to_owned(), id.to_owned());
        assert_eq!(vec![room("u1"), room("u1"), room("u2"), room("u2")], joins, "joined, then joined again");
        let records = broker.presence_info("room", None).expect("info").records;
        assert_eq!(Some(json!("one")), records.iter().find(|r| r.id == "u1").and_then(|r| r.info.clone()));
        assert!(events.leaves().is_empty());
    }

    /// regression-for: broker/memory_test.go#TestMemory_expirePresence
    /// note: Deviation D-143: a broker cut off from Redis (a proxy that stops forwarding) for longer than the presence TTL (2 s) cannot touch its session: another broker's expiry pass removes it and reports the leave; once Redis is reachable again, the session's next touch adds it back and its broker reports the join again; not_observable on Go: AnyCable rejects --broker=redis.
    #[test]
    fn after_an_outage_longer_than_the_ttl_a_session_leaves_and_joins_again() {
        rb::rust_only();
        let scope = scope();
        let proxy = cabby_testkit::fault_proxy::FaultProxy::start(services::redis().addr());
        let conf = config(2);
        let options = rb::RedisBrokerConfig { timeout: 1, ..rb::options(&scope) };
        let (events_a, events_b) = (Events::new(), Events::new());
        let cut_off = rb::try_new_broker_with_presenter(
            &scope.url_via(proxy.addr()),
            &conf,
            &options,
            None,
            Some(events_a.clone()),
            None,
        )
        .expect("broker");
        cut_off.start().expect("start");
        let b = broker(&scope, &conf, events_b.clone());

        cut_off.presence_add("room", "s1", "u1", json!("one")).expect("add");
        assert_eq!(vec!["u1"], ids(&b, "room"));
        proxy.freeze();
        touching_until(&cut_off, &["s1"], "the session expires while its broker is cut off", || {
            !events_b.leaves().is_empty()
        });
        assert_eq!(vec![("room".to_owned(), "u1".to_owned())], events_b.leaves());
        assert!(ids(&b, "room").is_empty());

        proxy.thaw();
        touching_until(&cut_off, &["s1"], "the session is added back", || ids(&b, "room") == ["u1"]);
        eventually("its broker reports the join again", || events_a.joins().len() == 2);
        assert_eq!(vec![("room".to_owned(), "u1".to_owned()); 2], events_a.joins());
        assert!(events_a.leaves().is_empty(), "the leave was reported by the other broker");
    }

    /// regression-for: broker/nats_test.go#TestNATSBroker_Sessions
    /// note: Deviation D-143: with Redis unreachable, presence calls fail with an error (counted in redis_broker_errors_total) and a touch returns at once; not_observable on Go: AnyCable rejects --broker=redis.
    #[test]
    fn an_unreachable_redis_fails_presence_calls() {
        rb::rust_only();
        let port = {
            let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
            listener.local_addr().expect("addr").port()
        };
        let metrics = rb::metrics();
        let options = rb::RedisBrokerConfig { key_prefix: "unreachable".into(), timeout: 1 };
        let url = format!("redis://127.0.0.1:{port}");
        let broker = rb::try_new_broker(&url, &Config::new(), &options, None, Some(metrics.clone())).expect("broker");

        let e = broker.presence_add("s", "sid", "pid", json!(1)).unwrap_err();
        assert!(e.message.starts_with("failed to add presence in Redis: stream=s, cause: "), "{e}");
        let e = broker.presence_info("s", None).unwrap_err();
        assert!(e.message.starts_with("failed to read presence from Redis: stream=s, cause: "), "{e}");
        let e = broker.presence_remove("s", "sid").unwrap_err();
        assert!(e.message.starts_with("failed to remove presence from Redis: stream=s, cause: "), "{e}");
        let touched = Instant::now();
        assert_eq!(Ok(()), broker.touch_presence("sid"));
        assert!(touched.elapsed() < Duration::from_millis(100), "a touch does not wait for Redis");
        assert_eq!(3, metrics.counter("redis_broker_errors_total").unwrap().value());
    }
}

/// Deviation D-143, the second round: what a stream's keys lost one by one,
/// every broker cut off at once, and a removal of presence never joined do.
mod presence_edges {
    use std::sync::Mutex;

    use cabby_core::broker::Presenter;
    use cabby_core::common::{PRESENCE_LEAVE_TYPE, PresenceEvent};
    use cabby_testkit::fault_proxy::FaultProxy;
    use serde_json::json;

    use super::*;

    #[derive(Default)]
    pub(super) struct Events(Mutex<Vec<(String, PresenceEvent)>>);

    impl Events {
        /// Forgets what was recorded so far (a test's own setup).
        pub(super) fn clear(&self) {
            self.0.lock().unwrap_or_else(|e| e.into_inner()).clear();
        }

        pub(super) fn all(&self) -> Vec<(String, String, String)> {
            let calls = self.0.lock().unwrap_or_else(|e| e.into_inner());
            calls.iter().map(|(s, e)| (e.kind.clone(), s.clone(), e.id.clone())).collect()
        }
        pub(super) fn leaves(&self) -> usize {
            self.all().iter().filter(|(k, ..)| k == PRESENCE_LEAVE_TYPE).count()
        }
    }

    impl Presenter for Events {
        fn handle_join(&self, stream: &str, msg: &PresenceEvent) {
            self.0.lock().unwrap_or_else(|e| e.into_inner()).push((stream.to_owned(), msg.clone()));
        }
        fn handle_leave(&self, stream: &str, msg: &PresenceEvent) {
            self.0.lock().unwrap_or_else(|e| e.into_inner()).push((stream.to_owned(), msg.clone()));
        }
    }

    fn config(ttl: i64) -> Config {
        let mut c = Config::new();
        c.presence_ttl = ttl;
        c
    }

    pub(super) fn through(scope: &RedisScope, proxy: &FaultProxy, ttl: i64, events: Arc<Events>) -> RedisBroker {
        let options = rb::RedisBrokerConfig { timeout: 1, ..rb::options(scope) };
        let url = scope.url_via(proxy.addr());
        let b =
            rb::try_new_broker_with_presenter(&url, &config(ttl), &options, None, Some(events), None).expect("broker");
        b.start().expect("start");
        b
    }

    pub(super) fn ids(b: &RedisBroker, stream: &str) -> Vec<String> {
        let mut ids: Vec<String> =
            b.presence_info(stream, None).expect("info").records.into_iter().map(|r| r.id).collect();
        ids.sort();
        ids
    }

    pub(super) fn touching(b: &RedisBroker, sids: &[&str], d: Duration) {
        let until = Instant::now() + d;
        while Instant::now() < until {
            for s in sids {
                let _ = b.touch_presence(s);
            }
            thread::sleep(Duration::from_millis(100));
        }
    }

    pub(super) fn key(scope: &RedisScope, stream: &str, k: &str) -> String {
        format!("{}:{{s:{stream}}}:{k}", scope.prefix)
    }

    /// regression-for: broker/memory_test.go#TestMemory_expirePresence
    /// note: Deviation D-143: one key of a stream's presence lost on its own (as an eviction would): the counts are rebuilt from the sessions (`prefs`), lost deadlines get one TTL (`pdl`), a lost info is written again at the session's next touch (`pinfo`), all without an announcement; when the session map itself (`psids`) is lost, a leave is recorded for every listed member and the sessions still touched join again (a join replaces the leave not yet delivered), so the announcements give the list again. not_observable on Go: AnyCable rejects --broker=redis.
    #[test]
    fn a_lost_key_is_repaired_without_a_wrong_leave() {
        rb::rust_only();
        let scope = scope();
        let proxy = FaultProxy::start(services::redis().addr());
        let events = Arc::new(Events::default());
        let b = through(&scope, &proxy, 3, events.clone());
        b.presence_add("room", "s1", "u1", json!("one")).expect("add");
        b.presence_add("room", "s2", "u1", json!("one")).expect("add");
        b.presence_add("room", "s3", "u2", json!("two")).expect("add");
        let sids = ["s1", "s2", "s3"];
        for k in ["prefs", "pdl", "pinfo"] {
            scope.command(&["DEL", &key(&scope, "room", k)]).expect("DEL");
            touching(&b, &sids, Duration::from_secs(5));
            assert_eq!(vec!["u1", "u2"], ids(&b, "room"), "after losing {k}");
            assert_eq!(2, events.all().len(), "no announcement after losing {k}: {:?}", events.all());
        }
        // The counts were rebuilt: u1 stays until its last session leaves.
        assert_eq!(Ok(None), b.presence_remove("room", "s1"));
        assert_eq!(vec!["u1", "u2"], ids(&b, "room"));
        b.presence_add("room", "s1", "u1", json!("one")).expect("add");

        scope.command(&["DEL", &key(&scope, "room", "psids")]).expect("DEL");
        let replayed = |events: &Events| {
            let mut m = std::collections::BTreeSet::new();
            for (kind, _, id) in events.all() {
                if kind == PRESENCE_LEAVE_TYPE {
                    m.remove(&id);
                } else {
                    m.insert(id);
                }
            }
            m.into_iter().collect::<Vec<_>>()
        };
        let deadline = Instant::now() + EXPIRY_DEADLINE;
        while ids(&b, "room") != ["u1", "u2"] || events.all().len() < 4 {
            assert!(Instant::now() < deadline, "{:?}", events.all());
            touching(&b, &sids, Duration::from_millis(200));
        }
        // A leave recorded for each listed member is replaced by its join
        // again, or delivered before it: either way the announcements give
        // the list.
        touching(&b, &sids, Duration::from_secs(5));
        assert_eq!(vec!["u1", "u2"], replayed(&events), "{:?}", events.all());
        assert_eq!(vec!["u1", "u2"], ids(&b, "room"));
    }

    /// regression-for: broker/memory_test.go#TestMemory_expirePresence
    /// note: Deviation D-143: when every broker is cut off from Redis for longer than the presence TTL (3 s) and Redis comes back, the first pass to claim sees that no pass ran for 2.5 s and expiry holds off for a TTL: the brokers' touches come first, and nobody is announced as leaving; a broker cut off alone still has its members expire (see `after_an_outage_longer_than_the_ttl_a_session_leaves_and_joins_again`). not_observable on Go: AnyCable rejects --broker=redis.
    #[test]
    fn every_broker_cut_off_longer_than_the_ttl_announces_no_leave() {
        rb::rust_only();
        let scope = scope();
        let proxies = [FaultProxy::start(services::redis().addr()), FaultProxy::start(services::redis().addr())];
        let events = Arc::new(Events::default());
        let a = through(&scope, &proxies[0], 3, events.clone());
        let b = through(&scope, &proxies[1], 3, events.clone());
        a.presence_add("room", "a1", "alice", json!("a")).expect("add");
        b.presence_add("room", "b1", "bob", json!("b")).expect("add");
        touching(&a, &["a1"], Duration::from_millis(500));
        for p in &proxies {
            p.freeze();
        }
        let until = Instant::now() + Duration::from_millis(4500);
        while Instant::now() < until {
            let _ = a.touch_presence("a1");
            let _ = b.touch_presence("b1");
            thread::sleep(Duration::from_millis(100));
        }
        for p in &proxies {
            p.thaw();
        }
        // The hold (a TTL) and a pass after it.
        let until = Instant::now() + Duration::from_secs(6);
        while Instant::now() < until {
            let _ = a.touch_presence("a1");
            let _ = b.touch_presence("b1");
            thread::sleep(Duration::from_millis(100));
        }
        assert_eq!(0, events.leaves(), "{:?}", events.all());
        assert_eq!(vec!["alice", "bob"], ids(&a, "room"));
    }

    /// Waits until the broker answers again (after a timeout it fails at
    /// once for a second).
    fn answering(b: &RedisBroker) {
        let deadline = Instant::now() + EXPIRY_DEADLINE;
        while b.presence_info("room", None).is_err() {
            assert!(Instant::now() < deadline, "the broker answers within {EXPIRY_DEADLINE:?}");
            thread::sleep(Duration::from_millis(100));
        }
    }

    /// regression-for: broker/memory_test.go#TestMemory_Presence
    /// note: Deviation D-157: a replace whose answer is lost (Redis ran it, the reply never came back) keeps the application's ID for the session on its broker, as Redis does: when Redis loses the session map, the session's next touch adds the application's ID back, not the client's, and a later application join with that ID is taken. not_observable on Go: Cabby only (the Redis broker's presence, D-143).
    #[test]
    fn a_replace_whose_answer_is_lost_keeps_the_applications_id() {
        rb::rust_only();
        let scope = scope();
        let proxy = FaultProxy::start(services::redis().addr());
        let b = through(&scope, &proxy, 3, Arc::new(Events::default()));
        b.presence_add("room", "s1", "client-id", json!("c")).expect("add");
        proxy.cut_after(b"app-id");
        assert!(b.presence_replace("room", "s1", "app-id", json!("a")).is_err(), "the answer is lost");
        answering(&b);
        assert_eq!(vec!["app-id"], ids(&b, "room"), "Redis ran the replace");

        scope.command(&["DEL", &key(&scope, "room", "psids")]).expect("DEL");
        touching(&b, &["s1"], Duration::from_secs(2));
        assert_eq!(vec!["app-id"], ids(&b, "room"), "the touch adds back the ID Redis had");
        assert_eq!(Ok(None), b.presence_add("room", "s1", "app-id", json!("a2")));
        assert_eq!(vec!["app-id"], ids(&b, "room"));
    }

    /// regression-for: broker/memory_test.go#TestMemory_Presence
    /// note: Deviation D-157: a replace that never reached Redis (its connection was cut before Redis got it) is made at a later touch of the session (the broker touches its sessions after a failed call): the client's ID leaves and the application's joins, announced in that order, and a later application join with that ID is taken. not_observable on Go: Cabby only (the Redis broker's presence, D-143).
    #[test]
    fn a_replace_that_never_reached_redis_is_made_by_a_later_touch() {
        rb::rust_only();
        let scope = scope();
        let proxy = FaultProxy::start(services::redis().addr());
        let events = Arc::new(Events::default());
        let b = through(&scope, &proxy, 3, events.clone());
        b.presence_add("room", "s1", "client-id", json!("c")).expect("add");
        events.clear();
        proxy.sever_on(b"app-id");
        assert!(b.presence_replace("room", "s1", "app-id", json!("a")).is_err(), "Redis did not answer");
        answering(&b);

        touching(&b, &["s1"], Duration::from_secs(2));
        assert_eq!(vec!["app-id"], ids(&b, "room"), "a touch makes the replace");
        let announced: Vec<(String, String)> = events.all().into_iter().map(|(kind, _, id)| (kind, id)).collect();
        assert_eq!(
            vec![("leave".to_owned(), "client-id".to_owned()), ("join".to_owned(), "app-id".to_owned())],
            announced
        );
        assert_eq!(Ok(None), b.presence_add("room", "s1", "app-id", json!("a2")));
        assert_eq!(vec!["app-id"], ids(&b, "room"));
    }

    /// regression-for: node/node_test.go#TestUnsubscribe
    /// note: Deviation D-143: removing presence a session never joined in that stream on its broker needs no round trip: it answers at once, here while Redis does not answer at all. not_observable on Go: AnyCable rejects --broker=redis.
    #[test]
    fn removing_presence_never_joined_needs_no_round_trip() {
        rb::rust_only();
        let scope = scope();
        let proxy = FaultProxy::start(services::redis().addr());
        let b = through(&scope, &proxy, 3, Arc::new(Events::default()));
        b.presence_add("room", "s1", "u1", json!(1)).expect("add");
        proxy.freeze();
        let started = Instant::now();
        assert_eq!("presence info not found", b.presence_remove("other", "s1").unwrap_err().message);
        assert_eq!("presence record not found", b.presence_remove("room", "s9").unwrap_err().message);
        assert!(started.elapsed() < Duration::from_millis(200), "{:?}", started.elapsed());
        proxy.thaw();
    }
}

/// Deviation D-143, the third round: a session restore that hits a Redis
/// error, the acknowledgements a broker holds when it shuts down, and the
/// numbers of the announcements.
mod presence_followups {
    use std::sync::Mutex;

    use cabby_core::broker::{DeliveredPresence, Presenter};
    use cabby_core::common::{PRESENCE_JOIN_TYPE, PRESENCE_LEAVE_TYPE, PresenceEvent};
    use cabby_testkit::fault_proxy::FaultProxy;
    use serde_json::json;

    use super::presence_edges::{Events, ids, key, through, touching};
    use super::*;

    pub(super) fn holds(scope: &RedisScope, stream: &str, sid: &str) -> bool {
        scope.command(&["HEXISTS", &key(scope, stream, "psids"), sid]).ok().and_then(|r| r.as_int()) == Some(1)
    }

    /// `old` joins as alice on one broker; a second broker, cut off from
    /// Redis, fails to restore it as `new` (Redis may run the call once the
    /// broker has given up), and reaches Redis again.
    fn failed_restore(scope: &RedisScope, events: &Arc<Events>) -> (RedisBroker, RedisBroker, FaultProxy) {
        let (pa, pb) = (FaultProxy::start(services::redis().addr()), FaultProxy::start(services::redis().addr()));
        let a = through(scope, &pa, 3, events.clone());
        let b = through(scope, &pb, 3, events.clone());
        a.presence_add("room", "old", "alice", json!("a")).expect("add");
        pb.freeze();
        let restored = b.restore_presence("old", "new", &["room".to_owned()]);
        pb.thaw();
        assert!(restored.is_err(), "the restore fails while its broker is cut off");
        eventually("the broker reaches Redis again", || b.presence_info("other", None).is_ok());
        (a, b, pa)
    }

    /// regression-for: node/broker_integration_test.go#TestIntegrationRestore_Memory/Restore_session_connection_and_channels_state
    /// note: Deviation D-143: a session restore whose Redis call fails (its broker cut off from Redis) is kept by that broker and done at the session's next touch: the presence moves to the restored session and the previous session's entry goes, and the member stays listed past the TTL (3 s) without a leave. Without the retry the restored session held nothing, the previous one expired, and its leave was announced. not_observable on Go: AnyCable rejects --broker=redis.
    #[test]
    fn a_restore_that_fails_is_done_at_the_next_touch() {
        rb::rust_only();
        let scope = scope();
        let events = Arc::new(Events::default());
        let (_a, b, _proxy) = failed_restore(&scope, &events);

        let deadline = Instant::now() + EXPIRY_DEADLINE;
        while holds(&scope, "room", "old") || !holds(&scope, "room", "new") {
            assert!(Instant::now() < deadline, "the restore is done at a touch: {:?}", events.all());
            touching(&b, &["new"], Duration::from_millis(100));
        }
        touching(&b, &["new"], Duration::from_secs(5));
        assert_eq!(vec!["alice"], ids(&b, "room"));
        assert!(holds(&scope, "room", "new"), "still held after the TTL");
        assert_eq!(0, events.leaves(), "{:?}", events.all());
        assert_eq!(
            Ok(Some(PRESENCE_LEAVE_TYPE.to_owned())),
            b.presence_remove("room", "new").map(|e| e.map(|e| e.kind))
        );
    }

    /// regression-for: node/node_test.go#TestPresence/leave_on_unsubscribe
    /// note: Deviation D-143: a session whose restore failed leaves before its next touch: its broker does the restore first, then the leave, so the leave is announced once and nobody is listed. Without it the leave answered `presence record not found` and the member stayed until the previous session expired. not_observable on Go: AnyCable rejects --broker=redis.
    #[test]
    fn a_leave_after_a_failed_restore_removes_the_member() {
        rb::rust_only();
        let scope = scope();
        let events = Arc::new(Events::default());
        let (_a, b, _proxy) = failed_restore(&scope, &events);

        let left = b.presence_remove("room", "new").expect("the leave");
        assert_eq!(Some(("alice".to_owned(), PRESENCE_LEAVE_TYPE.to_owned())), left.map(|e| (e.id, e.kind)));
        assert!(ids(&b, "room").is_empty());
        assert!(!holds(&scope, "room", "old") && !holds(&scope, "room", "new"));
        assert_eq!(1, events.leaves(), "{:?}", events.all());
    }

    /// regression-for: broker/memory_test.go#TestMemory_Presence
    /// note: Deviation D-143: a broker that shuts down right after its joins acknowledges their announcements first: none is left in Redis for another broker's expiry pass to deliver again after the lease. Without it the acknowledgements still queued were dropped. not_observable on Go: AnyCable rejects --broker=redis.
    #[test]
    fn queued_acknowledgements_are_sent_at_shutdown() {
        rb::rust_only();
        let scope = scope();
        let proxy = FaultProxy::start(services::redis().addr());
        let b = through(&scope, &proxy, 3, Arc::new(Events::default()));
        let streams: Vec<String> = (0..20).map(|i| format!("room{i}")).collect();
        for (i, stream) in streams.iter().enumerate() {
            b.presence_add(stream, &format!("s{i}"), "u", json!(i)).expect("add");
        }
        b.shutdown().expect("shutdown");
        let pending: Vec<&String> = streams
            .iter()
            .filter(|s| scope.command(&["EXISTS", &key(&scope, s, "pout")]).ok().and_then(|r| r.as_int()) == Some(1))
            .collect();
        assert!(pending.is_empty(), "announcements left to deliver again: {pending:?}");
    }

    /// Records the announcements brokers report, with their numbers (0 for
    /// an event without one); can make a proxy drop requests when a member
    /// is announced (before its broker acknowledges the announcement).
    #[derive(Default)]
    struct Numbered {
        seen: Mutex<Vec<(String, String, u64)>>,
        drop_on: Mutex<Option<(String, Arc<FaultProxy>)>>,
    }

    impl Numbered {
        fn of(&self, id: &str) -> Vec<(String, u64)> {
            let seen = self.seen.lock().unwrap_or_else(|e| e.into_inner());
            seen.iter().filter(|(_, i, _)| i == id).map(|(k, _, n)| (k.clone(), *n)).collect()
        }
    }

    impl Presenter for Numbered {
        fn handle_join(&self, stream: &str, msg: &PresenceEvent) {
            self.handle_announcement(stream, msg, 0);
        }
        fn handle_leave(&self, stream: &str, msg: &PresenceEvent) {
            self.handle_announcement(stream, msg, 0);
        }
        fn handle_announcement(&self, _stream: &str, msg: &PresenceEvent, seq: u64) {
            self.seen.lock().unwrap_or_else(|e| e.into_inner()).push((msg.kind.clone(), msg.id.clone(), seq));
            let mut drop_on = self.drop_on.lock().unwrap_or_else(|e| e.into_inner());
            if drop_on.as_ref().is_some_and(|(id, _)| *id == msg.id)
                && let Some((_, proxy)) = drop_on.take()
            {
                proxy.start_dropping();
            }
        }
    }

    /// regression-for: broker/memory_test.go#TestMemory_Presence
    /// note: Deviation D-143: every announcement is reported with a number that grows with each announcement of the stream (so with each of a member), whichever broker records it; an announcement delivered and not acknowledged (its broker's requests dropped right after it delivered it) is delivered again after the lease with the same number, which a node's memory of delivered announcements drops. not_observable on Go: AnyCable rejects --broker=redis.
    #[test]
    fn deviation_d143_announcements_are_numbered_and_a_copy_keeps_its_number() {
        rb::rust_only();
        let scope = scope();
        let presenter = Arc::new(Numbered::default());
        let options = rb::RedisBrokerConfig { timeout: 1, ..rb::options(&scope) };
        let mut config = Config::new();
        config.presence_ttl = 3;
        let pa = Arc::new(FaultProxy::start(services::redis().addr()));
        let pb = FaultProxy::start(services::redis().addr());
        let new = |proxy: &FaultProxy| {
            let url = scope.url_via(proxy.addr());
            let reporter: Arc<dyn Presenter> = presenter.clone();
            let b =
                rb::try_new_broker_with_presenter(&url, &config, &options, None, Some(reporter), None).expect("broker");
            b.start().expect("start");
            b
        };
        let (a, b) = (new(&pa), new(&pb));

        a.presence_add("room", "a1", "alice", json!(1)).expect("add");
        b.presence_add("room", "b1", "bob", json!(2)).expect("add");
        a.presence_remove("room", "a1").expect("remove");
        b.presence_add("room", "b2", "alice", json!(3)).expect("add");
        let alice = presenter.of("alice");
        let kinds: Vec<&str> = alice.iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(vec![PRESENCE_JOIN_TYPE, PRESENCE_LEAVE_TYPE, PRESENCE_JOIN_TYPE], kinds);
        let bob = presenter.of("bob")[0].1;
        let numbers = [alice[0].1, bob, alice[1].1, alice[2].1];
        assert!(numbers[0] > 0 && numbers.windows(2).all(|w| w[0] < w[1]), "{numbers:?}");

        *presenter.drop_on.lock().unwrap() = Some(("carol".to_owned(), pa.clone()));
        a.presence_add("room", "a2", "carol", json!(4)).expect("add");
        thread::sleep(Duration::from_millis(1500));
        pa.stop_dropping();
        let deadline = Instant::now() + EXPIRY_DEADLINE;
        while presenter.of("carol").len() < 2 {
            assert!(Instant::now() < deadline, "the join delivered again: {:?}", presenter.of("carol"));
            for (broker, sid) in [(&a, "a2"), (&b, "b1"), (&b, "b2")] {
                let _ = broker.touch_presence(sid);
            }
            thread::sleep(Duration::from_millis(100));
        }
        let carol = presenter.of("carol");
        assert_eq!(carol[0], carol[1], "the copy has the same number");
        let node = DeliveredPresence::default();
        assert_eq!(1, carol.iter().filter(|(_, n)| node.admit("room", "carol", *n)).count(), "a node delivers it once");
    }
}

/// Deviation D-143, a session restored on another server: the server that
/// held the previous session no longer brings it back with a late touch.
mod presence_moves {
    use cabby_core::common::{PRESENCE_JOIN_TYPE, PRESENCE_LEAVE_TYPE};
    use cabby_testkit::fault_proxy::FaultProxy;
    use serde_json::json;

    use super::presence_edges::{Events, ids, key, through};
    use super::presence_followups::holds;
    use super::*;

    /// How long a test leaves a broker's touch thread to send what it was given.
    const SENT: Duration = Duration::from_millis(400);

    /// Two brokers on their own proxies, `old` joined as alice on the first.
    fn alice_on_a(scope: &RedisScope, events: &Arc<Events>) -> (RedisBroker, RedisBroker, [FaultProxy; 2]) {
        let proxies = [FaultProxy::start(services::redis().addr()), FaultProxy::start(services::redis().addr())];
        let a = through(scope, &proxies[0], 3, events.clone());
        let b = through(scope, &proxies[1], 3, events.clone());
        a.presence_add("room", "old", "alice", json!("a")).expect("add");
        // Alice's own join is the setup's: the tests count what comes after it.
        services::wait_until("alice's join is announced", Duration::from_secs(5), || {
            (!events.all().is_empty()).then_some(())
        })
        .unwrap_or_else(|e| panic!("{e:#}"));
        events.clear();
        (a, b, proxies)
    }

    fn restore_on_b(scope: &RedisScope, b: &RedisBroker) {
        b.restore_presence("old", "new", &["room".to_owned()]).expect("restore");
        assert!(!holds(scope, "room", "old") && holds(scope, "room", "new"), "moved to the restored session");
    }

    fn count(events: &Events, kind: &str) -> usize {
        events.all().iter().filter(|(k, ..)| k == kind).count()
    }

    /// regression-for: node/broker_integration_test.go#TestIntegrationRestore_Memory/Restore_session_connection_and_channels_state
    /// note: Deviation D-143: the server that held a session touches its presence after another server restored it (the touch on disconnect races the restore): the previous session is not put back and no join is announced; that server no longer touches it, so when the restored session leaves, the leave is announced once and nobody comes back. Before, the touch found the session gone, took it for presence Redis lost and joined it again. not_observable on Go: AnyCable rejects --broker=redis.
    #[test]
    fn a_touch_after_a_restore_on_another_server_does_not_bring_the_previous_session_back() {
        rb::rust_only();
        let scope = scope();
        let events = Arc::new(Events::default());
        let (a, b, _proxies) = alice_on_a(&scope, &events);
        restore_on_b(&scope, &b);

        a.touch_presence("old").expect("touch");
        thread::sleep(SENT);
        assert!(!holds(&scope, "room", "old"), "the previous session was put back: {:?}", events.all());
        assert!(holds(&scope, "room", "new"));
        assert_eq!(0, count(&events, PRESENCE_JOIN_TYPE), "{:?}", events.all());
        assert_eq!(vec!["alice"], ids(&a, "room"));

        let left = b.presence_remove("room", "new").expect("leave").map(|e| e.kind);
        assert_eq!(Some(PRESENCE_LEAVE_TYPE.to_owned()), left);
        a.touch_presence("old").expect("touch");
        thread::sleep(SENT);
        assert!(ids(&a, "room").is_empty(), "{:?}", events.all());
        assert_eq!(0, count(&events, PRESENCE_JOIN_TYPE), "{:?}", events.all());
    }

    /// regression-for: node/broker_integration_test.go#TestIntegrationRestore_Memory/Restore_session_connection_and_channels_state
    /// note: Deviation D-143: a touch the server holding the session sent before the restore elsewhere, but which reaches Redis after it (held in the network), puts nothing back either. not_observable on Go: AnyCable rejects --broker=redis.
    #[test]
    fn a_touch_that_reaches_redis_after_a_restore_on_another_server_puts_nothing_back() {
        rb::rust_only();
        let scope = scope();
        let events = Arc::new(Events::default());
        let (a, b, proxies) = alice_on_a(&scope, &events);
        proxies[0].freeze();
        a.touch_presence("old").expect("touch");
        thread::sleep(Duration::from_millis(100));
        restore_on_b(&scope, &b);
        proxies[0].thaw();
        thread::sleep(SENT);

        assert!(!holds(&scope, "room", "old"), "the previous session was put back: {:?}", events.all());
        assert!(holds(&scope, "room", "new"));
        assert_eq!(0, count(&events, PRESENCE_JOIN_TYPE), "{:?}", events.all());
    }

    /// regression-for: node/broker_integration_test.go#TestIntegrationRestore_Memory/Restore_session_connection_and_channels_state
    /// note: Deviation D-143: a touch before the restore elsewhere changes nothing: the presence moves to the restored session, as before. not_observable on Go: AnyCable rejects --broker=redis.
    #[test]
    fn a_touch_before_a_restore_on_another_server_changes_nothing() {
        rb::rust_only();
        let scope = scope();
        let events = Arc::new(Events::default());
        let (a, b, _proxies) = alice_on_a(&scope, &events);
        a.touch_presence("old").expect("touch");
        thread::sleep(SENT);
        assert!(holds(&scope, "room", "old"));
        restore_on_b(&scope, &b);
        assert_eq!(vec!["alice"], ids(&b, "room"));
        assert!(events.all().is_empty(), "{:?}", events.all());
    }

    /// The keys of `stream`'s presence, in the order the presence scripts take them.
    fn presence_keys(scope: &RedisScope, stream: &str) -> Vec<String> {
        ["pinfo", "prefs", "psids", "pdl", "pout", "pdue", "pseq", "pmoved"].map(|k| key(scope, stream, k)).to_vec()
    }

    /// regression-for: node/broker_integration_test.go#TestIntegrationRestore_Memory/Restore_session_connection_and_channels_state
    /// note: Deviation D-143: the join a server sends to add back a session's presence it found missing at a touch, which reaches Redis after a restore on another server moved that presence, puts nothing back and announces nothing (the script answers that the session moved). Before, the join put the previous session back next to the restored one, until it expired. The race between the touch's answer and the join is narrow, so the test sends that join itself. not_observable on Go: AnyCable rejects --broker=redis.
    #[test]
    fn adding_back_a_session_that_a_restore_moved_does_nothing() {
        rb::rust_only();
        let scope = scope();
        let events = Arc::new(Events::default());
        let (a, b, _proxies) = alice_on_a(&scope, &events);
        restore_on_b(&scope, &b);

        let keys = presence_keys(&scope, "room");
        let mut eval = vec!["EVAL", cabby_server::broker::redis::JOIN_LUA, "8"];
        eval.extend(keys.iter().map(String::as_str));
        // session, ID, info, TTL, key lifetime, no socket, lease, no replace, an add-back
        eval.extend(["old", "alice", "\"a\"", "3000", "66000", "", "4000", "0", "1"]);
        let reply = scope.command(&eval).expect("EVAL");

        assert_eq!(Some(-2), reply.items().first().and_then(|r| r.as_int()), "{reply:?}");
        assert!(!holds(&scope, "room", "old") && holds(&scope, "room", "new"));
        assert_eq!(vec!["alice"], ids(&a, "room"));
        assert!(events.all().is_empty(), "{:?}", events.all());
    }

    /// regression-for: node/broker_integration_test.go#TestIntegrationRestore_Memory/Restore_session_connection_and_channels_state
    /// note: Deviation D-143: a session restored after it joined the stream under another ID: it keeps its own ID, and the previous session's ID, whose last session that was, leaves, announced once. Before, the previous ID stayed listed without a session, for as long as the stream had presence, and no leave was announced. not_observable on Go: AnyCable rejects --broker=redis.
    #[test]
    fn a_restore_onto_a_session_with_another_id_removes_the_previous_id() {
        rb::rust_only();
        let scope = scope();
        let events = Arc::new(Events::default());
        let (_a, b, _proxies) = alice_on_a(&scope, &events);
        b.presence_add("room", "new", "bob", json!("b")).expect("add");

        b.restore_presence("old", "new", &["room".to_owned()]).expect("restore");

        assert_eq!(vec!["bob"], ids(&b, "room"));
        assert!(!holds(&scope, "room", "old") && holds(&scope, "room", "new"));
        let alice = |events: &Events| events.all().into_iter().filter(|(_, _, id)| id == "alice").collect::<Vec<_>>();
        assert_eq!(vec![(PRESENCE_LEAVE_TYPE.to_owned(), "room".to_owned(), "alice".to_owned())], alice(&events));
        let left = b.presence_remove("room", "new").expect("leave").map(|e| (e.kind, e.id));
        assert_eq!(Some((PRESENCE_LEAVE_TYPE.to_owned(), "bob".to_owned())), left);
        assert!(ids(&b, "room").is_empty());
    }

    /// regression-for: broker/memory_test.go#TestMemory_expirePresence
    /// note: Deviation D-143: a presence moved back to the previous session (its restored session left before it was welcomed, and its server gave the presence back) no longer counts that session as moved: when Redis loses the previous session's entry, its touch adds it back. Before, it stayed recorded as moved for 2 x presence_ttl + 60 s, and its touches put nothing back. not_observable on Go: AnyCable rejects --broker=redis.
    #[test]
    fn presence_moved_back_to_the_previous_session_is_added_back_when_redis_loses_it() {
        rb::rust_only();
        let scope = scope();
        let events = Arc::new(Events::default());
        let (_a, b, _proxies) = alice_on_a(&scope, &events);
        restore_on_b(&scope, &b);
        b.restore_presence("new", "old", &["room".to_owned()]).expect("put back");
        assert!(holds(&scope, "room", "old") && !holds(&scope, "room", "new"));
        // Redis loses the session's entry (as an eviction of fields would).
        scope.command(&["HDEL", &key(&scope, "room", "psids"), "old"]).expect("HDEL");
        scope.command(&["ZREM", &key(&scope, "room", "pdl"), "old"]).expect("ZREM");

        b.touch_presence("old").expect("touch");
        thread::sleep(SENT);

        assert!(holds(&scope, "room", "old"), "presence Redis lost comes back: {:?}", events.all());
        assert_eq!(vec!["alice"], ids(&b, "room"));
    }

    /// regression-for: broker/memory_test.go#TestMemory_expirePresence
    /// note: Deviation D-143: a session whose presence Redis lost is still added back at its touch, while one that a restore on another server moved is not, on the same server and in the same batch. not_observable on Go: AnyCable rejects --broker=redis.
    #[test]
    fn presence_lost_in_redis_comes_back_and_presence_moved_elsewhere_does_not() {
        rb::rust_only();
        let scope = scope();
        let events = Arc::new(Events::default());
        let (a, b, _proxies) = alice_on_a(&scope, &events);
        a.presence_add("room", "lost", "bob", json!("b")).expect("add");
        restore_on_b(&scope, &b);
        // Redis loses bob's session entry (as an eviction of fields would).
        scope.command(&["HDEL", &key(&scope, "room", "psids"), "lost"]).expect("HDEL");
        scope.command(&["ZREM", &key(&scope, "room", "pdl"), "lost"]).expect("ZREM");

        a.touch_presence("old").expect("touch");
        a.touch_presence("lost").expect("touch");
        thread::sleep(SENT);

        assert!(holds(&scope, "room", "lost"), "presence Redis lost comes back: {:?}", events.all());
        assert!(!holds(&scope, "room", "old"), "presence moved elsewhere does not: {:?}", events.all());
        assert_eq!(vec!["alice", "bob"], ids(&a, "room"));
    }
}

/// regression-for: node/node_test.go#TestRestoreSessionAfterRemoteDisconnect
/// note: Deviation D-084: the Redis broker keeps the latest remote disconnect of each identifiers under `<prefix>:rev:<SHA-256 of the identifiers>`: two brokers on one Redis read what either writes, an earlier time written later leaves the later one, identifiers of 16 KiB are kept too, and of 8 writes at the same moment the latest stays; the key lasts the sessions TTL and 30 s. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d084_redis_keeps_the_later_remote_disconnect() {
    rb::rust_only();
    let scope = scope();
    let config = Config::new();
    let (a, b) = (started(&scope, &config), started(&scope, &config));
    revocations::keeps_the_later_time(&a, &b, "redis");
    revocations::keeps_the_later_time_at_the_same_moment(&a, &b, "redis", 8);

    let key = format!("{}:rev:{}", scope.prefix, revocation_key(&revocations::identifiers("redis", "x")));
    let ttl = scope.command(&["TTL", &key]).expect("TTL").as_int().expect("a TTL");
    assert!((320..=330).contains(&ttl), "the sessions TTL (300 s) and 30 s, got {ttl}");
}

/// regression-for: node/node_test.go#TestRestoreSessionAfterRemoteDisconnect
/// note: Deviation D-084: on a real three-node Redis Cluster, remote disconnects of identifiers whose keys fall on different masters are each written and read on their key's node, with the later time kept, also for 8 writes at the same moment. not_observable on Go: AnyCable rejects --broker=redis.
#[test]
fn deviation_d084_redis_keeps_remote_disconnects_on_a_redis_cluster() {
    rb::rust_only();
    let cluster = services::redis_cluster();
    let prefix = services::unique("d084cluster");
    let options = rb::RedisBrokerConfig { key_prefix: prefix.clone(), ..rb::RedisBrokerConfig::new() };
    let started = || {
        let broker = rb::try_new_broker(&cluster.url, &Config::new(), &options, None, None).expect("broker");
        broker.start().expect("start");
        broker
    };
    let (a, b) = (started(), started());
    for tag in ["one", "two", "three", "four"] {
        revocations::keeps_the_later_time(&a, &b, tag);
    }
    revocations::keeps_the_later_time_at_the_same_moment(&a, &b, "cluster", 8);
    cluster.delete_keys(&prefix);
}
