//! Deviation D-071: the Postgres broker (`--broker=postgres`), a Cabby
//! addition, through the memory and NATS broker cases (history by offset and
//! by time, limit, TTL, gaps, peak, sessions, shared epoch) plus its own
//! multi-node cases.
//!
//! Real PostgreSQL at `CABBY_TEST_POSTGRES_URL` (required); each test has its
//! own schema. TTLs are enforced on the database clock, which a test cannot
//! control, so the waits that let them elapse are real (the NATS tests'
//! durations); they wait for expiry, not for synchronization. AnyCable has no
//! Postgres broker, so the Go arm is not observable.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use cabby_core::broker::{Broadcaster, Broker, Config, revocation_key};
use cabby_core::common::{RemoteCommandMessage, StreamMessage, StreamMessageMetadata};
use cabby_core::logger::Logger;
use cabby_core::pubsub::{CatchUp, Handler};
use cabby_server::postgres::{Metrics, PostgresBroadcaster, PostgresBroker, PostgresConfig, PostgresSubscriber};
use cabby_testkit::jwt::unix_from_now;
use cabby_testkit::postgres::{PgScope, rust_only};
use cabby_testkit::reference::broker::{TestCacheable, new_config};
use cabby_testkit::{latest_message, revocations, session_take, session_touch};

/// Lets time pass on the database clock.
fn let_server_ttl_elapse(d: Duration) {
    thread::sleep(d);
}

#[derive(Default)]
struct Recorder(Mutex<Vec<StreamMessage>>);

impl Recorder {
    fn messages(&self) -> Vec<StreamMessage> {
        self.0.lock().unwrap().clone()
    }
}

impl Broadcaster for Recorder {
    fn broadcast(&self, msg: &StreamMessage) {
        self.0.lock().unwrap().push(msg.clone());
    }
    fn broadcast_command(&self, _msg: &RemoteCommandMessage) {}
    fn subscribe(&self, _stream: &str) {}
    fn unsubscribe(&self, _stream: &str) {}
}

fn scope() -> PgScope {
    rust_only();
    PgScope::new("broker")
}

fn broker(scope: &PgScope, config: &Config, rec: Option<Arc<Recorder>>) -> PostgresBroker {
    let rec = rec.map(|r| r as Arc<dyn Broadcaster>);
    let broker = PostgresBroker::new(rec, config, &scope.config(), Metrics::none()).expect("PostgresBroker::new");
    broker.start().expect("start");
    broker
}

fn msg(stream: &str, data: &str) -> StreamMessage {
    StreamMessage { stream: stream.into(), data: data.into(), ..Default::default() }
}

/// The epoch of `stream`, which has messages.
fn stream_epoch(broker: &PostgresBroker, stream: &str) -> String {
    broker.peak(stream).expect("peak").expect("a position").epoch
}

/// regression-for: broker/nats_test.go#TestNATSBroker_HistorySince_expiration
/// regression-for: broker/memory_test.go#TestMemory_Expire
/// note: Deviation D-071: the NATS/memory expiry case against the Postgres broker; entries older than history_ttl (database clock) are no longer returned.
#[test]
fn deviation_d071_postgres_history_since_expiration() {
    let scope = scope();
    let mut config = new_config();
    config.history_ttl = 1;
    let broker = broker(&scope, &config, None);

    let start = unix_from_now(-10);

    broker.handle_broadcast(&msg("test", "a")).unwrap();
    broker.handle_broadcast(&msg("test", "b")).unwrap();

    // Stream must be expired after 1 second
    let_server_ttl_elapse(Duration::from_secs(2));

    broker.handle_broadcast(&msg("test", "c")).unwrap();
    broker.handle_broadcast(&msg("test", "d")).unwrap();

    let history = broker.history_since("test", start).expect("history").unwrap_or_default();
    assert_eq!(2, history.len(), "{history:?}");
    assert_eq!((3, "c"), (history[0].offset, history[0].data.as_str()));
    assert_eq!((4, "d"), (history[1].offset, history[1].data.as_str()));

    let_server_ttl_elapse(Duration::from_secs(3));

    let history = broker.history_since("test", start).expect("history");
    assert!(history.unwrap_or_default().is_empty());

    // Pruning only reclaims space: the answers stay the same.
    broker.prune().expect("prune");
    let history = broker.history_since("test", start).expect("history");
    assert!(history.unwrap_or_default().is_empty());
}

/// regression-for: broker/nats_test.go#TestNATSBroker_HistorySince_with_limit
/// regression-for: broker/memory_test.go#TestMemory_Limit
#[test]
fn deviation_d071_postgres_history_since_with_limit() {
    let scope = scope();
    let mut config = new_config();
    config.history_limit = 2;
    let broker = broker(&scope, &config, None);

    let start = unix_from_now(-10);
    for data in ["a", "b", "c"] {
        broker.handle_broadcast(&msg("test", data)).unwrap();
    }

    let history = broker.history_since("test", start).expect("history").unwrap_or_default();
    assert_eq!(2, history.len(), "{history:?}");
    assert_eq!((3, "c"), (history[1].offset, history[1].data.as_str()));

    assert_eq!(None, broker.history_since("unknown", start).expect("history"), "no stream: nothing");
}

mod test_postgres_broker_history_from {
    use super::*;

    struct Fixture {
        broker: PostgresBroker,
        epoch: String,
        _scope: PgScope,
    }

    fn fixture() -> Fixture {
        let scope = scope();
        let broker = broker(&scope, &new_config(), None);
        for data in ["y", "z", "a", "b", "c", "d", "e"] {
            broker.handle_broadcast(&msg("test", data)).unwrap();
        }
        Fixture { epoch: stream_epoch(&broker, "test"), broker, _scope: scope }
    }

    /// regression-for: broker/nats_test.go#TestNATSBroker_HistoryFrom/With_current_epoch
    /// regression-for: broker/memory_test.go#TestMemory_FromOffset/With_current_epoch
    #[test]
    fn with_current_epoch() {
        let f = fixture();
        let history = f.broker.history_from("test", &f.epoch, 4).expect("history");
        assert_eq!(3, history.len(), "{history:?}");
        assert_eq!((5, "c"), (history[0].offset, history[0].data.as_str()));
        assert_eq!((6, "d"), (history[1].offset, history[1].data.as_str()));
        assert_eq!((7, "e"), (history[2].offset, history[2].data.as_str()));
        assert!(history.iter().all(|m| m.epoch == f.epoch && m.stream == "test"));
    }

    /// regression-for: broker/nats_test.go#TestNATSBroker_HistoryFrom/When_no_new_messages
    #[test]
    fn when_no_new_messages() {
        let f = fixture();
        let history = f.broker.history_from("test", &f.epoch, 7).expect("history");
        assert_eq!(0, history.len());
    }

    /// regression-for: broker/nats_test.go#TestNATSBroker_HistoryFrom/When_no_stream
    #[test]
    fn when_no_stream() {
        let f = fixture();
        let history = f.broker.history_from("unknown", &f.epoch, 4);
        assert_eq!("stream not found", history.unwrap_err().message);
    }

    /// regression-for: broker/nats_test.go#TestNATSBroker_HistoryFrom/With_unknown_epoch
    /// regression-for: broker/memory_test.go#TestMemory_FromOffset/With_unknown_epoch
    #[test]
    fn with_unknown_epoch() {
        let f = fixture();
        let err = f.broker.history_from("test", "unknown", 4).unwrap_err();
        assert_eq!(format!("unknown epoch: unknown, current: {}", f.epoch), err.message);
    }

    /// regression-for: broker/memory_test.go#TestMemstream_filterByOffset
    /// note: Deviation D-071: an offset past the latest one is an error, with the memory broker's text.
    #[test]
    fn with_an_offset_past_the_latest() {
        let f = fixture();
        let err = f.broker.history_from("test", &f.epoch, 10).unwrap_err();
        assert_eq!("requested offset couldn't be found: 10, latest: 7", err.message);
    }
}

/// regression-for: broker/memory_test.go#TestMemstream_filterByOffset
/// note: Deviation D-071: gaps and expiry match the memory broker: an offset older than the oldest retained one (history_limit) is an error naming the lowest offset, and a stream whose entries expired (history_ttl) is empty while it still exists.
#[test]
fn deviation_d071_postgres_history_from_reports_gaps_and_expiry() {
    let scope = scope();
    let mut config = new_config();
    config.history_limit = 3;
    config.history_ttl = 1;
    let broker = broker(&scope, &config, None);
    for data in ["1", "2", "3", "4", "5"] {
        broker.handle_broadcast(&msg("gap", data)).unwrap();
    }
    let epoch = stream_epoch(&broker, "gap");

    let err = broker.history_from("gap", &epoch, 1).unwrap_err();
    assert_eq!("requested offset couldn't be found: 1, lowest: 3", err.message);
    let err = broker.history_from("gap", &epoch, 2).unwrap_err();
    assert_eq!("requested offset couldn't be found: 2, lowest: 3", err.message, "offset 2 < lowest 3, as memory");
    let history = broker.history_from("gap", &epoch, 3).expect("history");
    assert_eq!(vec![4, 5], history.iter().map(|m| m.offset).collect::<Vec<_>>());

    let_server_ttl_elapse(Duration::from_secs(2));
    let err = broker.history_from("gap", &epoch, 3).unwrap_err();
    assert_eq!("stream is empty", err.message);
    assert_eq!(None, broker.peak("gap").expect("peak"), "no retained entries: no position, as memory");

    // The stream keeps its offsets while it exists (10 x history_ttl).
    broker.handle_broadcast(&msg("gap", "6")).unwrap();
    assert_eq!(Some(6), broker.peak("gap").expect("peak").map(|m| m.offset));
}

/// regression-for: broker/memory_test.go#TestMemory_Peak
#[test]
fn deviation_d071_postgres_peak_reports_latest_position() {
    let scope = scope();
    let broker = broker(&scope, &new_config(), None);

    assert_eq!(None, broker.peak("test").expect("peak"));

    broker.handle_broadcast(&msg("test", "a")).unwrap();
    broker.handle_broadcast(&msg("test", "b")).unwrap();

    let peak = broker.peak("test").expect("peak").expect("position");
    assert_eq!(2, peak.offset);
    assert_eq!(6, peak.epoch.len(), "the stream's own epoch: {}", peak.epoch);
    assert_eq!(vec!["b"], datas(&broker.history_from("test", &peak.epoch, 1).expect("history")));

    assert_eq!(None, broker.peak("unknown").expect("peak"));
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Sessions
/// regression-for: broker/memory_test.go#TestMemory_RestoreSession
/// note: Deviation D-071: sessions are shared by every node and expire after sessions_ttl on the database clock (3 s here, expiry observed by polling); touch extends them.
#[test]
fn deviation_d071_postgres_sessions() {
    let scope = scope();
    let mut config = new_config();
    config.sessions_ttl = 3;

    let broker = broker(&scope, &config, None);
    broker.commit_session("test123", &TestCacheable("cache-me".into())).expect("commit");

    let another_broker = self::broker(&scope, &config, None);
    let restored = another_broker.restore_session("test123").expect("restore");
    assert_eq!(Some(b"cache-me".to_vec()), restored, "Expected to restore session data");

    // Expiry, observed by polling (the database clock decides).
    wait_until_restored_is_none(&broker, "test123");

    broker.commit_session("test345", &TestCacheable("cache-me-again".into())).expect("commit");
    assert_eq!(Some(b"cache-me-again".to_vec()), another_broker.restore_session("test345").expect("restore"));

    // Touched 1 s in: it expires 3 s after the touch, so 1 s after its original
    // expiry it is still there.
    let_server_ttl_elapse(Duration::from_secs(1));
    broker.touch_session("test345").expect("touch");
    let_server_ttl_elapse(Duration::from_secs(2));
    assert_eq!(
        Some(b"cache-me-again".to_vec()),
        another_broker.restore_session("test345").expect("restore"),
        "the touch extended it"
    );
    wait_until_restored_is_none(&another_broker, "test345");

    // Touching an expired or unknown session is not an error and revives nothing.
    broker.touch_session("test345").expect("touch");
    broker.touch_session("missing").expect("touch");
    assert_eq!(None, another_broker.restore_session("test345").expect("restore"));

    // Deletion (as in AnyCable 1.6.23's NATS broker): gone for every node.
    broker.commit_session("test567", &TestCacheable("delete-me".into())).expect("commit");
    broker.delete_session("test567").expect("delete");
    broker.delete_session("missing").expect("delete");
    assert_eq!(None, another_broker.restore_session("test567").expect("restore"));
}

/// regression-for: broker/nats_test.go#TestNATSBroker_HistorySince_expiration
/// note: Deviation D-252: `Broker::latest_message` on a real PostgreSQL: a node that has not subscribed to a stream reads its newest stored message with its position, not a transient one, and none once it is older than `history_ttl` (2 s here). Cabby only (D-071).
#[test]
fn deviation_d252_postgres_latest_message() {
    let scope = scope();
    let config = Config { history_ttl: 2, ..new_config() };
    let (a, b) = (broker(&scope, &new_config(), None), broker(&scope, &new_config(), None));
    latest_message::newest_without_a_subscription(&a, &b, "latest");
    latest_message::gone_once_expired(&broker(&scope, &config, None), "expiring", Duration::from_secs(2));
}

/// regression-for: broker/memory_test.go#TestMemory_RestoreSession
/// note: A session's state is taken once for a restore: two nodes on one database, the take returns the state and removes it (no node restores or takes it again), a take the caller refuses leaves it as it was, and of 8 takes at the same moment exactly one gets it. Cabby only (session restore is single use).
#[test]
fn postgres_a_session_state_is_taken_once() {
    let scope = scope();
    let config = new_config();
    let (a, b) = (broker(&scope, &config, None), broker(&scope, &config, None));
    session_take::taken_once(&a, &b, "take");
    session_take::taken_once_at_the_same_moment(&a, &b, "take", 8);
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Sessions
/// note: Deviation D-071: a batch of session touches (a server's keepalive touches) extends every entry it names, on the database clock (4 s TTL here); a session without an entry, first in the batch, is skipped and not created. Cabby only (`Broker::touch_sessions`).
#[test]
fn postgres_a_batch_of_touches_touches_every_session() {
    let scope = scope();
    let mut config = new_config();
    config.sessions_ttl = 4;
    let broker = broker(&scope, &config, None);
    let answer = session_touch::a_batch_touches_every_entry(&broker, Duration::from_secs(4), "touch");
    assert_eq!(Ok(()), answer, "a session without an entry is not a failure");
}

/// Polls until `sid` no longer restores (at most 10 s).
fn wait_until_restored_is_none(broker: &PostgresBroker, sid: &str) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while broker.restore_session(sid).expect("restore").is_some() {
        assert!(std::time::Instant::now() < deadline, "{sid} did not expire");
        thread::sleep(Duration::from_millis(100));
    }
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Epoch
/// note: Deviation D-071: nodes starting at the same time agree on one epoch (inserted once into <prefix>meta).
#[test]
fn deviation_d071_postgres_nodes_share_the_epoch() {
    let scope = scope();
    scope.migrate();
    let config = new_config();
    let pg = scope.config();
    let brokers: Vec<PostgresBroker> = thread::scope(|s| {
        let handles: Vec<_> = (0..4)
            .map(|_| {
                s.spawn(|| {
                    let b = PostgresBroker::new(None, &config, &pg, Metrics::none()).expect("new");
                    b.start().expect("start");
                    b
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    let epochs: BTreeSet<String> = brokers.iter().map(PostgresBroker::epoch).collect();
    assert_eq!(1, epochs.len(), "{epochs:?}");
    assert_eq!(4, brokers[0].epoch().len());
    assert_eq!(
        scope.scalar(&format!("SELECT value FROM {} WHERE key = 'epoch'", scope.table("meta"))),
        epochs.into_iter().next()
    );
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Epoch
/// note: Deviation D-071: when the meta and history tables are emptied (as PostgreSQL does to UNLOGGED tables after a crash), the next write or read creates a new shared epoch and the stream starts again at offset 1 in a new epoch of its own; old offsets are then reported as an unknown epoch and the other node picks the new shared epoch up.
#[test]
fn deviation_d071_postgres_epoch_rotates_when_tables_are_emptied() {
    let scope = scope();
    let rec = Arc::new(Recorder::default());
    let broker = broker(&scope, &new_config(), Some(rec.clone()));
    let other = self::broker(&scope, &new_config(), None);
    broker.handle_broadcast(&msg("s", "before")).unwrap();
    let old = broker.epoch();
    let before = rec.messages().pop().unwrap();

    scope.execute(&format!(
        "TRUNCATE {}, {}, {}, {}",
        scope.table("meta"),
        scope.table("streams"),
        scope.table("history"),
        scope.table("sessions")
    ));

    broker.handle_broadcast(&msg("s", "after")).unwrap();
    let new = broker.epoch();
    assert_ne!(old, new, "a new epoch");
    let after = rec.messages().pop().unwrap();
    assert_eq!(1, after.offset, "offsets restart");
    assert_ne!(before.epoch, after.epoch, "in a new epoch");

    let err = other.history_from("s", &before.epoch, 1).unwrap_err();
    assert_eq!(format!("unknown epoch: {}, current: {}", before.epoch, after.epoch), err.message);
    assert_eq!(new, other.refresh_epoch().unwrap());
}

/// regression-for: broker/nats_test.go#TestNATSBroker_HistoryFrom/With_current_epoch
/// note: Deviation D-071: two nodes broadcasting to one stream concurrently get distinct, gap-free offsets, and every broadcast is fanned out with its offset and the stream's epoch.
#[test]
fn deviation_d071_postgres_offsets_are_monotonic_across_nodes() {
    let scope = scope();
    let (r1, r2) = (Arc::new(Recorder::default()), Arc::new(Recorder::default()));
    let b1 = broker(&scope, &new_config(), Some(r1.clone()));
    let b2 = broker(&scope, &new_config(), Some(r2.clone()));

    thread::scope(|s| {
        for (b, tag) in [(&b1, "x"), (&b2, "y")] {
            s.spawn(move || {
                for i in 0..50 {
                    b.handle_broadcast(&msg("shared", &format!("{tag}{i}"))).unwrap();
                }
            });
        }
    });

    let mut offsets: Vec<u64> = r1.messages().iter().chain(r2.messages().iter()).map(|m| m.offset).collect();
    offsets.sort_unstable();
    assert_eq!((1..=100).collect::<Vec<u64>>(), offsets);
    let epoch = stream_epoch(&b1, "shared");
    for (r, tag) in [(&r1, "x"), (&r2, "y")] {
        let mine: Vec<u64> = r.messages().iter().filter(|m| m.data.starts_with(tag)).map(|m| m.offset).collect();
        assert!(mine.windows(2).all(|w| w[0] < w[1]), "a node's offsets increase: {mine:?}");
        assert!(r.messages().iter().all(|m| m.epoch == epoch));
    }
    let history = b2.history_from("shared", &epoch, 0).unwrap_err();
    assert_eq!("requested offset couldn't be found: 0, lowest: 1", history.message, "as memory");
    assert_eq!(99, b2.history_from("shared", &epoch, 1).unwrap().len());
}

/// regression-for: broker/nats_test.go#TestNATSBroker_HistoryFrom/With_current_epoch
/// note: Deviation D-071: transient messages are fanned out without an offset and not stored; presence is not supported (as with the NATS broker).
#[test]
fn deviation_d071_postgres_transient_messages_and_presence() {
    let scope = scope();
    let rec = Arc::new(Recorder::default());
    let broker = broker(&scope, &new_config(), Some(rec.clone()));
    let transient = StreamMessage {
        meta: Some(StreamMessageMetadata { transient: true, ..Default::default() }),
        ..msg("t", "typing")
    };
    broker.handle_broadcast(&transient).unwrap();
    assert_eq!(0, rec.messages()[0].offset);
    assert_eq!(None, broker.peak("t").unwrap());

    assert!(!broker.supports_presence());
    assert_eq!("presence not supported", broker.presence_info("t", None).unwrap_err().message);
    assert_eq!(
        "presence not supported",
        broker.presence_replace("t", "s", "u", serde_json::Value::Null).unwrap_err().message
    );
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Sessions
/// note: Deviation D-071: database errors are broker errors (as NATS transport errors): restoring a session from an unreachable server fails with a decorated error that carries no credentials, and nothing panics.
#[test]
fn deviation_d071_postgres_database_errors_are_broker_errors() {
    rust_only();
    // Reserved, so nothing listens there during the test.
    let port = cabby_testkit::ports::reserve();
    let mut pg = cabby_server::postgres::PostgresConfig::new();
    pg.url = format!("postgres://cabby:s3cret@127.0.0.1:{port}/cabby?sslmode=disable");
    let rec = Arc::new(Recorder::default());
    let broker = PostgresBroker::new(Some(rec.clone() as Arc<dyn Broadcaster>), &new_config(), &pg, Metrics::none())
        .expect("new");

    let start = broker.start().unwrap_err().message;
    assert!(start.starts_with("failed to start Postgres broker, cause: "), "{start}");
    let restore = broker.restore_session("sid").unwrap_err().message;
    assert!(restore.starts_with("failed to restore session from Postgres, cause: "), "{restore}");
    let write = broker.handle_broadcast(&msg("s", "x")).unwrap_err().message;
    assert!(write.starts_with("failed to add message to Postgres history: stream=s, cause: "), "{write}");
    assert!(rec.messages().is_empty(), "a failed write is not fanned out");
    for e in [start, restore, write] {
        assert!(!e.contains("s3cret"), "{e}");
    }
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Sessions
/// note: Deviation D-071: with --postgres_auto_migrate=false, a missing table stops the start with a message naming it.
#[test]
fn deviation_d071_postgres_missing_tables_fail_the_start_without_auto_migrate() {
    let scope = scope();
    let mut pg = scope.config();
    pg.auto_migrate = false;
    let broker = PostgresBroker::new(None, &new_config(), &pg, Metrics::none()).expect("new");
    let err = broker.start().unwrap_err();
    assert!(err.message.contains(&format!("table {}.cabby_meta is missing", scope.schema)), "{}", err.message);

    scope.migrate();
    broker.start().expect("start once the tables exist");
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Epoch
/// note: Deviation D-071: two nodes that find the epoch row missing at the same moment both create-or-read it in one statement and agree on the result (repeated many times).
#[test]
fn deviation_d071_postgres_concurrent_epoch_creation_agrees() {
    let scope = scope();
    let a = broker(&scope, &new_config(), None);
    let b = self::broker(&scope, &new_config(), None);
    let delete = format!("DELETE FROM {} WHERE key = 'epoch'", scope.table("meta"));
    for i in 0..50 {
        scope.execute(&delete);
        let barrier = std::sync::Barrier::new(2);
        let (ea, eb) = thread::scope(|s| {
            let ha = s.spawn(|| {
                barrier.wait();
                a.refresh_epoch()
            });
            let hb = s.spawn(|| {
                barrier.wait();
                b.refresh_epoch()
            });
            (ha.join().unwrap(), hb.join().unwrap())
        });
        let (ea, eb) =
            (ea.unwrap_or_else(|e| panic!("round {i}: {e}")), eb.unwrap_or_else(|e| panic!("round {i}: {e}")));
        assert_eq!(ea, eb, "round {i}");
    }
}

/// A server that accepts connections and never answers (a black-holed
/// database); returns its port.
fn black_hole() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    thread::spawn(move || {
        let mut held = Vec::new();
        for s in listener.incoming().flatten() {
            held.push(s);
        }
    });
    port
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Sessions
/// note: Deviation D-071: with a database that accepts connections but never answers, 8 concurrent calls all fail within one 10 s deadline (connect included, not one deadline per queued caller), and calls right after a failed connect fail fast.
#[test]
fn deviation_d071_postgres_calls_to_an_unresponsive_database_are_bounded() {
    rust_only();
    let mut pg = cabby_server::postgres::PostgresConfig::new();
    pg.url = format!("postgres://cabby:x@127.0.0.1:{}/cabby?sslmode=disable", black_hole());
    let broker = PostgresBroker::new(None, &new_config(), &pg, Metrics::none()).expect("new");

    let started = std::time::Instant::now();
    let errors: Vec<String> = thread::scope(|s| {
        let handles: Vec<_> = (0..8)
            .map(|i| {
                s.spawn({
                    let broker = &broker;
                    move || broker.restore_session(&format!("sid{i}")).unwrap_err().message
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    let took = started.elapsed();
    assert!(took < Duration::from_secs(13), "8 concurrent calls took {took:?}: {errors:?}");
    assert!(errors.iter().all(|e| e.starts_with("failed to restore session from Postgres, cause: ")), "{errors:?}");

    let started = std::time::Instant::now();
    let err = broker.restore_session("again").unwrap_err().message;
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "no fail-fast after a failed connect: {:?} {err}",
        started.elapsed()
    );
}

/// regression-for: broker/memory_test.go#TestMemory_Expire
/// note: Deviation D-071: pruning deletes in batches of 10000 rows, each in its own transaction with a server-side statement timeout, so a large backlog of expired history, streams and sessions is cleared instead of timing out as a whole.
#[test]
fn deviation_d071_postgres_pruning_clears_a_large_backlog_in_batches() {
    let scope = scope();
    let mut config = new_config();
    config.history_ttl = 1;
    let broker = broker(&scope, &config, None);
    scope.execute(&format!(
        "INSERT INTO {streams} (stream, max_seq, deadline_sec, last_ts_sec) SELECT 'old' || i, 1, 0, 0 FROM generate_series(1, 12000) i; \
         INSERT INTO {history} (stream, seq, ts_sec, data) SELECT 'bulk', i, 0, 'x' FROM generate_series(1, 25000) i; \
         INSERT INTO {sessions} (sid, data, expires_at_ms) SELECT 's' || i, '\\x00', 0 FROM generate_series(1, 25000) i;",
        streams = scope.table("streams"),
        history = scope.table("history"),
        sessions = scope.table("sessions"),
    ));
    assert!(broker.prune().expect("prune"), "this node held the pruning lock");
    for table in ["streams", "history", "sessions"] {
        assert_eq!(
            Some("0".to_owned()),
            scope.scalar(&format!("SELECT count(*) FROM {}", scope.table(table))),
            "{table}"
        );
    }
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Sessions
/// note: Deviation D-071: when the server refuses new connections (here a role at its CONNECTION LIMIT) but one pool connection is open, calls keep succeeding on it; only a pool with no open connection fails fast.
#[test]
fn deviation_d071_postgres_a_slot_that_cannot_connect_does_not_fail_the_pool() {
    let scope = scope();
    scope.migrate();
    let mut pg = scope.config();
    pg.url = scope.role_url(&[]);
    pg.auto_migrate = false;
    let role = format!("r_{}", scope.channel);
    let broker = PostgresBroker::new(None, &new_config(), &pg, Metrics::none()).expect("new");
    broker.start().expect("start");
    broker.commit_session("sid", &TestCacheable("kept".into())).expect("commit");
    // The broker's other connections are gone; no new one is allowed.
    scope.execute(&format!(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = '{role}' AND application_name NOT LIKE 'cabby broker c%'; \
         ALTER ROLE \"{role}\" CONNECTION LIMIT 1;"
    ));

    let mut failures = Vec::new();
    for _ in 0..40 {
        if let Err(e) = broker.restore_session("sid") {
            failures.push(e.message);
        }
        thread::sleep(Duration::from_millis(50));
    }
    assert!(failures.is_empty(), "{} of 40 calls failed: {:?}", failures.len(), failures.first());
}

/// regression-for: broker/memory_test.go#TestMemory_Expire
/// note: Deviation D-071: a stream that is written (its deadline extended) while pruning is about to delete it as expired is kept: the delete checks the deadline again on the row it locks.
#[test]
fn deviation_d071_postgres_pruning_keeps_a_stream_written_meanwhile() {
    let scope = scope();
    let broker = broker(&scope, &new_config(), None);
    let streams = scope.table("streams");
    scope.execute(&format!(
        "INSERT INTO {streams} (stream, max_seq, deadline_sec, last_ts_sec) VALUES ('live', 1, 0, 0)"
    ));

    // A broadcast in progress on another node: it holds the row while extending the deadline.
    let writer = scope.other_session();
    writer.execute(&format!(
        "BEGIN; UPDATE {streams} SET max_seq = max_seq + 1, deadline_sec = EXTRACT(EPOCH FROM now())::bigint + 3000 WHERE stream = 'live';"
    ));
    thread::scope(|s| {
        let pruning = s.spawn(|| broker.prune());
        let app = format!("cabby broker-maintenance {}", scope.channel);
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while scope.scalar(&format!(
            "SELECT count(*) FROM pg_stat_activity WHERE application_name = '{app}' AND wait_event_type = 'Lock'"
        )) != Some("1".to_owned())
        {
            assert!(std::time::Instant::now() < deadline, "pruning did not reach the locked row");
            thread::sleep(Duration::from_millis(20));
        }
        writer.execute("COMMIT;");
        assert!(pruning.join().unwrap().expect("prune"));
    });
    assert_eq!(
        Some("2".to_owned()),
        scope.scalar(&format!("SELECT max_seq FROM {streams} WHERE stream = 'live'")),
        "the stream written meanwhile is kept"
    );
}

/// An adapter starting on its own thread.
struct Starting(std::sync::mpsc::Receiver<(Result<(), String>, Duration)>);

impl Starting {
    fn new(start: impl FnOnce() -> Result<(), String> + Send + 'static) -> Self {
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let started = std::time::Instant::now();
        thread::spawn(move || {
            let result = start();
            let _ = tx.send((result, started.elapsed()));
        });
        Self(rx)
    }

    fn broker(config: PostgresConfig) -> Self {
        Self::broker_waiting(config, None)
    }

    /// [`Starting::broker`] whose start waits `migration` for another node's
    /// migration and `lock` for any other lock (`with_start_lock_waits`).
    fn broker_waiting(config: PostgresConfig, waits: Option<(Duration, Duration)>) -> Self {
        Self::new(move || {
            PostgresBroker::new(None, &new_config(), &config, Metrics::none())
                .map(|b| match waits {
                    Some((migration, lock)) => b.with_start_lock_waits(migration, lock),
                    None => b,
                })
                .and_then(|b| b.start())
                .map_err(|e| e.message)
        })
    }

    /// The outcome and the time it took.
    fn wait(self, within: Duration) -> (Result<(), String>, Duration) {
        self.0.recv_timeout(within).expect("the start hangs")
    }
}

/// Waits until a migration in this scope's schema waits for a lock.
fn wait_migration_blocked(scope: &PgScope) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while scope.scalar(&format!(
        "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'cabby migrate' AND wait_event_type = 'Lock' AND query LIKE '%{}%'",
        scope.schema
    )) == Some("0".to_owned())
    {
        assert!(std::time::Instant::now() < deadline, "the migration did not wait for the lock");
        thread::sleep(Duration::from_millis(20));
    }
}

fn plain_broker(scope: &PgScope) -> PostgresBroker {
    let broker = PostgresBroker::new(None, &new_config(), &scope.plain_config(), Metrics::none()).expect("new");
    broker.start().expect("start");
    broker
}

struct NoNode;

impl cabby_core::pubsub::Handler for NoNode {
    fn broadcast(&self, _msg: &StreamMessage) {}
    fn execute_remote_command(&self, _cmd: &RemoteCommandMessage) {}
}

impl cabby_core::broadcast::Handler for NoNode {
    fn handle_broadcast(&self, _json: &[u8]) -> Result<(), cabby_core::broadcast::BroadcastError> {
        Ok(())
    }
    fn handle_pubsub(&self, _json: &[u8]) {}
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Epoch
/// note: Deviations D-070 and D-071: nodes starting with existing tables (three nodes with all three adapters at once, migrating or only checking) don't wait for sessions writing to them, nor for a VACUUM, and the broadcasts of running nodes go through meanwhile.
#[test]
fn deviation_d071_postgres_starts_do_not_wait_for_locks_on_existing_tables() {
    use cabby_core::broadcast::Broadcaster as _;
    use cabby_core::pubsub::Subscriber as _;

    let scope = scope();
    let running = plain_broker(&scope);
    running.handle_broadcast(&msg("s", "before")).unwrap();
    let holder = scope.other_session();
    holder.execute("BEGIN");
    for table in ["history", "sessions", "pubsub_overflow", "streams", "meta"] {
        let table = scope.table(table);
        // A writer's lock and VACUUM's.
        holder.execute(&format!(
            "LOCK TABLE {table} IN ROW EXCLUSIVE MODE; LOCK TABLE {table} IN SHARE UPDATE EXCLUSIVE MODE;"
        ));
    }

    for auto_migrate in [true, false] {
        let mut config = scope.plain_config();
        config.auto_migrate = auto_migrate;
        let mut starting = Vec::new();
        for _ in 0..3 {
            let (c1, c2) = (config.clone(), config.clone());
            starting.push(Starting::broker(config.clone()));
            starting.push(Starting::new(move || {
                let s = PostgresSubscriber::new(Arc::new(NoNode), &c1, Metrics::none()).map_err(|e| e.0)?;
                s.start(std::sync::mpsc::channel().0).map_err(|e| e.0)
            }));
            starting.push(Starting::new(move || {
                let b = PostgresBroadcaster::new(Arc::new(NoNode), &c2, Metrics::none()).map_err(|e| e.0)?;
                b.start(std::sync::mpsc::channel().0).map_err(|e| e.0)
            }));
        }
        running.handle_broadcast(&msg("s", "while starting")).expect("a running node broadcasts");
        for start in starting {
            let (result, _) = start.wait(Duration::from_secs(20));
            assert_eq!(Ok(()), result, "auto_migrate={auto_migrate}");
        }
        running.handle_broadcast(&msg("s", "after")).expect("a running node broadcasts");
    }
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Epoch
/// note: Deviation D-071: a start that needs a lock another session holds (here: a missing index) fails after its lock wait, naming the statement; the broadcasts of running nodes that queue behind it are delayed, not failed. Once the lock is gone the next start creates the index. The wait is 5 s; here 1 s (PostgresBroker::with_start_lock_waits).
#[test]
fn deviation_d071_postgres_start_fails_when_a_lock_it_needs_is_held() {
    let scope = scope();
    let running = plain_broker(&scope);
    running.handle_broadcast(&msg("s", "before")).unwrap();
    scope.execute(&format!("DROP INDEX \"{}\".cabby_history_ts_sec", scope.schema));
    let holder = scope.other_session();
    holder.execute(&format!("BEGIN; LOCK TABLE {} IN ROW EXCLUSIVE MODE;", scope.table("history")));

    let starting =
        Starting::broker_waiting(scope.plain_config(), Some((Duration::from_secs(15), Duration::from_secs(1))));
    wait_migration_blocked(&scope);
    running.handle_broadcast(&msg("s", "delayed")).expect("a running node's broadcast is only delayed");
    let (result, took) = starting.wait(Duration::from_secs(30));
    let error = result.expect_err("the start needs the lock");
    assert_eq!(
        format!(
            "failed to start Postgres broker, cause: timed out after 1s waiting for a lock to run CREATE INDEX IF NOT \
             EXISTS \"cabby_history_ts_sec\" ON \"{}\".\"cabby_history\": another session holds a conflicting lock \
             (see pg_locks and pg_stat_activity)",
            scope.schema
        ),
        error
    );
    assert!(took >= Duration::from_secs(1), "{took:?}");

    holder.execute("ROLLBACK");
    plain_broker(&scope);
    let index = format!("SELECT to_regclass('\"{}\".cabby_history_ts_sec') IS NOT NULL", scope.schema);
    assert_eq!(Some("t".to_owned()), scope.scalar(&index), "the next start creates the index");
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Epoch
/// note: Deviation D-071: a start waits at most 15 s for another node's migration, and one that only checks the tables (--postgres_auto_migrate=false) at most 5 s for a table another session has locked exclusively; both then fail with an error. Here the waits are 2 s and 1 s (PostgresBroker::with_start_lock_waits); the 15 s and 5 s are pinned by a unit test of the schema module.
#[test]
fn deviation_d071_postgres_start_does_not_wait_forever_for_a_migration_or_a_table() {
    let scope = scope();
    plain_broker(&scope);
    let key = format!("cabby:{}.cabby_", scope.schema)
        .bytes()
        .fold(0xcbf2_9ce4_8422_2325_u64, |hash, b| (hash ^ u64::from(b)).wrapping_mul(0x0000_0100_0000_01b3));
    let holder = scope.other_session();
    holder.execute(&format!("BEGIN; SELECT pg_advisory_xact_lock({});", key.cast_signed()));
    let expected = |cause: &str| {
        format!(
            "failed to start Postgres broker, cause: {cause}: another session holds a conflicting lock (see pg_locks and \
             pg_stat_activity)"
        )
    };
    let waits = Some((Duration::from_secs(2), Duration::from_secs(1)));
    let (result, took) = Starting::broker_waiting(scope.plain_config(), waits).wait(Duration::from_secs(40));
    assert_eq!(
        Err(expected("timed out after 2s waiting for a lock to run the migration (one node at a time)")),
        result
    );
    assert!(took >= Duration::from_secs(2), "{took:?}");
    holder.execute("ROLLBACK");

    holder.execute(&format!("BEGIN; LOCK TABLE {} IN ACCESS EXCLUSIVE MODE;", scope.table("meta")));
    let mut config = scope.plain_config();
    config.auto_migrate = false;
    let (result, took) = Starting::broker_waiting(config, waits).wait(Duration::from_secs(40));
    assert_eq!(Err(expected("timed out after 1s waiting for a lock to read the schema version")), result);
    assert!(took >= Duration::from_secs(1), "{took:?}");
}

/// regression-for: broker/memory_test.go#TestMemory_Expire
/// note: Deviation D-071: a pruning step that fails (here: the three steps deleting history, while another session holds a SHARE lock on the table) doesn't stop the others: each gives up after its lock wait, the expired sessions are deleted all the same, and the failed steps are reported by name; the next pass, once the lock is gone, deletes the history and the expired streams. The lock wait is 2 s; here 200 ms (PostgresBroker::with_prune_lock_timeout), against the 10 s statement timeout a step waited for before.
#[test]
fn deviation_d071_postgres_a_failing_pruning_step_does_not_stop_the_others() {
    let scope = scope();
    let mut config = new_config();
    config.history_limit = 1;
    let broker = PostgresBroker::new(None, &config, &scope.config(), Metrics::none())
        .expect("PostgresBroker::new")
        .with_prune_lock_timeout(Duration::from_millis(200));
    broker.start().expect("start");
    let (streams, history, sessions) = (scope.table("streams"), scope.table("history"), scope.table("sessions"));
    scope.execute(&format!(
        "INSERT INTO {streams} (stream, max_seq, deadline_sec, last_ts_sec) VALUES ('kept', 100, EXTRACT(EPOCH FROM now())::bigint + 3000, EXTRACT(EPOCH FROM now())::bigint); \
         INSERT INTO {streams} (stream, max_seq, deadline_sec, last_ts_sec) SELECT 'old' || i, 1, 0, 0 FROM generate_series(1, 10) i; \
         INSERT INTO {history} (stream, seq, ts_sec, data) SELECT 'kept', i, EXTRACT(EPOCH FROM now())::bigint, 'x' FROM generate_series(1, 100) i; \
         INSERT INTO {sessions} (sid, data, expires_at_ms) SELECT 's' || i, '\\x00', 0 FROM generate_series(1, 10) i;"
    ));
    let count = |table: &str| scope.scalar(&format!("SELECT count(*) FROM {table}"));
    let holder = scope.other_session();
    holder.execute(&format!("BEGIN; LOCK TABLE {history} IN SHARE MODE;"));

    let started = std::time::Instant::now();
    let err = broker.prune().expect_err("the history steps fail");
    let took = started.elapsed();
    assert!(err.message.contains("history beyond history_limit"), "{}", err.message);
    assert_eq!(Some("0".to_owned()), count(&sessions), "expired sessions are deleted all the same");
    assert_eq!(Some("11".to_owned()), count(&streams), "expired streams go with their history: kept");
    assert_eq!(Some("100".to_owned()), count(&history));
    assert!(took < Duration::from_secs(3), "pruning took {took:?}");

    holder.execute("ROLLBACK;");
    assert!(broker.prune().expect("prune"), "this node held the pruning lock");
    assert_eq!(Some("1".to_owned()), count(&history), "history beyond the limit, on the next pass");
    assert_eq!(Some("1".to_owned()), count(&streams), "and the expired streams");
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Sessions
/// note: Deviation D-071: tables made by hand (--postgres_auto_migrate=false) whose columns have other types than the documented DDL's (here INTEGER for the BIGINT offsets, TEXT for the BYTEA session data) make the calls that read those columns fail with an error naming the types, as other statement errors do; the calls do not panic.
#[test]
fn deviation_d071_postgres_columns_of_another_type_fail_the_calls_that_read_them() {
    let scope = scope();
    scope.migrate();
    let (streams, history, sessions) = (scope.table("streams"), scope.table("history"), scope.table("sessions"));
    scope.execute(&format!(
        "ALTER TABLE {streams} ALTER COLUMN max_seq TYPE INTEGER; \
         ALTER TABLE {history} ALTER COLUMN seq TYPE INTEGER; \
         ALTER TABLE {sessions} ALTER COLUMN data TYPE TEXT; \
         INSERT INTO {sessions} (sid, data, expires_at_ms) VALUES ('sid', 'state', {});",
        unix_from_now(600) * 1000
    ));
    let mut pg = scope.config();
    pg.auto_migrate = false;
    let broker = PostgresBroker::new(None, &new_config(), &pg, Metrics::none()).expect("new");
    broker.start().expect("start");

    let err = broker.handle_broadcast(&msg("s", "1")).unwrap_err().message;
    assert!(err.contains("`i64`") && err.contains("`int4`"), "{err}");
    let err = broker.history_since("s", 0).unwrap_err().message;
    assert!(err.contains("`int4`"), "{err}");
    let err = broker.restore_session("sid").unwrap_err().message;
    assert!(err.contains("`text`"), "{err}");
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Sessions
/// note: Deviation D-071: a broker statement that a limit of the server's configuration ended names the setting and where it is set: with lock_timeout = 200ms for Cabby's role and another session holding the stream's row, a broadcast fails with "... canceling statement due to lock timeout (lock_timeout, set for Cabby's role or database, or in the options of --postgres_url)"; with statement_timeout = 200ms instead, with "(statement_timeout, ...)".
#[test]
fn deviation_d071_postgres_errors_name_the_server_limit_that_ended_a_statement() {
    let scope = scope();
    scope.migrate();
    let mut pg = scope.config();
    pg.url = scope.role_url(&[("lock_timeout", "200ms")]);
    pg.auto_migrate = false;
    let role = format!("r_{}", scope.channel);
    let start = |pg: &PostgresConfig| {
        let broker = PostgresBroker::new(None, &new_config(), pg, Metrics::none()).expect("new");
        broker.start().expect("start");
        broker
    };
    let first = start(&pg);
    first.handle_broadcast(&msg("s", "1")).expect("the stream's first message");
    let holder = scope.other_session();
    holder.execute(&format!("BEGIN; SELECT * FROM {} WHERE stream = 's' FOR UPDATE;", scope.table("streams")));

    let where_set = "set for Cabby's role or database, or in the options of --postgres_url)";
    let err = first.handle_broadcast(&msg("s", "2")).unwrap_err().message;
    assert!(err.ends_with(&format!("canceling statement due to lock timeout (lock_timeout, {where_set}")), "{err}");

    scope.execute(&format!(
        "ALTER ROLE \"{role}\" RESET lock_timeout; ALTER ROLE \"{role}\" SET statement_timeout = '200ms';"
    ));
    let second = start(&pg);
    let err = second.handle_broadcast(&msg("s", "3")).unwrap_err().message;
    assert!(
        err.ends_with(&format!("canceling statement due to statement timeout (statement_timeout, {where_set}")),
        "{err}"
    );
    holder.execute("ROLLBACK;");
}

/// Polls (bounded) until `cond` holds; these waits are for the database and
/// the broker's background task, which a test cannot drive.
fn wait_for(what: &str, timeout: Duration, cond: impl Fn() -> bool) {
    let deadline = std::time::Instant::now() + timeout;
    while !cond() {
        assert!(std::time::Instant::now() < deadline, "timed out waiting for {what}");
        thread::sleep(Duration::from_millis(50));
    }
}

/// The plans PostgreSQL picks for the pruning steps' selections of expired
/// rows (history entries by TTL, streams, sessions), with 50000 rows in each
/// table of which none has expired.
fn expired_rows_plans(scope: &PgScope) -> Vec<String> {
    let (streams, history, sessions) = (scope.table("streams"), scope.table("history"), scope.table("sessions"));
    scope.execute(&format!(
        "INSERT INTO {streams} (stream, max_seq, deadline_sec, last_ts_sec) \
         SELECT 's' || i, 1, EXTRACT(EPOCH FROM now())::bigint + 3600 + i, 0 FROM generate_series(1, 50000) i; \
         INSERT INTO {history} (stream, seq, ts_sec, data) \
         SELECT 's' || i, 1, EXTRACT(EPOCH FROM now())::bigint + i, 'x' FROM generate_series(1, 50000) i; \
         INSERT INTO {sessions} (sid, data, expires_at_ms) \
         SELECT 'sid' || i, '\\x00', (EXTRACT(EPOCH FROM now())::bigint + 3600 + i) * 1000 FROM generate_series(1, 50000) i; \
         ANALYZE {streams}; ANALYZE {history}; ANALYZE {sessions}"
    ));
    PostgresBroker::expired_rows_sql(&scope.config())
        .expect("names")
        .iter()
        .map(|sql| {
            scope
                .rows(&format!("EXPLAIN {}", sql.replace("$1", "300")))
                .into_iter()
                .filter_map(|r| r.into_iter().next().flatten())
                .collect::<Vec<_>>()
                .join("\n")
        })
        .collect()
}

/// regression-for: broker/memory_test.go#TestMemory_Expire
/// note: Deviation D-071: pruning (every 30 s) reads expired rows through indexes, not by scanning the tables: history entries through ts_sec, streams through a new deadline_sec index, sessions through expires_at_ms. The selections compare with the pruning transaction's start (now()), which the planner can use; clock_timestamp() it cannot.
#[test]
fn deviation_d071_postgres_pruning_reads_expired_rows_through_indexes() {
    let scope = scope();
    scope.migrate();
    let plans = expired_rows_plans(&scope);
    for (plan, index) in
        plans.iter().zip(["cabby_history_ts_sec", "cabby_streams_deadline_sec", "cabby_sessions_expires_at_ms"])
    {
        assert!(plan.contains(index), "{index}: {plan}");
        assert!(!plan.contains("Seq Scan"), "{plan}");
    }
}

/// regression-for: broker/memory_test.go#TestMemory_Expire
/// note: Deviation D-071: a database whose streams table predates the deadline_sec index (Cabby 0.5.5 and earlier) gets the index when the broker starts, built with CREATE INDEX CONCURRENTLY after the start so that writers are not blocked; a build that was cut short (an invalid index) is replaced.
#[test]
fn deviation_d071_postgres_existing_streams_tables_get_the_deadline_index() {
    let scope = scope();
    scope.migrate();
    let index = format!("\"{}\".\"cabby_streams_deadline_sec\"", scope.schema);
    let valid =
        || scope.scalar(&format!("SELECT indisvalid::text FROM pg_index WHERE indexrelid = to_regclass('{index}')"));
    for leftover in [false, true] {
        scope.execute(&format!("DROP INDEX IF EXISTS {index}"));
        if leftover {
            // What an interrupted concurrent build leaves: an index marked invalid.
            scope.execute(&format!(
                "CREATE INDEX \"cabby_streams_deadline_sec\" ON {} (deadline_sec); \
                 UPDATE pg_index SET indisvalid = false WHERE indexrelid = to_regclass('{index}')",
                scope.table("streams")
            ));
            assert_eq!(Some("false".to_owned()), valid());
        }
        let broker = broker(&scope, &new_config(), None);
        wait_for("the deadline_sec index", Duration::from_secs(20), || valid().as_deref() == Some("true"));
        broker.handle_broadcast(&msg("s", "after")).expect("the broker works");
    }
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Epoch
/// note: Deviation D-071: the shared epoch is checked every second while a pruning pass waits (here for a lock another session holds on the history table), not once the pass is over.
#[test]
fn deviation_d071_postgres_epoch_is_checked_while_a_prune_waits() {
    let scope = scope();
    scope.migrate();
    let holder = scope.other_session();
    holder.execute(&format!("BEGIN; LOCK TABLE {} IN ACCESS EXCLUSIVE MODE;", scope.table("history")));
    let broker = PostgresBroker::new(None, &new_config(), &scope.config(), Metrics::none())
        .expect("new")
        .with_prune_lock_timeout(Duration::from_secs(30))
        .with_maintenance_intervals(Duration::from_millis(200), Duration::from_millis(200));
    broker.start().expect("start");
    assert_eq!(4, broker.epoch().len());

    let app = format!("cabby broker-maintenance {}", scope.channel);
    wait_for("the pruning pass to wait for the lock", Duration::from_secs(10), || {
        scope.scalar(&format!(
            "SELECT count(*) FROM pg_stat_activity WHERE application_name = '{app}' AND wait_event_type = 'Lock'"
        )) == Some("1".to_owned())
    });
    scope.execute(&format!("UPDATE {} SET value = 'zzzz' WHERE key = 'epoch'", scope.table("meta")));
    wait_for("the new epoch while the pass waits", Duration::from_secs(3), || broker.epoch() == "zzzz");
    assert_eq!(
        Some("1".to_owned()),
        scope.scalar(&format!(
            "SELECT count(*) FROM pg_stat_activity WHERE application_name = '{app}' AND wait_event_type = 'Lock'"
        )),
        "the pass still waits"
    );
    holder.execute("ROLLBACK;");
}

/// A stream that got no message for 10 x `history_ttl`: its deadline and its
/// history entries are moved into the past (the database clock can't be
/// advanced) and a pruning pass deletes its row.
fn prune_quiet_stream(scope: &PgScope, broker: &PostgresBroker, stream: &str) {
    scope.execute(&format!(
        "UPDATE {} SET deadline_sec = 0 WHERE stream = '{stream}'; UPDATE {} SET ts_sec = 0 WHERE stream = '{stream}';",
        scope.table("streams"),
        scope.table("history"),
    ));
    assert!(broker.prune().expect("prune"), "this node held the pruning lock");
    let left = scope.scalar(&format!("SELECT count(*) FROM {} WHERE stream = '{stream}'", scope.table("streams")));
    assert_eq!(Some("0".to_owned()), left, "the stream's row is pruned");
}

/// Broadcasts `data` to `stream` through `broker` and returns the message as
/// it was fanned out (with its epoch and offset).
fn stored(broker: &PostgresBroker, rec: &Recorder, stream: &str, data: &str) -> StreamMessage {
    broker.handle_broadcast(&msg(stream, data)).unwrap();
    rec.messages().into_iter().find(|m| m.data == data).expect("fanned out")
}

/// regression-for: broker/memory_test.go#TestMemory_Expire
/// note: Deviation D-071: a stream whose row was pruned (10 x history_ttl after its last message) and that gets messages again never repeats a position: no (epoch, offset) of its earlier messages names one of the new ones. The prune is driven by moving the stream's deadline into the past.
#[test]
fn deviation_d071_postgres_a_stream_pruned_and_written_again_repeats_no_position() {
    let scope = scope();
    let rec = Arc::new(Recorder::default());
    let broker = broker(&scope, &new_config(), Some(rec.clone()));
    let before: BTreeSet<(String, u64)> =
        ["a1", "a2", "a3"].iter().map(|d| stored(&broker, &rec, "s", d)).map(|m| (m.epoch, m.offset)).collect();
    prune_quiet_stream(&scope, &broker, "s");

    for data in ["b1", "b2", "b3"] {
        let m = stored(&broker, &rec, "s", data);
        assert!(
            !before.contains(&(m.epoch.clone(), m.offset)),
            "{data} at {}:{} repeats a position of {before:?}",
            m.epoch,
            m.offset
        );
    }
}

/// regression-for: broker/memory_test.go#TestMemory_FromOffset/With_unknown_epoch
/// note: Deviation D-071: a client that comes back with a position from before its stream was pruned and written again is told that position is gone (an error), not handed the new messages as the history after it; a position of the new messages is served.
#[test]
fn deviation_d071_postgres_a_position_from_before_a_prune_is_not_found() {
    let scope = scope();
    let rec = Arc::new(Recorder::default());
    let broker = broker(&scope, &new_config(), Some(rec.clone()));
    let old = stored(&broker, &rec, "s", "a1");
    stored(&broker, &rec, "s", "a2");
    prune_quiet_stream(&scope, &broker, "s");
    let new = stored(&broker, &rec, "s", "b1");
    stored(&broker, &rec, "s", "b2");
    stored(&broker, &rec, "s", "b3");

    let history = broker.history_from("s", &old.epoch, old.offset);
    assert!(history.is_err(), "a position from before the prune: {history:?}");

    let history = broker.history_from("s", &new.epoch, new.offset).expect("history after b1");
    assert_eq!(vec!["b2", "b3"], history.iter().map(|m| m.data.as_str()).collect::<Vec<_>>());
}

/// regression-for: broker/memory_test.go#TestMemory_Expire
/// note: Deviation D-225: a stream past its deadline (10 x history_ttl after its last message) that is written before a pruning pass deletes its row starts again as a pruned one does: at offset 1, in a new epoch, and a position from before is not found. The deadline is moved into the past (the database clock can't be advanced) and nothing is pruned.
#[test]
fn deviation_d225_postgres_an_expired_stream_written_before_its_prune_starts_again() {
    let scope = scope();
    let rec = Arc::new(Recorder::default());
    let broker = broker(&scope, &new_config(), Some(rec.clone()));
    stored(&broker, &rec, "s", "a1");
    stored(&broker, &rec, "s", "a2");
    let old = stored(&broker, &rec, "s", "a3");
    scope.execute(&format!("UPDATE {} SET deadline_sec = 0 WHERE stream = 's'", scope.table("streams")));
    assert!(broker.peak("s").unwrap().is_none(), "expired");

    let new = stored(&broker, &rec, "s", "b1");
    assert_eq!(1, new.offset, "starts again at offset 1");
    assert_ne!(old.epoch, new.epoch, "in a new epoch");
    let history = broker.history_from("s", &old.epoch, old.offset);
    assert!(history.is_err(), "a position from before: {history:?}");
    stored(&broker, &rec, "s", "b2");
    let history = broker.history_from("s", &new.epoch, new.offset).expect("history after b1");
    assert_eq!(vec!["b2"], history.iter().map(|m| m.data.as_str()).collect::<Vec<_>>());
    let since = broker.history_since("s", 0).expect("history since").unwrap_or_default();
    assert_eq!(vec!["b1", "b2"], since.iter().map(|m| m.data.as_str()).collect::<Vec<_>>(), "nothing from before");
    let a3 = scope.scalar(&format!("SELECT count(*) FROM {} WHERE stream = 's' AND seq = 3", scope.table("history")));
    assert_eq!(Some("1".to_owned()), a3, "a3's row is still there, and hidden");
}

/// regression-for: broker/memory_test.go#TestMemory_Expire
/// note: Deviation D-225: a pruning pass that meets an expired stream while it starts again (its row and its entry at offset 1 rewritten by a transaction the pass waits for) keeps both: each delete checks the row it locked again (the entry's time, the stream's deadline). The restart is made by hand in a transaction held open while the pass runs.
#[test]
fn deviation_d225_postgres_a_prune_that_waits_for_a_restart_keeps_it() {
    let scope = scope();
    let rec = Arc::new(Recorder::default());
    let broker = Arc::new(broker(&scope, &new_config(), Some(rec.clone())));
    stored(&broker, &rec, "s", "a1");
    let (streams, history) = (scope.table("streams"), scope.table("history"));
    scope.execute(&format!(
        "UPDATE {streams} SET deadline_sec = 0, last_ts_sec = 0 WHERE stream = 's'; \
         UPDATE {history} SET ts_sec = 0 WHERE stream = 's'"
    ));
    let restart = scope.other_session();
    restart.execute(&format!(
        "BEGIN; \
         UPDATE {streams} SET max_seq = 1, deadline_sec = EXTRACT(EPOCH FROM now())::bigint + 3000, \
           last_ts_sec = EXTRACT(EPOCH FROM now())::bigint WHERE stream = 's'; \
         UPDATE {history} SET ts_sec = EXTRACT(EPOCH FROM now())::bigint, data = 'b1' WHERE stream = 's' AND seq = 1;"
    ));
    let pruning = std::thread::spawn({
        let broker = broker.clone();
        move || broker.prune()
    });
    std::thread::sleep(Duration::from_millis(500));
    assert!(!pruning.is_finished(), "the pass waits for the restart");
    restart.execute("COMMIT;");
    assert!(pruning.join().unwrap().expect("prune"));

    let entry = scope.scalar(&format!("SELECT data FROM {history} WHERE stream = 's' AND seq = 1"));
    assert_eq!(Some("b1".to_owned()), entry, "the new entry is kept");
    let row = scope.scalar(&format!("SELECT max_seq FROM {streams} WHERE stream = 's'"));
    assert_eq!(Some("1".to_owned()), row, "and the stream's row");
}

/// The node behind a pub/sub catch-up: records the data it is handed.
struct CatchUpNode {
    broker: Arc<PostgresBroker>,
    handed: Mutex<Vec<String>>,
}

impl Handler for CatchUpNode {
    fn broadcast(&self, msg: &StreamMessage) {
        self.handed.lock().unwrap().push(msg.data.clone());
    }
    fn execute_remote_command(&self, _cmd: &RemoteCommandMessage) {}
    fn shared_history(&self) -> Option<Arc<dyn Broker>> {
        Some(self.broker.clone())
    }
}

/// A server's pub/sub catch-up on `broker`; the messages that `rec` records
/// are what another server stores.
struct CatchUpFixture {
    scope: PgScope,
    broker: Arc<PostgresBroker>,
    rec: Arc<Recorder>,
    node: Arc<CatchUpNode>,
    catch_up: Arc<CatchUp>,
}

impl CatchUpFixture {
    fn new() -> Self {
        let scope = scope();
        let rec = Arc::new(Recorder::default());
        let broker = Arc::new(broker(&scope, &new_config(), Some(rec.clone())));
        let node = Arc::new(CatchUpNode { broker: broker.clone(), handed: Mutex::default() });
        let catch_up = CatchUp::new(node.clone(), Logger::default());
        catch_up.start();
        assert!(catch_up.is_enabled());
        Self { scope, broker, rec, node, catch_up }
    }

    /// A message stored by another server, not delivered here (yet).
    fn store(&self, data: &str) -> StreamMessage {
        stored(&self.broker, &self.rec, "s", data)
    }

    /// A message stored by another server and delivered here live.
    fn live(&self, data: &str) {
        self.catch_up.broadcast(&self.store(data));
    }

    fn handed(&self) -> Vec<String> {
        self.node.handed.lock().unwrap().clone()
    }

    /// Waits (at most 5 s) until as many messages as `expected` were handed
    /// over, then compares them.
    fn assert_handed(&self, expected: &[&str]) {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while self.handed().len() < expected.len() && std::time::Instant::now() < deadline {
            thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(expected, self.handed());
    }
}

impl Drop for CatchUpFixture {
    fn drop(&mut self) {
        self.catch_up.shutdown();
    }
}

/// regression-for: broker/memory_test.go#TestMemory_FromOffset/With_current_epoch
/// note: Deviation D-146: with the Postgres broker, a stream that kept its subscriber here while its row was pruned and that gets messages again is caught up after a later loss of the pub/sub connection: the messages stored meanwhile through another server are delivered after the ones received live. not_observable on Go: AnyCable has no Postgres broker (D-071).
#[test]
fn deviation_d146_postgres_messages_missed_after_a_prune_are_caught_up() {
    let f = CatchUpFixture::new();
    f.catch_up.subscribed("s");
    for data in ["a1", "a2", "a3", "a4", "a5"] {
        f.live(data);
    }
    prune_quiet_stream(&f.scope, &f.broker, "s");
    f.live("b1");
    f.live("b2");
    f.catch_up.lost();
    f.store("b3");
    f.store("b4");
    f.catch_up.restored(f.catch_up.generation());
    f.assert_handed(&["a1", "a2", "a3", "a4", "a5", "b1", "b2", "b3", "b4"]);
}

/// regression-for: broker/memory_test.go#TestMemory_FromOffset/With_current_epoch
/// note: Deviation D-146: with the Postgres broker, the offsets a catch-up recovered before a stream's row was pruned don't hide the live messages the stream gets once it is written again. not_observable on Go: AnyCable has no Postgres broker (D-071).
#[test]
fn deviation_d146_postgres_live_messages_after_a_prune_are_delivered() {
    let f = CatchUpFixture::new();
    f.catch_up.subscribed("s");
    f.live("a1");
    f.catch_up.lost();
    f.store("a2");
    f.store("a3");
    f.catch_up.restored(f.catch_up.generation());
    f.assert_handed(&["a1", "a2", "a3"]);

    prune_quiet_stream(&f.scope, &f.broker, "s");
    for data in ["b1", "b2", "b3", "b4"] {
        f.live(data);
    }
    f.assert_handed(&["a1", "a2", "a3", "b1", "b2", "b3", "b4"]);
}

/// A broadcast stored as a 0.5 server stores it: the stream's next offset
/// (the `epoch` column of `<prefix>streams` left alone) and the shared epoch.
fn old_server_broadcast(scope: &PgScope, stream: &str, data: &str) -> StreamMessage {
    let (streams, history, meta) = (scope.table("streams"), scope.table("history"), scope.table("meta"));
    let now = "EXTRACT(EPOCH FROM clock_timestamp())::bigint";
    let row = scope.rows(&format!(
        "WITH clock AS (SELECT {now} AS now), \
         next_seq AS ( \
           INSERT INTO {streams} AS s (stream, max_seq, deadline_sec, last_ts_sec) \
           SELECT '{stream}', 1, clock.now + 3000, clock.now FROM clock \
           ON CONFLICT (stream) DO UPDATE SET max_seq = s.max_seq + 1, \
             deadline_sec = GREATEST(s.deadline_sec, EXCLUDED.deadline_sec), \
             last_ts_sec = GREATEST(s.last_ts_sec, EXCLUDED.last_ts_sec) \
           RETURNING max_seq, last_ts_sec), \
         ins AS ( \
           INSERT INTO {history} (stream, seq, ts_sec, data) \
           SELECT '{stream}', max_seq, last_ts_sec, '{data}' FROM next_seq \
           ON CONFLICT (stream, seq) DO UPDATE SET ts_sec = EXCLUDED.ts_sec, data = EXCLUDED.data \
           RETURNING seq) \
         SELECT ins.seq, (SELECT value FROM {meta} WHERE key = 'epoch') FROM ins"
    ));
    let [offset, epoch] = &row[0][..] else { panic!("{row:?}") };
    StreamMessage {
        stream: stream.into(),
        data: data.into(),
        offset: offset.as_deref().unwrap().parse().unwrap(),
        epoch: epoch.clone().unwrap(),
        meta: None,
    }
}

fn datas(messages: &[StreamMessage]) -> Vec<&str> {
    messages.iter().map(|m| m.data.as_str()).collect()
}

/// regression-for: broker/memory_test.go#TestMemory_FromOffset/With_unknown_epoch
/// note: Deviation D-071: while servers of 0.5 and of this version share the tables (a rolling upgrade), a stream first written by an upgraded server has an epoch of its own on upgraded servers, and old servers stamp its messages with the shared epoch: a position in the shared epoch is unknown to an upgraded server (the client's history request is rejected), a position in the stream's epoch is served with every message, whichever server stored it. A stream first written by an old server keeps the shared epoch everywhere.
#[test]
fn deviation_d071_postgres_old_and_upgraded_servers_writing_one_stream() {
    let scope = scope();
    let rec = Arc::new(Recorder::default());
    let broker = broker(&scope, &new_config(), Some(rec.clone()));
    let shared = broker.epoch();

    let first = stored(&broker, &rec, "new", "n1");
    assert_eq!(1, first.offset);
    assert_eq!(6, first.epoch.len(), "a stream first written by an upgraded server: {}", first.epoch);
    assert_ne!(shared, first.epoch);
    let by_old = old_server_broadcast(&scope, "new", "n2");
    assert_eq!((2, shared.as_str()), (by_old.offset, by_old.epoch.as_str()), "an old server: the shared epoch");
    let history = broker.history_from("new", &first.epoch, 1).expect("the stream's epoch");
    assert_eq!(
        vec![("n2", 2, first.epoch.as_str())],
        history.iter().map(|m| (m.data.as_str(), m.offset, m.epoch.as_str())).collect::<Vec<_>>()
    );
    let err = broker.history_from("new", &shared, 2).unwrap_err();
    assert_eq!(format!("unknown epoch: {shared}, current: {}", first.epoch), err.message);

    let legacy = old_server_broadcast(&scope, "old", "o1");
    assert_eq!((1, shared.as_str()), (legacy.offset, legacy.epoch.as_str()));
    let next = stored(&broker, &rec, "old", "o2");
    assert_eq!((2, shared.as_str()), (next.offset, next.epoch.as_str()), "a stream first written by an old server");
    assert_eq!(vec!["o2"], datas(&broker.history_from("old", &shared, 1).expect("history")));
}

/// regression-for: broker/memory_test.go#TestMemory_FromOffset/With_current_epoch
/// note: Deviation D-146: during a rolling upgrade, a stream first written by an upgraded server gets messages stamped with two epochs (its own through upgraded servers, the shared one through 0.5 servers). A catch-up from a position in the shared epoch is read as a new epoch: nothing is lost, and the messages still kept are delivered again. not_observable on Go: AnyCable has no Postgres broker (D-071).
#[test]
fn deviation_d146_postgres_a_catch_up_while_old_servers_write_loses_nothing() {
    let f = CatchUpFixture::new();
    f.catch_up.subscribed("s");
    f.live("m1");
    f.catch_up.broadcast(&old_server_broadcast(&f.scope, "s", "m2"));
    f.catch_up.lost();
    f.store("m3");
    f.catch_up.restored(f.catch_up.generation());
    f.assert_handed(&["m1", "m2", "m1", "m2", "m3"]);
}

/// regression-for: broker/memory_test.go#TestMemory_Expire
/// note: Deviation D-071: history rows left over from an earlier run of a stream (its row deleted without them) are never served as messages of a new run, before or after the new run reaches their offsets.
#[test]
fn deviation_d071_postgres_history_rows_of_an_earlier_run_are_never_served() {
    let scope = scope();
    let rec = Arc::new(Recorder::default());
    let broker = broker(&scope, &new_config(), Some(rec.clone()));
    for data in ["old1", "old2", "old3"] {
        stored(&broker, &rec, "s", data);
    }
    scope.execute(&format!("DELETE FROM {} WHERE stream = 's'", scope.table("streams")));

    let b1 = stored(&broker, &rec, "s", "b1");
    assert_eq!(vec!["b1"], datas(&broker.history_since("s", 0).expect("history").unwrap_or_default()));
    assert_eq!(Some(1), broker.peak("s").expect("peak").map(|m| m.offset));
    assert!(broker.history_from("s", &b1.epoch, 1).expect("after b1").is_empty());
    let b2 = stored(&broker, &rec, "s", "b2");
    assert_eq!(vec!["b2"], datas(&broker.history_from("s", &b2.epoch, 1).expect("after b1")));
    for data in ["b3", "b4"] {
        stored(&broker, &rec, "s", data);
    }
    assert_eq!(
        vec!["b1", "b2", "b3", "b4"],
        datas(&broker.history_since("s", 0).expect("history").unwrap_or_default())
    );
}

/// The `epoch` column of `<prefix>streams`, if it exists.
fn epoch_column(scope: &PgScope) -> Option<String> {
    scope.scalar(&format!(
        "SELECT format_type(atttypid, atttypmod) FROM pg_attribute \
         WHERE attrelid = to_regclass('{}') AND attname = 'epoch' AND NOT attisdropped",
        scope.table("streams")
    ))
}

/// Tables as 0.5 created them: `<prefix>streams` without its `epoch` column,
/// and a shared epoch.
fn tables_of_0_5(scope: &PgScope) {
    scope.migrate();
    scope.execute(&format!(
        "ALTER TABLE {} DROP COLUMN IF EXISTS epoch; INSERT INTO {} (key, value) VALUES ('epoch', 'sh_E')",
        scope.table("streams"),
        scope.table("meta")
    ));
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Epoch
/// note: Deviation D-071: the first start on tables created by 0.5 adds the epoch column to <prefix>streams; a stream written before keeps the shared epoch and its offsets, a new stream gets an epoch of its own.
#[test]
fn deviation_d071_postgres_tables_of_0_5_get_the_epoch_column_at_start() {
    let scope = scope();
    tables_of_0_5(&scope);
    old_server_broadcast(&scope, "before", "a1");
    assert_eq!(None, epoch_column(&scope));

    let rec = Arc::new(Recorder::default());
    let broker = broker(&scope, &new_config(), Some(rec.clone()));
    assert_eq!(Some("text".to_owned()), epoch_column(&scope));
    assert_eq!("sh_E", broker.epoch());
    let next = stored(&broker, &rec, "before", "a2");
    assert_eq!((2, "sh_E"), (next.offset, next.epoch.as_str()));
    assert_eq!(vec!["a2"], datas(&broker.history_from("before", "sh_E", 1).expect("history")));
    let new = stored(&broker, &rec, "after", "b1");
    assert_eq!((1, 6), (new.offset, new.epoch.len()));
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Sessions
/// note: Deviation D-071: without auto_migrate, a start on tables created by 0.5 fails with an error naming the statement that adds the epoch column; once it has run, the start succeeds.
#[test]
fn deviation_d071_postgres_a_missing_epoch_column_fails_the_start_without_auto_migrate() {
    let scope = scope();
    tables_of_0_5(&scope);
    let mut pg = scope.config();
    pg.auto_migrate = false;
    let broker = PostgresBroker::new(None, &new_config(), &pg, Metrics::none()).expect("new");
    let err = broker.start().unwrap_err();
    let statement = format!("ALTER TABLE \"{}\".\"cabby_streams\" ADD COLUMN epoch TEXT", scope.schema);
    let expected = format!(
        "column epoch of table {}.cabby_streams is missing: run {statement} or set --postgres_auto_migrate=true",
        scope.schema
    );
    assert_eq!(format!("failed to start Postgres broker, cause: {expected}"), err.message);

    scope.execute(&statement);
    broker.start().expect("start once the column exists");
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Epoch
/// note: Deviation D-071: with logged tables, a restore that brings a stream's offsets back (a point-in-time restore, a failover to a replica that missed the newest writes) keeps the stream's epoch, so offsets repeat in it; emptying <prefix>streams and <prefix>history and deleting the shared epoch from <prefix>meta while the servers run gives every stream a new epoch: old positions are unknown and no position repeats.
#[test]
fn deviation_d071_postgres_emptying_the_stream_tables_after_a_restore_repeats_no_position() {
    let scope = scope();
    let rec = Arc::new(Recorder::default());
    let broker = broker(&scope, &new_config(), Some(rec.clone()));
    let (streams, history, meta) = (scope.table("streams"), scope.table("history"), scope.table("meta"));
    let before: Vec<StreamMessage> = ["a1", "a2", "a3"].iter().map(|d| stored(&broker, &rec, "s", d)).collect();
    // A restore from before a2: the epoch stays, the offset goes back.
    scope.execute(&format!("UPDATE {streams} SET max_seq = 1; DELETE FROM {history} WHERE seq > 1;"));
    let repeated = stored(&broker, &rec, "s", "r2");
    assert_eq!((before[1].epoch.as_str(), 2), (repeated.epoch.as_str(), repeated.offset), "offset 2 repeats");

    scope.execute(&format!("TRUNCATE {streams}, {history}; DELETE FROM {meta} WHERE key = 'epoch';"));
    let after = stored(&broker, &rec, "s", "b1");
    assert!(before.iter().chain([&repeated]).all(|m| m.epoch != after.epoch), "{after:?}");
    assert!(broker.history_from("s", &repeated.epoch, 1).is_err());
}

/// regression-for: node/node_test.go#TestRestoreSessionAfterRemoteDisconnect
/// note: Deviation D-084: the Postgres broker keeps the latest remote disconnect of each identifiers in `cabby_revocations`, keyed by the identifiers' SHA-256: two nodes on one database read what either writes, an earlier time written later leaves the later one, identifiers of 16 KiB are kept too (the key fits the primary key's index), and of 8 writes at the same moment the latest stays. A row expires the sessions TTL and 30 s after its latest write (database clock); an expired row is no longer read, and the next write replaces it whatever its time. Cabby only.
#[test]
fn deviation_d084_postgres_keeps_the_later_remote_disconnect() {
    let scope = scope();
    let config = new_config();
    let (a, b) = (broker(&scope, &config, None), broker(&scope, &config, None));
    revocations::keeps_the_later_time(&a, &b, "pg");
    revocations::keeps_the_later_time_at_the_same_moment(&a, &b, "pg", 8);

    let x = revocations::identifiers("pg", "x");
    let key = revocation_key(&x);
    let table = scope.table("revocations");
    let left_ms: i64 = scope
        .scalar(&format!(
            "SELECT expires_at_ms - (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint FROM {table} WHERE identifiers_sha256 = '{key}'"
        ))
        .expect("a row")
        .parse()
        .expect("a number");
    let ttl_ms = (config.sessions_ttl + 30) * 1000;
    assert!((ttl_ms - 10_000..=ttl_ms).contains(&left_ms), "the sessions TTL and 30 s, {left_ms} ms left");

    scope.execute(&format!("UPDATE {table} SET expires_at_ms = 0 WHERE identifiers_sha256 = '{key}'"));
    assert_eq!(None, a.revoked_at(&x).expect("read"), "expired");
    a.record_revocation(&x, revocations::AT).expect("write");
    assert_eq!(Some(revocations::AT), b.revoked_at(&x).expect("read"), "the expired row is replaced");
}

/// regression-for: broker/memory_test.go#TestMemory_Expire
/// note: Deviation D-071: trimming history beyond history_limit reads, per stream with more offsets than the limit, a range of the history primary key, then each entry it deletes by its row address, not the whole history table (1000 streams, 300 of them 20 entries beyond the limit of 100); the pass trims those streams to the limit, oldest entries first.
#[test]
fn deviation_d071_postgres_trimming_to_the_history_limit_reads_through_the_index() {
    let scope = scope();
    let broker = broker(&scope, &new_config(), None);
    let (streams, history) = (scope.table("streams"), scope.table("history"));
    scope.execute(&format!(
        "INSERT INTO {streams} (stream, max_seq, deadline_sec, last_ts_sec) \
         SELECT 's' || i, CASE WHEN i <= 300 THEN 120 ELSE 100 END, EXTRACT(EPOCH FROM now())::bigint + 3600, 0 \
         FROM generate_series(1, 1000) i; \
         INSERT INTO {history} (stream, seq, ts_sec, data) \
         SELECT 's' || i, q, EXTRACT(EPOCH FROM now())::bigint, 'x' FROM generate_series(1, 1000) i, generate_series(1, 100) q; \
         INSERT INTO {history} (stream, seq, ts_sec, data) \
         SELECT 's' || i, q, EXTRACT(EPOCH FROM now())::bigint, 'x' FROM generate_series(1, 300) i, generate_series(101, 120) q; \
         ANALYZE {streams}; ANALYZE {history}"
    ));
    let (settings, sql) = PostgresBroker::trim_to_limit_sql(&scope.config()).expect("names");
    let plan = scope
        .rows(&format!("BEGIN; {settings}; EXPLAIN {}; ROLLBACK", sql.replace("$1", "100")))
        .into_iter()
        .filter_map(|r| r.into_iter().next().flatten())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(plan.contains("cabby_history_pkey"), "{plan}");
    assert!(plan.contains("Tid Scan on cabby_history"), "{plan}");
    assert!(!plan.contains("Seq Scan on cabby_history"), "{plan}");

    assert!(broker.prune().expect("prune"), "this node held the pruning lock");
    let count = |stream: &str| scope.scalar(&format!("SELECT count(*) FROM {history} WHERE stream = '{stream}'"));
    let hundred = Some("100".to_owned());
    assert_eq!((&hundred, &hundred, &hundred), (&count("s1"), &count("s300"), &count("s301")));
    let oldest = |stream: &str| scope.scalar(&format!("SELECT min(seq) FROM {history} WHERE stream = '{stream}'"));
    assert_eq!((Some("21".to_owned()), Some("1".to_owned())), (oldest("s300"), oldest("s301")));
}
