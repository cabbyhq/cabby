//! upstream file: broker/nats_test.go
//!
//! Integration tests against a real NATS server with JetStream
//! (`cabby_testkit::nats::NatsServer`; upstream starts the embedded `enats`
//! service on fixed ports, here every test gets its own port and storage).
//!
//! History and session TTLs are enforced by the NATS server on its own wall
//! clock, which a test cannot control. The upstream `time.Sleep` calls that let
//! those TTLs elapse are therefore kept as real waits ([`let_server_ttl_elapse`],
//! original durations); they wait for expiry, not for synchronization.
//! Because those waits are timing-sensitive, the NATS tests run one at a time
//! ([`serial`]): concurrent tests would delay each other's bridge calls.

use std::sync::{Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant};

use cabby_core::broker::{Broker, Config, Nats};
use cabby_core::common::StreamMessage;
use cabby_testkit::jwt::unix_from_now;
use cabby_testkit::nats::NatsServer;
use cabby_testkit::reference::broker::*;
use cabby_testkit::{latest_message, revocations, session_take, session_touch};

/// Upstream `jetstreamReadyTimeout` (unexported, broker/nats.go).
const JETSTREAM_READY_TIMEOUT: Duration = Duration::from_secs(1);

/// Held for the whole test: one NATS test at a time.
fn serial() -> MutexGuard<'static, ()> {
    static SERIAL: Mutex<()> = Mutex::new(());
    SERIAL.lock().unwrap_or_else(|e| e.into_inner())
}

/// Lets time pass on the NATS server's clock (upstream `time.Sleep(d)`).
fn let_server_ttl_elapse(d: Duration) {
    thread::sleep(d);
}

/// Waits until the server has removed every message of `stream`. JetStream enforces a stream's
/// age limit on a timer, which can run later than the limit on a busy machine, so after the
/// upstream sleep the test waits for the removal itself, for at most 10 s.
fn await_expiry(broker: &NatsBroker, stream: &str, since: i64) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let left = broker.history_since(stream, since).expect("history").unwrap_or_default();
        if left.is_empty() {
            return;
        }
        assert!(Instant::now() < deadline, "not expired 10 s after the upstream wait: {left:?}");
        thread::sleep(Duration::from_millis(100));
    }
}

fn nats_config(server: &NatsServer) -> cabby_core::broker::NatsConfig {
    let mut nconfig = new_nats_config();
    nconfig.servers = server.url();
    nconfig
}

fn msg(stream: &str, data: &str) -> StreamMessage {
    StreamMessage { stream: stream.into(), data: data.into(), ..Default::default() }
}

/// Starts a broker as upstream's history tests do: legacy subscriber, `Start`,
/// `Reset` ("Ensure no stream exists"), and a subscription to `test` ("We must
/// subscribe to receive messages from the stream").
fn history_broker(server: &NatsServer, config: &Config) -> NatsBroker {
    let broker = new_nats_broker(NatsBroadcaster::FakeLegacySubscriber, config, &nats_config(server));

    broker.start().expect("start");

    broker.reset().expect("reset");

    broker.subscribe("test");
    broker
}

/// upstream: broker/nats_test.go#TestNATSBroker_HistorySince_expiration
/// note: after each upstream sleep, waits (up to 10 s) until the server has removed the expired messages: JetStream's expiry runs on a timer and can lag the 1 s TTL on a busy machine
#[test]
fn test_nats_broker_history_since_expiration() {
    let _serial = serial();
    let server = NatsServer::start();

    let mut config = new_config();
    config.history_ttl = 1;

    let broker = history_broker(&server, &config);

    let start = unix_from_now(-10);

    let _ = broker.handle_broadcast(&msg("test", "a"));
    let _ = broker.handle_broadcast(&msg("test", "b"));

    // Stream must be expired after 1 second
    let_server_ttl_elapse(Duration::from_secs(2));
    await_expiry(&broker, "test", start);

    let _ = broker.handle_broadcast(&msg("test", "c"));
    let _ = broker.handle_broadcast(&msg("test", "d"));

    let history = broker.history_since("test", start).expect("history").unwrap_or_default();

    assert_eq!(2, history.len(), "{history:?}");
    assert_eq!(3, history[0].offset);
    assert_eq!("c", history[0].data);
    assert_eq!(4, history[1].offset);
    assert_eq!("d", history[1].data);

    // Stream must be expired after 2 seconds
    let_server_ttl_elapse(Duration::from_secs(3));
    await_expiry(&broker, "test", start);

    let history = broker.history_since("test", start).expect("history");
    assert!(history.unwrap_or_default().is_empty());

    broker.unsubscribe("test");
    broker.shutdown().expect("shutdown");
}

/// upstream: broker/nats_test.go#TestNATSBroker_HistorySince_with_limit
#[test]
fn test_nats_broker_history_since_with_limit() {
    let _serial = serial();
    let server = NatsServer::start();

    let mut config = new_config();
    config.history_limit = 2;

    let broker = history_broker(&server, &config);

    let start = unix_from_now(-10);

    for data in ["a", "b", "c"] {
        let _ = broker.handle_broadcast(&msg("test", data));
    }

    let history = broker.history_since("test", start).expect("history").unwrap_or_default();

    assert_eq!(2, history.len(), "{history:?}");
    assert_eq!(3, history[1].offset);
    assert_eq!("c", history[1].data);

    broker.unsubscribe("test");
    broker.shutdown().expect("shutdown");
}

mod test_nats_broker_history_from {
    //! The parent test's own assertions (start, reset, reading the consumer
    //! sequence) run in every subtest's setup, so each subtest also maps to it.

    use super::*;

    struct Fixture {
        broker: NatsBroker,
        offsets: Vec<u64>,
        _server: NatsServer,
        _serial: MutexGuard<'static, ()>,
    }

    fn fixture() -> Fixture {
        let serial = serial();
        let server = NatsServer::start();
        let config = new_config();

        let broker = history_broker(&server, &config);

        for data in ["y", "z", "a", "b", "c", "d", "e"] {
            let _ = broker.handle_broadcast(&msg("test", data));
        }

        // We obtain sequence numbers with some offset to ensure that we use sequence numbers
        // as stream offsets
        let offsets = consumer_sequence(&server.url(), "test", 3, 5).expect("consumer sequence");

        Fixture { broker, offsets, _server: server, _serial: serial }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            if !thread::panicking() {
                self.broker.unsubscribe("test");
                self.broker.shutdown().expect("shutdown");
            }
        }
    }

    /// upstream: broker/nats_test.go#TestNATSBroker_HistoryFrom/With_current_epoch
    /// upstream: broker/nats_test.go#TestNATSBroker_HistoryFrom
    #[test]
    fn with_current_epoch() {
        let f = fixture();
        assert_eq!(4, f.offsets[1]);

        let history = f.broker.history_from("test", &f.broker.epoch(), f.offsets[1]).expect("history");

        assert_eq!(3, history.len(), "{history:?}");
        assert_eq!(5, history[0].offset);
        assert_eq!("c", history[0].data);
        assert_eq!(6, history[1].offset);
        assert_eq!("d", history[1].data);
        assert_eq!(7, history[2].offset);
        assert_eq!("e", history[2].data);
    }

    /// upstream: broker/nats_test.go#TestNATSBroker_HistoryFrom/When_no_new_messages
    /// upstream: broker/nats_test.go#TestNATSBroker_HistoryFrom
    #[test]
    fn when_no_new_messages() {
        let f = fixture();
        let history = f.broker.history_from("test", &f.broker.epoch(), f.offsets[4]).expect("history");
        assert_eq!(0, history.len());
    }

    /// upstream: broker/nats_test.go#TestNATSBroker_HistoryFrom/When_no_stream
    /// upstream: broker/nats_test.go#TestNATSBroker_HistoryFrom
    #[test]
    fn when_no_stream() {
        let f = fixture();
        // Upstream also requires a nil history; an `Err` carries none.
        let history = f.broker.history_from("unknown", &f.broker.epoch(), f.offsets[1]);
        assert!(history.is_err(), "{history:?}");
    }

    /// upstream: broker/nats_test.go#TestNATSBroker_HistoryFrom/With_unknown_epoch
    /// upstream: broker/nats_test.go#TestNATSBroker_HistoryFrom
    #[test]
    fn with_unknown_epoch() {
        let f = fixture();
        let history = f.broker.history_from("test", "unknown", f.offsets[1]);
        assert!(history.is_err(), "{history:?}");
    }
}

/// regression-for: broker/nats_test.go#TestNATSBroker_HistorySince_expiration
/// note: Deviation D-252: `Broker::latest_message` on a real JetStream, read without a consumer: a node that has not subscribed to a stream reads its newest stored message with its position, not a transient one, and none once it is older than `history_ttl` (2 s here). A name JetStream refuses is an error. Cabby only.
#[test]
fn deviation_d252_nats_latest_message() {
    if cabby_testkit::backend() == cabby_testkit::Backend::Go {
        unimplemented!("not_observable: AnyCable's broker has no such read (D-252)");
    }
    let _serial = serial();
    let server = NatsServer::start();
    let started = |history_ttl| {
        let broker = Nats::new(None, &Config { history_ttl, ..new_config() }, &nats_config(&server));
        broker.start().expect("start");
        broker.ready(Duration::from_secs(10)).expect("ready");
        broker
    };
    let (a, b) = (started(300), started(300));
    latest_message::newest_without_a_subscription(&a, &b, "latest");
    let refused = b.latest_message("cache-orders.42").unwrap_err().message;
    assert!(refused.starts_with("failed to read the last message from JetStream"), "{refused}");
    // The stream keeps the longer age it was made with.
    a.handle_broadcast(&msg("expiring", "0")).expect("broadcast");
    latest_message::gone_once_expired(&started(2), "expiring", Duration::from_secs(2));
}

/// regression-for: broker/nats_test.go#TestNATSBroker_HistorySince_expiration
/// note: Deviation D-252: `Broker::stream_incarnation` on a real JetStream: a stream deleted and made again by the next broadcast starts at offset 1 in the same epoch, and the brokers on the server tell it from the one before; the number stays while the stream does, and is 0 without a stream. Cabby only.
#[test]
fn deviation_d252_nats_a_stream_made_again_is_another_incarnation() {
    if cabby_testkit::backend() == cabby_testkit::Backend::Go {
        unimplemented!("not_observable: AnyCable's broker has no such read (D-252)");
    }
    let _serial = serial();
    let server = NatsServer::start();
    let [a, b] = [(); 2].map(|()| {
        let broker = Nats::new(None, &new_config(), &nats_config(&server));
        broker.start().expect("start");
        broker.ready(Duration::from_secs(10)).expect("ready");
        broker
    });
    let position = |broker: &Nats| broker.latest_message("s").expect("latest").map(|last| (last.epoch, last.offset));
    let incarnation = |broker: &Nats| broker.stream_incarnation("s").expect("incarnation").expect("a number");
    assert_eq!(0, incarnation(&a));
    for data in ["a", "b"] {
        a.handle_broadcast(&msg("s", data)).expect("broadcast");
    }
    let first = incarnation(&a);
    assert_ne!(0, first);
    assert_eq!(first, incarnation(&b), "the same on every node");
    let (epoch, offset) = position(&b).expect("a message");
    assert_eq!(2, offset);

    server.delete_history_stream("s");
    assert_eq!([0, 0], [incarnation(&a), incarnation(&b)]);
    a.handle_broadcast(&msg("s", "c")).expect("broadcast");
    assert_eq!(Some((epoch, 1)), position(&b), "the same epoch");
    let second = incarnation(&b);
    assert!(![0, first].contains(&second), "{first} {second}");
    a.handle_broadcast(&msg("s", "d")).expect("broadcast");
    assert_eq!([second; 2], [incarnation(&a), incarnation(&b)]);
    let refused = b.stream_incarnation("cache-orders.42").unwrap_err().message;
    assert!(refused.starts_with("failed to read the stream from JetStream"), "{refused}");
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Sessions
/// note: A session's state is taken once for a restore: two brokers on one NATS server, the take returns the state and removes it (no broker restores or takes it again), a take the caller refuses leaves it as it was, and of 8 takes at the same moment exactly one gets it. not_observable on Go: Cabby only (`Broker::take_session`).
#[test]
fn a_session_state_is_taken_once() {
    if cabby_testkit::backend() == cabby_testkit::Backend::Go {
        unimplemented!("not_observable: Broker::take_session is Cabby's");
    }
    let _serial = serial();
    let server = NatsServer::start();
    let started = || {
        let broker = Nats::new(None, &new_config(), &nats_config(&server));
        broker.start().expect("start");
        broker.ready(JETSTREAM_READY_TIMEOUT).expect("ready");
        broker
    };
    let (a, b) = (started(), started());
    session_take::taken_once(&a, &b, "take");
    session_take::taken_once_at_the_same_moment(&a, &b, "take", 8);
    a.shutdown().expect("shutdown");
    b.shutdown().expect("shutdown");
}

/// regression-for: broker/nats_test.go#TestNATSBroker_Sessions
/// note: A batch of session touches (a server's keepalive touches) touches every session it names: a session without an entry, first in the batch, does not stop the touches of the others, is not created, and is reported as the one failure. not_observable on Go: Cabby only (`Broker::touch_sessions`).
#[test]
fn a_batch_of_touches_touches_every_session() {
    if cabby_testkit::backend() == cabby_testkit::Backend::Go {
        unimplemented!("not_observable: Broker::touch_sessions is Cabby's");
    }
    let _serial = serial();
    let server = NatsServer::start();
    let mut config = new_config();
    config.sessions_ttl = 4;
    let broker = Nats::new(None, &config, &nats_config(&server));
    broker.start().expect("start");
    broker.ready(JETSTREAM_READY_TIMEOUT).expect("ready");

    let answer = session_touch::a_batch_touches_every_entry(&broker, Duration::from_secs(4), "touch");
    broker.shutdown().expect("shutdown");

    // The missing session's touch fails, as a touch of it alone does.
    let failures = answer.expect_err("the missing session is not touched");
    assert_eq!(1, failures.failed, "{failures:?}");
    assert_eq!("failed to restore session from NATS, cause: nats: key not found", failures.first.message);
}

/// upstream: broker/nats_test.go#TestNATSBroker_Sessions
#[test]
fn test_nats_broker_sessions() {
    let _serial = serial();
    let server = NatsServer::start();

    let mut config = new_config();
    config.sessions_ttl = 1;

    let nconfig = nats_config(&server);

    let broker = new_nats_broker(NatsBroadcaster::None, &config, &nconfig);

    broker.start().expect("start");

    broker.commit_session("test123", &TestCacheable("cache-me".into())).expect("commit");

    let another_broker = new_nats_broker(NatsBroadcaster::None, &config, &nconfig);
    another_broker.start().expect("start");

    another_broker.ready(JETSTREAM_READY_TIMEOUT).expect("ready");

    let restored = another_broker.restore_session("test123").expect("restore");

    assert_eq!(Some(b"cache-me".to_vec()), restored, "Expected to restore session data");

    // Expiration
    let_server_ttl_elapse(Duration::from_secs(2));

    let expired = broker.restore_session("test123").expect("restore");
    assert_eq!(None, expired);

    broker.commit_session("test345", &TestCacheable("cache-me-again".into())).expect("commit");

    let committed = another_broker.restore_session("test345").expect("restore");

    assert_eq!(Some(b"cache-me-again".to_vec()), committed);

    // Expiration
    let_server_ttl_elapse(Duration::from_millis(500));

    broker.touch_session("test345").expect("touch");

    let_server_ttl_elapse(Duration::from_millis(500));

    let finished = another_broker.restore_session("test345").expect("restore");

    assert_eq!(Some(b"cache-me-again".to_vec()), finished);

    // Expiration
    let_server_ttl_elapse(Duration::from_secs(1));

    let finished_stale = another_broker.restore_session("test345").expect("restore");
    assert_eq!(None, finished_stale);

    // Deletion
    broker.commit_session("test567", &TestCacheable("delete-me".into())).expect("commit");

    broker.delete_session("test567").expect("delete");
    broker.delete_session("unknown").expect("delete");

    let deleted = another_broker.restore_session("test567").expect("restore");
    assert_eq!(None, deleted);

    another_broker.shutdown().expect("shutdown");
    broker.shutdown().expect("shutdown");
}

/// upstream: broker/nats_test.go#TestNATSBroker_SessionsTTLChange
#[test]
fn test_nats_broker_sessions_ttl_change() {
    let _serial = serial();
    let server = NatsServer::start();

    let mut config = new_config();
    config.sessions_ttl = 1;

    let nconfig = nats_config(&server);

    let broker = new_nats_broker(NatsBroadcaster::None, &config, &nconfig);

    broker.start().expect("start");

    broker.ready(JETSTREAM_READY_TIMEOUT).expect("ready");

    broker.commit_session("test123", &TestCacheable("cache-me".into())).expect("commit");

    let mut a_config = new_config();
    a_config.sessions_ttl = 3;

    let another_broker = new_nats_broker(NatsBroadcaster::None, &a_config, &nconfig);
    another_broker.start().expect("start");

    another_broker.ready(JETSTREAM_READY_TIMEOUT).expect("ready");

    // The session must be missing since we recreated the bucket due to TTL change
    let missing = another_broker.restore_session("test123").expect("restore");

    assert_eq!(None, missing);

    another_broker.commit_session("test234", &TestCacheable("cache-me-again".into())).expect("commit");

    let_server_ttl_elapse(Duration::from_secs(1));

    // Shouldn't fail and catch up a new bucket
    let restored = broker.restore_session("test234").expect("restore");
    assert_eq!(Some(b"cache-me-again".to_vec()), restored, "Expected to restore session data");

    // Touch session
    another_broker.touch_session("test234").expect("touch");

    let_server_ttl_elapse(Duration::from_secs(2));

    let restored_again = broker.restore_session("test234").expect("restore");
    assert!(restored_again.is_some());

    let_server_ttl_elapse(Duration::from_secs(2));

    let expired = broker.restore_session("test234").expect("restore");
    assert_eq!(None, expired);

    another_broker.shutdown().expect("shutdown");
    broker.shutdown().expect("shutdown");
}

/// Upstream's epoch test up to `anotherBroker.SetEpoch`: two brokers on one
/// server share the epoch.
fn epoch_brokers(server: &NatsServer) -> (NatsBroker, NatsBroker, String) {
    let config = new_config();

    let nconfig = nats_config(server);

    let broker = new_nats_broker(NatsBroadcaster::None, &config, &nconfig);

    broker.start().expect("start");

    broker.ready(JETSTREAM_READY_TIMEOUT).expect("ready");
    let _ = broker.reset();

    let epoch = broker.epoch();

    let another_broker = new_nats_broker(NatsBroadcaster::None, &config, &nconfig);
    another_broker.start().expect("start");

    another_broker.ready(JETSTREAM_READY_TIMEOUT).expect("ready");

    (broker, another_broker, epoch)
}

/// upstream: broker/nats_test.go#TestNATSBroker_Epoch
/// Every assertion except the node-local epoch (see `test_nats_broker_epoch_local_broker`).
#[test]
fn test_nats_broker_epoch() {
    let _serial = serial();
    let server = NatsServer::start();
    let (broker, another_broker, epoch) = epoch_brokers(&server);

    assert_eq!(epoch, another_broker.epoch());

    // Now let's test that epoch changes are picked up
    another_broker.set_epoch("new-epoch").expect("set epoch");

    assert_eq!("new-epoch", another_broker.epoch());

    // Upstream polls every 100ms for up to 2 seconds.
    let deadline = Instant::now() + Duration::from_secs(2);
    while broker.epoch() != "new-epoch" {
        assert!(Instant::now() < deadline, "Epoch change wasn't picked up");
        thread::sleep(Duration::from_millis(100));
    }

    another_broker.shutdown().expect("shutdown");
    broker.shutdown().expect("shutdown");
}

/// upstream: broker/nats_test.go#TestNATSBroker_Epoch
/// The node-local broker follows `SetEpoch` (upstream reads the unexported
/// `anotherBroker.local`).
#[test]
fn test_nats_broker_epoch_local_broker() {
    let _serial = serial();
    let server = NatsServer::start();
    let (broker, another_broker, _) = epoch_brokers(&server);

    another_broker.set_epoch("new-epoch").expect("set epoch");

    assert_eq!("new-epoch", another_broker.local_epoch());

    another_broker.shutdown().expect("shutdown");
    broker.shutdown().expect("shutdown");
}

/// regression-for: node/node_test.go#TestRestoreSessionAfterRemoteDisconnect
/// note: Deviation D-084: the NATS broker keeps the latest remote disconnect of each identifiers in a KV bucket (`_cabby_revocations_`, TTL the sessions TTL and 30 s), keyed by the identifiers' SHA-256: two brokers on one NATS server read what either writes, an earlier time written later leaves the later one, identifiers of 16 KiB are kept too, and of 8 writes at the same moment the latest stays (each write at the revision it read). not_observable on Go: Cabby only (`Broker::record_revocation`).
#[test]
fn deviation_d084_nats_keeps_the_later_remote_disconnect() {
    if cabby_testkit::backend() == cabby_testkit::Backend::Go {
        unimplemented!("not_observable: Broker::record_revocation is Cabby's");
    }
    let _serial = serial();
    let server = NatsServer::start();
    let started = || {
        let broker = Nats::new(None, &new_config(), &nats_config(&server));
        broker.start().expect("start");
        broker.ready(JETSTREAM_READY_TIMEOUT).expect("ready");
        broker
    };
    let (a, b) = (started(), started());
    revocations::keeps_the_later_time(&a, &b, "nats");
    revocations::keeps_the_later_time_at_the_same_moment(&a, &b, "nats", 8);
    a.shutdown().expect("shutdown");
    b.shutdown().expect("shutdown");
}

mod test_nats_broker_move_session {
    use super::*;
    fn fixture(test: impl FnOnce(&NatsBroker, &NatsBroker)) {
        let _serial = serial();
        let server = NatsServer::start();
        let mut config = new_config();
        config.sessions_ttl = 1;
        let nconfig = nats_config(&server);
        let start = || {
            let b = new_nats_broker(NatsBroadcaster::None, &config, &nconfig);
            b.start().unwrap();
            b.ready(JETSTREAM_READY_TIMEOUT).unwrap();
            b
        };
        let (a, b) = (start(), start());
        a.commit_session("test123", &TestCacheable("cache-me".into())).unwrap();
        test(&a, &b);
        b.shutdown().unwrap();
        a.shutdown().unwrap();
    }

    /// upstream: broker/nats_test.go#TestNATSBroker_MoveSession/Only_one_move_succeeds
    /// upstream: broker/nats_test.go#TestNATSBroker_MoveSession
    #[test]
    fn only_one_move_succeeds() {
        fixture(|a, b| {
            let barrier = std::sync::Barrier::new(10);
            let winners = std::thread::scope(|scope| {
                let workers: Vec<_> = [a, b]
                    .into_iter()
                    .cycle()
                    .take(10)
                    .map(|broker| {
                        let start = &barrier;
                        scope.spawn(move || {
                            start.wait();
                            broker.move_session("test123").unwrap()
                        })
                    })
                    .collect();
                workers.into_iter().map(|w| usize::from(w.join().unwrap())).sum::<usize>()
            });
            assert_eq!(1, winners);
            assert!(!a.move_session("unknown").unwrap());
        });
    }

    /// upstream: broker/nats_test.go#TestNATSBroker_MoveSession/Moved_session_is_not_restored_or_updated
    #[test]
    fn moved_session_is_not_restored_or_updated() {
        fixture(|a, b| {
            assert!(a.move_session("test123").unwrap());
            assert_eq!(None, b.restore_session("test123").unwrap());
            assert_eq!(
                "session moved",
                a.commit_session("test123", &TestCacheable("resurrect-me".into())).unwrap_err().message
            );
            assert_eq!(None, b.restore_session("test123").unwrap());
        });
    }

    /// upstream: broker/nats_test.go#TestNATSBroker_MoveSession/Touch_keeps_moved_session_until_expired
    #[test]
    fn touch_keeps_moved_session_until_expired() {
        fixture(|a, b| {
            assert!(a.move_session("test123").unwrap());
            let_server_ttl_elapse(Duration::from_millis(600));
            assert_eq!("session moved", a.touch_session("test123").unwrap_err().message);
            let_server_ttl_elapse(Duration::from_millis(600));
            assert_eq!(
                "session moved",
                a.commit_session("test123", &TestCacheable("resurrect-me".into())).unwrap_err().message
            );
            let_server_ttl_elapse(Duration::from_millis(1500));
            a.commit_session("test123", &TestCacheable("new-me".into())).unwrap();
            assert_eq!(Some(b"new-me".to_vec()), b.restore_session("test123").unwrap());
        });
    }
}
