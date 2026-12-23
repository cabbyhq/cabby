//! Ownership of a node and its sessions across shutdown.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::time::Duration;

use cabby_core::broker::{self, Broker};
use cabby_core::common::{Message, RemoteDisconnectMessage, StreamMessage};
use cabby_core::encoders::SentFrame;
use cabby_core::pubsub::Subscriber;

use super::session_cache_tests::RecordingBroker;
use super::test_support::{Fixture, TestDatabase, assert_node_dropped, wait_until};
use super::*;
use crate::pusher::users::{self, UserSubscription};
use crate::rpc::Context;

const WAIT: Duration = Duration::from_secs(5);

fn stop(node: Arc<Node>) {
    let weak = Arc::downgrade(&node);
    node.shutdown(&Context::default().with_timeout(WAIT)).unwrap();
    drop(node);
    assert_node_dropped(&weak, WAIT);
}

#[test]
fn an_idle_node_is_released() {
    let node = Node::new(Config::new(), vec![]);
    node.start().unwrap();
    stop(node);
}

#[test]
fn a_connected_session_releases_its_node() {
    let f = Fixture::new();
    let session = Arc::downgrade(&f.session("client"));
    assert_eq!(1, f.node.size());
    stop(f.node);
    wait_until("the connected session to drop", || session.upgrade().is_none());
}

#[test]
fn a_session_can_outlive_its_executor_target() {
    let f = Fixture::new();
    let session = f.session("client");
    let executor = f.node.weak();
    let ping = Message { command: "ping".into(), ..Default::default() };
    assert!(executor.is_inline(&ping));
    assert!(executor.clock().is_some());
    stop(f.node);

    assert!(!executor.is_inline(&ping));
    assert!(executor.clock().is_none());
    assert!(!executor.admits_deep_message(&session));
    executor.handle_command(&session, &Message::default()).unwrap();
    session.read_message(br#"{"command":"ping"}"#).unwrap();
    session.detach_from_node();
}

#[test]
fn a_session_owns_its_custom_executor() {
    struct Commands(Arc<AtomicUsize>);
    impl Executor for Commands {
        fn handle_command(&self, _: &Arc<Session>, _: &Message) -> Result<(), NodeError> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }

        fn disconnect(&self, _: &Arc<Session>) -> Result<(), NodeError> {
            Ok(())
        }
    }

    let f = Fixture::new();
    let count = Arc::new(AtomicUsize::new(0));
    let session = f.client("client", vec![SessionOption::Executor(Arc::new(Commands(count.clone())))]);
    stop(f.node);
    session.read_message(br#"{"command":"ping"}"#).unwrap();
    assert_eq!(1, count.load(Ordering::Relaxed));
}

#[test]
fn a_drain_can_leave_closed_sessions_after_the_hub_empties() {
    for cancelled in [false, true] {
        let f = Fixture::new();
        let session = f.session("drained");
        session.mark_disconnectable(true);
        let weak = Arc::downgrade(&session);
        f.node.leave_for_shutdown(session);
        assert_eq!(0, f.node.size());
        let ctx = Context::default().with_timeout(WAIT);
        if cancelled {
            ctx.cancel.cancel();
        }
        f.node.shutdown(&ctx).unwrap();
        assert_eq!(usize::from(!cancelled), f.disconnect_calls());
        wait_until("shutdown releases the drained session", || weak.upgrade().is_none());
        let node = Arc::downgrade(&f.node);
        drop(f);
        assert_node_dropped(&node, WAIT);
    }
}

#[test]
fn queued_touches_are_discarded_while_the_broker_is_busy() {
    let f = Fixture::new();
    let broker = RecordingBroker::new();
    f.node.set_broker(broker.clone());
    let first = f.client("first", vec![]);
    first.mark_authenticated(Some(1), None);
    first.set_resume_interval(WAIT);
    broker.stall();
    f.node.queue_session_touch(&first);
    broker.wait_stalled(1);
    let queued = f.session("queued");
    f.node.queue_session_touch(&queued);
    assert!(queued.touch_queued.load(Ordering::Relaxed));
    f.node.shutdown(&Context::default().with_timeout(WAIT)).unwrap();
    f.node.queue_session_touch(&queued);
    assert!(!queued.touch_queued.load(Ordering::Relaxed));
    let weak = Arc::downgrade(&f.node);
    drop(f);
    assert_node_dropped(&weak, WAIT);
    broker.resume();
}

#[test]
fn shutdown_empties_a_rate_limited_disconnect_queue() {
    let f = Fixture::new();
    let config = DisconnectQueueConfig { workers_num: 1, rate: 1, ..DisconnectQueueConfig::new() };
    let queue = Arc::new(DisconnectQueue::new(f.node.clone(), &config));
    f.node.set_disconnector(queue.clone());
    let worker = {
        let queue = queue.clone();
        std::thread::spawn(move || queue.run())
    };
    let mut sessions = Vec::new();
    for i in 0..50 {
        let s = f.client(&i.to_string(), vec![]);
        sessions.push(Arc::downgrade(&s));
        queue.enqueue(s).unwrap();
    }
    wait_until("a worker holds a session", || queue.size() < 50);
    f.node.shutdown(&Context::default().with_timeout(Duration::from_millis(100))).unwrap();
    assert_eq!(0, queue.size());
    worker.join().unwrap().unwrap();
    wait_until("queued and held sessions to drop", || sessions.iter().all(|s| s.upgrade().is_none()));
    let weak = Arc::downgrade(&f.node);
    drop(f);
    assert_node_dropped(&weak, WAIT);
}

#[test]
fn a_memory_presenter_does_not_own_the_node() {
    let node = Node::new(Config::new(), vec![]);
    let broker = Arc::new(broker::Memory::new(
        None,
        Some(node.weak_presenter()),
        &broker::Config::new(),
        Arc::new(broker::SystemClock),
    ));
    node.set_broker(broker.clone());
    broker.start().unwrap();
    stop(node);
    broker.shutdown().unwrap();
}

#[test]
fn a_subscriber_can_outlive_the_node() {
    let node = Node::new(Config::new(), vec![]);
    let subscriber = Arc::new(LegacySubscriber::new(node.weak_subscriber_handler()));
    node.set_subscriber(subscriber.clone());
    stop(node);
    Subscriber::broadcast(&*subscriber, &StreamMessage::default());
}

#[test]
fn a_sqlite_presenter_does_not_own_the_node() {
    let db = TestDatabase::new();
    let node = Node::new(Config::new(), vec![]);
    let broker = Arc::new(
        broker::SqliteBroker::open(
            None,
            Some(node.weak_presenter()),
            &broker::Config::new(),
            &broker::SqliteOptions::new(db.path()),
            Arc::new(broker::SystemClock),
            Arc::new(broker::NoopObserver),
        )
        .unwrap(),
    );
    node.set_broker(broker.clone());
    broker.start().unwrap();
    stop(node);
    broker.shutdown().unwrap();
}

#[test]
fn shutdown_waits_for_a_remote_disconnect_revocation() {
    let node = Node::new(Config::new(), vec![]);
    let weak = Arc::downgrade(&node);
    let broker = RecordingBroker::new();
    node.set_broker(broker.clone());
    broker.stall();
    node.remote_disconnect(&RemoteDisconnectMessage { identifier: "client".into(), reconnect: false });
    broker.wait_stalled(1);
    let (tx, rx) = mpsc::channel();
    let stopping = std::thread::spawn(move || {
        node.shutdown(&Context::default().with_timeout(WAIT)).unwrap();
        tx.send(node.broker().revoked_at("client").unwrap()).unwrap();
    });
    let early = rx.recv_timeout(Duration::from_millis(100));
    broker.resume();
    assert!(matches!(early, Err(mpsc::RecvTimeoutError::Timeout)));
    assert!(rx.recv_timeout(WAIT).unwrap().is_some());
    stopping.join().unwrap();
    assert_node_dropped(&weak, WAIT);
}

#[test]
fn deviation_d247_webhook_worker_does_not_own_the_node() {
    let node = Node::new(Config::new(), vec![]);
    let config = crate::pusher::Config {
        app_id: "app".into(),
        app_key: "key".into(),
        secret: "secret".into(),
        webhook_url: "http://example.org".into(),
        ..crate::pusher::Config::new()
    };
    let runtime = crate::server::runtime_handle();
    let metrics = crate::metrics::Metrics::new(Vec::new(), 0);
    let worker = crate::pusher::webhooks::Worker::start(&config, &node, None, &metrics, &runtime).unwrap();
    node.start().unwrap();
    stop(node);
    runtime.block_on(worker.shutdown(WAIT)).unwrap();
}

/// D-250: neither the thread that shares the node's Pusher channels nor the
/// hub's observer keeps the node, and the node keeps no finished cluster.
#[test]
fn deviation_d250_a_pusher_cluster_does_not_own_the_node() {
    use crate::pusher::cluster::Cluster;
    use crate::pusher::cluster::tests::{Backend, Memory, TIMING};

    let node = Node::new(Config::new(), vec![]);
    let config = crate::pusher::Config {
        app_id: "app".into(),
        app_key: "key".into(),
        secret: "secret".into(),
        webhook_url: "http://example.org".into(),
        ..crate::pusher::Config::new()
    };
    let runtime = crate::server::runtime_handle();
    let metrics = crate::metrics::Metrics::new(Vec::new(), 0);
    let cluster = Cluster::new(Arc::<Memory>::default().store("a"), TIMING);
    cluster.observe(node.hub());
    let worker = crate::pusher::webhooks::Worker::start(&config, &node, Some(&cluster), &metrics, &runtime).unwrap();
    cluster.start().unwrap();
    node.start().unwrap();
    // The cluster still runs.
    stop(node);
    cluster.finish(WAIT);
    let weak = Arc::downgrade(&cluster);
    drop(cluster);
    wait_until("the cluster to drop", || weak.upgrade().is_none());
    runtime.block_on(worker.shutdown(WAIT)).unwrap();
}

#[test]
fn deviation_d251_a_signed_in_user_does_not_own_the_node() {
    let f = Fixture::new();
    let session = f.session("client");
    let command = UserSubscription::message("42", Some("{}".into()), SentFrame::text("{}"));
    let executor = f.node.weak();
    f.pubsub.activate(&users::stream("42"));
    executor.handle_command(&session, &command).unwrap();
    assert_eq!(1, f.node.hub().streams_size());
    assert!(session.is_signed_in());
    let weak = Arc::downgrade(&session);
    drop(session);
    stop(f.node);
    wait_until("the signed-in session to drop", || weak.upgrade().is_none());
}
