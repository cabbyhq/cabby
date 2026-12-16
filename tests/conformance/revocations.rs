//! Deviation D-084: remote disconnects kept across restarts. A remote
//! disconnect refuses the restore of every session of its identifiers
//! authenticated before it (and within a second after); the broker keeps it
//! (the later time of those written) for the sessions TTL and 30 s, so a
//! server that restarts, or another server, refuses those restores too. A
//! remote disconnect the HTTP broadcast endpoint answers 201 for is kept
//! before the answer. A broker that cannot tell its remote disconnects
//! refuses the restore, and the client is authenticated again. Each case runs
//! with the Redis broker (one Redis, and a Redis Cluster), the Postgres
//! broker, the NATS broker and, where one server is enough, the SQLite
//! broker. Cabby only: the Go arm is not observable.

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use cabby_core::broker::{Broker, Config, Nats, NatsConfig, revocation_key};
use cabby_testkit::cable_client::CableClient;
use cabby_testkit::fake_rpc::{FakeRpc, Method, Reply};
use cabby_testkit::nats::NatsServer;
use cabby_testkit::postgres::PgScope;
use cabby_testkit::publish::nats_publish;
use cabby_testkit::raw_http::{self, EventStream};
use cabby_testkit::revocations::nats_subject;
use cabby_testkit::services::{self, RedisScope};
use cabby_testkit::sqlite_broker::{self as ext, DEADLINE, DataDir};
use cabby_testkit::sut::Sut;
use cabby_testkit::sync::Gate;
use serde_json::{Value, json};

/// A restore refuses sessions authenticated up to a second after a remote
/// disconnect (Cabby's `CLOCK_MARGIN`); a session authenticated past this
/// is not refused.
const PAST_THE_MARGIN: Duration = Duration::from_millis(1200);
/// What a revocation written by a test holds when it is not a time.
const NOT_A_TIME: &str = "not a time";

/// The store a broker keeps its sessions and remote disconnects in.
pub(crate) enum Store {
    Redis(RedisScope),
    Cluster { prefix: String },
    Postgres(PgScope),
    Sqlite(DataDir),
    Nats { server: NatsServer, observer: Nats },
}

impl Store {
    pub(crate) fn redis(tag: &str) -> Self {
        Store::Redis(services::redis().scope(tag))
    }

    fn cluster(tag: &str) -> Self {
        Store::Cluster { prefix: services::unique(tag) }
    }

    fn postgres(tag: &str) -> Self {
        cabby_testkit::postgres::rust_only();
        Store::Postgres(PgScope::new(tag))
    }

    fn sqlite(tag: &str) -> Self {
        Store::Sqlite(DataDir::new(tag))
    }

    /// A NATS server of its own: the broker's buckets are named the same on
    /// every server. `observer` reads the sessions the servers cache.
    pub(crate) fn nats() -> Self {
        let server = NatsServer::start();
        let observer = Nats::new(None, &Config::new(), &NatsConfig { servers: server.url(), ..NatsConfig::new() });
        observer.start().expect("start");
        observer.ready(Duration::from_secs(30)).expect("JetStream ready");
        Store::Nats { server, observer }
    }

    /// The broker (and the pub/sub servers on it share) of a server.
    fn args(&self) -> Vec<String> {
        match self {
            Store::Redis(scope) => cabby_testkit::redis_broker::server_args(scope, &[]),
            Store::Cluster { prefix } => vec![
                "--broadcast_adapter=http".to_owned(),
                "--broker=redis".to_owned(),
                format!("--redis_url={}", services::redis_cluster().url),
                format!("--redis_broker_key_prefix={prefix}"),
            ],
            Store::Postgres(scope) => {
                let config = scope.config();
                vec![
                    "--broadcast_adapter=http".to_owned(),
                    "--broker=postgres".to_owned(),
                    "--pubsub=postgres".to_owned(),
                    format!("--postgres_url={}", config.url),
                    format!("--postgres_schema={}", config.schema),
                    format!("--postgres_channel={}", config.channel),
                ]
            }
            Store::Sqlite(dir) => ext::server_args(&dir.db(), &[]),
            Store::Nats { server, .. } => vec![
                "--broadcast_adapter=http".to_owned(),
                "--broker=nats".to_owned(),
                "--pubsub=nats".to_owned(),
                format!("--nats_servers={}", server.url()),
            ],
        }
    }

    /// The cache entry of the session `sid`, as text.
    fn session(&self, sid: &str) -> Option<String> {
        let sid = sid.rsplit_once("--").map_or(sid, |(id, _)| id);
        match self {
            Store::Redis(scope) => scope.command(&["GET", &format!("{}:sess:{sid}", scope.prefix)]).ok()?.as_text(),
            Store::Cluster { prefix } => {
                services::redis_cluster().keyed_command(&["GET", &format!("{prefix}:sess:{sid}")]).ok()?.as_text()
            }
            Store::Postgres(scope) => scope.scalar(&format!(
                "SELECT convert_from(data, 'UTF8') FROM {} WHERE sid = '{sid}'",
                scope.table("sessions")
            )),
            Store::Sqlite(dir) => ext::session_data(&dir.db(), sid),
            Store::Nats { observer, .. } => {
                observer.restore_session(sid).ok()?.map(|data| String::from_utf8_lossy(&data).into_owned())
            }
        }
    }

    /// Waits for the signed entry, including asynchronous SQLite writes.
    fn await_cached(&self, sid: &str) {
        let (_, token) = sid.rsplit_once("--").unwrap();
        services::wait_until("the signed session's cache entry", DEADLINE, || {
            (serde_json::from_str::<Value>(&self.session(sid)?).ok()?["tok"] == token).then_some(())
        })
        .unwrap_or_else(|e| panic!("{e:#}"));
    }

    /// Writes `value` as the remote disconnect of `identifiers` straight
    /// into the store, over what is there (another server's write, or one
    /// that is not a time).
    fn keep(&self, identifiers: &str, value: &str) {
        let key = revocation_key(identifiers);
        match self {
            Store::Redis(scope) => {
                scope.command(&["SET", &format!("{}:rev:{key}", scope.prefix), value, "EX", "330"]).expect("SET");
            }
            Store::Cluster { prefix } => {
                let key = format!("{prefix}:rev:{key}");
                services::redis_cluster().keyed_command(&["SET", &key, value, "EX", "330"]).expect("SET");
            }
            Store::Postgres(scope) => scope.execute(&format!(
                "INSERT INTO {} VALUES ('{key}', {value}, (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint + 330000) \
                 ON CONFLICT (identifiers_sha256) DO UPDATE SET revoked_at = EXCLUDED.revoked_at",
                scope.table("revocations"),
            )),
            Store::Sqlite(dir) => {
                let value = value.parse::<i64>().map_or_else(|_| format!("'{value}'"), |at| at.to_string());
                let sql =
                    format!("INSERT OR REPLACE INTO revocations VALUES ('{key}', {value}, {})", ext::unix_now_ms() + 330_000);
                ext::open_db(&dir.db()).execute_batch(&sql).expect("a revocation written");
            }
            Store::Nats { server, .. } => {
                let addr = SocketAddr::from(([127, 0, 0, 1], server.port));
                nats_publish(addr, &nats_subject(identifiers), value).expect("a KV put");
            }
        }
    }

    /// The time (unix microseconds) the store keeps as the remote disconnect
    /// of `identifiers`, if any.
    pub(crate) fn kept(&self, identifiers: &str) -> Option<i64> {
        match self {
            Store::Redis(scope) => scope
                .command(&["GET", &format!("{}:rev:{}", scope.prefix, revocation_key(identifiers))])
                .ok()?
                .as_text()?
                .parse()
                .ok(),
            Store::Nats { observer, .. } => observer.revoked_at(identifiers).expect("a read of the bucket"),
            Store::Sqlite(dir) => ext::open_db(&dir.db())
                .query_row(
                    "SELECT revoked_at FROM revocations WHERE identifiers_sha256 = ?1",
                    [revocation_key(identifiers)],
                    |row| row.get::<_, i64>(0),
                )
                .ok(),
            Store::Cluster { .. } | Store::Postgres(_) => {
                unimplemented!("not a case of these tests")
            }
        }
    }

    /// Leaves the store unable to tell the remote disconnects of
    /// `identifiers`: what it keeps for them is not a time (Postgres, whose
    /// column takes only times: the table is gone).
    fn unable_to_tell(&self, identifiers: &str) {
        match self {
            Store::Postgres(_) => self.unable_to_keep(identifiers),
            other => other.keep(identifiers, NOT_A_TIME),
        }
    }

    /// Leaves the store unable to keep a remote disconnect of `identifiers`:
    /// its key holds a hash (Redis), or the table is gone (Postgres, SQLite).
    fn unable_to_keep(&self, identifiers: &str) {
        match self {
            Store::Redis(scope) => {
                let key = format!("{}:rev:{}", scope.prefix, revocation_key(identifiers));
                scope.command(&["HSET", &key, "not", "a time"]).expect("HSET");
            }
            Store::Postgres(scope) => {
                scope.execute(&format!("ALTER TABLE {} RENAME TO cabby_revocations_gone", scope.table("revocations")));
            }
            Store::Sqlite(dir) => ext::open_db(&dir.db()).execute_batch("DROP TABLE revocations").expect("dropped"),
            Store::Cluster { .. } | Store::Nats { .. } => unimplemented!("not a case of these tests"),
        }
    }
}

/// The Connect reply that authenticates a connection as `identifiers` and
/// welcomes it with its session ID.
fn welcome_as(identifiers: &str) -> Reply {
    let identifiers = identifiers.to_owned();
    Reply::with(move |call| {
        let sid = call.meta("sid").or_else(|| call.meta("x-anycable-meta-sid")).unwrap_or_default().to_owned();
        cabby_core::protos::ConnectionResponse {
            status: cabby_core::protos::Status::Success as i32,
            identifiers: identifiers.clone(),
            transmissions: vec![json!({"type": "welcome", "sid": sid}).to_string()],
            ..Default::default()
        }
        .into()
    })
}

/// An application that authenticates every connection as `identifiers` and
/// welcomes it with its session ID.
pub(crate) fn app(identifiers: &str) -> FakeRpc {
    let fake = FakeRpc::start();
    fake.on(Method::Connect).reply(welcome_as(identifiers));
    fake
}

/// Identifiers of their own for the test `tag`.
pub(crate) fn identifiers(tag: &str) -> String {
    json!({"user": services::unique(tag)}).to_string()
}

pub(crate) fn start(store: &Store, fake: &FakeRpc) -> Sut {
    start_with(store.args(), fake)
}

/// A server with the arguments `args` on `fake`.
fn start_with(mut args: Vec<String>, fake: &FakeRpc) -> Sut {
    args.extend([
        format!("--rpc_host={}", fake.http_url()),
        "--public_streams".to_owned(),
        "--disconnect_mode=never".to_owned(),
        "--metrics_http=/metrics".to_owned(),
        "--debug".to_owned(),
    ]);
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    Sut::try_start(&args, &[]).unwrap_or_else(|e| panic!("{e:#}"))
}

/// A session of `sut`, subscribed and gone, with its entry in the
/// store: its session ID.
pub(crate) fn session_gone(store: &Store, sut: &Sut) -> String {
    let (mut client, welcome) = ext::connect(sut, None);
    ext::subscribe(&mut client, &services::unique("chat"));
    let sid = welcome["sid"].as_str().expect("sid in the welcome").to_owned();
    drop(client);
    store.await_cached(&sid);
    sid
}

/// Restores `prev_sid` on `sut`: the welcome.
pub(crate) fn restore(sut: &Sut, prev_sid: &str) -> Value {
    let (_client, welcome): (CableClient, Value) = ext::connect(sut, Some(prev_sid));
    welcome
}

/// The remote disconnect of `identifiers`, sent to the HTTP broadcast
/// endpoint of `sut`: its answer's status.
pub(crate) fn remote_disconnect(sut: &Sut, identifiers: &str) -> u16 {
    let addr = SocketAddr::from(([127, 0, 0, 1], sut.broadcast_port));
    let body = json!({"command": "disconnect", "payload": {"identifier": identifiers, "reconnect": true}}).to_string();
    let headers = [("Content-Type", "application/json")];
    raw_http::request(addr, "POST", "/_broadcast", &headers, Some(body.as_bytes())).expect("broadcast request").status
}

/// Restores `prev_sid` on `sut` and asserts the restore is refused for a
/// remote disconnect: the client is authenticated again, with a new session.
pub(crate) fn assert_refused_as_disconnected(sut: &Sut, fake: &FakeRpc, prev_sid: &str) {
    let connects = fake.call_count(Method::Connect);
    let welcome = restore(sut, prev_sid);
    assert_eq!(None, welcome["restored"].as_bool(), "{welcome}");
    assert_eq!(connects + 1, fake.call_count(Method::Connect), "authenticated again");
    let line = format!("old_sid={}", prev_sid.rsplit_once("--").unwrap().0);
    let deadline = Instant::now() + DEADLINE;
    while !sut.process.output().lines().any(|l| l.contains("not restored: disconnected remotely") && l.contains(&line))
    {
        assert!(Instant::now() < deadline, "no refusal for a remote disconnect logged:\n{}", sut.process.output());
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn assert_restored(sut: &Sut, prev_sid: &str) {
    let welcome = restore(sut, prev_sid);
    assert_eq!(Some(true), welcome["restored"].as_bool(), "{welcome}");
}

pub(crate) fn unix_now_micros() -> i64 {
    ext::unix_now_ms() * 1000
}

/// The value of `anycable_go_<name>` on the metrics endpoint.
pub(crate) fn metric(sut: &Sut, name: &str) -> Option<u64> {
    let r = raw_http::request(sut.addr(), "GET", "/metrics", &[], None).expect("metrics request");
    let body = String::from_utf8_lossy(&r.body).into_owned();
    let prefix = format!("anycable_go_{name} ");
    body.lines().find_map(|l| l.strip_prefix(&prefix)).and_then(|v| v.trim().parse().ok())
}

/// Two servers A and B on `store`. A remote disconnect at t1, sent to A,
/// reaches both servers; two sessions authenticated past t1 and its margin
/// are cached; another server's remote disconnect at t2, later, is in the
/// store only. The sessions are refused on A and on B: the later time
/// decides. A session authenticated past t2 and its margin is restored.
fn assert_the_later_time_decides(store: &Store, tag: &str) {
    let ids = identifiers(tag);
    let fake = app(&ids);
    let (a, b) = (start(store, &fake), start(store, &fake));
    assert_eq!(201, remote_disconnect(&a, &ids));
    std::thread::sleep(PAST_THE_MARGIN);
    let (on_a, on_b) = (session_gone(store, &a), session_gone(store, &b));

    store.keep(&ids, &unix_now_micros().to_string());
    assert_refused_as_disconnected(&a, &fake, &on_a);
    assert_refused_as_disconnected(&b, &fake, &on_b);

    std::thread::sleep(PAST_THE_MARGIN);
    let later = session_gone(store, &b);
    assert_restored(&a, &later);
}

/// A server on `store` answers 201 for the remote disconnect of a session
/// cached (its entry released) and is killed at once (SIGKILL). A new server
/// on `store` refuses the restore of the session, and restores a session
/// authenticated past the remote disconnect and its margin.
fn assert_kept_across_a_restart(store: &Store, tag: &str) {
    let ids = identifiers(tag);
    let fake = app(&ids);
    let mut first = start(store, &fake);
    let sid = session_gone(store, &first);
    assert_eq!(201, remote_disconnect(&first, &ids));
    ext::kill_hard(&mut first);

    let second = start(store, &fake);
    assert!(store.session(&sid).is_some(), "the session's entry outlasts the server");
    std::thread::sleep(PAST_THE_MARGIN);
    let later = session_gone(store, &second);
    assert_refused_as_disconnected(&second, &fake, &sid);
    assert_restored(&second, &later);
}

/// A server on `store` that cannot tell the remote disconnects of a session
/// cached refuses its restore: the client is authenticated again, and the
/// refusal counts with the reason `revocation_store`.
fn assert_unable_to_tell_refuses(store: &Store, tag: &str) {
    let ids = identifiers(tag);
    let fake = app(&ids);
    let sut = start(store, &fake);
    let sid = session_gone(store, &sut);
    assert_eq!(Some(0), metric(&sut, "failed_session_restores_revocation_store_total"));
    store.unable_to_tell(&ids);

    let connects = fake.call_count(Method::Connect);
    let welcome = restore(&sut, &sid);
    assert_eq!(None, welcome["restored"].as_bool(), "{welcome}");
    assert_eq!(connects + 1, fake.call_count(Method::Connect), "authenticated again");
    assert_eq!(Some(1), metric(&sut, "failed_session_restores_revocation_store_total"));
    assert_eq!(Some(1), metric(&sut, "failed_session_restores_total"));
}

/// regression-for: node/node_test.go#TestRestoreSessionAfterRemoteDisconnect
/// note: Deviation D-084: two cabby processes with --broker=redis; a remote disconnect at t1 reaches both, and another server's later one at t2 is in Redis only (written there by the test); a session authenticated between t1 and t2 (past t1's 1 s margin) is refused on either server, with a new session through the application; a session authenticated past t2 and its margin is restored.
/// note: not_observable on Go: AnyCable rejects --broker=redis (Unsupported broker adapter: redis).
#[test]
fn deviation_d084_redis_the_later_remote_disconnect_decides() {
    cabby_testkit::redis_broker::rust_only();
    assert_the_later_time_decides(&Store::redis("d084-later"), "d084-later");
}

/// regression-for: node/node_test.go#TestRestoreSessionAfterRemoteDisconnect
/// note: Deviation D-084: as `deviation_d084_redis_the_later_remote_disconnect_decides`, on a real three-node Redis Cluster (each key read and written on its own node).
/// note: not_observable on Go: AnyCable rejects --broker=redis (Unsupported broker adapter: redis).
#[test]
fn deviation_d084_redis_cluster_the_later_remote_disconnect_decides() {
    cabby_testkit::redis_broker::rust_only();
    let store = Store::cluster("d084later");
    assert_the_later_time_decides(&store, "d084-later");
    let Store::Cluster { prefix } = &store else { unreachable!() };
    services::redis_cluster().delete_keys(prefix);
}

/// regression-for: node/node_test.go#TestRestoreSessionAfterRemoteDisconnect
/// note: Deviation D-084: as `deviation_d084_redis_the_later_remote_disconnect_decides`, with the Postgres broker and Postgres pub/sub (the later time in `cabby_revocations`).
/// note: not_observable on Go: AnyCable has no Postgres adapters (D-070, D-071).
#[test]
fn deviation_d084_postgres_the_later_remote_disconnect_decides() {
    assert_the_later_time_decides(&Store::postgres("d084later"), "d084-later");
}

/// regression-for: node/node_test.go#TestRestoreSessionAfterRemoteDisconnect
/// note: Deviation D-084: as `deviation_d084_redis_the_later_remote_disconnect_decides`, with the NATS broker and NATS pub/sub on a NATS server of the test's own (the later time in the KV bucket `_cabby_revocations_`).
/// note: not_observable on Go: Cabby only (`Broker::record_revocation`).
#[test]
fn deviation_d084_nats_the_later_remote_disconnect_decides() {
    ext::rust_only();
    assert_the_later_time_decides(&Store::nats(), "d084-later");
}

/// A server on `store` that cannot keep a remote disconnect still
/// disconnects the sessions it ends, and the HTTP broadcast endpoint answers
/// 503: disconnected now, not kept across restarts. Returns the server, for
/// its metrics and output: the fake application it asks is gone by then.
pub(crate) fn assert_not_kept_still_disconnects(store: &Store, tag: &str) -> Sut {
    let ids = identifiers(tag);
    let fake = app(&ids);
    let sut = start(store, &fake);
    let (mut client, _) = ext::connect(&sut, None);
    ext::subscribe(&mut client, &services::unique("chat"));
    store.unable_to_keep(&ids);

    assert_eq!(503, remote_disconnect(&sut, &ids));
    let disconnect = client.receive_within(DEADLINE).expect("the disconnect");
    assert_eq!(json!({"type": "disconnect", "reason": "remote", "reconnect": true}), disconnect);
    sut
}

/// regression-for: node/node_test.go#TestRestoreSessionAfterRemoteDisconnect
/// note: Deviation D-084: one cabby with --broker=redis whose Redis cannot keep a remote disconnect (its key holds a hash): the HTTP broadcast of the remote disconnect is answered 503, and the connected session of the identifiers gets the remote disconnect all the same.
/// note: not_observable on Go: AnyCable rejects --broker=redis (Unsupported broker adapter: redis).
#[test]
fn deviation_d084_redis_a_remote_disconnect_not_kept_still_disconnects() {
    cabby_testkit::redis_broker::rust_only();
    assert_not_kept_still_disconnects(&Store::redis("d084-unkept"), "d084-unkept");
}

/// regression-for: node/node_test.go#TestRestoreSessionAfterRemoteDisconnect
/// note: Deviation D-084: as `deviation_d084_redis_a_remote_disconnect_not_kept_still_disconnects`, with the Postgres broker, whose `cabby_revocations` table is renamed away.
/// note: not_observable on Go: AnyCable has no Postgres adapters (D-070, D-071).
#[test]
fn deviation_d084_postgres_a_remote_disconnect_not_kept_still_disconnects() {
    assert_not_kept_still_disconnects(&Store::postgres("d084unkept"), "d084-unkept");
}

/// regression-for: node/node_test.go#TestRestoreSessionAfterRemoteDisconnect
/// note: Deviation D-084: as `deviation_d084_redis_a_remote_disconnect_not_kept_still_disconnects`, with the SQLite broker, whose `revocations` table is dropped. (The SQLite broker reads remote disconnects from memory, so it always tells them while it runs: it has no case of a broker that cannot tell.)
/// note: not_observable on Go: AnyCable rejects --broker=sqlite.
#[test]
fn deviation_d084_sqlite_a_remote_disconnect_not_kept_still_disconnects() {
    ext::rust_only();
    assert_not_kept_still_disconnects(&Store::sqlite("d084-unkept"), "d084-unkept");
}

/// regression-for: node/node_test.go#TestRestoreSessionAfterRemoteDisconnect
/// note: Deviation D-084: one cabby with --broker=redis answers 201 for the HTTP broadcast of a remote disconnect, and is killed (SIGKILL) at once; a new cabby on the same Redis refuses the restore of a session of the identifiers cached before (its entry still there), with a new session through the application, and restores a session authenticated past the remote disconnect and its 1 s margin.
/// note: not_observable on Go: AnyCable rejects --broker=redis (Unsupported broker adapter: redis).
#[test]
fn deviation_d084_redis_a_remote_disconnect_is_kept_across_a_restart() {
    cabby_testkit::redis_broker::rust_only();
    assert_kept_across_a_restart(&Store::redis("d084-restart"), "d084-restart");
}

/// regression-for: node/node_test.go#TestRestoreSessionAfterRemoteDisconnect
/// note: Deviation D-084: as `deviation_d084_redis_a_remote_disconnect_is_kept_across_a_restart`, on a real three-node Redis Cluster.
/// note: not_observable on Go: AnyCable rejects --broker=redis (Unsupported broker adapter: redis).
#[test]
fn deviation_d084_redis_cluster_a_remote_disconnect_is_kept_across_a_restart() {
    cabby_testkit::redis_broker::rust_only();
    let store = Store::cluster("d084restart");
    assert_kept_across_a_restart(&store, "d084-restart");
    let Store::Cluster { prefix } = &store else { unreachable!() };
    services::redis_cluster().delete_keys(prefix);
}

/// regression-for: node/node_test.go#TestRestoreSessionAfterRemoteDisconnect
/// note: Deviation D-084: as `deviation_d084_redis_a_remote_disconnect_is_kept_across_a_restart`, with the Postgres broker.
/// note: not_observable on Go: AnyCable has no Postgres adapters (D-070, D-071).
#[test]
fn deviation_d084_postgres_a_remote_disconnect_is_kept_across_a_restart() {
    assert_kept_across_a_restart(&Store::postgres("d084restart"), "d084-restart");
}

/// regression-for: node/node_test.go#TestRestoreSessionAfterRemoteDisconnect
/// note: Deviation D-084: with the SQLite broker on one file, a graceful restart (SIGTERM) keeps the cached session on disk and keeps the remote disconnect in `revocations` (written before the 201, without the write queue): the restarted server refuses the restore because of the kept remote disconnect, and restores a session authenticated past it and its 1 s margin; an unclean stop (SIGKILL) discards cached sessions while keeping the remote disconnect.
/// note: not_observable on Go: AnyCable rejects --broker=sqlite.
#[test]
fn deviation_d084_sqlite_a_remote_disconnect_is_kept_across_a_restart() {
    ext::rust_only();
    let store = Store::sqlite("d084-restart");
    let ids = identifiers("d084-restart");
    let fake = app(&ids);

    // Graceful restart: cached session survives on disk, so the kept remote disconnect refuses it.
    let mut first = start(&store, &fake);
    let sid = session_gone(&store, &first);
    assert_eq!(201, remote_disconnect(&first, &ids));
    ext::stop_gracefully(&mut first);

    let mut second = start(&store, &fake);
    assert!(store.session(&sid).is_some(), "the session's entry outlasts a clean stop");
    std::thread::sleep(PAST_THE_MARGIN);
    let later = session_gone(&store, &second);
    assert_refused_as_disconnected(&second, &fake, &sid);
    assert_restored(&second, &later);

    // Unclean stop (SIGKILL): cached sessions are discarded on reopen.
    let before_kill = session_gone(&store, &second);
    assert_eq!(201, remote_disconnect(&second, &ids));
    ext::kill_hard(&mut second);

    let third = start(&store, &fake);
    assert!(store.session(&before_kill).is_none(), "unclean restart discards cached sessions");
    assert!(store.kept(&ids).is_some(), "unclean restart keeps the remote disconnect");
    let connects = fake.call_count(Method::Connect);
    let welcome = restore(&third, &before_kill);
    assert_eq!(None, welcome["restored"].as_bool(), "{welcome}");
    assert_eq!(connects + 1, fake.call_count(Method::Connect), "authenticated again");
}

/// regression-for: node/node_test.go#TestRestoreSessionAfterRemoteDisconnect
/// note: Deviation D-084: as `deviation_d084_redis_a_remote_disconnect_is_kept_across_a_restart`, with the NATS broker on a NATS server of the test's own.
/// note: not_observable on Go: Cabby only (`Broker::record_revocation`).
#[test]
fn deviation_d084_nats_a_remote_disconnect_is_kept_across_a_restart() {
    ext::rust_only();
    assert_kept_across_a_restart(&Store::nats(), "d084-restart");
}

/// regression-for: node/node_test.go#TestRestoreSessionAfterRemoteDisconnect
/// note: Deviation D-084: one cabby with --broker=redis whose Redis holds, for the identifiers of a session cached, a remote disconnect that is not a time: the restore is refused, the client gets a new session through the application, and failed_session_restores_revocation_store_total counts 1 (failed_session_restores_total too).
/// note: not_observable on Go: AnyCable rejects --broker=redis (Unsupported broker adapter: redis).
#[test]
fn deviation_d084_redis_a_broker_that_cannot_tell_refuses_the_restore() {
    cabby_testkit::redis_broker::rust_only();
    assert_unable_to_tell_refuses(&Store::redis("d084-untold"), "d084-untold");
}

/// regression-for: node/node_test.go#TestRestoreSessionAfterRemoteDisconnect
/// note: Deviation D-084: as `deviation_d084_redis_a_broker_that_cannot_tell_refuses_the_restore`, on a real three-node Redis Cluster.
/// note: not_observable on Go: AnyCable rejects --broker=redis (Unsupported broker adapter: redis).
#[test]
fn deviation_d084_redis_cluster_a_broker_that_cannot_tell_refuses_the_restore() {
    cabby_testkit::redis_broker::rust_only();
    let store = Store::cluster("d084untold");
    assert_unable_to_tell_refuses(&store, "d084-untold");
    let Store::Cluster { prefix } = &store else { unreachable!() };
    services::redis_cluster().delete_keys(prefix);
}

/// regression-for: node/node_test.go#TestRestoreSessionAfterRemoteDisconnect
/// note: Deviation D-084: as `deviation_d084_redis_a_broker_that_cannot_tell_refuses_the_restore`, with the Postgres broker, whose `cabby_revocations` table is renamed away.
/// note: not_observable on Go: AnyCable has no Postgres adapters (D-070, D-071).
#[test]
fn deviation_d084_postgres_a_broker_that_cannot_tell_refuses_the_restore() {
    assert_unable_to_tell_refuses(&Store::postgres("d084untold"), "d084-untold");
}

/// regression-for: node/node_test.go#TestRestoreSessionAfterRemoteDisconnect
/// note: Deviation D-084: as `deviation_d084_redis_a_broker_that_cannot_tell_refuses_the_restore`, with the NATS broker on a NATS server of the test's own.
/// note: not_observable on Go: Cabby only (`Broker::record_revocation`).
#[test]
fn deviation_d084_nats_a_broker_that_cannot_tell_refuses_the_restore() {
    ext::rust_only();
    assert_unable_to_tell_refuses(&Store::nats(), "d084-untold");
}

/// regression-for: node/node_test.go#TestRestoreSessionAfterRemoteDisconnect
/// note: Deviation D-084: as `deviation_d084_redis_a_remote_disconnect_is_kept_across_a_restart`, but the remote disconnect's key is deleted before the new server starts, as an evicting `maxmemory-policy` may do: the new server restores the session (docs/redis-broker.md asks for `noeviction`).
/// note: not_observable on Go: AnyCable rejects --broker=redis (Unsupported broker adapter: redis).
#[test]
fn deviation_d084_redis_an_evicted_remote_disconnect_reads_as_none() {
    cabby_testkit::redis_broker::rust_only();
    let store = Store::redis("d084-evicted");
    let ids = identifiers("d084-evicted");
    let fake = app(&ids);
    let mut first = start(&store, &fake);
    let sid = session_gone(&store, &first);
    assert_eq!(201, remote_disconnect(&first, &ids));
    ext::kill_hard(&mut first);
    let Store::Redis(scope) = &store else { unreachable!() };
    scope.command(&["DEL", &format!("{}:rev:{}", scope.prefix, revocation_key(&ids))]).expect("DEL");

    let second = start(&store, &fake);
    assert_restored(&second, &sid);
}

/// Identifiers of their own for `tag`, and an application that holds each
/// Connect call at its gate, then authenticates the connection as them.
fn held_connects(tag: &str) -> (String, FakeRpc, Gate) {
    let ids = identifiers(tag);
    let fake = FakeRpc::start();
    let gate = fake.gate();
    fake.on(Method::Connect).held_by(&gate).reply(welcome_as(&ids));
    (ids, fake, gate)
}

/// Runs `request` on a thread of its own; while its Connect call is held at
/// `gate`, a remote disconnect of `ids` is delivered. Its result once the
/// Connect answers.
fn during_a_remote_disconnect<T: Send + 'static>(
    sut: &Sut,
    gate: &Gate,
    ids: &str,
    request: impl FnOnce(SocketAddr) -> T + Send + 'static,
) -> T {
    let addr = sut.addr();
    let requesting = std::thread::spawn(move || request(addr));
    gate.await_held(1, DEADLINE);
    assert_eq!(201, remote_disconnect(sut, ids));
    gate.release_one();
    requesting.join().expect("the request")
}

/// A server with the memory broker whose application holds each Connect
/// call at a gate. A connection's Connect is held while a remote disconnect
/// of its identifiers is sent (answered 201 once delivered); once the
/// Connect answers, the session gets its welcome, then the remote
/// disconnect, and counts in `disconnects_total{reason="remote"}`. A
/// connection whose Connect starts after the remote disconnect is accepted
/// and gets broadcasts.
/// regression-for: node/node_test.go#TestAuthenticatedRacesWithDisconnect
/// note: Deviation D-213: one cabby with the memory broker and the HTTP broadcast endpoint; the fake application holds the Connect call at a gate (no sleeps) while the remote disconnect is delivered.
/// note: not_observable on Go: a Cabby deviation.
#[test]
fn deviation_d213_a_remote_disconnect_refuses_a_connect_in_flight() {
    if cabby_testkit::backend::backend() == cabby_testkit::backend::Backend::Go {
        unimplemented!("not_observable: a Cabby deviation (D-213)");
    }
    let (ids, fake, gate) = held_connects("d213");
    let sut = start_with(vec!["--broadcast_adapter=http".to_owned()], &fake);
    let mut client = during_a_remote_disconnect(&sut, &gate, &ids, |addr| ext::connect_to(addr, None).0);
    let msg = client.receive_within(DEADLINE).expect("the remote disconnect");
    assert_eq!(json!({"type": "disconnect", "reason": "remote", "reconnect": true}), msg);
    assert_eq!(Some(1), metric(&sut, r#"disconnects_total{reason="remote"}"#));

    gate.release_one();
    let (mut later, _) = ext::connect(&sut, None);
    let stream = services::unique("d213");
    ext::subscribe(&mut later, &stream);
    ext::broadcast(&sut, &stream, "after");
    assert_eq!(json!("after"), later.receive_within(DEADLINE).expect("the broadcast")["message"]);
    assert_eq!(Some(1), metric(&sut, r#"disconnects_total{reason="remote"}"#), "the later session stays");
}

/// As `deviation_d213_a_remote_disconnect_refuses_a_connect_in_flight`, over
/// SSE: a GET and a POST each get their welcome, then the remote disconnect,
/// and the response ends; no subscription is made for them.
/// regression-for: node/node_test.go#TestAuthenticatedRacesWithDisconnect
/// note: Deviation D-213: one cabby with `--sse`, the memory broker and the HTTP broadcast endpoint; the fake application holds the Connect call at a gate (no sleeps) while the remote disconnect is delivered.
/// note: not_observable on Go: a Cabby deviation.
#[test]
fn deviation_d213_sse_a_remote_disconnect_refuses_a_connect_in_flight() {
    if cabby_testkit::backend::backend() == cabby_testkit::backend::Backend::Go {
        unimplemented!("not_observable: a Cabby deviation (D-213)");
    }
    let (ids, fake, gate) = held_connects("d213-sse");
    let sut = start_with(vec!["--broadcast_adapter=http".to_owned(), "--sse".to_owned()], &fake);
    let stream = services::unique("d213-sse");
    let subscribe =
        json!({"command": "subscribe", "identifier": json!({"channel": "$pubsub", "stream_name": stream}).to_string()});
    let requests = [
        ("GET", format!("/events?stream={stream}"), None),
        ("POST", "/events".to_owned(), Some(subscribe.to_string())),
    ];
    for (n, (method, target, body)) in requests.into_iter().enumerate() {
        let mut events = during_a_remote_disconnect(&sut, &gate, &ids, move |addr| {
            EventStream::open(addr, method, &target, &[], body.as_deref().map(str::as_bytes)).expect("a response")
        });
        assert_eq!(200, events.status, "{method}");
        let mut next = || events.next_event(DEADLINE).expect("an event, or the end");
        assert!(next().is_some_and(|e| e.starts_with("event: welcome\n")), "{method}: the welcome");
        let disconnect = next().expect("the remote disconnect");
        assert!(
            disconnect.contains(r#""type":"disconnect","reason":"remote","reconnect":true"#),
            "{method}: {disconnect}"
        );
        assert_eq!(None, next(), "{method}: the response ends");
        assert_eq!(Some(n as u64 + 1), metric(&sut, r#"disconnects_total{reason="remote"}"#), "{method}");
    }
    assert!(!sut.process.output().contains("failed to subscribe"), "{}", sut.process.output());
}

/// As `deviation_d213_a_remote_disconnect_refuses_a_connect_in_flight`, over
/// Durable Streams: a catch-up read, a long poll and an SSE read of a stream
/// with history are each refused (`401`) without its history.
/// regression-for: node/node_test.go#TestAuthenticatedRacesWithDisconnect
/// note: Deviation D-213: one cabby with `--ds`, the memory broker and the HTTP broadcast endpoint; the fake application holds the Connect call at a gate (no sleeps) while the remote disconnect is delivered.
/// note: not_observable on Go: a Cabby deviation.
#[test]
fn deviation_d213_ds_a_remote_disconnect_refuses_a_connect_in_flight() {
    if cabby_testkit::backend::backend() == cabby_testkit::backend::Backend::Go {
        unimplemented!("not_observable: a Cabby deviation (D-213)");
    }
    let (ids, fake, gate) = held_connects("d213-ds");
    let args = ["--broadcast_adapter=http", "--ds", "--broker=memory"].map(str::to_owned).to_vec();
    let sut = start_with(args, &fake);
    let stream = services::unique("d213-ds");
    ext::broadcast(&sut, &stream, "kept");
    let reads = ["offset=-1", "offset=-1&live=long-poll", "offset=-1&live=sse"];
    for query in reads {
        let target = format!("/ds/{stream}?{query}");
        let res = during_a_remote_disconnect(&sut, &gate, &ids, move |addr| {
            raw_http::request_until(addr, "GET", &target, &[], None, Instant::now() + DEADLINE)
        })
        .unwrap_or_else(|e| panic!("{query}: {e:#}"));
        assert_eq!((401, false), (res.status, res.text().contains("kept")), "{query}: {}", res.text());
    }
}

/// regression-for: node/node_test.go#TestRestoreSessionDisconnectsMoved/Disconnected_on_touch
/// regression-for: node/node_test.go#TestRestoreSessionAfterRemoteDisconnect
/// note: D-237 and D-084. Across all five brokers a failed credential leaves the entry usable, a move closes only its former owner and a remote disconnect refuses both credentials. Cabby's additional brokers and debug output are not observable on Go.
#[test]
fn a_session_moves_once_and_a_remote_disconnect_covers_its_successor() {
    ext::rust_only();
    let exercise = |mut args: Vec<String>| {
        let ids = identifiers("move");
        let fake = app(&ids);
        args.push("--sessions_ttl=4".into());
        let sut = start_with(args, &fake);
        let (mut old, first) = ext::connect(&sut, None);
        let stream = services::unique("moves");
        ext::subscribe(&mut old, &stream);
        let signed = first["sid"].as_str().unwrap();
        let (bare, token) = signed.rsplit_once("--").unwrap();
        assert_eq!(26, token.len());
        assert!(token.bytes().all(|b| b.is_ascii_uppercase() || matches!(b, b'2'..=b'7')));
        for invalid in [bare.to_owned(), format!("{bare}--"), format!("{bare}--WRONGTOKEN")] {
            assert_eq!(None, restore(&sut, &invalid).get("restored"));
        }
        let count = fake.call_count(Method::Connect);
        assert_eq!(4, count);
        let (mut new, second) = ext::connect(&sut, Some(signed));
        assert_eq!(true, second["restored"]);
        assert_eq!(count, fake.call_count(Method::Connect));
        let next = second["sid"].as_str().unwrap();
        let (_, next_token) = next.rsplit_once("--").unwrap();
        assert_ne!(token, next_token);
        assert_eq!(
            json!({"type":"disconnect","reason":"session_moved","reconnect":true}),
            old.receive_within(DEADLINE).expect("moved on keepalive")
        );
        assert_eq!(201, remote_disconnect(&sut, &ids));
        assert_eq!(
            json!({"type":"disconnect","reason":"remote","reconnect":true}),
            new.receive_within(DEADLINE).expect("remote disconnect")
        );
        for credential in [signed, next] {
            assert_eq!(None, restore(&sut, credential).get("restored"));
        }
        assert_eq!(count + 2, fake.call_count(Method::Connect));
        let log = sut.process.output();
        assert!(log.contains(&format!("old_sid={bare}")));
        for secret in [token, next_token, "WRONGTOKEN"] {
            assert_eq!(0, log.matches(secret).count(), "restore token in debug logs");
        }
    };
    exercise(vec!["--broadcast_adapter=http".into(), "--broker=memory".into()]);
    for store in [Store::sqlite("move"), Store::redis("move"), Store::postgres("move"), Store::nats()] {
        exercise(store.args());
    }
}
