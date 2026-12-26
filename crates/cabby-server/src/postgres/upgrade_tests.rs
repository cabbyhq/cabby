//! Released SQL, independent of the current migration and broker. Each tag's
//! docs/postgres.md DDL block is checked against its postgres/schema.rs.
//! Queries come from Sql::new in the tagged postgres/broker.rs with default
//! names and clock expressions expanded. Identical statements share a file.
//!
//! The tests of what this release does differently on the same schema
//! (trimming, reads, publishing in batches) are here too: they run
//! next to the released statements, on a real server.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cabby_core::broker::{Broker, Config, MOVED_SESSION, StreamPosition, revocation_key};
use cabby_core::common::{RemoteCommandMessage, StreamMessage};
use cabby_core::pubsub::{Handler, Subscriber};
use tokio_postgres::types::ToSql;

use super::connect::{ConnectSpec, runtime};
use super::{Lock, Metrics, Names, PostgresBroker, PostgresConfig, PostgresSubscriber, quote};

macro_rules! sql {
    ($name:literal) => {
        include_str!(concat!("../../tests/fixtures/postgres/", $name, ".sql"))
    };
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Release {
    V030, // v0.5.3 has the same DDL.
    V056,
    V060,
    V072,
    V080,
}
use Release::*;
const RELEASES: [Release; 5] = [V030, V056, V060, V072, V080];

fn test_url() -> Option<String> {
    let Some(mut url) = std::env::var("CABBY_TEST_POSTGRES_URL").ok().filter(|url| !url.trim().is_empty()) else {
        assert!(
            std::env::var("CABBY_REQUIRE_POSTGRES_TESTS").as_deref() != Ok("1"),
            "CABBY_REQUIRE_POSTGRES_TESTS=1 requires a nonempty CABBY_TEST_POSTGRES_URL"
        );
        eprintln!("Skipping database test without CABBY_TEST_POSTGRES_URL");
        return None;
    };
    if !url.contains("sslmode=") {
        url.push_str(if url.contains('?') { "&sslmode=disable" } else { "?sslmode=disable" });
    }
    Some(url)
}

struct Database {
    pg: PostgresConfig,
    client: tokio_postgres::Client,
}

impl Database {
    fn new(url: &str) -> Self {
        let schema = format!("upgrade_{}", cabby_core::utils::nanoid(12).replace('-', "_").to_ascii_lowercase());
        let pg = PostgresConfig { schema, url: url.into(), ..PostgresConfig::new() };
        let spec = ConnectSpec::from_config(&pg, "test").unwrap();
        let client = runtime().block_on(spec.connect("cabby schema test")).unwrap();
        let sql = format!("CREATE SCHEMA {0}; SET search_path TO {0}", quote(&pg.schema));
        runtime().block_on(client.batch_execute(&sql)).unwrap();
        Self { pg, client }
    }

    /// Another connection to the same schema.
    fn session(&self) -> tokio_postgres::Client {
        let spec = ConnectSpec::from_config(&self.pg, "test").unwrap();
        runtime().block_on(async {
            let client = spec.connect("cabby schema test").await.unwrap();
            client.batch_execute(&format!("SET search_path TO {}", quote(&self.pg.schema))).await.unwrap();
            client
        })
    }

    fn sql(&self, sql: &str) -> String {
        sql.replace("\"public\"", &quote(&self.pg.schema))
    }

    fn execute(&self, sql: &str) {
        runtime().block_on(self.client.batch_execute(&self.sql(sql))).unwrap();
    }

    fn query(&self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> tokio_postgres::Row {
        runtime().block_on(self.client.query_one(&self.sql(sql), params)).unwrap()
    }

    fn broker(&self, auto_migrate: bool) -> PostgresBroker {
        let pg = PostgresConfig { auto_migrate, ..self.pg.clone() };
        PostgresBroker::new(None, &Config::new(), &pg, Metrics::none()).unwrap()
    }

    /// A started broker with other settings.
    fn started(&self, config: &Config) -> PostgresBroker {
        let broker = PostgresBroker::new(None, config, &self.pg, Metrics::none()).unwrap();
        broker.start().unwrap();
        broker
    }

    fn install(&self, release: Release) {
        self.execute(sql!("common"));
        self.execute(if release < V060 { sql!("streams") } else { sql!("streams_epoch") });
        if release >= V056 {
            self.execute(sql!("deadline"));
        }
        if release >= V072 {
            self.execute(sql!("revocations"));
        }
        // The released migrations create the trigger only when missing.
        let trigger = "SELECT EXISTS (SELECT FROM pg_trigger WHERE tgrelid = 'cabby_broadcasts'::regclass
                                      AND tgname = 'cabby_broadcasts_notify')";
        if !self.query(trigger, &[]).get::<_, bool>(0) {
            self.execute(sql!("trigger"));
        }
    }

    fn history(&self, release: Release, stream: &str) -> Vec<(i64, String)> {
        let from = if release < V060 { sql!("from_v03") } else { sql!("from_v06") };
        let row = self.query(from, &[&stream, &300_i64, &100_i64, &0_i64]);
        let history: Vec<(i64, String)> = serde_json::from_str(row.get(4)).unwrap();
        assert_eq!(row.get::<_, i64>(1), history.last().unwrap().0);
        history
    }

    // Exercise each release's write and read paths both before upgrading
    // and when an earlier node comes back after the upgrade.
    fn write_and_read(&self, release: Release) {
        let broadcast = match release {
            V030 | V056 => sql!("broadcast_v03"),
            V060 => sql!("broadcast_v06"),
            V072 | V080 => sql!("broadcast_v07"),
        };
        for (seq, data) in [(1_i64, "one"), (2, "two")] {
            let args: &[&(dyn ToSql + Sync)] = &[&"chat", &data, &3000_i64, &"stream"];
            let row = self.query(broadcast, if release < V060 { &args[..3] } else { args });
            assert_eq!(seq, row.get::<_, i64>(0), "{release:?}");
        }
        let history = self.history(release, "chat");
        assert_eq!(vec![(1, "one".into()), (2, "two".into())], history, "{release:?}");

        let session = if release < V080 { sql!("sessions_v03") } else { sql!("sessions_v08") };
        let (commit, restore) = session.split_once("\n\n").unwrap();
        let args: &[&(dyn ToSql + Sync)] = &[&"sid", &b"cached".as_slice(), &300_000_i64, &MOVED_SESSION];
        runtime()
            .block_on(self.client.execute(&self.sql(commit), if release < V080 { &args[..3] } else { args }))
            .unwrap();
        let args: &[&(dyn ToSql + Sync)] = &[&"sid", &MOVED_SESSION];
        let row = self.query(restore, if release < V080 { &args[..1] } else { args });
        assert_eq!(b"cached", row.get::<_, &[u8]>(0));

        if release >= V072 {
            let (write, read) = sql!("disconnect").split_once("\n\n").unwrap();
            let key = revocation_key("alice");
            runtime().block_on(self.client.execute(&self.sql(write), &[&key, &123_i64, &300_000_i64])).unwrap();
            assert_eq!(123, self.query(read, &[&key]).get::<_, i64>(0));
        }
    }

    fn upgraded(&self) {
        assert_eq!("1", self.query("SELECT value FROM cabby_meta WHERE key='schema_version'", &[]).get::<_, &str>(0));
        self.execute("SELECT epoch FROM cabby_streams; SELECT identifiers_sha256 FROM cabby_revocations");
        // On older tables the index builds concurrently after startup.
        self.wait_for(
            "SELECT EXISTS (SELECT FROM pg_index WHERE indexrelid = to_regclass('cabby_streams_deadline_sec')
                            AND indrelid = 'cabby_streams'::regclass AND indisvalid)",
        );
    }

    fn wait_for(&self, sql: &str) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !self.query(sql, &[]).get::<_, bool>(0) {
            assert!(Instant::now() < deadline, "timed out waiting for {sql}");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Database {
    fn drop(&mut self) {
        let sql = format!("DROP SCHEMA {} CASCADE", quote(&self.pg.schema));
        let _ = runtime().block_on(self.client.batch_execute(&sql));
    }
}

fn publish(broker: &PostgresBroker, stream: &str) {
    broker
        .handle_broadcast(&StreamMessage { stream: stream.into(), data: "next".into(), ..Default::default() })
        .unwrap();
}

#[test]
fn upgrades_preserve_positions_and_repeated_starts_preserve_writes() {
    let Some(url) = test_url() else { return };
    for release in RELEASES {
        let db = Database::new(&url);
        db.install(release);
        db.execute("INSERT INTO cabby_meta VALUES ('epoch', 'base')");
        db.write_and_read(release);
        let broker = db.broker(true);
        broker.start().unwrap();
        db.upgraded();
        assert_eq!("base", broker.epoch());
        assert_eq!(Some(b"cached".to_vec()), broker.restore_session("sid").unwrap());
        assert_eq!((release >= V072).then_some(123), broker.revoked_at("alice").unwrap());
        let epoch = if release < V060 { "base" } else { "stream" };
        let history = broker.history_since("chat", 0).unwrap().unwrap();
        assert_eq!(
            [(1, "one"), (2, "two")],
            history.iter().map(|m| (m.offset, m.data.as_str())).collect::<Vec<_>>().as_slice(),
            "{release:?}"
        );
        assert!(history.iter().all(|m| m.epoch == epoch));
        publish(&broker, "chat");
        broker.start().unwrap();
        db.upgraded();
        let tail = broker.history_from("chat", epoch, 2).unwrap();
        assert_eq!(1, tail.len());
        assert_eq!((3, "next"), (tail[0].offset, tail[0].data.as_str()));

        // Legacy streams use the shared epoch until the next incarnation.
        db.execute("UPDATE cabby_streams SET deadline_sec = 0 WHERE stream = 'chat'");
        publish(&broker, "chat");
        let peak = broker.peak("chat").unwrap().unwrap();
        assert_eq!(1, peak.offset);
        assert_eq!(6, peak.epoch.len());
        assert_ne!(epoch, peak.epoch);
        assert_eq!(
            peak.epoch,
            db.query("SELECT epoch FROM cabby_streams WHERE stream='chat'", &[]).get::<_, String>(0)
        );
        broker.shutdown().unwrap();
    }
}

#[test]
fn two_nodes_upgrading_at_once_migrate_once() {
    let Some(url) = test_url() else { return };
    let db = Database::new(&url);
    db.install(V030);
    let key = Names::from_config(&db.pg).unwrap().lock_key(Lock::Migration);
    db.query("SELECT pg_advisory_lock($1)", &[&key]);
    let (first, second) = (db.broker(true), db.broker(true));
    std::thread::scope(|scope| {
        let a = scope.spawn(|| first.start());
        let b = scope.spawn(|| second.start());
        // Hold both starts at the migration lock before releasing either.
        db.wait_for(
            "SELECT count(*) = 2 FROM pg_locks held JOIN pg_locks waiting
            USING (locktype, database, classid, objid, objsubid)
            WHERE held.pid = pg_backend_pid() AND held.locktype = 'advisory' AND NOT waiting.granted",
        );
        db.query("SELECT pg_advisory_unlock($1)", &[&key]);
        a.join().unwrap().unwrap();
        b.join().unwrap().unwrap();
    });
    db.upgraded();
    assert_eq!(first.epoch(), second.epoch());
    publish(&first, "shared");
    assert_eq!(1, second.peak("shared").unwrap().unwrap().offset);
    first.shutdown().unwrap();
    second.shutdown().unwrap();
}

#[test]
fn without_auto_migration_the_broker_names_each_missing_object() {
    let Some(url) = test_url() else { return };
    for release in [V030, V060, V080] {
        let db = Database::new(&url);
        db.install(release);
        let schema = &db.pg.schema;
        let broker = db.broker(false);
        if release < V072 {
            assert_eq!(
                format!(
                    "failed to start Postgres broker, cause: table {schema}.cabby_revocations is missing: create it with the DDL in docs/postgres.md or set --postgres_auto_migrate=true"
                ),
                broker.start().unwrap_err().message
            );
            db.execute(sql!("revocations"));
        }
        if release < V060 {
            assert_eq!(
                format!(
                    "failed to start Postgres broker, cause: column epoch of table {schema}.cabby_streams is missing: run ALTER TABLE \"{schema}\".\"cabby_streams\" ADD COLUMN epoch TEXT or set --postgres_auto_migrate=true"
                ),
                broker.start().unwrap_err().message
            );
        } else {
            broker.start().unwrap();
            broker.shutdown().unwrap();
        }
    }
}

#[test]
fn earlier_nodes_can_prepare_read_and_write_the_current_schema() {
    let Some(url) = test_url() else { return };
    for release in RELEASES {
        let db = Database::new(&url);
        let broker = db.broker(true);
        broker.start().unwrap();
        publish(&broker, "current");
        db.install(release);
        assert_eq!(vec![(1, "next".into())], db.history(release, "current"), "{release:?}");
        db.write_and_read(release);
        assert_eq!(1, broker.peak("current").unwrap().unwrap().offset);
        assert_eq!(2, broker.peak("chat").unwrap().unwrap().offset);
        db.upgraded();
        broker.shutdown().unwrap();
    }
}

#[test]
fn newer_and_invalid_versions_are_refused_before_ddl_or_table_checks() {
    let Some(url) = test_url() else { return };
    let db = Database::new(&url);
    db.install(V080);
    // Drop a v1 table to prove version refusal runs before DDL or missing-table checks.
    db.execute("DROP TABLE cabby_revocations");
    let cases = [
        (
            "2",
            format!(
                "failed to start Postgres broker, cause: {}.cabby_meta has schema version 2, newer than this Cabby supports (1)",
                db.pg.schema
            ),
        ),
        (
            "one",
            format!(
                "failed to start Postgres broker, cause: {}.cabby_meta has invalid schema version \"one\"",
                db.pg.schema
            ),
        ),
        (
            "-1",
            format!(
                "failed to start Postgres broker, cause: {}.cabby_meta has invalid schema version \"-1\"",
                db.pg.schema
            ),
        ),
    ];
    for (raw, expected) in cases {
        db.execute(&format!("UPDATE cabby_meta SET value = '{raw}' WHERE key = 'schema_version'"));
        for auto in [true, false] {
            let error = db.broker(auto).start().unwrap_err();
            assert_eq!(expected, error.message, "raw={raw} auto={auto}");
            assert_eq!(
                raw,
                db.query("SELECT value FROM cabby_meta WHERE key='schema_version'", &[]).get::<_, &str>(0),
                "raw={raw} auto={auto}"
            );
            assert!(
                !db.query("SELECT to_regclass('cabby_revocations') IS NOT NULL", &[]).get::<_, bool>(0),
                "version refusal must run before creating tables (raw={raw} auto={auto})"
            );
        }
    }
}

/// How long after its last message a stream exists with the default
/// `history_ttl`, 300 s, and with 315 s.
const LIFETIME: i64 = 3000;
const LONGER_LIFETIME: i64 = 3150;

/// Stores a message in `stream` as Cabby 0.8 to 1.3 do, with the epoch
/// `epoch` should the stream start; returns its offset.
fn publish_as_released(db: &Database, stream: &str, lifetime: i64, epoch: &str) -> i64 {
    db.query(sql!("broadcast_v07"), &[&stream, &"released", &lifetime, &epoch]).get(0)
}

/// The offsets stored for `stream`, whether or not reads serve them.
fn stored(db: &Database, stream: &str) -> Vec<i64> {
    let sql = "SELECT COALESCE(array_agg(seq ORDER BY seq), '{}') FROM cabby_history WHERE stream = $1";
    db.query(sql, &[&stream]).get(0)
}

/// A broker that keeps the last two messages of a stream.
fn keeping_two(db: &Database) -> PostgresBroker {
    db.started(&Config { history_limit: 2, ..Config::new() })
}

/// The transaction ID the server gives next, or an earlier one that no
/// transaction seen by now has (64 bits).
fn next_transaction(db: &Database) -> i64 {
    db.query("SELECT txid_snapshot_xmax(txid_current_snapshot())", &[]).get(0)
}

/// The oldest transaction in progress on the server.
fn oldest_transaction(db: &Database) -> i64 {
    db.query("SELECT txid_snapshot_xmin(txid_current_snapshot())", &[]).get(0)
}

/// Leaves an entry below the limit in `stream` without writing the stream: a
/// pass deletes it only if it looks at the stream.
fn leave_an_entry(db: &Database, stream: &str) {
    db.execute(&format!(
        "INSERT INTO cabby_history SELECT stream, 1, last_ts_sec, 'left' FROM cabby_streams WHERE stream = '{stream}'"
    ));
}

/// After a complete pass, a node trims the streams written since, by any
/// node of any version, and no others; one that starts trims them all.
#[test]
fn trimming_looks_at_the_streams_written_since_the_last_pass() {
    let Some(url) = test_url() else { return };
    let db = Database::new(&url);
    let (first, second) = (keeping_two(&db), keeping_two(&db));
    let streams = ["quiet", "other node", "released"];
    streams.iter().for_each(|stream| (0..4).for_each(|_| publish(&first, stream)));
    let before = oldest_transaction(&db);
    assert!(first.prune().unwrap());
    let trimmed = first.trimmed(|trimmed| *trimmed).unwrap();
    assert!((before..=oldest_transaction(&db)).contains(&trimmed), "goes on from the oldest transaction open then");
    for stream in streams {
        assert_eq!(vec![3, 4], stored(&db, stream), "{stream}");
        leave_an_entry(&db, stream);
    }

    // As if no other transaction had been open on the server: one, another
    // test's, would have the next pass look at what was written since it began.
    first.trimmed(|trimmed| *trimmed = Some(next_transaction(&db)));
    publish(&second, "other node");
    publish_as_released(&db, "released", LIFETIME, "stream");
    assert!(first.prune().unwrap());
    assert_eq!(vec![4, 5], stored(&db, "other node"));
    assert_eq!(vec![4, 5], stored(&db, "released"));
    assert_eq!(vec![1, 3, 4], stored(&db, "quiet"), "not written, so not read");

    // The other node, and one that starts, have not trimmed anything yet.
    assert!(second.prune().unwrap());
    assert_eq!(vec![3, 4], stored(&db, "quiet"));
    leave_an_entry(&db, "quiet");
    let restarted = keeping_two(&db);
    assert!(restarted.prune().unwrap());
    assert_eq!(vec![3, 4], stored(&db, "quiet"));
}

/// A pass whose last one is too many transactions ago for the server to tell
/// what was written since looks at every stream: `age` takes such a
/// transaction ID for a later one, or for another.
#[test]
fn a_pass_that_cannot_tell_what_was_written_since_trims_every_stream() {
    const COMPARABLE: i64 = 1 << 31;
    let Some(url) = test_url() else { return };
    let db = Database::new(&url);
    let broker = keeping_two(&db);
    (0..4).for_each(|_| publish(&broker, "chat"));
    assert!(broker.prune().unwrap());
    let entries_after = |trimmed: i64| {
        leave_an_entry(&db, "chat");
        broker.trimmed(|t| *t = Some(trimmed));
        let before = oldest_transaction(&db);
        assert!(broker.prune().unwrap());
        assert!(broker.trimmed(|t| *t).unwrap() >= before, "the next pass goes on from this one");
        stored(&db, "chat")
    };
    let next = next_transaction(&db);
    assert_eq!(vec![1, 3, 4], entries_after(next), "comparable, and nothing was written since");
    db.execute("DELETE FROM cabby_history WHERE seq = 1");
    for (trimmed, case) in [
        (next - COMPARABLE - 9, "its age is negative"),
        (next - 2 * COMPARABLE - 5, "its age is that of an ID an epoch later"),
        (next + 1_000_000, "another server's"),
    ] {
        assert_eq!(vec![3, 4], entries_after(trimmed), "{case}");
    }

    // The oldest open transaction is within reach, the next one is not.
    leave_an_entry(&db, "chat");
    db.execute("BEGIN; SELECT txid_current()");
    (0..12).for_each(|_| publish(&broker, "other"));
    broker.trimmed(|t| *t = Some(oldest_transaction(&db) - (COMPARABLE - 1)));
    assert!(broker.prune().unwrap());
    assert_eq!(vec![3, 4], stored(&db, "chat"));
    db.execute("COMMIT");

    // Nor is the next one when the last to end is, and those since are open.
    leave_an_entry(&db, "chat");
    let open = [db.session(), db.session(), db.session()];
    for session in &open {
        runtime().block_on(session.batch_execute("BEGIN; SELECT txid_current()")).unwrap();
    }
    broker.trimmed(|t| *t = Some(next_transaction(&db) - (COMPARABLE - 1)));
    assert!(broker.prune().unwrap());
    assert_eq!(vec![3, 4], stored(&db, "chat"));
}

/// A write whose transaction spans whole passes, while later ones commit, is
/// trimmed once it commits.
#[test]
fn a_write_in_progress_during_a_pass_is_trimmed_later() {
    let Some(url) = test_url() else { return };
    let db = Database::new(&url);
    let broker = keeping_two(&db);
    let write = |count| (0..count).for_each(|_| _ = publish_as_released(&db, "slow", LIFETIME, "stream"));
    write(2);
    db.execute("BEGIN");
    write(3);
    for _ in 0..3 {
        (0..4).for_each(|_| publish(&broker, "fast"));
        assert!(broker.prune().unwrap());
    }
    db.execute("COMMIT");
    assert_eq!(vec![1, 2, 3, 4, 5], stored(&db, "slow"));
    assert!(broker.prune().unwrap());
    assert_eq!(vec![4, 5], stored(&db, "slow"));
}

/// A backlog of more than one batch is trimmed whole: a full batch does not
/// count as a complete pass.
#[test]
fn a_backlog_of_several_batches_is_trimmed() {
    let Some(url) = test_url() else { return };
    let db = Database::new(&url);
    let broker = keeping_two(&db);
    db.execute(
        "INSERT INTO cabby_streams SELECT 's' || i, 502, now.s + 3000, now.s, 'stream'
           FROM generate_series(1, 50) i, (SELECT EXTRACT(EPOCH FROM now())::bigint AS s) now;
         INSERT INTO cabby_history SELECT stream, seq, last_ts_sec, '' FROM cabby_streams, generate_series(1, 502) seq",
    );
    assert!(broker.prune().unwrap());
    assert_eq!(100, db.query("SELECT count(*) FROM cabby_history", &[]).get::<_, i64>(0));
    assert_eq!(vec![501, 502], stored(&db, "s50"));
}

/// Lets `seconds` go by without a message, as the tables have it.
fn idle(db: &Database, seconds: i64) {
    db.execute(&format!(
        "UPDATE cabby_streams SET last_ts_sec = last_ts_sec - {seconds}, deadline_sec = deadline_sec - {seconds};
         UPDATE cabby_history SET ts_sec = ts_sec - {seconds}"
    ));
}

/// Where the stream "chat" ends, as Cabby 0.8 to 1.3 read it; every one of
/// `nodes` agrees.
fn position(db: &Database, nodes: &[&PostgresBroker], case: &str) -> StreamPosition {
    let row = db.query(sql!("from_v06"), &[&"chat", &300_i64, &100_i64, &0_i64]);
    let released = match row.get::<_, Option<i64>>(1) {
        Some(offset) => StreamPosition::At { epoch: row.get(5), offset: offset.try_into().unwrap() },
        None => StreamPosition::Empty,
    };
    for node in nodes {
        assert_eq!(vec![released.clone()], node.stream_positions(&["chat"]).unwrap(), "{case}");
        let exists = node.history_since("chat", 0).unwrap().is_some();
        assert_eq!(released != StreamPosition::Empty, exists, "{case}");
    }
    released
}

/// A stream this release wrote ends for Cabby 1.3 when it does for this
/// release, 3000 s after its last message: 1.3 starts it again.
#[test]
fn a_released_node_starts_an_expired_stream_of_this_release_again() {
    let Some(url) = test_url() else { return };
    let db = Database::new(&url);
    let node = db.started(&Config::new());
    publish(&node, "chat");
    idle(&db, LIFETIME + 10);
    assert_eq!(StreamPosition::Empty, position(&db, &[&node], "expired"));
    assert_eq!(1, publish_as_released(&db, "chat", LIFETIME, "again"));
    assert_eq!(StreamPosition::At { epoch: "again".into(), offset: 1 }, position(&db, &[&node], "started again"));
}

/// A stream that Cabby 1.3 wrote with a slightly longer `history_ttl` exists
/// until the deadline it stored, also for a node with a shorter one.
#[test]
fn a_node_with_a_shorter_ttl_keeps_a_released_nodes_stream_until_its_deadline() {
    let Some(url) = test_url() else { return };
    let db = Database::new(&url);
    let node = db.started(&Config::new());
    assert_eq!(1, publish_as_released(&db, "chat", LONGER_LIFETIME, "stream"));
    idle(&db, LIFETIME + 50);
    assert_eq!(StreamPosition::At { epoch: "stream".into(), offset: 1 }, position(&db, &[&node], "100 s left"));
    publish(&node, "chat");
    assert_eq!(StreamPosition::At { epoch: "stream".into(), offset: 2 }, position(&db, &[&node], "written again"));
}

/// `deadline_sec` is the second a stream expires, whichever release and
/// `history_ttl` wrote it: every node reads the same end from it, and the next
/// message, of any node, goes on or starts again accordingly.
#[test]
fn nodes_of_any_release_and_ttl_agree_when_a_stream_expires() {
    let Some(url) = test_url() else { return };
    let db = Database::new(&url);
    let node = db.started(&Config::new());
    let longer = db.started(&Config { history_ttl: LONGER_LIFETIME / 10, ..Config::new() });
    let nodes = [&node, &longer];
    let released = |lifetime| _ = publish_as_released(&db, "chat", lifetime, &cabby_core::utils::nanoid(6));
    let writers: [(&str, i64, &dyn Fn()); 4] = [
        ("this release", LIFETIME, &|| publish(&node, "chat")),
        ("this release, longer", LONGER_LIFETIME, &|| publish(&longer, "chat")),
        ("1.3", LIFETIME, &|| released(LIFETIME)),
        ("1.3, longer", LONGER_LIFETIME, &|| released(LONGER_LIFETIME)),
    ];
    let left = "SELECT deadline_sec - last_ts_sec FROM cabby_streams WHERE stream = 'chat'";
    for (writer, lifetime, write) in writers {
        for (next_writer, _, write_next) in writers {
            for (left_of, alive) in [(10, true), (-10, false)] {
                let case = format!("written by {writer}, {left_of} s left, then by {next_writer}");
                db.execute("TRUNCATE cabby_streams, cabby_history");
                write();
                write();
                assert_eq!(lifetime, db.query(left, &[]).get::<_, i64>(0), "{case}");
                let before = position(&db, &nodes, &case);
                idle(&db, lifetime - left_of);
                assert_eq!(if alive { before.clone() } else { StreamPosition::Empty }, position(&db, &nodes, &case));
                write_next();
                let (StreamPosition::At { epoch: old, .. }, StreamPosition::At { epoch, offset }) =
                    (before, position(&db, &nodes, &case))
                else {
                    panic!("{case}: written, but empty")
                };
                assert_eq!(if alive { 3 } else { 1 }, offset, "{case}");
                assert_eq!(alive, epoch == old, "{case}");
            }
        }
    }

    // A shorter TTL does not bring a deadline closer.
    db.execute("TRUNCATE cabby_streams, cabby_history");
    publish(&longer, "chat");
    let deadline = "SELECT deadline_sec FROM cabby_streams WHERE stream = 'chat'";
    let before: i64 = db.query(deadline, &[]).get(0);
    publish(&node, "chat");
    assert_eq!(before, db.query(deadline, &[]).get::<_, i64>(0));
}

/// Nodes that find a stream expired at the same moment start it again once:
/// their messages share the new epoch and no offset.
#[test]
fn an_expired_stream_is_restarted_once_by_nodes_writing_at_once() {
    let Some(url) = test_url() else { return };
    let db = Database::new(&url);
    let nodes = [db.broker(true), db.broker(true)];
    nodes.iter().for_each(|node| node.start().unwrap());
    for round in 0..10 {
        publish(&nodes[0], "chat");
        let before = nodes[0].peak("chat").unwrap().unwrap().epoch;
        idle(&db, LIFETIME + 10);
        std::thread::scope(|scope| {
            for i in 0..8 {
                let node = &nodes[i % 2];
                scope.spawn(move || publish(node, "chat"));
            }
        });
        let history = nodes[1].history_since("chat", 0).unwrap().unwrap();
        assert_eq!(
            (1..=8).collect::<Vec<u64>>(),
            history.iter().map(|m| m.offset).collect::<Vec<_>>(),
            "round {round}"
        );
        assert!(history.iter().all(|m| m.epoch == history[0].epoch && m.epoch != before), "round {round}");
    }
}

/// The streams table gets its fillfactor when it is created and when it
/// exists without one; an operator's is kept, and nothing is set without
/// `auto_migrate`.
#[test]
fn the_streams_table_leaves_room_in_its_pages() {
    let Some(url) = test_url() else { return };
    let options =
        "SELECT COALESCE(array_to_string(reloptions, ','), '') FROM pg_class WHERE oid = 'cabby_streams'::regclass";
    let start = |db: &Database, auto_migrate| {
        let broker = db.broker(auto_migrate);
        broker.start().unwrap();
        publish(&broker, "chat");
    };

    let db = Database::new(&url);
    start(&db, true);
    assert_eq!("fillfactor=70", db.query(options, &[]).get::<_, String>(0));
    db.execute("ALTER TABLE cabby_streams SET (fillfactor = 50, autovacuum_enabled = true)");
    start(&db, true);
    assert_eq!("fillfactor=50,autovacuum_enabled=true", db.query(options, &[]).get::<_, String>(0));

    let db = Database::new(&url);
    db.install(V080);
    start(&db, false);
    assert_eq!("", db.query(options, &[]).get::<_, String>(0));
    start(&db, true);
    db.wait_for(&format!("SELECT ({options}) = 'fillfactor=70'"));
}

/// A fillfactor that an operator is setting while a node starts is kept: the
/// node looks again once it has the lock.
#[test]
fn a_fillfactor_set_during_a_start_is_kept() {
    let Some(url) = test_url() else { return };
    let db = Database::new(&url);
    db.install(V080);
    db.execute("BEGIN; ALTER TABLE cabby_streams SET (fillfactor = 53)");
    db.broker(true).start().unwrap();
    let waiting = "FROM pg_locks WHERE relation = 'cabby_streams'::regclass AND NOT granted";
    db.wait_for(&format!("SELECT EXISTS (SELECT {waiting})"));
    let node: i32 = db.query(&format!("SELECT pid {waiting}"), &[]).get(0);
    db.execute("COMMIT");
    db.wait_for(&format!("SELECT NOT EXISTS (SELECT FROM pg_stat_activity WHERE pid = {node})"));
    let options = "SELECT array_to_string(reloptions, ',') FROM pg_class WHERE oid = 'cabby_streams'::regclass";
    assert_eq!("fillfactor=53", db.query(options, &[]).get::<_, String>(0));
}

/// Reads return what was stored, byte for byte and in order.
#[test]
fn history_is_read_as_it_was_stored() {
    let Some(url) = test_url() else { return };
    let db = Database::new(&url);
    let broker = db.broker(true);
    broker.start().unwrap();
    let datas = [
        "{\"a\":[1,\"b\"]}",
        "",
        "NULL",
        "{}",
        "\"",
        "\\",
        "a,b",
        "line\nline\r\n\t",
        "h\u{e9}llo \u{1f44b}",
        " ",
        "last",
    ];
    for data in datas {
        let message = StreamMessage { stream: "it's {\"chat\"}, 1".into(), data: data.into(), ..Default::default() };
        broker.handle_broadcast(&message).unwrap();
    }
    let stream = "it's {\"chat\"}, 1";
    let peak = broker.peak(stream).unwrap().unwrap();
    assert_eq!((11, "", ""), (peak.offset, peak.stream.as_str(), peak.data.as_str()), "only the position");
    let expected = |from: usize| -> Vec<StreamMessage> {
        (from..datas.len())
            .map(|i| StreamMessage {
                stream: stream.into(),
                data: datas[i].into(),
                offset: i as u64 + 1,
                epoch: peak.epoch.clone(),
                meta: None,
            })
            .collect()
    };
    assert_eq!(expected(0), broker.history_since(stream, 0).unwrap().unwrap());
    for from in [1, 5, 10, 11] {
        assert_eq!(expected(from), broker.history_from(stream, &peak.epoch, from as u64).unwrap(), "from {from}");
    }
    assert_eq!(expected(10).pop(), broker.latest_message(stream).unwrap());
    assert_eq!(Vec::<StreamMessage>::new(), broker.history_since(stream, i64::MAX).unwrap().unwrap());
}

/// The data of the messages a subscriber gave the node.
#[derive(Default)]
struct Received(Mutex<Vec<String>>);

impl Handler for Received {
    fn broadcast(&self, message: &StreamMessage) {
        self.0.lock().unwrap().push(message.data.clone());
    }

    fn execute_remote_command(&self, _command: &RemoteCommandMessage) {}
}

/// A started subscriber on `pg`, and its metrics.
fn subscriber(pg: &PostgresConfig, node: Arc<Received>) -> (PostgresSubscriber, Arc<crate::metrics::Metrics>) {
    let registry = Arc::new(crate::metrics::Metrics::new(Vec::new(), 0));
    let pg = PostgresConfig { channel: pg.schema.clone(), ..pg.clone() };
    let subscriber = PostgresSubscriber::new(node, &pg, Metrics::register(registry.clone())).unwrap();
    subscriber.start(std::sync::mpsc::channel().0).unwrap();
    (subscriber, registry)
}

fn broadcast(subscriber: &PostgresSubscriber, data: &str) {
    let message = StreamMessage { stream: "chat".into(), data: data.into(), ..Default::default() };
    Subscriber::broadcast(subscriber, &message);
}

/// Publishes `datas` at once through a subscriber of its own; returns what
/// came back once `expected` messages have, and how many were not published.
fn round_trip(pg: &PostgresConfig, datas: &[String], expected: usize) -> (Vec<String>, u64) {
    let received = Arc::new(Received::default());
    let (subscriber, registry) = subscriber(pg, received.clone());
    Subscriber::subscribe(&subscriber, "chat");
    assert!(subscriber.probe().wait_stream("chat", Duration::from_secs(5)));
    datas.iter().for_each(|data| broadcast(&subscriber, data));
    let deadline = Instant::now() + Duration::from_secs(5);
    while received.0.lock().unwrap().len() < expected && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    // Sends what is queued, so that the count is final.
    subscriber.shutdown().unwrap();
    let got = received.0.lock().unwrap().clone();
    (got, registry.counter(super::UNPUBLISHED).unwrap().value())
}

/// A message too large for a notification: it goes through the overflow table.
fn large(name: &str) -> String {
    format!("{name}{}", "l".repeat(super::pubsub::INLINE_LIMIT))
}

/// Messages published together arrive each once and in order: equal ones,
/// which PostgreSQL would deliver once per transaction, and those too large
/// for a notification.
#[test]
fn messages_published_together_all_arrive_in_order() {
    let Some(url) = test_url() else { return };
    let db = Database::new(&url);
    let datas: Vec<String> = (0..400)
        .map(|i| match i % 40 {
            0..6 => "equal".into(),
            20 => large(&i.to_string()),
            _ => i.to_string(),
        })
        .collect();
    assert_eq!((datas.clone(), 0), round_trip(&db.pg, &datas, datas.len()));
}

/// Rewrites a PostgreSQL URI or libpq key/value connection string to target `name`.
fn database_url(url: &str, name: &str) -> String {
    let trimmed = url.trim_start();
    if let Some(scheme_len) = trimmed
        .starts_with("postgres://")
        .then_some("postgres://".len())
        .or_else(|| trimmed.starts_with("postgresql://").then_some("postgresql://".len()))
    {
        let (base, query) = trimmed.split_once('?').map_or((trimmed, None), |(b, q)| (b, Some(q)));
        let server = match base[scheme_len..].find('/') {
            Some(slash) => &base[..scheme_len + slash],
            None => base,
        };
        let filtered: Vec<&str> = query
            .into_iter()
            .flat_map(|q| q.split('&'))
            .filter(|pair| !pair.is_empty() && pair.split_once('=').is_none_or(|(k, _)| k != "dbname"))
            .collect();
        if filtered.is_empty() { format!("{server}/{name}") } else { format!("{server}/{name}?{}", filtered.join("&")) }
    } else {
        format!("{url} dbname={name}")
    }
}

/// A database in LATIN1, whose server refuses messages it can't hold; dropped
/// with this.
struct Latin1 {
    admin: Database,
    url: String,
}

impl Latin1 {
    /// A message that it refuses.
    const REFUSED: &str = "\u{6f22}";

    fn new(url: &str) -> Self {
        let admin = Database::new(url);
        let name = admin.pg.schema.clone();
        let target_url = database_url(url, &name);
        // Validate the rewritten connection string before creating the database
        // so a malformed URL can never leave an orphan database behind.
        ConnectSpec::from_config(&PostgresConfig { url: target_url.clone(), ..PostgresConfig::new() }, "test")
            .expect("valid LATIN1 test URL");
        admin.execute(&format!(
            "CREATE DATABASE {} ENCODING 'LATIN1' LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0",
            quote(&name)
        ));
        Self { admin, url: target_url }
    }
}

impl Drop for Latin1 {
    fn drop(&mut self) {
        let name = self.admin.pg.schema.clone();
        let drop_sql = format!("DROP DATABASE IF EXISTS {}", quote(&name));
        let result: Result<(), tokio_postgres::Error> = runtime().block_on(async {
            for attempt in 0..20 {
                self.admin
                    .client
                    .execute(
                        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
                        &[&name],
                    )
                    .await?;
                match self.admin.client.batch_execute(&drop_sql).await {
                    Ok(()) => return Ok(()),
                    Err(err)
                        if attempt < 19
                            && err.code() == Some(&tokio_postgres::error::SqlState::OBJECT_IN_USE) =>
                    {
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                    Err(err) => return Err(err),
                }
            }
            Ok(())
        });
        if let Err(err) = result {
            if std::thread::panicking() {
                eprintln!("failed to drop LATIN1 test database {name}: {err}");
            } else {
                panic!("failed to drop LATIN1 test database {name}: {err}");
            }
        }
    }
}

#[test]
fn latin1_database_url_rewrites_uri_and_kv_strings() {
    let cases = [
        ("postgres://u:p@127.0.0.1:5432/postgres?sslmode=disable", "postgres://u:p@127.0.0.1:5432/db1?sslmode=disable"),
        ("postgres://127.0.0.1:5432/postgres", "postgres://127.0.0.1:5432/db1"),
        ("postgresql://127.0.0.1:5432?sslmode=disable", "postgresql://127.0.0.1:5432/db1?sslmode=disable"),
        ("postgresql://localhost?dbname=postgres&sslmode=disable", "postgresql://localhost/db1?sslmode=disable"),
        (
            "host=localhost dbname=postgres sslmode=disable application_name='https://example.test'",
            "host=localhost dbname=postgres sslmode=disable application_name='https://example.test' dbname=db1",
        ),
    ];
    for (input, expected) in cases {
        let rewritten = database_url(input, "db1");
        assert_eq!(rewritten, expected);
        let parsed: tokio_postgres::Config = rewritten.parse().unwrap();
        assert_eq!(parsed.get_dbname(), Some("db1"));
        ConnectSpec::from_config(&PostgresConfig { url: rewritten, ..PostgresConfig::new() }, "test").unwrap();
    }
}

/// A message the server refuses (its encoding can't hold it) is lost alone,
/// not with those it was published with.
#[test]
fn a_refused_message_does_not_take_others_with_it() {
    let Some(url) = test_url() else { return };
    let latin1 = Latin1::new(&url);
    let db = Database::new(&latin1.url);
    let datas: Vec<String> =
        (0..200).map(|i| if i % 50 == 49 { format!("{}{i}", Latin1::REFUSED) } else { format!("\u{e9}{i}") }).collect();
    let kept: Vec<String> = datas.iter().filter(|d| !d.starts_with(Latin1::REFUSED)).cloned().collect();
    let got = round_trip(&db.pg, &datas, kept.len());
    assert_eq!((kept, 4), got);
}

/// A publisher that a shutdown stops in the middle of a batch has counted the
/// messages of the batch that had failed before, besides those it leaves.
#[test]
fn a_shutdown_mid_batch_counts_what_had_failed_and_what_is_left() {
    const LOCK: &str = "BEGIN; LOCK TABLE cabby_pubsub_overflow IN ACCESS EXCLUSIVE MODE";
    let Some(url) = test_url() else { return };
    let latin1 = Latin1::new(&url);
    let db = Database::new(&latin1.url);
    let (subscriber, registry) = subscriber(&db.pg, Arc::default());
    let locks = |held: usize, waiting: usize| {
        db.wait_for(&format!(
            "SELECT count(*) FILTER (WHERE granted) = {held} AND count(*) FILTER (WHERE NOT granted) = {waiting}
               FROM pg_locks WHERE relation = 'cabby_pubsub_overflow'::regclass"
        ));
    };

    // The publisher waits to store a large message; behind it, another
    // session waits for the table.
    db.execute(LOCK);
    broadcast(&subscriber, &large("first"));
    locks(1, 1);
    let other = Arc::new(db.session());
    let locked = {
        let other = other.clone();
        runtime().spawn(async move { other.batch_execute(LOCK).await })
    };
    locks(1, 2);
    // One batch: a row of messages, one of which is refused, then a large one.
    (0..7).for_each(|i| broadcast(&subscriber, &i.to_string()));
    broadcast(&subscriber, Latin1::REFUSED);
    broadcast(&subscriber, &large("second"));
    // The first large message is stored, the other session has the table, and
    // the publisher waits again, for the end of the batch.
    db.execute("COMMIT");
    runtime().block_on(locked).unwrap().unwrap();
    locks(1, 1);

    subscriber.shutdown_within(Duration::from_millis(100)).unwrap();
    assert_eq!(2, registry.counter(super::UNPUBLISHED).unwrap().value(), "the refused one and the second large one");
    assert_eq!(1, registry.counter(super::ERRORS).unwrap().value());
    runtime().block_on(other.batch_execute("ROLLBACK")).unwrap();
}
