//! Released SQL, independent of the current migration and broker. Each tag's
//! docs/postgres.md DDL block is checked against its postgres/schema.rs.
//! Queries come from Sql::new in the tagged postgres/broker.rs with default
//! names and clock expressions expanded. Identical statements share a file.
//!
//! The tests of what this release does differently on the same schema
//! (trimming, deadlines, reads, publishing in batches) are here too: they run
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

/// Writes `count` messages to `stream` as Cabby 0.8 to 1.3 do.
fn publish_as_released(db: &Database, stream: &str, count: usize) {
    for _ in 0..count {
        db.query(sql!("broadcast_v07"), &[&stream, &"released", &3000_i64, &"stream"]);
    }
}

/// The offsets stored for `stream`, whether or not reads serve them.
fn stored(db: &Database, stream: &str) -> Vec<i64> {
    let sql = "SELECT COALESCE(array_agg(seq ORDER BY seq), '{}') FROM cabby_history WHERE stream = $1";
    db.query(sql, &[&stream]).get(0)
}

/// A broker that keeps the last two messages of a stream.
fn keeping_two(db: &Database) -> PostgresBroker {
    let config = Config { history_limit: 2, ..Config::new() };
    let broker = PostgresBroker::new(None, &config, &db.pg, Metrics::none()).unwrap();
    broker.start().unwrap();
    broker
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
    // A transaction still open on the server, another test's, makes the next
    // pass look again at what was written since it began.
    db.wait_for(
        "SELECT txid_snapshot_xmin(txid_current_snapshot()) % (1::bigint << 32) > max(xmin::text::bigint)
           FROM cabby_streams",
    );
    assert!(first.prune().unwrap());
    for stream in streams {
        assert_eq!(vec![3, 4], stored(&db, stream), "{stream}");
        leave_an_entry(&db, stream);
    }

    publish(&second, "other node");
    publish_as_released(&db, "released", 1);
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

/// A write whose transaction spans whole passes, while later ones commit, is
/// trimmed once it commits.
#[test]
fn a_write_in_progress_during_a_pass_is_trimmed_later() {
    let Some(url) = test_url() else { return };
    let db = Database::new(&url);
    let broker = keeping_two(&db);
    publish_as_released(&db, "slow", 2);
    db.execute("BEGIN");
    publish_as_released(&db, "slow", 3);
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

/// `deadline_sec` moves once per `history_ttl` (300 s), so that the
/// broadcasts between write no index entry, and never leaves a stream less
/// than its lifetime (3000 s).
#[test]
fn broadcasts_leave_a_deadline_that_is_far_enough() {
    let Some(url) = test_url() else { return };
    let db = Database::new(&url);
    let broker = db.broker(true);
    broker.start().unwrap();
    let left = "SELECT deadline_sec - last_ts_sec FROM cabby_streams WHERE stream = 'chat'";
    let deadline = "SELECT deadline_sec FROM cabby_streams WHERE stream = 'chat'";
    let set = |seconds: i64| {
        db.execute(&format!(
            "UPDATE cabby_streams SET deadline_sec = EXTRACT(EPOCH FROM clock_timestamp())::bigint + {seconds}"
        ));
    };
    publish(&broker, "chat");
    assert_eq!(3300, db.query(left, &[]).get::<_, i64>(0));

    set(3030);
    let before: i64 = db.query(deadline, &[]).get(0);
    publish(&broker, "chat");
    assert_eq!(before, db.query(deadline, &[]).get::<_, i64>(0));

    set(2999);
    publish(&broker, "chat");
    assert_eq!(3300, db.query(left, &[]).get::<_, i64>(0));

    // A node with a longer history_ttl wrote it.
    set(9000);
    let before: i64 = db.query(deadline, &[]).get(0);
    publish(&broker, "chat");
    publish_as_released(&db, "chat", 1);
    assert_eq!(before, db.query(deadline, &[]).get::<_, i64>(0));
    assert_eq!(5, broker.peak("chat").unwrap().unwrap().offset);
}

/// A stream ends 3000 s (10 x `history_ttl`) after its last message, however
/// much later its deadline is, for every read and for the next broadcast; one
/// whose deadline another version or another `history_ttl` wrote keeps it.
#[test]
fn streams_expire_on_time_though_their_deadline_is_later() {
    let Some(url) = test_url() else { return };
    let db = Database::new(&url);
    let broker = db.broker(true);
    broker.start().unwrap();
    for (age, lifetime, alive) in [
        (2990, 3300, true),
        (3010, 3300, false),
        // Cabby 1.3's deadline.
        (2990, 3000, true),
        (3010, 3000, false),
        // A history_ttl of 600 s.
        (3310, 6000, true),
    ] {
        let case = format!("last message {age} s ago, deadline {lifetime} s after it");
        db.execute("TRUNCATE cabby_streams, cabby_history");
        publish(&broker, "chat");
        publish(&broker, "chat");
        let epoch = broker.peak("chat").unwrap().unwrap().epoch;
        db.execute(&format!(
            "UPDATE cabby_streams SET last_ts_sec = last_ts_sec - {age}, deadline_sec = last_ts_sec - {age} + {lifetime}"
        ));
        let position = broker.stream_positions(&["chat"]).unwrap();
        let from = broker.history_from("chat", &epoch, 1).map(|m| m.len()).map_err(|e| e.message);
        let since = broker.history_since("chat", 0).unwrap().map(|m| m.len());
        let latest = broker.latest_message("chat").unwrap().map(|m| m.offset);
        publish(&broker, "chat");
        let next = broker.peak("chat").unwrap().unwrap();
        if alive {
            assert_eq!(vec![StreamPosition::At { epoch: epoch.clone(), offset: 2 }], position, "{case}");
            assert_eq!((Ok(1), Some(2), Some(2)), (from, since, latest), "{case}");
            assert_eq!((3, &epoch), (next.offset, &next.epoch), "{case}");
        } else {
            assert_eq!(vec![StreamPosition::Empty], position, "{case}");
            assert_eq!((Err("stream not found".into()), None, None), (from, since, latest), "{case}");
            assert_eq!(1, next.offset, "{case}");
            assert_ne!(epoch, next.epoch, "{case}");
        }
    }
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
        db.execute("UPDATE cabby_streams SET last_ts_sec = last_ts_sec - 3010, deadline_sec = deadline_sec - 3010");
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

/// Publishes `datas` at once through a subscriber of its own; returns what
/// came back once `expected` messages have, and how many were not published.
fn round_trip(pg: &PostgresConfig, datas: &[String], expected: usize) -> (Vec<String>, u64) {
    let received = Arc::new(Received::default());
    let registry = Arc::new(crate::metrics::Metrics::new(Vec::new(), 0));
    let subscriber = PostgresSubscriber::new(received.clone(), pg, Metrics::register(registry.clone())).unwrap();
    subscriber.start(std::sync::mpsc::channel().0).unwrap();
    Subscriber::subscribe(&subscriber, "chat");
    assert!(subscriber.probe().wait_stream("chat", Duration::from_secs(5)));
    for data in datas {
        Subscriber::broadcast(
            &subscriber,
            &StreamMessage { stream: "chat".into(), data: data.clone(), ..Default::default() },
        );
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    while received.0.lock().unwrap().len() < expected && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    // Sends what is queued, so that the count is final.
    subscriber.shutdown().unwrap();
    let got = received.0.lock().unwrap().clone();
    (got, registry.counter(super::UNPUBLISHED).unwrap().value())
}

/// Messages published together arrive each once and in order: equal ones,
/// which PostgreSQL would deliver once per transaction, and those too large
/// for a notification.
#[test]
fn messages_published_together_all_arrive_in_order() {
    let Some(url) = test_url() else { return };
    let db = Database::new(&url);
    let pg = PostgresConfig { channel: db.pg.schema.clone(), ..db.pg.clone() };
    let datas: Vec<String> = (0..400)
        .map(|i| match i % 40 {
            0..6 => "equal".into(),
            20 => format!("{i}{}", "l".repeat(super::pubsub::INLINE_LIMIT)),
            _ => i.to_string(),
        })
        .collect();
    assert_eq!((datas.clone(), 0), round_trip(&pg, &datas, datas.len()));
}

/// A message the server refuses (its encoding can't hold it) is lost alone,
/// not with those it was published with.
#[test]
fn a_refused_message_does_not_take_others_with_it() {
    let Some(url) = test_url() else { return };
    let admin = Database::new(&url);
    let name = admin.pg.schema.clone();
    admin.execute(&format!("CREATE DATABASE {name} ENCODING 'LATIN1' LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0"));
    let (server, query) = url.split_once('?').unwrap();
    let (server, _) = server.rsplit_once('/').unwrap();
    let pg = PostgresConfig { url: format!("{server}/{name}?{query}"), channel: name.clone(), ..PostgresConfig::new() };
    let datas: Vec<String> =
        (0..200).map(|i| if i % 50 == 49 { format!("\u{6f22}{i}") } else { format!("\u{e9}{i}") }).collect();
    let kept: Vec<String> = datas.iter().filter(|d| d.starts_with('\u{e9}')).cloned().collect();
    let got = std::panic::catch_unwind(|| round_trip(&pg, &datas, kept.len()));
    admin.execute(&format!("DROP DATABASE {name} WITH (FORCE)"));
    assert_eq!((kept, 4), got.unwrap());
}
