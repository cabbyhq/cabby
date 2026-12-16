//! Released SQL, independent of the current migration and broker. Each tag's
//! docs/postgres.md DDL block is checked against its postgres/schema.rs.
//! Queries come from Sql::new in the tagged postgres/broker.rs with default
//! names and clock expressions expanded. Identical statements share a file.

use std::time::{Duration, Instant};

use cabby_core::broker::{Broker, Config, MOVED_SESSION, revocation_key};
use cabby_core::common::StreamMessage;
use tokio_postgres::types::ToSql;

use super::connect::{ConnectSpec, runtime};
use super::{Lock, Metrics, Names, PostgresBroker, PostgresConfig, quote};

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
