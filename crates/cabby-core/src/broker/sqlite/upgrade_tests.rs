//! SQL from the tagged sqlite/store.rs files. CREATE_META, SCHEMA_V1 and
//! the loader queries are identical across these releases. The last two
//! also execute ADDITIONS on every open.

use rusqlite::{Connection, params};

use super::testing::TempDir;
use super::*;
use crate::broker::test_clock::{T0, TestClock};

const META: &str = include_str!("../../../tests/fixtures/sqlite/meta.sql");
const V1: &str = include_str!("../../../tests/fixtures/sqlite/schema_v1.sql");
const ADDITIONS: &str = include_str!("../../../tests/fixtures/sqlite/additions.sql");
const LOAD: &str = include_str!("../../../tests/fixtures/sqlite/load.sql");
const RELEASES: [(&str, bool); 5] =
    [("v0.3.0", false), ("v0.5.6", false), ("v0.6.0", false), ("v0.7.2", true), ("v0.8.0", true)];

fn fixture(revocations: bool, clean: bool) -> TempDir {
    let dir = TempDir::new();
    files::prepare_dir(&dir.db()).unwrap();
    let db = Connection::open(dir.db()).unwrap();
    db.execute_batch("PRAGMA auto_vacuum = INCREMENTAL; PRAGMA journal_mode = WAL;").unwrap();
    db.execute_batch(META).unwrap();
    db.execute_batch(V1).unwrap();
    db.execute(
        "INSERT INTO meta VALUES ('schema_version','1'), ('epoch','abcd'), ('clean_shutdown',?1)",
        [if clean { "1" } else { "0" }],
    )
    .unwrap();
    db.execute("INSERT INTO streams VALUES ('chat', 42, ?1)", [T0 + 3000]).unwrap();
    db.execute("INSERT INTO history VALUES ('chat', 41, ?1, 'first'), ('chat', 42, ?1, 'second')", [T0]).unwrap();
    db.execute("INSERT INTO sessions VALUES ('sid', ?1, ?2)", params![b"cached", (T0 + 60) * 1000]).unwrap();
    if revocations {
        db.execute_batch(ADDITIONS).unwrap();
        db.execute(
            "INSERT INTO revocations VALUES (?1, ?2, ?3)",
            params![revocation_key("alice"), T0 * 1_000_000, (T0 + 60) * 1000],
        )
        .unwrap();
    }
    if !clean {
        db.execute("INSERT INTO history VALUES ('chat', 40, ?1, 'expired')", [T0 - 301]).unwrap();
        db.execute("INSERT INTO streams VALUES ('gone', 1, ?1)", [T0 - 1]).unwrap();
        db.execute("INSERT INTO history VALUES ('gone', 1, ?1, 'old')", [T0 - 3001]).unwrap();
    }
    dir
}

fn open(dir: &TempDir) -> SqliteBroker {
    SqliteBroker::open(
        None,
        None,
        &Config::new(),
        &SqliteOptions::new(dir.db()),
        TestClock::new(),
        Arc::new(NoopObserver),
    )
    .unwrap()
}

#[test]
fn clean_upgrades_keep_history_positions_sessions_and_revocations() {
    for (tag, revocations) in RELEASES {
        let dir = fixture(revocations, true);
        let broker = open(&dir);
        assert_eq!(Previous::Clean, broker.report().previous, "{tag}");
        assert_eq!("abcd", broker.report().epoch);
        let history = broker.history_since("chat", 0).unwrap().unwrap();
        let rows: Vec<_> = history.iter().map(|m| (m.offset, m.data.as_str())).collect();
        assert_eq!([(41, "first"), (42, "second")], rows.as_slice(), "{tag}");
        assert_eq!(Some(b"cached".to_vec()), broker.restore_session("sid").unwrap(), "{tag}");
        assert_eq!(revocations.then_some(T0 * 1_000_000), broker.revoked_at("alice").unwrap(), "{tag}");
        broker
            .handle_broadcast(&StreamMessage { stream: "chat".into(), data: "third".into(), ..Default::default() })
            .unwrap();
        assert!(broker.shutdown_within(Duration::from_secs(5)));

        let db = Connection::open(dir.db()).unwrap();
        assert_eq!(1, store::schema_version(&db).unwrap());
        let objects: i64 = db
            .query_row(
                "SELECT count(*) FROM sqlite_schema WHERE tbl_name = 'revocations'
                 AND name IN ('revocations', 'revocations_expires')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(2, objects, "{tag}");
        let check: String = db.pragma_query_value(None, "integrity_check", |r| r.get(0)).unwrap();
        assert_eq!("ok", check, "{tag}");
        drop(db);
        let next = open(&dir).history_from("chat", "abcd", 42).unwrap();
        assert_eq!(1, next.len());
        assert_eq!((43, "third"), (next[0].offset, next[0].data.as_str()), "{tag}");
    }
}

#[test]
fn dirty_upgrades_reject_the_old_epoch_and_load_only_the_live_tail() {
    for (tag, revocations) in RELEASES {
        let dir = fixture(revocations, false);
        let broker = open(&dir);
        let report = broker.report();
        assert_eq!(Previous::Unclean, report.previous, "{tag}");
        assert_eq!(None, broker.restore_session("sid").unwrap(), "{tag}");
        assert_ne!("abcd", report.epoch);
        assert!(broker.history_from("chat", "abcd", 41).unwrap_err().message.contains("unknown epoch"));
        assert_eq!(None, broker.history_since("gone", 0).unwrap());
        let history = broker.history_since("chat", 0).unwrap().unwrap();
        assert_eq!([41, 42], history.iter().map(|m| m.offset).collect::<Vec<_>>().as_slice(), "{tag}");
        assert!(history.iter().all(|m| m.epoch == report.epoch));
    }
}

#[test]
fn earlier_loaders_read_an_upgraded_file_with_extra_tables_and_metadata() {
    let dir = fixture(false, true);
    let broker = open(&dir);
    broker.record_revocation("alice", T0 * 1_000_000).unwrap();
    assert!(broker.shutdown_within(Duration::from_secs(5)));
    let db = Connection::open(dir.db()).unwrap();
    store::mark_sessions_dropped(&db, (T0 + 60) * 1000).unwrap();
    assert!(store::meta_get(&db, "sessions_dropped").unwrap().is_some());
    assert_eq!(1, store::load_revocations(&db, T0 * 1000).unwrap().len());

    // v0.3.0 through v0.6.x create meta if absent and skip SCHEMA_V1
    // once installed. SCHEMA_V1's CREATE TABLE statements run only at version 0.
    db.execute_batch(META).unwrap();
    store::migrate(&db, &[V1]).unwrap();
    let [meta, streams, tail, sessions]: [&str; 4] = LOAD.lines().collect::<Vec<_>>().try_into().unwrap();
    for (key, value) in [("schema_version", "1"), ("epoch", "abcd"), ("clean_shutdown", "1")] {
        assert_eq!(value, db.query_row(meta, [key], |r| r.get::<_, String>(0)).unwrap());
    }
    let (name, max, deadline): (String, i64, i64) =
        db.query_row(streams, [T0], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).unwrap();
    assert_eq!(("chat", 42, T0 + 3000), (name.as_str(), max, deadline));
    let rows = db
        .prepare(tail)
        .unwrap()
        .query_map(params![name, max, 100], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(2)?)))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(vec![(42, "second".to_owned()), (41, "first".to_owned())], rows);
    let session: (String, Vec<u8>, i64) =
        db.query_row(sessions, [T0 * 1000], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).unwrap();
    assert_eq!(("sid".into(), b"cached".to_vec(), (T0 + 60) * 1000), session);
}
