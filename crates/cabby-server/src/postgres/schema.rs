//! Cabby's tables: created at startup (`auto_migrate`, inside an advisory
//! lock so that nodes starting together don't race) or checked when the
//! database role may not create them. `docs/postgres.md` prints the same DDL
//! for the default names (a test keeps them equal).
//!
//! Schema version 1:
//!
//! - `<prefix>meta (key, value)`: `schema_version` and the shared `epoch`;
//! - `<prefix>pubsub_overflow`: pub/sub payloads too large for `NOTIFY`;
//! - `<prefix>broadcasts`: the outbox applications insert broadcasts into,
//!   with a statement-level `AFTER INSERT` trigger notifying `<channel>_in`
//!   (one notification per insert statement, empty payload);
//! - `<prefix>streams`, `<prefix>history`, `<prefix>sessions`: the broker.
//!   `<prefix>streams.epoch` is the stream's own epoch (NULL in rows written
//!   by Cabby 0.5, which uses the shared one).
//! - `<prefix>revocations`: the latest remote disconnect of each identifiers
//!   (D-084), keyed by their SHA-256 (hex), added to schema version 1 in Cabby 0.7: a start with
//!   `auto_migrate` creates it; without, a missing table fails the start.
//!
//! With `unlogged`, every table but the outbox is `UNLOGGED`: PostgreSQL
//! empties such tables after a crash, the epoch goes with them, and the next
//! epoch is a new one, so clients resynchronize.
//!
//! Preparing the schema is bounded ([`Limits`]): a lock another session holds
//! fails the start with an error instead of hanging it. Existing tables are
//! not locked: an index that exists is left alone (`CREATE INDEX IF NOT
//! EXISTS` would take a `SHARE` lock on its table first, waiting for its
//! writers and making new ones wait behind it). An index added to schema
//! version 1 later ([`ADDED_INDEXES`]) is created with its table when the
//! table is new; on a table that exists it is built in the background after
//! the start with `CREATE INDEX CONCURRENTLY`, which does not block writers,
//! by one node at a time, and a build that fails is logged and tried again at
//! the next start. A column added to schema version 1 later
//! ([`ADDED_COLUMNS`]) is part of a new table; on a table that exists, the
//! start adds it when it is missing (a change of the catalog only, under the
//! start's lock limits) and leaves the table alone otherwise. Without
//! `auto_migrate` a missing column fails the start, naming the statement that
//! adds it.
//!
//! `<prefix>streams` leaves room in its pages ([`STREAMS_FILLFACTOR`]): set
//! with the table when it is new, and on a table that exists in the
//! background after the start, under a lock that neither readers nor writers
//! wait for. It is a hint, not part of the schema version: a table without it
//! works, one that has another value (an operator's) keeps it, and without
//! `auto_migrate` nothing sets or checks it.

use std::time::Duration;

use cabby_core::log_warn;
use cabby_core::logger::Logger;
use tokio_postgres::error::SqlState;

use super::connect::ConnectSpec;
use super::{
    BROADCASTS, HISTORY, Lock, META, Names, OVERFLOW, PgError, REVOCATIONS, SESSIONS, STREAMS, error_text, limit_text,
    quote, seconds,
};

/// The schema version this Cabby creates and reads.
pub(crate) const SCHEMA_VERSION: i64 = 1;

/// The tables an adapter needs.
pub(crate) const PUBSUB_TABLES: &[&str] = &[OVERFLOW];
pub(crate) const BROADCAST_TABLES: &[&str] = &[BROADCASTS];
pub(crate) const BROKER_TABLES: &[&str] = &[META, STREAMS, HISTORY, SESSIONS, REVOCATIONS];

/// Indexes added to schema version 1 after its first release, as `(table,
/// index name without the prefix)`: older nodes ignore them.
const ADDED_INDEXES: &[(&str, &str)] = &[(STREAMS, "streams_deadline_sec")];

/// Columns added to schema version 1 after its first release, as `(table,
/// column, type)`: nullable, so that older nodes, which don't write them,
/// keep working.
const ADDED_COLUMNS: &[(&str, &str, &str)] = &[(STREAMS, "epoch", "TEXT")];

/// How full (percent) inserts leave the pages of `<prefix>streams`. Every
/// broadcast updates its stream's row. One that leaves `deadline_sec` as it
/// is (counted in seconds: a further broadcast of the same second) and finds
/// room for the new version in the row's page is heap-only (HOT): it touches
/// no index.
const STREAMS_FILLFACTOR: u32 = 70;

/// How long a background build of an added index may take.
const INDEX_BUILD_TIMEOUT: Duration = Duration::from_secs(600);

/// The DDL of schema version 1 for `names`, one statement per entry.
pub(crate) fn ddl(n: &Names) -> Vec<String> {
    let unlogged = if n.unlogged { "UNLOGGED " } else { "" };
    let p = &n.prefix;
    let function = n.object("broadcasts_notify");
    vec![
        format!(
            "CREATE {unlogged}TABLE IF NOT EXISTS {} (\n  key   TEXT PRIMARY KEY,\n  value TEXT NOT NULL\n)",
            n.table(META)
        ),
        format!(
            "CREATE {unlogged}TABLE IF NOT EXISTS {} (\n  id         BIGSERIAL PRIMARY KEY,\n  payload    TEXT NOT NULL,\n  expires_at TIMESTAMPTZ NOT NULL\n)",
            n.table(OVERFLOW)
        ),
        format!(
            "CREATE INDEX IF NOT EXISTS {} ON {} (expires_at)",
            quote(&format!("{p}pubsub_overflow_expires_at")),
            n.table(OVERFLOW)
        ),
        format!(
            "CREATE TABLE IF NOT EXISTS {} (\n  id         BIGSERIAL PRIMARY KEY,\n  payload    TEXT NOT NULL,\n  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()\n)",
            n.table(BROADCASTS)
        ),
        format!(
            "CREATE OR REPLACE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql AS $$\nBEGIN\n  PERFORM pg_notify('{}', '');\n  RETURN NULL;\nEND\n$$",
            n.ingest_channel()
        ),
        format!(
            "CREATE {unlogged}TABLE IF NOT EXISTS {} (\n  stream       TEXT PRIMARY KEY,\n  max_seq      BIGINT NOT NULL,\n  deadline_sec BIGINT NOT NULL,\n  last_ts_sec  BIGINT NOT NULL,\n  epoch        TEXT\n)",
            n.table(STREAMS)
        ),
        format!(
            "CREATE INDEX IF NOT EXISTS {} ON {} (deadline_sec)",
            quote(&format!("{p}streams_deadline_sec")),
            n.table(STREAMS)
        ),
        format!(
            "CREATE {unlogged}TABLE IF NOT EXISTS {} (\n  stream TEXT NOT NULL,\n  seq    BIGINT NOT NULL,\n  ts_sec BIGINT NOT NULL,\n  data   TEXT NOT NULL,\n  PRIMARY KEY (stream, seq)\n)",
            n.table(HISTORY)
        ),
        format!("CREATE INDEX IF NOT EXISTS {} ON {} (ts_sec)", quote(&format!("{p}history_ts_sec")), n.table(HISTORY)),
        format!(
            "CREATE {unlogged}TABLE IF NOT EXISTS {} (\n  sid           TEXT PRIMARY KEY,\n  data          BYTEA NOT NULL,\n  expires_at_ms BIGINT NOT NULL\n)",
            n.table(SESSIONS)
        ),
        format!(
            "CREATE INDEX IF NOT EXISTS {} ON {} (expires_at_ms)",
            quote(&format!("{p}sessions_expires_at_ms")),
            n.table(SESSIONS)
        ),
        format!(
            "CREATE {unlogged}TABLE IF NOT EXISTS {} (\n  identifiers_sha256 TEXT PRIMARY KEY,\n  revoked_at         BIGINT NOT NULL,\n  expires_at_ms      BIGINT NOT NULL\n)",
            n.table(REVOCATIONS)
        ),
        format!(
            "CREATE INDEX IF NOT EXISTS {} ON {} (expires_at_ms)",
            quote(&format!("{p}revocations_expires_at_ms")),
            n.table(REVOCATIONS)
        ),
    ]
}

/// The outbox trigger (created when missing).
pub(crate) fn trigger_ddl(n: &Names) -> String {
    format!(
        "CREATE TRIGGER {} AFTER INSERT ON {} FOR EACH STATEMENT EXECUTE FUNCTION {}()",
        quote(&trigger_name(n)),
        n.table(BROADCASTS),
        n.object("broadcasts_notify")
    )
}

fn trigger_name(n: &Names) -> String {
    format!("{}broadcasts_notify", n.prefix)
}

/// The schema version row.
pub(crate) fn version_sql(n: &Names) -> String {
    format!(
        "INSERT INTO {} (key, value) VALUES ('schema_version', '{SCHEMA_VERSION}') ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
        n.table(META)
    )
}

/// The statement that adds an [`ADDED_COLUMNS`] column to its table.
fn add_column_sql(n: &Names, table: &str, column: &str, kind: &str) -> String {
    format!("ALTER TABLE {} ADD COLUMN {column} {kind}", n.table(table))
}

/// The statement that sets [`STREAMS_FILLFACTOR`].
fn fillfactor_sql(n: &Names) -> String {
    format!("ALTER TABLE {} SET (fillfactor = {STREAMS_FILLFACTOR})", n.table(STREAMS))
}

/// What a migration leaves for the background, on tables that existed.
#[derive(Default)]
struct Later {
    /// `<prefix>streams` has no fillfactor.
    fillfactor: bool,
    /// The [`ADDED_INDEXES`] statements.
    indexes: Vec<String>,
}

/// How long preparing the schema may take. The lock limits are well below
/// the adapters' query timeout ([`super::connect::QUERY_TIMEOUT`]): writes of
/// running nodes that queue behind a lock this start waits for are delayed,
/// not failed.
#[derive(Debug, Clone, Copy)]
struct Limits {
    /// Waiting for another node's migration (each takes the table locks it
    /// needs in turn).
    migration: Duration,
    /// Waiting for any other lock.
    lock: Duration,
    /// One statement, lock waits included.
    statement: Duration,
    /// Everything, connecting included (a server that stops answering).
    total: Duration,
}

const LIMITS: Limits = Limits {
    migration: Duration::from_secs(15),
    lock: Duration::from_secs(5),
    statement: Duration::from_secs(30),
    total: Duration::from_secs(60),
};

/// How long a start waits for another node's migration and for any other
/// lock (`LIMITS.migration`, `LIMITS.lock`); an adapter passes them to
/// [`prepare_waiting`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LockWaits {
    pub migration: Duration,
    pub lock: Duration,
}

pub(crate) const LOCK_WAITS: LockWaits = LockWaits { migration: LIMITS.migration, lock: LIMITS.lock };

fn db(e: tokio_postgres::Error) -> PgError {
    PgError(error_text(&e))
}

/// A statement timeout Cabby sets, as an error names it: what it is for,
/// and how long it is.
type StatementLimit = (&'static str, Duration);

/// The statement timeout of the startup's statements.
const STARTUP_STATEMENT: StatementLimit = ("Cabby's limit for one statement at startup", LIMITS.statement);

/// The statement timeout of a background index build.
const INDEX_BUILD_STATEMENT: StatementLimit = ("Cabby's limit for building an index", INDEX_BUILD_TIMEOUT);

fn describe((what, d): StatementLimit) -> String {
    format!("{what}, {}", seconds(d))
}

/// An error of the startup's step `what`, naming it when a limit ended it.
fn step<'a>(what: &'a str, lock: Duration) -> impl FnOnce(tokio_postgres::Error) -> PgError + 'a {
    step_within(what, lock, STARTUP_STATEMENT)
}

/// [`step`] for a statement that runs within `statement`.
fn step_within<'a>(
    what: &'a str,
    lock: Duration,
    statement: StatementLimit,
) -> impl FnOnce(tokio_postgres::Error) -> PgError + 'a {
    move |e| match e.code() {
        Some(c) if *c == SqlState::LOCK_NOT_AVAILABLE => PgError(format!(
            "timed out after {}s waiting for a lock to {what}: another session holds a conflicting lock (see pg_locks and pg_stat_activity)",
            lock.as_secs()
        )),
        Some(c) if *c == SqlState::QUERY_CANCELED => {
            let why = describe(statement);
            PgError(format!("failed to {what}, cause: {}", limit_text(&e, &[("statement_timeout", &why)])))
        }
        _ => db(e),
    }
}

/// What a DDL statement does, for errors: its first line, up to the column list.
fn summary(statement: &str) -> &str {
    let line = statement.lines().next().unwrap_or_default();
    line.split_once(" (").map_or(line, |(head, _)| head)
}

/// The index a statement of [`ddl`] creates (names are validated identifiers:
/// no quotes in them).
fn created_index(statement: &str) -> Option<&str> {
    statement.strip_prefix("CREATE INDEX IF NOT EXISTS \"")?.split('"').next()
}

/// Creates the tables (`auto_migrate`) or checks that `needed` exist.
pub(crate) async fn prepare(
    spec: &ConnectSpec,
    names: &Names,
    auto_migrate: bool,
    needed: &[&str],
    log: &Logger,
) -> Result<(), PgError> {
    prepare_waiting(spec, names, auto_migrate, needed, log, LOCK_WAITS).await
}

/// [`prepare`] with other lock waits (tests shorten them).
pub(crate) async fn prepare_waiting(
    spec: &ConnectSpec,
    names: &Names,
    auto_migrate: bool,
    needed: &[&str],
    log: &Logger,
    waits: LockWaits,
) -> Result<(), PgError> {
    let limits = Limits { migration: waits.migration, lock: waits.lock, ..LIMITS };
    prepare_within(spec, names, auto_migrate, needed, log, &limits).await
}

async fn prepare_within(
    spec: &ConnectSpec,
    names: &Names,
    auto_migrate: bool,
    needed: &[&str],
    log: &Logger,
    limits: &Limits,
) -> Result<(), PgError> {
    let work = async {
        let mut client = spec.connect("cabby migrate").await?;
        let later = if auto_migrate {
            migrate(&mut client, names, limits).await?
        } else {
            check(&mut client, names, needed, log, limits).await?;
            Later::default()
        };
        Ok::<_, PgError>((client, later))
    };
    match tokio::time::timeout(limits.total, work).await {
        Ok(Ok((client, later))) => {
            if later.fillfactor || !later.indexes.is_empty() {
                super::connect::runtime().spawn(finish_later(client, names.clone(), later, log.clone()));
            }
            Ok(())
        }
        Ok(Err(e)) => Err(e),
        Err(_) => {
            Err(PgError(format!("timed out after {}s: no answer from {}", limits.total.as_secs(), spec.description)))
        }
    }
}

/// Does what the migration left for the background (see the module
/// documentation); a failure is logged.
async fn finish_later(mut client: tokio_postgres::Client, n: Names, later: Later, log: Logger) {
    let failed = |what: &str, e: PgError| {
        log_warn!(log, &format!("failed to {what}, cause: {} (Cabby tries again at its next start)", e.0));
    };
    if later.fillfactor
        && let Err(e) = try_set_fillfactor(&mut client, &n).await
    {
        failed("set the fillfactor of the streams table", e);
    }
    if !later.indexes.is_empty()
        && let Err(e) = try_build_added_indexes(&client, &n, &later.indexes).await
    {
        failed("create an index", e);
    }
}

/// Sets [`STREAMS_FILLFACTOR`] unless the table has a fillfactor by now. It
/// looks once it has the lock `ALTER TABLE` takes (`SHARE UPDATE EXCLUSIVE`, as
/// `VACUUM`): what another node or an operator set meanwhile, in a transaction
/// it waited for, stays.
async fn try_set_fillfactor(client: &mut tokio_postgres::Client, n: &Names) -> Result<(), PgError> {
    let streams = n.table(STREAMS);
    let tx = begin(client, &LIMITS, LIMITS.lock).await?;
    let lock = format!("LOCK TABLE {streams} IN SHARE UPDATE EXCLUSIVE MODE");
    tx.batch_execute(&lock).await.map_err(step(&format!("run {lock}"), LIMITS.lock))?;
    if !has_fillfactor(&tx, &streams).await? {
        let sql = fillfactor_sql(n);
        tx.batch_execute(&sql).await.map_err(step(&format!("run {sql}"), LIMITS.lock))?;
    }
    tx.commit().await.map_err(db)
}

async fn try_build_added_indexes(client: &tokio_postgres::Client, n: &Names, later: &[String]) -> Result<(), PgError> {
    client
        .batch_execute(&format!(
            "SET statement_timeout = {}; SET lock_timeout = {}",
            INDEX_BUILD_TIMEOUT.as_millis(),
            LIMITS.lock.as_millis()
        ))
        .await
        .map_err(db)?;
    let locked: bool =
        client.query_one("SELECT pg_try_advisory_lock($1)", &[&n.lock_key(Lock::Index)]).await.map_err(db)?.get(0);
    if !locked {
        // Another node builds them.
        return Ok(());
    }
    for statement in later {
        let Some(index) = created_index(statement) else { continue };
        let name = format!("{}.{}", quote(&n.schema), quote(index));
        let valid: Option<bool> = client
            .query_opt("SELECT indisvalid FROM pg_index WHERE indexrelid = to_regclass($1)", &[&name])
            .await
            .map_err(db)?
            .map(|r| r.get(0));
        match valid {
            Some(true) => continue,
            // Left by a build that did not complete: it is not used, and
            // `IF NOT EXISTS` would keep it.
            Some(false) => {
                let sql = format!("DROP INDEX CONCURRENTLY IF EXISTS {name}");
                let what = format!("run {sql}");
                client.batch_execute(&sql).await.map_err(step_within(&what, LIMITS.lock, INDEX_BUILD_STATEMENT))?;
            }
            None => {}
        }
        let sql = statement.replacen("CREATE INDEX IF NOT EXISTS", "CREATE INDEX CONCURRENTLY IF NOT EXISTS", 1);
        let what = format!("run {}", summary(&sql));
        client.batch_execute(&sql).await.map_err(step_within(&what, LIMITS.lock, INDEX_BUILD_STATEMENT))?;
    }
    client.query_one("SELECT pg_advisory_unlock($1)", &[&n.lock_key(Lock::Index)]).await.map_err(db)?;
    Ok(())
}

/// Begins a transaction in which `lock` bounds lock waits.
async fn begin<'a>(
    client: &'a mut tokio_postgres::Client,
    limits: &Limits,
    lock: Duration,
) -> Result<tokio_postgres::Transaction<'a>, PgError> {
    let tx = client.transaction().await.map_err(db)?;
    tx.batch_execute(&format!(
        "SET LOCAL statement_timeout = {}; {}",
        limits.statement.as_millis(),
        set_lock_timeout(lock)
    ))
    .await
    .map_err(db)?;
    Ok(tx)
}

fn set_lock_timeout(lock: Duration) -> String {
    format!("SET LOCAL lock_timeout = {}", lock.as_millis())
}

async fn stored_version(
    client: &impl tokio_postgres::GenericClient,
    n: &Names,
    limits: &Limits,
) -> Result<Option<i64>, PgError> {
    let sql = format!("SELECT value FROM {} WHERE key = 'schema_version'", n.table(META));
    let row = client.query_opt(&sql, &[]).await.map_err(step("read the schema version", limits.lock))?;
    let value: Option<String> = row.map(|r| r.try_get(0)).transpose().map_err(db)?;
    let Some(raw) = value else { return Ok(None) };
    match raw.parse::<i64>() {
        Ok(version) if version >= 1 => Ok(Some(version)),
        _ => Err(PgError(format!("{} has invalid schema version {raw:?}", n.table_display(META)))),
    }
}

async fn check_version(client: &impl tokio_postgres::GenericClient, n: &Names, limits: &Limits) -> Result<(), PgError> {
    if relation_exists(client, &n.table(META)).await?
        && let Some(version) = stored_version(client, n, limits).await?
        && version > SCHEMA_VERSION
    {
        return Err(newer(n, version));
    }
    Ok(())
}

fn newer(n: &Names, version: i64) -> PgError {
    PgError(format!(
        "{} has schema version {version}, newer than this Cabby supports ({SCHEMA_VERSION})",
        n.table_display(META)
    ))
}

/// Runs the migration; returns what is left for the background because its
/// table existed.
async fn migrate(client: &mut tokio_postgres::Client, n: &Names, limits: &Limits) -> Result<Later, PgError> {
    let tx = begin(client, limits, limits.migration).await?;
    tx.execute("SELECT pg_advisory_xact_lock($1)", &[&n.lock_key(Lock::Migration)])
        .await
        .map_err(step("run the migration (one node at a time)", limits.migration))?;
    tx.batch_execute(&set_lock_timeout(limits.lock)).await.map_err(db)?;
    let has_schema =
        tx.query_opt("SELECT 1 FROM pg_namespace WHERE nspname = $1", &[&n.schema]).await.map_err(db)?.is_some();
    if has_schema {
        check_version(&tx, n, limits).await?;
    } else {
        let sql = format!("CREATE SCHEMA IF NOT EXISTS {}", quote(&n.schema));
        tx.batch_execute(&sql).await.map_err(step(&format!("run {sql}"), limits.lock))?;
    }
    let mut added_on_existing = Vec::new();
    for (table, index) in ADDED_INDEXES {
        if relation_exists(&tx, &n.table(table)).await? {
            added_on_existing.push(format!("{}{index}", n.prefix));
        }
    }
    let new_streams = !relation_exists(&tx, &n.table(STREAMS)).await?;
    let mut later = Later::default();
    for statement in ddl(n) {
        if let Some(index) = created_index(&statement) {
            if added_on_existing.iter().any(|a| a == index) {
                later.indexes.push(statement);
                continue;
            }
            if relation_exists(&tx, &format!("{}.{}", quote(&n.schema), quote(index))).await? {
                continue;
            }
        }
        tx.batch_execute(&statement).await.map_err(step(&format!("run {}", summary(&statement)), limits.lock))?;
    }
    // `ADD COLUMN IF NOT EXISTS` would lock the table even when the column exists.
    for (table, column, kind) in ADDED_COLUMNS {
        if !column_exists(&tx, &n.table(table), column).await? {
            let sql = add_column_sql(n, table, column, kind);
            tx.batch_execute(&sql).await.map_err(step(&format!("run {sql}"), limits.lock))?;
        }
    }
    if !has_fillfactor(&tx, &n.table(STREAMS)).await? {
        if new_streams {
            // This transaction created the table: nothing else has a lock on it.
            let sql = fillfactor_sql(n);
            tx.batch_execute(&sql).await.map_err(step(&format!("run {sql}"), limits.lock))?;
        } else {
            later.fillfactor = true;
        }
    }
    if !trigger_exists(&tx, n).await? {
        let sql = trigger_ddl(n);
        tx.batch_execute(&sql).await.map_err(step(&format!("run {}", summary(&sql)), limits.lock))?;
    }
    tx.batch_execute(&version_sql(n)).await.map_err(step("store the schema version", limits.lock))?;
    tx.commit().await.map_err(db)?;
    Ok(later)
}

/// Whether a relation (a table or an index) of this quoted name exists; takes
/// no lock on it.
async fn relation_exists(client: &impl tokio_postgres::GenericClient, name: &str) -> Result<bool, PgError> {
    Ok(client.query_one("SELECT to_regclass($1) IS NOT NULL", &[&name]).await.map_err(db)?.get(0))
}

/// Whether the table of this quoted name has `column`; takes no lock on it.
async fn column_exists(
    client: &impl tokio_postgres::GenericClient,
    table: &str,
    column: &str,
) -> Result<bool, PgError> {
    let sql = "SELECT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = to_regclass($1) AND attname = $2 AND NOT attisdropped)";
    Ok(client.query_one(sql, &[&table, &column]).await.map_err(db)?.get(0))
}

/// Whether the table of this quoted name has a fillfactor set, Cabby's or an
/// operator's; takes no lock on it.
async fn has_fillfactor(client: &impl tokio_postgres::GenericClient, table: &str) -> Result<bool, PgError> {
    let sql = "SELECT EXISTS (SELECT 1 FROM pg_class c, unnest(c.reloptions) o WHERE c.oid = to_regclass($1) AND o LIKE 'fillfactor=%')";
    Ok(client.query_one(sql, &[&table]).await.map_err(db)?.get(0))
}

async fn trigger_exists(client: &impl tokio_postgres::GenericClient, n: &Names) -> Result<bool, PgError> {
    let row = client
        .query_opt(
            "SELECT 1 FROM pg_trigger WHERE tgrelid = to_regclass($1) AND tgname = $2",
            &[&n.table(BROADCASTS), &trigger_name(n)],
        )
        .await
        .map_err(db)?;
    Ok(row.is_some())
}

async fn check(
    client: &mut tokio_postgres::Client,
    n: &Names,
    needed: &[&str],
    log: &Logger,
    limits: &Limits,
) -> Result<(), PgError> {
    let tx = begin(client, limits, limits.lock).await?;
    check_version(&tx, n, limits).await?;
    for table in needed {
        if !relation_exists(&tx, &n.table(table)).await? {
            return Err(PgError(format!(
                "table {} is missing: create it with the DDL in docs/postgres.md or set --postgres_auto_migrate=true",
                n.table_display(table)
            )));
        }
    }
    for (table, column, kind) in ADDED_COLUMNS.iter().filter(|(table, ..)| needed.contains(table)) {
        if !column_exists(&tx, &n.table(table), column).await? {
            return Err(PgError(format!(
                "column {column} of table {} is missing: run {} or set --postgres_auto_migrate=true",
                n.table_display(table),
                add_column_sql(n, table, column, kind)
            )));
        }
    }
    if needed.contains(&BROADCASTS) && !trigger_exists(&tx, n).await? {
        log_warn!(
            log,
            &format!(
                "{} has no {} trigger: inserted broadcasts are picked up by polling only (every 5s)",
                n.table_display(BROADCASTS),
                trigger_name(n)
            )
        );
    }
    tx.commit().await.map_err(db)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::postgres::PostgresConfig;

    /// The DDL in docs/postgres.md is the DDL Cabby runs for the default names.
    #[test]
    fn the_documented_ddl_is_the_migration() {
        let names = Names::from_config(&PostgresConfig::new()).unwrap();
        let mut expected: Vec<String> = ddl(&names).into_iter().map(|s| format!("{s};")).collect();
        expected.push(format!("{};", trigger_ddl(&names)));
        expected.push(format!("{};", version_sql(&names)));
        let expected = expected.join("\n\n");

        let doc = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/../../docs/postgres.md")).unwrap();
        let start = doc.find("<!-- ddl:start -->").expect("ddl:start marker") + "<!-- ddl:start -->".len();
        let end = doc.find("<!-- ddl:end -->").expect("ddl:end marker");
        let block = doc[start..end].trim().trim_start_matches("```sql").trim_end_matches("```").trim();
        assert_eq!(expected, block, "update the DDL in docs/postgres.md");
    }

    #[test]
    fn index_statements_are_recognized() {
        let names = Names::from_config(&PostgresConfig::new()).unwrap();
        let all = ddl(&names);
        let found: Vec<&str> = all.iter().filter_map(|s| created_index(s)).collect();
        assert_eq!(
            vec![
                "cabby_pubsub_overflow_expires_at",
                "cabby_streams_deadline_sec",
                "cabby_history_ts_sec",
                "cabby_sessions_expires_at_ms",
                "cabby_revocations_expires_at_ms"
            ],
            found
        );
        assert_eq!(all.iter().filter(|s| s.contains("INDEX")).count(), found.len());
        assert_eq!("CREATE UNLOGGED TABLE IF NOT EXISTS \"public\".\"cabby_meta\"", summary(&all[0]));
        assert_eq!(
            "CREATE INDEX IF NOT EXISTS \"cabby_pubsub_overflow_expires_at\" ON \"public\".\"cabby_pubsub_overflow\"",
            summary(&all[2])
        );
    }

    /// A server that accepts the connection and then answers each message by its type.
    fn server(answer: fn(u8) -> Vec<u8>) -> std::net::SocketAddr {
        use std::io::{Read, Write};
        fn body(conn: &mut std::net::TcpStream) -> std::io::Result<()> {
            let mut len = [0; 4];
            conn.read_exact(&mut len)?;
            conn.read_exact(&mut vec![0; u32::from_be_bytes(len) as usize - 4])
        }
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            for mut conn in listener.incoming().flatten() {
                std::thread::spawn(move || -> std::io::Result<()> {
                    body(&mut conn)?;
                    // AuthenticationOk, ReadyForQuery.
                    conn.write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I")?;
                    loop {
                        let mut kind = [0];
                        conn.read_exact(&mut kind)?;
                        body(&mut conn)?;
                        conn.write_all(&answer(kind[0]))?;
                    }
                });
            }
        });
        addr
    }

    /// Prepares the schema on `server` (off its runtime, which must not hang).
    fn prepare_on(server: std::net::SocketAddr, auto_migrate: bool, limits: Limits) -> Result<(), String> {
        let mut c = PostgresConfig::new();
        c.url = format!("postgres://cabby@{server}/db?sslmode=disable");
        let names = Names::from_config(&c).unwrap();
        let spec = ConnectSpec::from_config(&c, "test").unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        super::super::connect::runtime().spawn(async move {
            let log = Logger::default();
            let _ = tx.send(prepare_within(&spec, &names, auto_migrate, BROKER_TABLES, &log, &limits).await);
        });
        rx.recv_timeout(Duration::from_secs(20)).expect("the start hangs").map_err(|e| e.0)
    }

    #[test]
    fn a_server_that_stops_answering_ends_the_start() {
        let addr = server(|_| Vec::new());
        let limits = Limits { total: Duration::from_secs(1), ..LIMITS };
        for auto_migrate in [true, false] {
            let expected = format!("timed out after 1s: no answer from {addr}/db");
            assert_eq!(Err(expected), prepare_on(addr, auto_migrate, limits));
        }
    }

    /// The error of a statement that ran into the statement timeout names the step.
    #[test]
    fn a_statement_timeout_names_the_step() {
        fn message(kind: u8, body: &[u8]) -> Vec<u8> {
            [&[kind][..], &(body.len() as u32 + 4).to_be_bytes(), body].concat()
        }
        let addr = server(|kind| match kind {
            // A simple query (the transaction and its settings): CommandComplete, ReadyForQuery.
            b'Q' => [message(b'C', b"SET\0"), message(b'Z', b"T")].concat(),
            // Sync, the end of the first statement with parameters: ErrorResponse, ReadyForQuery.
            b'S' => {
                let error = b"SERROR\0VERROR\0C57014\0Mcanceling statement due to statement timeout\0\0";
                [message(b'E', error), message(b'Z', b"E")].concat()
            }
            _ => Vec::new(),
        });
        let expected = "failed to run the migration (one node at a time), cause: \
                        ERROR: canceling statement due to statement timeout \
                        (statement_timeout: Cabby's limit for one statement at startup, 30s)";
        assert_eq!(Err(expected.to_owned()), prepare_on(addr, true, LIMITS));
    }

    /// A statement that runs into a statement timeout is reported with the
    /// timeout set for it: the startup's 30 s, or a background index build's
    /// 600 s. Before, an index build that ran out was reported with the 30 s.
    #[test]
    fn statement_limits_name_their_timeouts() {
        assert_eq!("Cabby's limit for one statement at startup, 30s", describe(STARTUP_STATEMENT));
        assert_eq!("Cabby's limit for building an index, 600s", describe(INDEX_BUILD_STATEMENT));
    }

    /// The documented waits (D-071): 15 s for another node's migration, 5 s
    /// for any other lock.
    #[test]
    fn a_start_waits_15s_for_a_migration_and_5s_for_a_lock() {
        assert_eq!(LockWaits { migration: Duration::from_secs(15), lock: Duration::from_secs(5) }, LOCK_WAITS);
    }

    #[test]
    fn lock_waits_are_shorter_than_the_query_timeout() {
        assert!(LIMITS.lock * 2 <= super::super::connect::QUERY_TIMEOUT);
        assert!(LIMITS.migration + LIMITS.lock < LIMITS.statement);
        assert!(super::super::connect::CONNECT_TIMEOUT + LIMITS.migration + LIMITS.statement < LIMITS.total);
    }

    #[test]
    fn unlogged_applies_to_every_table_but_the_outbox() {
        let mut c = PostgresConfig::new();
        let names = Names::from_config(&c).unwrap();
        let all = ddl(&names).join("\n");
        assert_eq!(6, all.matches("CREATE UNLOGGED TABLE").count(), "{all}");
        assert!(all.contains("CREATE TABLE IF NOT EXISTS \"public\".\"cabby_broadcasts\""), "{all}");

        c.unlogged = false;
        let all = ddl(&Names::from_config(&c).unwrap()).join("\n");
        assert!(!all.contains("UNLOGGED"), "{all}");
    }
}
