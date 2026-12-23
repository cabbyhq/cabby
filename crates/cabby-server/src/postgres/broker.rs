//! `--broker=postgres` (D-071): stream history and session cache shared by
//! every node through PostgreSQL.
//!
//! - **Offsets.** `handle_broadcast` assigns the next offset and stores the
//!   message in one statement: an upsert of `<prefix>streams` (`max_seq + 1`)
//!   feeding the insert into `<prefix>history`. The upsert locks the stream's
//!   row, so offsets are monotonic per stream across nodes. A stream whose
//!   row was pruned, or is past its deadline (`EXCLUDED.last_ts_sec` is the
//!   statement's `now`), starts again at offset 1, in an epoch of its own.
//! - **Time.** Timestamps, TTLs and session expiry use the database clock
//!   (`clock_timestamp()`), so nodes with skewed clocks agree. A stream's
//!   timestamps never go backwards (`last_ts_sec`), which keeps retained
//!   history contiguous.
//! - **Reads.** History reads match the memory broker: an entry is retained
//!   while it is within `history_ttl` and among the last `history_limit`
//!   offsets; a stream exists until `10 x history_ttl` after its last
//!   message. `history_from` reports a missing stream, an unknown epoch, an
//!   offset older than the oldest retained one (a gap), an empty stream and
//!   an offset past the latest one with the memory broker's error texts. Each
//!   read is one statement, so it sees one consistent snapshot. Only offsets
//!   up to the stream's last one are read: a history row left from an
//!   earlier run of the stream is never served.
//! - **Epochs.** Each stream has its own, a random 6-character ID stored in
//!   its row (`epoch`) when the row is created, so a position names one
//!   message: when the row is pruned and the stream written again, its new
//!   offsets come in a new epoch, and a position from before is unknown.
//!   Nothing is kept for a pruned stream. Rows written by Cabby 0.5 have no
//!   epoch and use the shared one, which is unchanged: the first node to
//!   start inserts a random 4-character epoch into `<prefix>meta`; the others
//!   get the stored one from the same statement (`ON CONFLICT DO UPDATE ...
//!   RETURNING`), so all nodes share it, even when they create it at the
//!   same moment. Reads and writes return the shared epoch with their
//!   results and a background task checks it every second: when the row is
//!   gone (an `UNLOGGED` table emptied by a database crash), a new one is
//!   created and clients resynchronize.
//! - **Revocations.** The latest remote disconnect of each identifiers
//!   (D-084) is a row of `<prefix>revocations` keyed by their SHA-256
//!   (hex, so any length fits the primary key), upserted with the later of
//!   the two times and an expiry of the sessions TTL and 30 s from the
//!   write; reads skip expired rows.
//! - **Pruning.** Every 30 s, one node (the one holding a transaction-level
//!   advisory lock) deletes expired history, streams, sessions and
//!   revocations and trims
//!   history beyond `history_limit`, 10000 rows per transaction (each with a
//!   server-side statement timeout and a 2 s lock timeout) for at most 20 s
//!   per pass, shared by the five steps (expired history, history beyond
//!   the limit, streams, sessions, revocations); a step that fails is reported and
//!   the next one runs. Reads filter by the same rules, so pruning only
//!   reclaims space.
//! - **Errors.** Database failures are returned as broker errors (and counted
//!   and logged); a failed `handle_broadcast` doesn't fan the message out. A
//!   message Postgres can never store ([`super::unstorable`]) fails with a
//!   cause starting with [`UNSTORABLE`], which the outbox claimer reads.
//!   Presence is not supported (as with the NATS broker).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::{Duration, Instant};

use cabby_core::broker::{
    Broadcaster, Broker, BrokerError, Cacheable, Config as BrokerConfig, DeliveryOrder, PresenceInfoOptions,
    StreamPosition, StreamsTracker, TouchFailures, revocation_key, revocation_ttl_ms, take_by_compare,
};
use cabby_core::common::{PresenceEvent, PresenceInfo, RemoteCommandMessage, StreamMessage};
use cabby_core::logger::Logger;
use cabby_core::utils::nanoid;
use cabby_core::{log_error, log_info, log_warn};
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use super::connect::{self, ConnectSpec, Params, Pool};
use super::{
    HISTORY, Lock, META, Metrics, Names, PgError, PostgresConfig, REVOCATIONS, SESSIONS, STREAMS, UNSTORABLE,
    limit_text, no_answer, schema, seconds, unstorable,
};

/// Command connections shared by the broker's callers.
const POOL_SIZE: usize = 4;
/// How often the shared epoch is checked.
const EPOCH_INTERVAL: Duration = Duration::from_secs(1);
/// How often expired rows are deleted.
pub const PRUNE_INTERVAL: Duration = Duration::from_secs(30);

const NOW_S: &str = "EXTRACT(EPOCH FROM clock_timestamp())::bigint";
const NOW_MS: &str = "(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint";
/// The pruning transaction's start ([`NOW_S`] and [`NOW_MS`] when it began):
/// a stable value, which the planner compares with an index when it picks
/// the rows to delete; `clock_timestamp()` is volatile, and a comparison with
/// it is planned as a scan of the table. A row that expires during the batch
/// is deleted by the next pass.
const TX_NOW_S: &str = "EXTRACT(EPOCH FROM now())::bigint";
const TX_NOW_MS: &str = "(EXTRACT(EPOCH FROM now()) * 1000)::bigint";

/// The selections of expired rows in the pruning steps, by TTL: history
/// entries (`$1`: history_ttl), streams, sessions, revocations. Each reads
/// through an index.
fn expired_rows(n: &Names) -> [String; 4] {
    let (streams, history) = (n.table(STREAMS), n.table(HISTORY));
    let expired = |table: &str| {
        format!("SELECT ctid FROM {} WHERE expires_at_ms <= {TX_NOW_MS} LIMIT {PRUNE_BATCH}", n.table(table))
    };
    [
        format!("SELECT ctid FROM {history} WHERE ts_sec < {TX_NOW_S} - $1 LIMIT {PRUNE_BATCH}"),
        format!("SELECT stream FROM {streams} WHERE deadline_sec < {TX_NOW_S} LIMIT {PRUNE_BATCH}"),
        expired(SESSIONS),
        expired(REVOCATIONS),
    ]
}

/// The deletion of history entries beyond `history_limit` (`$1`): per live
/// stream that has more offsets than the limit, a range of its primary key,
/// oldest first, then each entry by its row address (a TID scan, which
/// [`TRIM_PLAN`] keeps), so a pass reads the streams table and the entries it
/// deletes, not the whole history table. The delete checks the row it locks
/// again: an entry rewritten meanwhile (a stream started again at offset 1)
/// has another row version (`xmin`) and is kept. An expired stream is left to
/// the stream pruning (it may start again).
fn trim_to_limit(n: &Names) -> String {
    let (streams, history) = (n.table(STREAMS), n.table(HISTORY));
    format!(
        "DELETE FROM {history} t USING \
         (SELECT h.ctid, h.xmin FROM {streams} s CROSS JOIN LATERAL \
          (SELECT ctid, xmin FROM {history} WHERE stream = s.stream AND seq <= s.max_seq - $1 \
           ORDER BY seq LIMIT {PRUNE_BATCH}) h \
          WHERE s.max_seq > $1 AND s.deadline_sec >= {TX_NOW_S} LIMIT {PRUNE_BATCH}) d \
         WHERE t.ctid = d.ctid AND t.xmin = d.xmin"
    )
}

/// Planner settings for [`trim_to_limit`]'s transaction: with many streams
/// beyond the limit, PostgreSQL would otherwise hash the selected entries
/// and scan the whole history table for them.
const TRIM_PLAN: &str = "SET LOCAL enable_hashjoin = off; SET LOCAL enable_mergejoin = off";

fn err(message: impl Into<String>) -> BrokerError {
    BrokerError { message: message.into() }
}

fn decorate(message: &str, cause: &PgError) -> BrokerError {
    err(format!("{message}, cause: {}", cause.0))
}

/// The length of the shared epoch (the memory broker's) and of a stream's
/// own epoch (the Redis broker's): never equal to each other.
const SHARED_EPOCH_LEN: usize = 4;
const STREAM_EPOCH_LEN: usize = 6;

/// The broker's statements for one set of names.
struct Sql {
    broadcast: String,
    from: String,
    since: String,
    /// The newest retained entry, if its `seq` is past `$4`.
    latest: String,
    epoch_get: String,
    epoch_ensure: String,
    /// `$1`: stream names. The shared epoch, and `[stream, max_seq, epoch]`
    /// for each live one.
    positions: String,
    commit: String,
    restore: String,
    /// `$1`: the session, `$2`: its state as read, `$3`: moved marker,
    /// `$4`: TTL in ms. Returns a row only if the move succeeded.
    take: String,
    /// `$1`: the sessions, `$2`: the TTL in ms, `$3`: moved marker.
    /// Refreshes each unexpired entry and returns its ID and moved flag.
    touch: String,
    delete: String,
    /// `$1`: the identifiers' [`revocation_key`], `$2`: the time (unix
    /// microseconds), `$3`: the TTL in ms. Keeps the later time.
    revoke: String,
    /// `$1`: the identifiers' [`revocation_key`]. Their time, unless expired.
    revoked_at: String,
    prune: Vec<Prune>,
}

/// A pruning step; each statement deletes at most [`PRUNE_BATCH`] rows.
enum Prune {
    /// History beyond `history_limit` (`$1`).
    Limit(String),
    /// History older than `history_ttl` (`$1`).
    Ttl(String),
    /// Expired streams, then their history (`$1`: the deleted streams).
    Streams { streams: String, history: String },
    /// Expired rows of a table (sessions, revocations).
    Expired { sql: String, table: &'static str },
}

impl Prune {
    /// Settings for the step's transaction, after the limits.
    fn plan_settings(&self) -> &'static str {
        match self {
            Prune::Limit(_) => TRIM_PLAN,
            _ => "",
        }
    }

    /// What the step deletes, for errors.
    fn what(&self, n: &Names) -> String {
        match self {
            Prune::Limit(_) => format!("deleting history beyond history_limit from {}", n.table_display(HISTORY)),
            Prune::Ttl(_) => format!("deleting history older than history_ttl from {}", n.table_display(HISTORY)),
            Prune::Streams { .. } => format!(
                "deleting expired streams from {} and their history from {}",
                n.table_display(STREAMS),
                n.table_display(HISTORY)
            ),
            Prune::Expired { table, .. } => format!("deleting expired {table} from {}", n.table_display(table)),
        }
    }
}

/// Rows deleted per pruning statement (each in its own transaction).
const PRUNE_BATCH: i64 = 10_000;
/// How long one pruning pass may take, shared by its steps (each runs at
/// least one batch); the next pass goes on from there.
const PRUNE_BUDGET: Duration = Duration::from_secs(20);
/// The server-side limit for one pruning statement.
const PRUNE_STATEMENT_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a pruning statement waits for a lock before its step is given
/// up for this pass.
const PRUNE_LOCK_TIMEOUT: Duration = Duration::from_secs(2);

impl Sql {
    fn new(n: &Names) -> Self {
        let (meta, streams, history, sessions) = (n.table(META), n.table(STREAMS), n.table(HISTORY), n.table(SESSIONS));
        let revocations = n.table(REVOCATIONS);
        let [expired_history, expired_streams, expired_sessions, expired_revocations] = expired_rows(n);
        // $1 stream, $2 history_ttl, $3 history_limit; `kept` is the retained
        // history (rows past `max_seq` are left from an earlier run), or the
        // part of it that `newest` leaves.
        let state = |filter: &str, newest: &str| {
            format!(
                "WITH clock AS (SELECT {NOW_S} AS now), \
                 st AS (SELECT s.max_seq, s.epoch FROM {streams} s, clock \
                        WHERE s.stream = $1 AND s.deadline_sec >= clock.now), \
                 kept AS (SELECT h.seq, h.ts_sec, h.data FROM {history} h, st, clock \
                          WHERE h.stream = $1 AND h.ts_sec >= clock.now - $2 AND h.seq > st.max_seq - $3 \
                          AND h.seq <= st.max_seq{newest}) \
                 SELECT (SELECT value FROM {meta} WHERE key = 'epoch'), (SELECT max_seq FROM st), \
                        (SELECT min(seq) FROM kept), (SELECT max(seq) FROM kept), \
                        (SELECT COALESCE(json_agg(json_build_array(seq, data) ORDER BY seq), '[]'::json) \
                         FROM kept WHERE {filter})::text, \
                        (SELECT epoch FROM st)"
            )
        };
        Self {
            broadcast: format!(
                "WITH clock AS (SELECT {NOW_S} AS now), \
                 next_seq AS ( \
                   INSERT INTO {streams} AS s (stream, max_seq, deadline_sec, last_ts_sec, epoch) \
                   SELECT $1, 1, clock.now + $3, clock.now, $4 FROM clock \
                   ON CONFLICT (stream) DO UPDATE SET \
                     max_seq = CASE WHEN s.deadline_sec >= EXCLUDED.last_ts_sec THEN s.max_seq + 1 ELSE 1 END, \
                     deadline_sec = GREATEST(s.deadline_sec, EXCLUDED.deadline_sec), \
                     last_ts_sec = CASE WHEN s.deadline_sec >= EXCLUDED.last_ts_sec \
                       THEN GREATEST(s.last_ts_sec, EXCLUDED.last_ts_sec) ELSE EXCLUDED.last_ts_sec END, \
                     epoch = CASE WHEN s.deadline_sec >= EXCLUDED.last_ts_sec THEN s.epoch ELSE EXCLUDED.epoch END \
                   RETURNING max_seq, last_ts_sec, epoch), \
                 ins AS ( \
                   INSERT INTO {history} (stream, seq, ts_sec, data) \
                   SELECT $1, max_seq, last_ts_sec, $2 FROM next_seq \
                   ON CONFLICT (stream, seq) DO UPDATE SET ts_sec = EXCLUDED.ts_sec, data = EXCLUDED.data \
                   RETURNING seq) \
                 SELECT ins.seq, (SELECT value FROM {meta} WHERE key = 'epoch'), \
                        (SELECT epoch FROM next_seq) FROM ins"
            ),
            from: state("seq > $4", ""),
            since: state("ts_sec >= $4", ""),
            // The primary key gives the newest entry without reading others.
            latest: state("seq > $4", " ORDER BY h.seq DESC LIMIT 1"),
            epoch_get: format!("SELECT value FROM {meta} WHERE key = 'epoch'"),
            positions: format!(
                "SELECT (SELECT value FROM {meta} WHERE key = 'epoch'), \
                 (SELECT COALESCE(json_agg(json_build_array(s.stream, s.max_seq, s.epoch)), '[]'::json) FROM {streams} s \
                  WHERE s.stream = ANY($1) AND s.deadline_sec >= {NOW_S})::text"
            ),
            // DO UPDATE (to the same value) returns the row even when another
            // node inserted it concurrently: DO NOTHING would return nothing,
            // and a read in the same statement can't see that insert.
            epoch_ensure: format!(
                "INSERT INTO {meta} AS m (key, value) VALUES ('epoch', $1) \
                 ON CONFLICT (key) DO UPDATE SET value = m.value RETURNING value"
            ),
            commit: format!(
                "INSERT INTO {sessions} AS cached (sid, data, expires_at_ms) VALUES ($1, $2, {NOW_MS} + $3) \
                 ON CONFLICT (sid) DO UPDATE SET data = EXCLUDED.data, expires_at_ms = EXCLUDED.expires_at_ms \
                 WHERE cached.data <> $4 OR cached.expires_at_ms <= {NOW_MS} RETURNING sid"
            ),
            restore: format!("SELECT data FROM {sessions} WHERE sid = $1 AND data <> $2 AND expires_at_ms > {NOW_MS}"),
            take: format!(
                "UPDATE {sessions} SET data = $3, expires_at_ms = {NOW_MS} + $4 WHERE sid = $1 AND data = $2 AND expires_at_ms > {NOW_MS} RETURNING sid"
            ),
            touch: format!(
                "UPDATE {sessions} SET expires_at_ms = {NOW_MS} + $2 WHERE sid = ANY($1) AND expires_at_ms > {NOW_MS} RETURNING sid, (data = $3)"
            ),
            delete: format!("DELETE FROM {sessions} WHERE sid = $1"),
            // An expired row is replaced, whatever its time.
            revoke: format!(
                "INSERT INTO {revocations} AS r (identifiers_sha256, revoked_at, expires_at_ms) VALUES ($1, $2, {NOW_MS} + $3) \
                 ON CONFLICT (identifiers_sha256) DO UPDATE SET \
                   revoked_at = CASE WHEN r.expires_at_ms > {NOW_MS} THEN GREATEST(r.revoked_at, EXCLUDED.revoked_at) \
                                     ELSE EXCLUDED.revoked_at END, \
                   expires_at_ms = EXCLUDED.expires_at_ms"
            ),
            revoked_at: format!(
                "SELECT revoked_at FROM {revocations} WHERE identifiers_sha256 = $1 AND expires_at_ms > {NOW_MS}"
            ),
            prune: vec![
                // Each delete checks the row it locks again (its version, its
                // time): an entry rewritten meanwhile (a stream started again
                // at offset 1) is kept.
                Prune::Limit(trim_to_limit(n)),
                Prune::Ttl(format!(
                    "DELETE FROM {history} WHERE ctid IN ({expired_history}) AND ts_sec < {NOW_S} - $1"
                )),
                Prune::Streams {
                    streams: format!(
                        // The outer condition is checked again on the locked row, so a
                        // stream written meanwhile (deadline extended) is kept.
                        "DELETE FROM {streams} WHERE stream IN ({expired_streams}) AND deadline_sec < {NOW_S} \
                         RETURNING stream"
                    ),
                    history: format!("DELETE FROM {history} WHERE stream = ANY($1)"),
                },
                Prune::Expired {
                    sql: format!("DELETE FROM {sessions} WHERE ctid IN ({expired_sessions})"),
                    table: SESSIONS,
                },
                Prune::Expired {
                    sql: format!("DELETE FROM {revocations} WHERE ctid IN ({expired_revocations})"),
                    table: REVOCATIONS,
                },
            ],
        }
    }
}

/// What a history read returns: the stream's epoch (the shared one when the
/// stream has none, or doesn't exist), its last offset (when it exists), the
/// retained offsets and the selected entries.
struct State {
    epoch: String,
    max_seq: Option<i64>,
    low: Option<i64>,
    latest: Option<i64>,
    entries: Vec<(u64, String)>,
}

struct Inner {
    broadcaster: Option<Arc<dyn Broadcaster>>,
    /// Hands stored broadcasts to the broadcaster in offset order (D-144).
    delivery: DeliveryOrder,
    conf: BrokerConfig,
    names: Names,
    spec: Arc<ConnectSpec>,
    auto_migrate: bool,
    metrics: Metrics,
    log: Logger,
    pool: Arc<Pool>,
    sql: Sql,
    tracker: StreamsTracker,
    epoch: RwLock<String>,
    started: AtomicBool,
    stop: CancellationToken,
    /// The maintenance task's own connection (pruning runs in a transaction).
    maintenance: tokio::sync::Mutex<Option<tokio_postgres::Client>>,
    /// How long a pruning statement waits for a lock ([`PRUNE_LOCK_TIMEOUT`]).
    prune_lock_timeout: Duration,
    /// How long `start` waits for another node's migration and for a lock.
    start_waits: schema::LockWaits,
    /// How often the shared epoch is read ([`EPOCH_INTERVAL`]) and expired
    /// rows are pruned ([`PRUNE_INTERVAL`]).
    epoch_interval: Duration,
    prune_interval: Duration,
}

/// The shared Postgres broker.
pub struct PostgresBroker {
    inner: Arc<Inner>,
}

fn ttl(secs: i64) -> i64 {
    secs.max(0)
}

impl PostgresBroker {
    pub fn new(
        broadcaster: Option<Arc<dyn Broadcaster>>,
        config: &BrokerConfig,
        pg: &PostgresConfig,
        metrics: Metrics,
    ) -> Result<Self, BrokerError> {
        let names = Names::from_config(pg).map_err(err)?;
        let spec = Arc::new(ConnectSpec::from_config(pg, "--broker=postgres").map_err(err)?);
        let pool = Pool::new(spec.clone(), &format!("cabby broker {}", names.channel), POOL_SIZE, metrics.clone());
        Ok(Self {
            inner: Arc::new(Inner {
                delivery: DeliveryOrder::new(broadcaster.clone()),
                broadcaster,
                conf: config.clone(),
                sql: Sql::new(&names),
                names,
                spec,
                auto_migrate: pg.auto_migrate,
                metrics,
                log: super::logger("broker"),
                pool,
                tracker: StreamsTracker::new(),
                epoch: RwLock::new(String::new()),
                started: AtomicBool::new(false),
                stop: CancellationToken::new(),
                maintenance: tokio::sync::Mutex::new(None),
                prune_lock_timeout: PRUNE_LOCK_TIMEOUT,
                start_waits: schema::LOCK_WAITS,
                epoch_interval: EPOCH_INTERVAL,
                prune_interval: PRUNE_INTERVAL,
            }),
        })
    }

    /// Lets a pruning statement wait `timeout` for a lock instead of
    /// [`PRUNE_LOCK_TIMEOUT`] (tests). Only before `start`: it panics once
    /// the broker is shared with its background task.
    #[doc(hidden)]
    #[must_use]
    pub fn with_prune_lock_timeout(mut self, timeout: Duration) -> Self {
        Arc::get_mut(&mut self.inner).expect("with_prune_lock_timeout before start").prune_lock_timeout = timeout;
        self
    }

    /// Lets `start` wait `migration` for another node's migration and `lock`
    /// for any other lock, instead of 15 s and 5 s (tests). Only before
    /// `start`, like [`PostgresBroker::with_prune_lock_timeout`].
    #[doc(hidden)]
    #[must_use]
    pub fn with_start_lock_waits(mut self, migration: Duration, lock: Duration) -> Self {
        Arc::get_mut(&mut self.inner).expect("with_start_lock_waits before start").start_waits =
            schema::LockWaits { migration, lock };
        self
    }

    /// Reads the shared epoch every `epoch` and prunes every `prune`, instead
    /// of every second and every 30 s (tests). Only before `start`, like
    /// [`PostgresBroker::with_prune_lock_timeout`].
    #[doc(hidden)]
    #[must_use]
    pub fn with_maintenance_intervals(mut self, epoch: Duration, prune: Duration) -> Self {
        let inner = Arc::get_mut(&mut self.inner).expect("with_maintenance_intervals before start");
        (inner.epoch_interval, inner.prune_interval) = (epoch, prune);
        self
    }

    /// The selections of expired history entries (`$1`: history_ttl),
    /// streams, sessions and revocations that pruning runs, for `pg` (tests
    /// read their plans).
    #[doc(hidden)]
    pub fn expired_rows_sql(pg: &PostgresConfig) -> Result<[String; 4], BrokerError> {
        Names::from_config(pg).map(|n| expired_rows(&n)).map_err(err)
    }

    /// The deletion of history entries beyond `history_limit` (`$1`) that
    /// pruning runs, for `pg`, and the planner settings it runs with (tests
    /// read its plan).
    #[doc(hidden)]
    pub fn trim_to_limit_sql(pg: &PostgresConfig) -> Result<(&'static str, String), BrokerError> {
        Names::from_config(pg).map(|n| (TRIM_PLAN, trim_to_limit(&n))).map_err(err)
    }

    /// The shared epoch as this node last saw it (the epoch of the streams
    /// written by Cabby 0.5; others have their own).
    pub fn epoch(&self) -> String {
        self.inner.epoch()
    }

    /// One history read of `stream` with `select` (`$4`: `arg`).
    fn state(&self, select: fn(&Sql) -> &str, stream: &str, arg: i64) -> Result<State, BrokerError> {
        let name = stream.to_owned();
        run(&self.inner, |inner| async move { inner.state(select(&inner.sql), &name, arg).await })
            .map_err(|e| decorate("failed to read history from Postgres", &e))
    }

    /// Extends the entries of `sids` that have not expired by `sessions_ttl`,
    /// in one statement; `what` names a failure.
    fn touch(&self, sids: Vec<String>, what: &str) -> Result<Vec<String>, BrokerError> {
        let ttl_ms = ttl(self.inner.conf.sessions_ttl).saturating_mul(1000);
        let params: Params = vec![Box::new(sids), Box::new(ttl_ms), Box::new(cabby_core::broker::MOVED_SESSION)];
        run(&self.inner, |inner| async move {
            let mut moved = Vec::new();
            for row in inner.pool.query(&inner.sql.touch, &params).await? {
                if row.try_get::<_, bool>(1)? {
                    moved.push(row.try_get::<_, String>(0)?);
                }
            }
            Ok(moved)
        })
        .map_err(|e| decorate(what, &e))
    }

    /// Deletes expired rows now (the background task does it every
    /// [`PRUNE_INTERVAL`]); false when another node holds the lock.
    pub fn prune(&self) -> Result<bool, BrokerError> {
        let inner = self.inner.clone();
        connect::block_on(async move { inner.prune().await })
            .map_err(|e| decorate("failed to prune Postgres broker", &e))
    }

    /// Checks the shared epoch now (the background task does it every second).
    pub fn refresh_epoch(&self) -> Result<String, BrokerError> {
        let inner = self.inner.clone();
        connect::block_on(async move { inner.refresh_epoch().await })
            .map_err(|e| decorate("failed to read the Postgres broker epoch", &e))
    }
}

impl Inner {
    fn epoch(&self) -> String {
        self.epoch.read().unwrap_or_else(PoisonError::into_inner).clone()
    }

    /// Records the epoch read from the database; returns it.
    fn observe_epoch(&self, epoch: &str) -> String {
        // Every broadcast and history read observes the epoch, which rarely
        // changes: only a change takes the write lock.
        if *self.epoch.read().unwrap_or_else(PoisonError::into_inner) == epoch {
            return epoch.to_owned();
        }
        let mut current = self.epoch.write().unwrap_or_else(PoisonError::into_inner);
        if *current != epoch {
            if !current.is_empty() {
                log_warn!(self.log, "epoch updated", "epoch" => epoch);
            }
            epoch.clone_into(&mut current);
        }
        epoch.to_owned()
    }

    /// Inserts a new epoch unless one exists; returns the shared one.
    async fn ensure_epoch(&self) -> Result<String, PgError> {
        let params: Params = vec![Box::new(nanoid(SHARED_EPOCH_LEN))];
        let rows = self.pool.query(&self.sql.epoch_ensure, &params).await?;
        let epoch: String = rows.first().ok_or_else(|| PgError("no epoch row".into()))?.try_get(0)?;
        Ok(self.observe_epoch(&epoch))
    }

    /// The epoch from a query result, creating one if the row is gone.
    async fn epoch_or_new(&self, epoch: Option<String>) -> Result<String, PgError> {
        match epoch {
            Some(e) => Ok(self.observe_epoch(&e)),
            None => self.ensure_epoch().await,
        }
    }

    async fn refresh_epoch(&self) -> Result<String, PgError> {
        let rows = self.pool.query(&self.sql.epoch_get, &Vec::new()).await?;
        self.epoch_or_new(rows.first().map(|r| r.try_get(0)).transpose()?).await
    }

    async fn state(&self, sql: &str, stream: &str, arg: i64) -> Result<State, PgError> {
        let limit = i64::try_from(self.conf.history_limit).unwrap_or(i64::MAX);
        let params: Params =
            vec![Box::new(stream.to_owned()), Box::new(ttl(self.conf.history_ttl)), Box::new(limit), Box::new(arg)];
        let rows = self.pool.query(sql, &params).await?;
        let row = rows.first().ok_or_else(|| PgError("no result".into()))?;
        let entries: String = row.try_get(4)?;
        let entries: Vec<(u64, String)> =
            serde_json::from_str(&entries).map_err(|e| PgError(format!("unexpected history rows: {e}")))?;
        let (shared, own): (Option<String>, Option<String>) = (row.try_get(0)?, row.try_get(5)?);
        let (max_seq, low, latest) = (row.try_get(1)?, row.try_get(2)?, row.try_get(3)?);
        let shared = self.epoch_or_new(shared).await?;
        Ok(State { epoch: own.unwrap_or(shared), max_seq, low, latest, entries })
    }

    fn messages(stream: &str, epoch: &str, entries: Vec<(u64, String)>) -> Vec<StreamMessage> {
        entries
            .into_iter()
            .map(|(offset, data)| StreamMessage {
                stream: stream.to_owned(),
                data,
                offset,
                epoch: epoch.to_owned(),
                meta: None,
            })
            .collect()
    }

    async fn add(&self, msg: &StreamMessage) -> Result<StreamMessage, PgError> {
        let deadline = ttl(self.conf.history_ttl).saturating_mul(10);
        let params: Params = vec![
            Box::new(msg.stream.clone()),
            Box::new(msg.data.clone()),
            Box::new(deadline),
            Box::new(nanoid(STREAM_EPOCH_LEN)),
        ];
        let rows = self.pool.query_coded(&self.sql.broadcast, &params).await.map_err(|e| match e.code {
            Some(code) if unstorable(&code) => PgError(format!("{UNSTORABLE}: {}", e.error.0)),
            _ => e.error,
        })?;
        let row = rows.first().ok_or_else(|| PgError("no offset returned".into()))?;
        let (seq, shared, own): (i64, Option<String>, Option<String>) =
            (row.try_get(0)?, row.try_get(1)?, row.try_get(2)?);
        let shared = self.epoch_or_new(shared).await?;
        let epoch = own.unwrap_or(shared);
        Ok(StreamMessage { offset: u64::try_from(seq).unwrap_or(0), epoch, ..msg.clone() })
    }

    /// Deletes expired rows in batches, each batch one transaction holding
    /// the pruning lock (another node pruning makes this return false). Each
    /// step runs until done or its share of [`PRUNE_BUDGET`] is used up; a
    /// step that fails doesn't keep the others from running, and the failed
    /// steps are reported once all have run.
    async fn prune(&self) -> Result<bool, PgError> {
        let mut slot = self.maintenance.lock().await;
        let share = PRUNE_BUDGET / u32::try_from(self.sql.prune.len()).unwrap_or(1).max(1);
        let mut failed = Vec::new();
        for step in &self.sql.prune {
            if self.stop.is_cancelled() {
                break;
            }
            match self.prune_step(&mut slot, step, share).await {
                Ok(true) => {}
                Ok(false) => return Ok(false),
                Err(e) => {
                    self.metrics.error();
                    failed.push(e.0);
                }
            }
        }
        if failed.is_empty() { Ok(true) } else { Err(PgError(failed.join("; "))) }
    }

    /// Runs `step` in batches for up to `budget` (at least one batch); false
    /// when another node holds the pruning lock.
    async fn prune_step(
        &self,
        slot: &mut Option<tokio_postgres::Client>,
        step: &Prune,
        budget: Duration,
    ) -> Result<bool, PgError> {
        let started = Instant::now();
        let what = || step.what(&self.names);
        loop {
            if slot.as_ref().is_none_or(tokio_postgres::Client::is_closed) {
                let app = format!("cabby broker-maintenance {}", self.names.channel());
                *slot = Some(self.spec.connect(&app).await.map_err(|e| PgError(format!("{}: {}", what(), e.0)))?);
            }
            let Some(client) = slot.as_mut() else { unreachable!("connected above") };
            let batch =
                tokio::time::timeout(connect::QUERY_TIMEOUT + PRUNE_STATEMENT_TIMEOUT, self.prune_batch(client, step))
                    .await;
            let deleted = match batch {
                Ok(Ok(Some(n))) => n,
                Ok(Ok(None)) => return Ok(false),
                Ok(Err(e)) => {
                    let limits = self.prune_limits();
                    let limits = limits.each_ref().map(|(setting, why)| (*setting, why.as_str()));
                    return Err(PgError(format!("{}: {}", what(), limit_text(&e, &limits))));
                }
                Err(_) => {
                    *slot = None;
                    let after = connect::QUERY_TIMEOUT + PRUNE_STATEMENT_TIMEOUT;
                    return Err(no_answer(&what(), after, &self.spec.description));
                }
            };
            if deleted < PRUNE_BATCH as u64 || started.elapsed() >= budget || self.stop.is_cancelled() {
                return Ok(true);
            }
        }
    }

    /// The server limits Cabby sets on pruning statements, for errors.
    fn prune_limits(&self) -> [(&'static str, String); 2] {
        [
            (
                "statement_timeout",
                format!(
                    "Cabby's limit for one pruning statement, {}; the next pass goes on",
                    seconds(PRUNE_STATEMENT_TIMEOUT)
                ),
            ),
            (
                "lock_timeout",
                format!(
                    "Cabby waits at most {} for a lock another session holds; the next pass tries again",
                    seconds(self.prune_lock_timeout)
                ),
            ),
        ]
    }

    /// One batch of `step`: rows deleted, or `None` without the lock.
    async fn prune_batch(
        &self,
        client: &mut tokio_postgres::Client,
        step: &Prune,
    ) -> Result<Option<u64>, tokio_postgres::Error> {
        let tx = client.transaction().await?;
        tx.batch_execute(&format!(
            "SET LOCAL statement_timeout = '{}s'; SET LOCAL lock_timeout = '{}ms'; {}",
            PRUNE_STATEMENT_TIMEOUT.as_secs(),
            self.prune_lock_timeout.as_millis(),
            step.plan_settings()
        ))
        .await?;
        let locked: bool =
            tx.query_one("SELECT pg_try_advisory_xact_lock($1)", &[&self.names.lock_key(Lock::Prune)]).await?.get(0);
        if !locked {
            return Ok(None);
        }
        let limit = i64::try_from(self.conf.history_limit).unwrap_or(i64::MAX);
        let ttl = ttl(self.conf.history_ttl);
        let deleted = match step {
            Prune::Limit(sql) => tx.execute(sql.as_str(), &[&limit]).await?,
            Prune::Ttl(sql) => tx.execute(sql.as_str(), &[&ttl]).await?,
            Prune::Expired { sql, .. } => tx.execute(sql.as_str(), &[]).await?,
            Prune::Streams { streams, history } => {
                let gone: Vec<String> =
                    tx.query(streams.as_str(), &[]).await?.iter().map(|r| r.try_get(0)).collect::<Result<_, _>>()?;
                if !gone.is_empty() {
                    tx.execute(history.as_str(), &[&gone]).await?;
                }
                gone.len() as u64
            }
        };
        tx.commit().await?;
        Ok(Some(deleted))
    }

    /// Reads the shared epoch every [`EPOCH_INTERVAL`]. A task of its own, so
    /// a pruning pass (which may take its whole budget) does not delay it.
    async fn watch_epoch(self: Arc<Self>) {
        loop {
            tokio::select! {
                biased;
                () = self.stop.cancelled() => return,
                () = tokio::time::sleep(self.epoch_interval) => {}
            }
            if let Err(e) = self.refresh_epoch().await {
                log_warn!(self.log, "failed to read the shared epoch", "error" => e.0);
            }
        }
    }

    /// Prunes expired rows every [`PRUNE_INTERVAL`].
    async fn prune_periodically(self: Arc<Self>) {
        loop {
            tokio::select! {
                biased;
                () = self.stop.cancelled() => return,
                () = tokio::time::sleep(self.prune_interval) => {}
            }
            if let Err(e) = self.prune().await {
                log_warn!(self.log, "failed to prune expired history and sessions", "error" => e.0);
            }
        }
    }
}

impl Drop for PostgresBroker {
    fn drop(&mut self) {
        self.inner.stop.cancel();
    }
}

/// Runs `f` on the Postgres runtime, waiting for it.
fn run<T: Send + 'static, F>(inner: &Arc<Inner>, f: impl FnOnce(Arc<Inner>) -> F) -> Result<T, PgError>
where
    F: std::future::Future<Output = Result<T, PgError>> + Send + 'static,
{
    connect::block_on(f(inner.clone()))
}

impl Broker for PostgresBroker {
    fn start(&self) -> Result<(), BrokerError> {
        let inner = self.inner.clone();
        let epoch = connect::block_on(async move {
            let (spec, names, log) = (&inner.spec, &inner.names, &inner.log);
            schema::prepare_waiting(spec, names, inner.auto_migrate, schema::BROKER_TABLES, log, inner.start_waits)
                .await?;
            inner.ensure_epoch().await
        })
        .map_err(|e| decorate("failed to start Postgres broker", &e))?;
        if !self.inner.started.swap(true, Ordering::SeqCst) {
            connect::runtime().spawn(self.inner.clone().watch_epoch());
            connect::runtime().spawn(self.inner.clone().prune_periodically());
        }
        log_info!(self.inner.log, &format!(
            "Postgres broker is ready (schema: {}, table prefix: {})",
            self.inner.names.schema, self.inner.names.prefix
        ), "epoch" => epoch);
        Ok(())
    }

    fn shutdown(&self) -> Result<(), BrokerError> {
        self.inner.stop.cancel();
        Ok(())
    }

    fn announce(&self) -> String {
        let c = &self.inner.conf;
        format!(
            "Using Postgres broker: {} (history limit: {}, history ttl: {}s, sessions ttl: {}s)",
            self.inner.spec.description, c.history_limit, c.history_ttl, c.sessions_ttl
        )
    }

    fn handle_broadcast(&self, msg: &StreamMessage) -> Result<(), BrokerError> {
        if msg.meta.as_ref().is_some_and(|m| m.transient) {
            if let Some(b) = &self.inner.broadcaster {
                b.broadcast(msg);
            }
            return Ok(());
        }
        let owned = msg.clone();
        let ticket = self.inner.delivery.begin(&msg.stream);
        let stored = run(&self.inner, |inner| async move { inner.add(&owned).await }).map_err(|e| {
            log_error!(self.inner.log, "failed to add message to stream history", "stream" => &msg.stream, "error" => e.0.clone());
            decorate(&format!("failed to add message to Postgres history: stream={}", msg.stream), &e)
        })?;
        ticket.deliver(stored);
        Ok(())
    }

    fn handle_command(&self, msg: &RemoteCommandMessage) -> Result<(), BrokerError> {
        if let Some(b) = &self.inner.broadcaster {
            b.broadcast_command(msg);
        }
        Ok(())
    }

    fn subscribe(&self, stream: &str) -> String {
        self.inner.tracker.add(stream, &mut || {
            if let Some(b) = &self.inner.broadcaster {
                b.subscribe(stream);
            }
        });
        stream.to_owned()
    }

    fn unsubscribe(&self, stream: &str) -> String {
        self.inner.tracker.remove(stream, &mut || {
            if let Some(b) = &self.inner.broadcaster {
                b.unsubscribe(stream);
            }
        });
        stream.to_owned()
    }

    fn history_from(&self, stream: &str, epoch: &str, offset: u64) -> Result<Vec<StreamMessage>, BrokerError> {
        let st = self.state(|s| &s.from, stream, i64::try_from(offset).unwrap_or(i64::MAX))?;
        // A stream that doesn't exist has no epoch of its own to compare with.
        if st.max_seq.is_none() {
            return Err(err("stream not found"));
        }
        if st.epoch != epoch {
            return Err(err(format!("unknown epoch: {epoch}, current: {}", st.epoch)));
        }
        let low = st.low.and_then(|l| u64::try_from(l).ok()).unwrap_or(0);
        if low > offset {
            return Err(err(format!("requested offset couldn't be found: {offset}, lowest: {low}")));
        }
        let Some(latest) = st.latest.and_then(|l| u64::try_from(l).ok()) else {
            return Err(err("stream is empty"));
        };
        if offset > latest {
            return Err(err(format!("requested offset couldn't be found: {offset}, latest: {latest}")));
        }
        Ok(Inner::messages(stream, &st.epoch, st.entries))
    }

    fn history_since(&self, stream: &str, ts: i64) -> Result<Option<Vec<StreamMessage>>, BrokerError> {
        let st = self.state(|s| &s.since, stream, ts)?;
        if st.max_seq.is_none() {
            return Ok(None);
        }
        Ok(Some(Inner::messages(stream, &st.epoch, st.entries)))
    }

    fn commit_session(&self, sid: &str, session: &dyn Cacheable) -> Result<(), BrokerError> {
        let data = session.to_cache_entry().map_err(|e| err(format!("failed to serialize session, cause: {e}")))?;
        let ttl_ms = ttl(self.inner.conf.sessions_ttl).saturating_mul(1000);
        let params: Params = vec![
            Box::new(sid.to_owned()),
            Box::new(data),
            Box::new(ttl_ms),
            Box::new(cabby_core::broker::MOVED_SESSION),
        ];
        let rows = run(&self.inner, |inner| async move { inner.pool.query(&inner.sql.commit, &params).await })
            .map_err(|e| decorate("failed to save session to Postgres", &e))?;
        if rows.is_empty() { Err(BrokerError::session_moved()) } else { Ok(()) }
    }

    fn restore_session(&self, sid: &str) -> Result<Option<Vec<u8>>, BrokerError> {
        let params: Params = vec![Box::new(sid.to_owned()), Box::new(cabby_core::broker::MOVED_SESSION)];
        run(&self.inner, |inner| async move {
            let rows = inner.pool.query(&inner.sql.restore, &params).await?;
            Ok(rows.first().map(|r| r.try_get::<_, Vec<u8>>(0)).transpose()?)
        })
        .map_err(|e| decorate("failed to restore session from Postgres", &e))
    }

    /// A read, then a move of the row while it still holds what was read.
    fn take_session(&self, sid: &str, take: &mut dyn FnMut(&[u8]) -> bool) -> Result<Option<Vec<u8>>, BrokerError> {
        take_by_compare(
            take,
            || Ok(self.restore_session(sid)?.map(|data| (data, ()))),
            |data, ()| {
                let params: Params = vec![
                    Box::new(sid.to_owned()),
                    Box::new(data.to_vec()),
                    Box::new(cabby_core::broker::MOVED_SESSION),
                    Box::new(ttl(self.inner.conf.sessions_ttl).saturating_mul(1000)),
                ];
                run(
                    &self.inner,
                    |inner| async move { Ok(!inner.pool.query(&inner.sql.take, &params).await?.is_empty()) },
                )
                .map_err(|e| decorate("failed to take session from Postgres", &e))
            },
        )
    }

    fn touch_session(&self, sid: &str) -> Result<(), BrokerError> {
        if self.touch(vec![sid.to_owned()], "failed to touch session in Postgres")?.is_empty() {
            Ok(())
        } else {
            Err(BrokerError::session_moved())
        }
    }

    /// One statement for the batch: each entry is extended as a touch of it
    /// alone extends it (not once expired), and a session without one is
    /// skipped.
    fn touch_sessions(&self, sids: &[String]) -> Result<Vec<String>, TouchFailures> {
        if sids.is_empty() {
            return Ok(vec![]);
        }
        self.touch(sids.to_vec(), &format!("failed to touch {} sessions in Postgres", sids.len()))
            .map_err(|e| TouchFailures::all(sids.len(), e))
    }

    fn delete_session(&self, sid: &str) -> Result<(), BrokerError> {
        let params: Params = vec![Box::new(sid.to_owned())];
        run(&self.inner, |inner| async move { inner.pool.query(&inner.sql.delete, &params).await.map(drop) })
            .map_err(|e| decorate("failed to delete session from Postgres", &e))
    }

    fn record_revocation(&self, identifiers: &str, at: i64) -> Result<(), BrokerError> {
        let ttl_ms = revocation_ttl_ms(&self.inner.conf);
        let params: Params = vec![Box::new(revocation_key(identifiers)), Box::new(at), Box::new(ttl_ms)];
        run(&self.inner, |inner| async move { inner.pool.query(&inner.sql.revoke, &params).await.map(drop) })
            .map_err(|e| decorate("failed to keep a remote disconnect in Postgres", &e))
    }

    fn revoked_at(&self, identifiers: &str) -> Result<Option<i64>, BrokerError> {
        let params: Params = vec![Box::new(revocation_key(identifiers))];
        run(&self.inner, |inner| async move {
            let rows = inner.pool.query(&inner.sql.revoked_at, &params).await?;
            Ok(rows.first().map(|r| r.try_get::<_, i64>(0)).transpose()?)
        })
        .map_err(|e| decorate("failed to read remote disconnects from Postgres", &e))
    }

    fn supports_presence(&self) -> bool {
        false
    }

    fn presence_add(
        &self,
        _stream: &str,
        _sid: &str,
        _pid: &str,
        _info: Value,
    ) -> Result<Option<PresenceEvent>, BrokerError> {
        Err(err("presence not supported"))
    }

    fn presence_remove(&self, _stream: &str, _sid: &str) -> Result<Option<PresenceEvent>, BrokerError> {
        Err(err("presence not supported"))
    }

    fn presence_info(&self, _stream: &str, _opts: Option<&PresenceInfoOptions>) -> Result<PresenceInfo, BrokerError> {
        Err(err("presence not supported"))
    }

    fn touch_presence(&self, _sid: &str) -> Result<(), BrokerError> {
        Ok(())
    }

    fn peak(&self, stream: &str) -> Result<Option<StreamMessage>, BrokerError> {
        // No entries are selected past the last offset.
        let st = self.state(|s| &s.from, stream, i64::MAX)?;
        match st.latest.and_then(|l| u64::try_from(l).ok()) {
            Some(offset) if st.max_seq.is_some() && offset > 0 => {
                Ok(Some(StreamMessage { offset, epoch: st.epoch, ..Default::default() }))
            }
            _ => Ok(None),
        }
    }

    fn latest_message(&self, stream: &str) -> Result<Option<StreamMessage>, BrokerError> {
        let st = self.state(|s| &s.latest, stream, 0)?;
        Ok(Inner::messages(stream, &st.epoch, st.entries).pop())
    }

    fn shares_history(&self) -> bool {
        true
    }

    /// One query for all of `streams`: their `max_seq` and epoch (by primary
    /// key) and the shared epoch. Reads no message; a stream without a live
    /// row is empty.
    fn stream_positions(&self, streams: &[&str]) -> Result<Vec<StreamPosition>, BrokerError> {
        if streams.is_empty() {
            return Ok(Vec::new());
        }
        let names: Vec<String> = streams.iter().map(|s| (*s).to_owned()).collect();
        let (epoch, found) = run(&self.inner, |inner| async move {
            let params: Params = vec![Box::new(names)];
            let rows = inner.pool.query(&inner.sql.positions, &params).await?;
            let row = rows.first().ok_or_else(|| PgError("no result".into()))?;
            let (epoch, found): (Option<String>, String) = (row.try_get(0)?, row.try_get(1)?);
            Ok((epoch.map(|e| inner.observe_epoch(&e)), found))
        })
        .map_err(|e| decorate("failed to read stream positions from Postgres", &e))?;
        let found: std::collections::HashMap<String, (i64, Option<String>)> =
            serde_json::from_str::<Vec<(String, i64, Option<String>)>>(&found)
                .map_err(|e| err(format!("unexpected stream rows from Postgres: {e}")))?
                .into_iter()
                .map(|(stream, seq, own)| (stream, (seq, own)))
                .collect();
        Ok(streams
            .iter()
            .map(|stream| match found.get(*stream) {
                Some((seq, own)) => match (u64::try_from(*seq).ok(), own.as_ref().or(epoch.as_ref())) {
                    (Some(offset), Some(epoch)) if offset > 0 => StreamPosition::At { epoch: epoch.clone(), offset },
                    _ => StreamPosition::Unknown,
                },
                None => StreamPosition::Empty,
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_missing_url_fails_at_construction() {
        let e = PostgresBroker::new(None, &BrokerConfig::new(), &PostgresConfig::new(), Metrics::none()).err().unwrap();
        assert_eq!(
            "--broker=postgres needs a connection URL: set --postgres_url, CABBY_POSTGRES_URL or [postgres] url",
            e.message
        );
    }

    #[test]
    fn expired_streams_are_checked_again_on_the_locked_row() {
        let sql = Sql::new(&Names::from_config(&PostgresConfig::new()).unwrap());
        let Some(Prune::Streams { streams, .. }) = sql.prune.iter().find(|p| matches!(p, Prune::Streams { .. })) else {
            panic!("no stream pruning step");
        };
        let after_limit = streams.split_once("LIMIT").map(|(_, rest)| rest).unwrap();
        assert!(after_limit.contains(&format!("AND deadline_sec < {NOW_S}")), "{streams}");
    }

    /// The history deletes check the locked row again too: its version
    /// (beyond the limit) or its time (beyond the TTL), so an entry rewritten
    /// meanwhile is kept, also by servers whose TID recheck misses it.
    #[test]
    fn history_entries_are_checked_again_on_the_locked_row() {
        let sql = Sql::new(&Names::from_config(&PostgresConfig::new()).unwrap());
        for step in &sql.prune {
            match step {
                Prune::Limit(limit) => assert!(limit.ends_with("t.ctid = d.ctid AND t.xmin = d.xmin"), "{limit}"),
                Prune::Ttl(ttl) => assert!(ttl.ends_with(&format!(") AND ts_sec < {NOW_S} - $1")), "{ttl}"),
                _ => {}
            }
        }
    }

    /// Observing the epoch it already has takes only the read lock: it
    /// completes while another reader holds the epoch.
    #[test]
    fn observing_the_same_epoch_takes_the_read_lock() {
        let mut c = PostgresConfig::new();
        c.url = "postgres://cabby@127.0.0.1:1/db?sslmode=disable".into();
        let broker = PostgresBroker::new(None, &BrokerConfig::new(), &c, Metrics::none()).unwrap();
        let inner = broker.inner.clone();
        inner.observe_epoch("abcd");
        let reading = inner.epoch.read().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        {
            let inner = inner.clone();
            std::thread::spawn(move || {
                let _ = tx.send(inner.observe_epoch("abcd"));
            });
        }
        let observed = rx.recv_timeout(Duration::from_secs(5));
        drop(reading);
        assert_eq!(Ok("abcd".to_owned()), observed, "observing an unchanged epoch waits for no writer lock");
        assert_eq!("wxyz", inner.observe_epoch("wxyz"));
        assert_eq!("wxyz", inner.epoch());
    }

    /// D-252: the newest entry is read alone, within the TTL and the limit
    /// the history has.
    #[test]
    fn deviation_d252_the_latest_message_is_read_alone() {
        let sql = Sql::new(&Names::from_config(&PostgresConfig::new()).unwrap());
        assert_eq!(sql.from, sql.latest.replace(" ORDER BY h.seq DESC LIMIT 1", ""));
        assert_ne!(sql.from, sql.latest);
    }

    #[test]
    fn statements_use_validated_quoted_names() {
        let mut c = PostgresConfig::new();
        c.schema = "rt".into();
        let sql = Sql::new(&Names::from_config(&c).unwrap());
        assert!(sql.broadcast.contains("INSERT INTO \"rt\".\"cabby_streams\" AS s"), "{}", sql.broadcast);
        assert!(sql.restore.contains("FROM \"rt\".\"cabby_sessions\""), "{}", sql.restore);
    }
}
