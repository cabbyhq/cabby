//! The database file: connection settings, schema and migrations,
//! and the `meta` table.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::time::{Duration, Instant};

use rusqlite::{Connection, ErrorCode, OpenFlags, OptionalExtension, params};

use super::queue::{StreamMaxima, WriteOp};
use super::{log, units};
use crate::{log_info, log_warn};

/// How long a statement waits for a lock another connection holds.
pub(super) const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// Schema migrations: entry `i` takes a file from version `i` to `i + 1`, so
/// the current version is `MIGRATIONS.len()`. Append new versions; never edit
/// a released one.
pub(super) const MIGRATIONS: &[&str] = &[SCHEMA_V1];

/// `meta` holds `schema_version`, `epoch`, `clean_shutdown` and, after a run
/// that may have lost a session delete, [`SESSIONS_DROPPED`]. It exists in every
/// version, so the version can be read before migrating.
const CREATE_META: &str = "CREATE TABLE IF NOT EXISTS meta (
  key   TEXT PRIMARY KEY,
  value TEXT NOT NULL
) WITHOUT ROWID";

/// Version 1: the first schema, plus `streams_deadline` so pruning streams
/// by deadline uses an index.
const SCHEMA_V1: &str = "
-- One row per stream ever written, so a quiet stream keeps its offsets after
-- its entries expire (the memory broker keeps a stream for 10 x history_ttl).
CREATE TABLE streams (
  stream   TEXT PRIMARY KEY,
  max_seq  INTEGER NOT NULL,
  deadline INTEGER NOT NULL   -- unix seconds
) WITHOUT ROWID;
CREATE INDEX streams_deadline ON streams (deadline);

-- Rowid tables: payloads can be large.
CREATE TABLE history (
  stream TEXT    NOT NULL,
  seq    INTEGER NOT NULL,  -- the stream offset ('offset' is an SQL keyword)
  ts     INTEGER NOT NULL,  -- unix seconds
  data   TEXT    NOT NULL
);
CREATE UNIQUE INDEX history_stream_seq ON history (stream, seq);
CREATE INDEX history_ts ON history (ts);

CREATE TABLE sessions (
  sid           TEXT    PRIMARY KEY,
  data          BLOB    NOT NULL,  -- the Cacheable bytes commit_session receives
  expires_at_ms INTEGER NOT NULL   -- unix milliseconds
);
CREATE INDEX sessions_expires ON sessions (expires_at_ms);
";

/// Tables added within a schema version, created at every open when
/// missing: a file keeps its version, so an earlier Cabby of that version
/// still opens it (and leaves them alone). Cabby 0.7: the latest remote
/// disconnect of each identifiers (D-084), keyed by `revocation_key`, swept
/// like `sessions`.
const ADDITIONS: &str = "
CREATE TABLE IF NOT EXISTS revocations (
  identifiers_sha256 TEXT    PRIMARY KEY,
  revoked_at         INTEGER NOT NULL,  -- unix microseconds
  expires_at_ms      INTEGER NOT NULL   -- unix milliseconds
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS revocations_expires ON revocations (expires_at_ms);
";

/// A database failure, classified by what startup does with the file.
#[derive(Debug, thiserror::Error)]
pub(super) enum StoreError {
    /// `SQLITE_CORRUPT`, `SQLITE_NOTADB` or a failed `quick_check`: the only
    /// errors for which the file is moved aside.
    #[error("corrupt: {0}")]
    Corrupt(String),
    /// Written by a newer Cabby: refused, never moved aside.
    #[error(
        "schema version {found} is newer than this Cabby supports ({supported}); upgrade Cabby or move the file away"
    )]
    NewerSchema { found: i64, supported: i64 },
    /// Any other SQLite error (busy, permissions, I/O, disk full…).
    #[error("{0}")]
    Sqlite(rusqlite::Error),
    #[error("{0}")]
    Other(String),
}

impl From<rusqlite::Error> for StoreError {
    fn from(e: rusqlite::Error) -> Self {
        match e.sqlite_error_code() {
            Some(ErrorCode::DatabaseCorrupt | ErrorCode::NotADatabase) => StoreError::Corrupt(e.to_string()),
            _ => StoreError::Sqlite(e),
        }
    }
}

/// The persister's connection once the file is open: 16 MiB of page cache,
/// temporary results in memory, reads of the first 64 MiB of the file mapped, and
/// a WAL that a burst had grown cut back to 64 MiB when it starts again.
/// None of it is stored in the file. Set last, as the conversion's `VACUUM` would
/// otherwise make its copy of the database in memory ([`convert_at_open`]).
const TUNING: &str = "PRAGMA cache_size = -16000;
PRAGMA temp_store = MEMORY;
PRAGMA mmap_size = 67108864;
PRAGMA journal_size_limit = 67108864;";

/// Opens (creating if needed) the database: incremental auto-vacuum for fresh
/// files, WAL, `synchronous=NORMAL`, a busy timeout, `quick_check`,
/// migrations up to the current version and the [`ADDITIONS`], then the
/// one-time auto-vacuum conversion of an older file (only once the file
/// passed every check) and the [`TUNING`].
pub(super) fn open(path: &Path) -> Result<Connection, StoreError> {
    let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let conn = Connection::open_with_flags(path, flags)?;
    conn.busy_timeout(BUSY_TIMEOUT)?;
    let page_count: i64 = conn.pragma_query_value(None, "page_count", |r| r.get(0))?;
    if page_count == 0 {
        conn.pragma_update(None, "auto_vacuum", "INCREMENTAL")?;
    }
    let mode: String = conn.pragma_update_and_check(None, "journal_mode", "WAL", |r| r.get(0))?;
    if !mode.eq_ignore_ascii_case("wal") {
        return Err(StoreError::Other(format!("journal_mode is {mode}, the SQLite broker needs WAL")));
    }
    conn.pragma_update(None, "synchronous", "NORMAL")?;
    quick_check(&conn)?;
    migrate(&conn, MIGRATIONS)?;
    conn.execute_batch(ADDITIONS)?;
    convert_at_open(&conn, path);
    conn.execute_batch(TUNING)?;
    Ok(conn)
}

/// A second connection to the database `open` prepared, for the writes that
/// must be on disk before the broker answers (revocations), next to the
/// persister's: its writes wait for the persister's transaction
/// ([`BUSY_TIMEOUT`]). `synchronous=FULL` syncs the WAL at each commit
/// (the persister's `NORMAL` does not), and `fullfsync` makes that sync
/// reach the disk on macOS (elsewhere SQLite ignores it). It writes one
/// small row at a time: 512 KiB of page cache do.
pub(super) fn open_side(path: &Path) -> Result<Connection, StoreError> {
    let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let conn = Connection::open_with_flags(path, flags)?;
    conn.busy_timeout(BUSY_TIMEOUT)?;
    conn.pragma_update(None, "synchronous", "FULL")?;
    conn.pragma_update(None, "fullfsync", "ON")?;
    conn.pragma_update(None, "cache_size", -512)?;
    Ok(conn)
}

/// Keeps the later time of a live revocation; an expired one is replaced.
/// Every write sets the expiry.
const UPSERT_REVOCATION: &str =
    "INSERT INTO revocations (identifiers_sha256, revoked_at, expires_at_ms) VALUES (?1, ?2, ?3)
  ON CONFLICT (identifiers_sha256) DO UPDATE SET
    revoked_at = CASE WHEN revocations.expires_at_ms > ?4 THEN max(revocations.revoked_at, excluded.revoked_at)
                      ELSE excluded.revoked_at END,
    expires_at_ms = excluded.expires_at_ms
  RETURNING revoked_at";
/// The revocations not yet expired (index `revocations_expires`).
pub(super) const LOAD_REVOCATIONS: &str =
    "SELECT identifiers_sha256, revoked_at, expires_at_ms FROM revocations WHERE expires_at_ms > ?1";

/// Writes a remote disconnect under `key` at `at` (unix microseconds),
/// expiring at `expires_at_ms`; `now_ms` tells whether the stored one has
/// expired. Returns the time kept, once committed.
pub(super) fn record_revocation(
    conn: &Connection,
    key: &str,
    at: i64,
    expires_at_ms: i64,
    now_ms: i64,
) -> Result<i64, StoreError> {
    let mut stmt = conn.prepare_cached(UPSERT_REVOCATION)?;
    let mut rows = stmt.query(params![key, at, expires_at_ms, now_ms])?;
    let kept = rows.next()?.ok_or(rusqlite::Error::QueryReturnedNoRows)?.get(0)?;
    // The statement commits when it finishes, after its row: stepping it to
    // the end returns a failed commit (dropping the rows would discard it).
    rows.next()?;
    Ok(kept)
}

/// The revocations not expired at `now_ms`: key, time and expiry. A time
/// or expiry that is not one is read as the latest possible, so that the
/// key refuses every restore, and logged once; a failed read fails.
pub(super) fn load_revocations(conn: &Connection, now_ms: i64) -> Result<Vec<(String, i64, i64)>, StoreError> {
    let mut stmt = conn.prepare(LOAD_REVOCATIONS)?;
    let mut rows = stmt.query([now_ms])?;
    let (mut kept, mut unreadable) = (Vec::new(), 0_usize);
    while let Some(row) = rows.next()? {
        let (at, expires_ms) = (time(row, 1)?, time(row, 2)?);
        unreadable += usize::from(at.is_none() || expires_ms.is_none());
        kept.push((row.get(0)?, at.unwrap_or(i64::MAX), expires_ms.unwrap_or(i64::MAX)));
    }
    if unreadable > 0 {
        log_warn!(log(), "read remote disconnects whose time is not one from SQLite: they refuse every restore",
            "count" => unreadable);
    }
    Ok(kept)
}

/// Column `i` of `row` as a time, `None` when what it holds is not one.
fn time(row: &rusqlite::Row<'_>, i: usize) -> Result<Option<i64>, rusqlite::Error> {
    match row.get(i) {
        Ok(t) => Ok(Some(t)),
        Err(
            rusqlite::Error::InvalidColumnType(..)
            | rusqlite::Error::FromSqlConversionFailure(..)
            | rusqlite::Error::IntegralValueOutOfRange(..),
        ) => Ok(None),
        Err(e) => Err(e),
    }
}

/// A side connection whose commits fail, and the reader that makes them
/// fail: on a rollback-journal file (no WAL) the reader's shared lock keeps
/// a commit from taking the exclusive one, and the writer does not wait.
#[cfg(test)]
pub(super) fn uncommittable_side(path: &Path) -> (Connection, Connection) {
    let writer = Connection::open(path).unwrap();
    writer.execute_batch(ADDITIONS).unwrap();
    writer.busy_timeout(Duration::ZERO).unwrap();
    let reader = Connection::open(path).unwrap();
    reader.execute_batch("BEGIN").unwrap();
    let _: i64 = reader.query_row("SELECT count(*) FROM revocations", [], |r| r.get(0)).unwrap();
    (writer, reader)
}

/// The auto-vacuum conversion at open, logged before it starts (it blocks
/// for a while on a large file) and after it ends, then checkpointed so the
/// space comes back at once. A failure is logged and the file is used
/// unconverted; the next start tries again.
fn convert_at_open(conn: &Connection, path: &Path) {
    let shown = path.display().to_string();
    let starting = |pages: i64| {
        log_info!(log(), "converting the SQLite database to incremental auto-vacuum (a one-time VACUUM)",
            "path" => shown.clone(), "pages" => pages);
    };
    match convert_to_incremental_auto_vacuum(conn, starting) {
        Ok(None) => {}
        Ok(Some((before, after))) => {
            log_info!(log(), "converted the SQLite database to incremental auto-vacuum",
                "path" => shown.clone(), "pages_before" => before, "pages_after" => after);
            if let Err(e) = checkpoint(conn) {
                log_warn!(log(), "failed to checkpoint the SQLite WAL after the conversion",
                    "path" => shown, "error" => e.to_string());
            }
        }
        Err(e) => log_warn!(log(), "failed to convert the SQLite database to incremental auto-vacuum",
            "path" => shown, "error" => e.to_string()),
    }
}

/// Switches a non-empty file that has no auto-vacuum (files written before
/// Cabby set it) to `auto_vacuum=INCREMENTAL`, which takes a full `VACUUM`;
/// `starting` gets the page count just before it. Returns the page counts
/// before and after, or `None` when there was nothing to convert.
pub(super) fn convert_to_incremental_auto_vacuum(
    conn: &Connection,
    starting: impl FnOnce(i64),
) -> Result<Option<(i64, i64)>, StoreError> {
    let auto_vacuum: i64 = conn.pragma_query_value(None, "auto_vacuum", |r| r.get(0))?;
    let before: i64 = conn.pragma_query_value(None, "page_count", |r| r.get(0))?;
    if auto_vacuum != 0 || before == 0 {
        return Ok(None);
    }
    starting(before);
    conn.execute_batch("PRAGMA auto_vacuum = INCREMENTAL; VACUUM;")?;
    let after: i64 = conn.pragma_query_value(None, "page_count", |r| r.get(0))?;
    Ok(Some((before, after)))
}

/// `PRAGMA quick_check`: anything but a single `ok` row is corruption.
pub(super) fn quick_check(conn: &Connection) -> Result<(), StoreError> {
    let mut stmt = conn.prepare("PRAGMA quick_check")?;
    let rows: Vec<String> = stmt.query_map([], |r| r.get(0))?.collect::<Result<_, _>>()?;
    if rows == ["ok"] { Ok(()) } else { Err(StoreError::Corrupt(format!("quick_check: {}", rows.join("; ")))) }
}

/// The stored schema version, 0 for a fresh file.
pub(super) fn schema_version(conn: &Connection) -> Result<i64, StoreError> {
    match meta_get(conn, "schema_version")? {
        None => Ok(0),
        Some(v) => v
            .parse::<i64>()
            .ok()
            .filter(|v| *v >= 0)
            // Readable, but not a version Cabby wrote: refuse it, never move it aside.
            .ok_or_else(|| {
                StoreError::Other(format!(
                    "invalid schema_version {v:?} in its meta table (not written by Cabby?); fix it or move the file away"
                ))
            }),
    }
}

/// Brings the file up to `migrations.len()`, one transaction per version;
/// refuses a file whose version is newer.
pub(super) fn migrate(conn: &Connection, migrations: &[&str]) -> Result<(), StoreError> {
    conn.execute_batch(CREATE_META)?;
    let supported = i64::try_from(migrations.len()).unwrap_or(i64::MAX);
    let found = schema_version(conn)?;
    if found > supported {
        return Err(StoreError::NewerSchema { found, supported });
    }
    for (version, sql) in (1_i64..).zip(migrations).skip(usize::try_from(found).unwrap_or(0)) {
        let tx = conn.unchecked_transaction()?;
        tx.execute_batch(sql)?;
        meta_set(&tx, "schema_version", &version.to_string())?;
        tx.commit()?;
    }
    Ok(())
}

/// The `meta` key a run that may have lost a session delete sets, to the
/// time (unix milliseconds) until which a session written before the loss
/// may still be live: the file may hold sessions the broker had deleted, so
/// a start before then restores none.
const SESSIONS_DROPPED: &str = "sessions_dropped";

/// Records that the file may hold deleted sessions live until `until_ms`, or
/// until a stored session or an earlier mark expires, whichever is later (a
/// session stored with a longer `--sessions_ttl`, or a clock set back).
pub(super) fn mark_sessions_dropped(conn: &Connection, until_ms: i64) -> Result<(), StoreError> {
    conn.execute(
        "INSERT INTO meta (key, value) VALUES (?1, CAST(max(?2,
           COALESCE((SELECT max(expires_at_ms) FROM sessions), ?2),
           COALESCE((SELECT CAST(value AS INTEGER) FROM meta WHERE key = ?1), ?2)) AS TEXT))
         ON CONFLICT (key) DO UPDATE SET value = excluded.value",
        params![SESSIONS_DROPPED, until_ms],
    )?;
    Ok(())
}

/// Takes the [`SESSIONS_DROPPED`] mark; while it holds at `now_ms` (or can't
/// be read), deletes every stored session as well, in the same transaction.
/// Returns whether it did.
pub(super) fn forget_dropped_sessions(conn: &mut Connection, now_ms: i64) -> Result<bool, StoreError> {
    let tx = conn.transaction()?;
    let Some(until) = meta_get(&tx, SESSIONS_DROPPED)? else { return Ok(false) };
    let forget = until.parse::<i64>().map_or(true, |until_ms| now_ms < until_ms);
    if forget {
        tx.execute("DELETE FROM sessions", [])?;
    }
    tx.execute("DELETE FROM meta WHERE key = ?1", [SESSIONS_DROPPED])?;
    tx.commit()?;
    Ok(forget)
}

pub(super) fn meta_get(conn: &Connection, key: &str) -> Result<Option<String>, StoreError> {
    Ok(conn.query_row("SELECT value FROM meta WHERE key = ?1", [key], |r| r.get(0)).optional()?)
}

pub(super) fn meta_set(conn: &Connection, key: &str, value: &str) -> Result<(), StoreError> {
    conn.execute(
        "INSERT INTO meta (key, value) VALUES (?1, ?2) ON CONFLICT (key) DO UPDATE SET value = excluded.value",
        [key, value],
    )?;
    Ok(())
}

/// Records the run's epoch and that it has not shut down cleanly yet, in one
/// transaction, before Cabby accepts connections. It must be
/// durable: with WAL and `synchronous=NORMAL` a commit isn't synced, and a
/// power cut that lost `clean_shutdown = '0'` would let the next start reuse
/// the epoch. So it checkpoints right away, which syncs the WAL and then the
/// database file. After an unclean stop, the same transaction clears sessions
/// whose deletes might never have reached the file.
pub(super) fn mark_running(conn: &mut Connection, epoch: &str, discard_sessions: bool) -> Result<(), StoreError> {
    let tx = conn.transaction()?;
    if discard_sessions {
        tx.execute("DELETE FROM sessions", [])?;
    }
    meta_set(&tx, "epoch", epoch)?;
    meta_set(&tx, "clean_shutdown", "0")?;
    tx.commit()?;
    checkpoint(conn)
}

/// The streams batches wrote that are past `history_limit`: pruning by limit
/// visits only these, as the others have nothing beyond it.
pub(super) type Touched = BTreeSet<String>;

const INSERT_HISTORY: &str = "INSERT INTO history (stream, seq, ts, data) VALUES (?1, ?2, ?3, ?4)
  ON CONFLICT (stream, seq) DO UPDATE SET ts = excluded.ts, data = excluded.data";
const UPSERT_SESSION: &str = "INSERT INTO sessions (sid, data, expires_at_ms) VALUES (?1, ?2, ?3)
  ON CONFLICT (sid) DO UPDATE SET data = excluded.data, expires_at_ms = excluded.expires_at_ms";
const TOUCH_SESSION: &str = "UPDATE sessions SET expires_at_ms = ?2 WHERE sid = ?1";
const DELETE_SESSION: &str = "DELETE FROM sessions WHERE sid = ?1";
/// Keeps the highest offset (concurrent broadcasts may enqueue out of order),
/// unless the stored row's deadline has passed: the memory broker dropped that
/// stream and restarted its offsets, so the batch's offset is the stream's.
const UPSERT_STREAM: &str = "INSERT INTO streams (stream, max_seq, deadline) VALUES (?1, ?2, ?3)
  ON CONFLICT (stream) DO UPDATE SET
    max_seq = CASE WHEN streams.deadline < ?4 THEN excluded.max_seq
                   ELSE max(streams.max_seq, excluded.max_seq) END,
    deadline = max(streams.deadline, excluded.deadline)
  RETURNING max_seq";

/// What the ops of a batch leave of a session.
enum SessionWrite<'a> {
    Commit { data: &'a [u8], expires_at_ms: i64 },
    Touch { expires_at_ms: i64 },
    Delete,
}

/// The one write per session that leaves the file as all of `ops` would, in
/// their order: the last commit with the expiry of the last touch after it, or
/// the delete (a touch after it finds no row).
fn session_writes(ops: &[WriteOp]) -> BTreeMap<&str, SessionWrite<'_>> {
    let mut writes = BTreeMap::new();
    for op in ops {
        match op {
            WriteOp::History { .. } => {}
            WriteOp::SessionCommit { sid, data, expires_at_ms } => {
                writes.insert(sid.as_str(), SessionWrite::Commit { data, expires_at_ms: *expires_at_ms });
            }
            WriteOp::SessionDelete { sid } => {
                writes.insert(sid, SessionWrite::Delete);
            }
            WriteOp::SessionTouch { sid, expires_at_ms: touched } => match writes.entry(sid) {
                Entry::Vacant(entry) => {
                    entry.insert(SessionWrite::Touch { expires_at_ms: *touched });
                }
                Entry::Occupied(mut entry) => match entry.get_mut() {
                    SessionWrite::Commit { expires_at_ms, .. } | SessionWrite::Touch { expires_at_ms } => {
                        *expires_at_ms = *touched;
                    }
                    SessionWrite::Delete => {}
                },
            },
        }
    }
    writes
}

/// Writes `ops` in one transaction and upserts `streams` for every stream
/// they wrote and every stream in `dropped` (offsets whose history ops
/// were dropped from the queue: the stream offset still moves past them).
/// The file ends as it would with `ops` written one by one in order, then
/// pruned by `history_limit`: a session is written once ([`session_writes`]),
/// and history the batch itself puts beyond the limit is not written. With
/// `clean_shutdown`, marks the shutdown clean in the same transaction.
/// `now_secs` decides whether a stored stream row is stale. Returns the
/// streams past `history_limit`. Nothing is written if any statement fails.
pub(super) fn write_batch(
    conn: &mut Connection,
    ops: &[WriteOp],
    dropped: &StreamMaxima,
    history_ttl: i64,
    history_limit: i64,
    now_secs: i64,
    clean_shutdown: bool,
) -> Result<Touched, StoreError> {
    // The newest offset and timestamp of each stream in the batch.
    let mut newest: BTreeMap<&str, (u64, i64)> = dropped.iter().map(|(s, m)| (s.as_str(), *m)).collect();
    for op in ops {
        if let WriteOp::History { stream, offset, ts_secs, .. } = op {
            let entry = newest.entry(stream).or_insert((*offset, *ts_secs));
            // As `UPSERT_STREAM` across batches: past the deadline of
            // what came before, the stream starts again here.
            *entry = if units::stream_deadline(entry.1, history_ttl) < *ts_secs {
                (*offset, *ts_secs)
            } else {
                (entry.0.max(*offset), entry.1.max(*ts_secs))
            };
        }
    }
    let mut past_limit = Touched::new();
    let tx = conn.transaction()?;
    {
        let mut history = tx.prepare_cached(INSERT_HISTORY)?;
        for op in ops {
            if let WriteOp::History { stream, offset, ts_secs, data } = op {
                let seq = units::offset_to_sql(*offset);
                // As `PRUNE_BY_LIMIT`, whose stored offset is no lower.
                let beyond = units::offset_to_sql(newest[stream.as_str()].0).saturating_sub(history_limit);
                if seq > beyond {
                    history.execute(params![stream, seq, ts_secs, data])?;
                }
            }
        }
        let mut commit = tx.prepare_cached(UPSERT_SESSION)?;
        let mut touch = tx.prepare_cached(TOUCH_SESSION)?;
        let mut delete = tx.prepare_cached(DELETE_SESSION)?;
        for (sid, write) in session_writes(ops) {
            match write {
                SessionWrite::Commit { data, expires_at_ms } => commit.execute(params![sid, data, expires_at_ms])?,
                SessionWrite::Touch { expires_at_ms } => touch.execute(params![sid, expires_at_ms])?,
                SessionWrite::Delete => delete.execute(params![sid])?,
            };
        }
        let mut streams = tx.prepare_cached(UPSERT_STREAM)?;
        for (stream, (offset, ts)) in newest {
            let deadline = units::stream_deadline(ts, history_ttl);
            let max_seq: i64 =
                streams.query_row(params![stream, units::offset_to_sql(offset), deadline, now_secs], |r| r.get(0))?;
            if max_seq > history_limit {
                past_limit.insert(stream.to_owned());
            }
        }
    }
    if clean_shutdown {
        meta_set(&tx, "clean_shutdown", "1")?;
    }
    tx.commit()?;
    Ok(past_limit)
}

/// The oldest entries of the history older than the TTL, at most `?2` of them
/// (index `history_ts`).
pub(super) const PRUNE_BY_TTL: &str =
    "DELETE FROM history WHERE rowid IN (SELECT rowid FROM history WHERE ts < ?1 ORDER BY ts LIMIT ?2)";
/// How many expired entries one transaction deletes: many expiring at once
/// hold the write lock, which [`record_revocation`] waits for, a batch at a time.
pub(super) const TTL_BATCH_ROWS: usize = 1_000;
/// One stream's entries beyond `history_limit`, measured from its stored
/// newest offset (index `history_stream_seq`).
pub(super) const PRUNE_BY_LIMIT: &str =
    "DELETE FROM history WHERE stream = ?1 AND seq <= (SELECT max_seq - ?2 FROM streams WHERE stream = ?1)";
/// Streams past their deadline (index `streams_deadline`).
pub(super) const PRUNE_STREAMS: &str = "DELETE FROM streams WHERE deadline < ?1";
/// Expired sessions (index `sessions_expires`).
pub(super) const PRUNE_SESSIONS: &str = "DELETE FROM sessions WHERE expires_at_ms < ?1";
/// Expired revocations (index `revocations_expires`).
pub(super) const PRUNE_REVOCATIONS: &str = "DELETE FROM revocations WHERE expires_at_ms < ?1";
/// Streams the memory broker would still keep (`Memory::expire` keeps
/// `deadline >= now`).
pub(super) const LOAD_STREAMS: &str = "SELECT stream, max_seq, deadline FROM streams WHERE deadline >= ?1";
/// A stream's newest entries at or below its stored offset, newest first.
pub(super) const LOAD_TAIL: &str =
    "SELECT seq, ts, data FROM history WHERE stream = ?1 AND seq <= ?2 ORDER BY seq DESC LIMIT ?3";
/// Sessions not yet expired (the memory broker expires at `deadline <= now`).
pub(super) const LOAD_SESSIONS: &str = "SELECT sid, data, expires_at_ms FROM sessions WHERE expires_at_ms > ?1";

/// What a prune pass removes, computed by the persister from its clock.
pub(super) struct Prune<'a> {
    /// History older than this (unix seconds) is expired.
    pub(super) history_cutoff: i64,
    /// Streams whose deadline is before this (unix seconds) are dropped.
    pub(super) now_secs: i64,
    /// Sessions and revocations expiring before this (unix milliseconds)
    /// are dropped.
    pub(super) now_ms: i64,
    pub(super) history_limit: i64,
    /// Streams past `history_limit` written since the last prune.
    pub(super) streams: &'a Touched,
}

/// Deletes a batch of the history older than `cutoff` (unix seconds), the
/// oldest first. Returns whether more may be left.
pub(super) fn prune_expired_history(conn: &Connection, cutoff: i64) -> Result<bool, StoreError> {
    let limit = i64::try_from(TTL_BATCH_ROWS).unwrap_or(i64::MAX);
    Ok(conn.prepare_cached(PRUNE_BY_TTL)?.execute([cutoff, limit])? == TTL_BATCH_ROWS)
}

/// One prune pass, in one transaction, with the first batch of the expired
/// history; returns whether more of it may be left ([`prune_expired_history`]).
pub(super) fn prune(conn: &mut Connection, p: &Prune<'_>) -> Result<bool, StoreError> {
    let tx = conn.transaction()?;
    let more = prune_expired_history(&tx, p.history_cutoff)?;
    {
        let mut by_limit = tx.prepare_cached(PRUNE_BY_LIMIT)?;
        for stream in p.streams {
            by_limit.execute(params![stream, p.history_limit])?;
        }
    }
    tx.execute(PRUNE_STREAMS, [p.now_secs])?;
    tx.execute(PRUNE_SESSIONS, [p.now_ms])?;
    tx.execute(PRUNE_REVOCATIONS, [p.now_ms])?;
    tx.commit()?;
    Ok(more)
}

/// The file's free pages.
pub(super) fn free_pages(conn: &Connection) -> Result<u32, StoreError> {
    Ok(conn.pragma_query_value(None, "freelist_count", |r| r.get(0))?)
}

/// Returns free pages to the file system (`PRAGMA incremental_vacuum`): at
/// most `pages` (all of them when `None`), and none once `deadline` has
/// passed. Each step of the pragma frees one page. Returns how many it freed.
pub(super) fn incremental_vacuum(
    conn: &Connection,
    pages: Option<u32>,
    deadline: Option<Instant>,
) -> Result<u64, StoreError> {
    let sql = match pages {
        Some(n) => format!("PRAGMA incremental_vacuum({n})"),
        None => "PRAGMA incremental_vacuum".to_owned(),
    };
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = stmt.query([])?;
    let mut freed = 0;
    while deadline.is_none_or(|d| Instant::now() < d) && rows.next()?.is_some() {
        freed += 1;
    }
    Ok(freed)
}

/// `PRAGMA wal_checkpoint(TRUNCATE)`: copies the WAL into the database file
/// and truncates it, so the file is self-contained for backups.
pub(super) fn checkpoint(conn: &Connection) -> Result<(), StoreError> {
    let blocked: i64 = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))?;
    if blocked != 0 {
        return Err(StoreError::Other("the WAL checkpoint was blocked by another connection".into()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;
    use crate::broker::sqlite::testing::{TempDir, commit, history, history_at, touch};
    use crate::broker::test_clock::T0;

    fn schema_objects(conn: &Connection) -> Vec<String> {
        let sql = "SELECT name FROM sqlite_schema WHERE type IN ('table', 'index') AND name NOT LIKE 'sqlite_%' ORDER BY name";
        conn.prepare(sql).unwrap().query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect()
    }

    #[test]
    fn a_fresh_file_gets_the_current_schema_in_wal_mode() {
        let dir = TempDir::new();
        let conn = open(&dir.file("cabby.db")).unwrap();

        assert_eq!(1, schema_version(&conn).unwrap());
        assert_eq!(
            vec![
                "history",
                "history_stream_seq",
                "history_ts",
                "meta",
                "revocations",
                "revocations_expires",
                "sessions",
                "sessions_expires",
                "streams",
                "streams_deadline"
            ],
            schema_objects(&conn)
        );
        let mode: String = conn.pragma_query_value(None, "journal_mode", |r| r.get(0)).unwrap();
        assert_eq!("wal", mode);
        let synchronous: i64 = conn.pragma_query_value(None, "synchronous", |r| r.get(0)).unwrap();
        assert_eq!(1, synchronous, "synchronous=NORMAL");
        let auto_vacuum: i64 = conn.pragma_query_value(None, "auto_vacuum", |r| r.get(0)).unwrap();
        assert_eq!(2, auto_vacuum, "auto_vacuum=INCREMENTAL");
    }

    #[test]
    fn reopening_keeps_the_data_and_the_version() {
        let dir = TempDir::new();
        let path = dir.file("cabby.db");
        meta_set(&open(&path).unwrap(), "epoch", "abcd").unwrap();

        let conn = open(&path).unwrap();
        assert_eq!(Some("abcd".to_owned()), meta_get(&conn, "epoch").unwrap());
        assert_eq!(1, schema_version(&conn).unwrap());
    }

    /// A file this Cabby opened (with the [`ADDITIONS`]) keeps schema
    /// version 1: an earlier Cabby, whose migrations end at version 1,
    /// opens it, and this one opens it again.
    #[test]
    fn a_file_with_the_additions_opens_with_the_version_1_migrations() {
        let dir = TempDir::new();
        let path = dir.file("cabby.db");
        drop(open(&path).unwrap());

        let conn = Connection::open(&path).unwrap();
        migrate(&conn, &[SCHEMA_V1]).unwrap();
        assert_eq!(1, schema_version(&conn).unwrap());
        assert!(schema_objects(&conn).contains(&"revocations".to_owned()));
        drop(conn);
        assert_eq!(1, schema_version(&open(&path).unwrap()).unwrap());
    }

    /// The side connection syncs every commit to the disk.
    #[test]
    fn the_side_connection_syncs_every_commit() {
        let dir = TempDir::new();
        let path = dir.file("cabby.db");
        drop(open(&path).unwrap());
        let side = open_side(&path).unwrap();
        let synchronous: i64 = side.pragma_query_value(None, "synchronous", |r| r.get(0)).unwrap();
        assert_eq!(2, synchronous, "FULL");
        let fullfsync: i64 = side.pragma_query_value(None, "fullfsync", |r| r.get(0)).unwrap();
        assert_eq!(1, fullfsync);
    }

    /// A revocation keeps the later time while it lives, and an expired one
    /// is replaced; loading reads the live ones.
    #[test]
    fn a_revocation_keeps_the_later_time_until_it_expires() {
        let dir = TempDir::new();
        let path = dir.file("cabby.db");
        drop(open(&path).unwrap());
        let side = open_side(&path).unwrap();
        assert_eq!(9, record_revocation(&side, "k", 9, 100, 0).unwrap());
        assert_eq!(9, record_revocation(&side, "k", 5, 100, 50).unwrap(), "the later time stays");
        assert_eq!(vec![("k".to_owned(), 9, 100)], load_revocations(&side, 99).unwrap());
        assert!(load_revocations(&side, 100).unwrap().is_empty(), "expired");
        assert_eq!(5, record_revocation(&side, "k", 5, 300, 100).unwrap(), "an expired one is replaced");
    }

    /// A write the file does not commit is an error, and leaves nothing.
    #[test]
    fn a_revocation_that_fails_to_commit_is_an_error() {
        let dir = TempDir::new();
        let path = dir.file("cabby.db");
        let (side, reader) = uncommittable_side(&path);
        assert!(record_revocation(&side, "k", 9, 100, 0).is_err());
        drop(reader);
        assert!(load_revocations(&side, 0).unwrap().is_empty(), "nothing committed");
        assert_eq!(9, record_revocation(&side, "k", 9, 100, 0).unwrap(), "the connection writes again");
        assert_eq!(vec![("k".to_owned(), 9, 100)], load_revocations(&side, 0).unwrap());
    }

    /// A time or expiry that is not one loads as the latest possible; the
    /// other rows load as they are.
    #[test]
    fn loading_revocations_reads_what_is_not_a_time_as_the_latest() {
        let dir = TempDir::new();
        let path = dir.file("cabby.db");
        drop(open(&path).unwrap());
        let side = open_side(&path).unwrap();
        record_revocation(&side, "k", 9, 100, 0).unwrap();
        side.execute("INSERT INTO revocations VALUES ('bad-at', 'not a time', 100)", []).unwrap();
        side.execute("INSERT INTO revocations VALUES ('bad-expiry', 5, X'00')", []).unwrap();
        let mut loaded = load_revocations(&side, 0).unwrap();
        loaded.sort();
        let expected = [("bad-at", i64::MAX, 100), ("bad-expiry", 5, i64::MAX), ("k", 9, 100)];
        assert_eq!(expected.map(|(k, at, exp)| (k.to_owned(), at, exp)).to_vec(), loaded);
    }

    #[test]
    fn migrations_run_forward_from_the_stored_version() {
        let dir = TempDir::new();
        let conn = open(&dir.file("cabby.db")).unwrap();
        conn.execute("INSERT INTO streams (stream, max_seq, deadline) VALUES ('s', 3, 10)", []).unwrap();

        migrate(&conn, &[SCHEMA_V1, "CREATE TABLE extra (x INTEGER)"]).unwrap();

        assert_eq!(2, schema_version(&conn).unwrap());
        assert!(schema_objects(&conn).contains(&"extra".to_owned()));
        let max_seq: i64 = conn.query_row("SELECT max_seq FROM streams WHERE stream = 's'", [], |r| r.get(0)).unwrap();
        assert_eq!(3, max_seq, "rows survive a migration");
    }

    #[test]
    fn a_newer_schema_is_refused_and_not_treated_as_corruption() {
        let dir = TempDir::new();
        let path = dir.file("cabby.db");
        meta_set(&open(&path).unwrap(), "schema_version", "99").unwrap();

        match open(&path) {
            Err(StoreError::NewerSchema { found: 99, supported: 1 }) => {}
            other => panic!("expected NewerSchema, got {other:?}"),
        }
    }

    #[test]
    fn a_file_that_is_not_a_database_is_corrupt() {
        let dir = TempDir::new();
        let path = dir.file("cabby.db");
        std::fs::write(&path, vec![0x42_u8; 8192]).unwrap();

        assert!(matches!(open(&path), Err(StoreError::Corrupt(_))));
    }

    #[test]
    fn a_damaged_page_is_corrupt() {
        let dir = TempDir::new();
        let path = dir.file("cabby.db");
        {
            let conn = open(&path).unwrap();
            for i in 0..200 {
                conn.execute(
                    "INSERT INTO history (stream, seq, ts, data) VALUES ('s', ?1, 0, ?2)",
                    (i, "x".repeat(100)),
                )
                .unwrap();
            }
        } // The last connection closes: the WAL is checkpointed into the file and removed.
        let mut bytes = std::fs::read(&path).unwrap();
        assert!(bytes.len() > 3 * 4096, "several pages");
        bytes[4096..3 * 4096].fill(0xFF);
        std::fs::write(&path, bytes).unwrap();

        assert!(matches!(open(&path), Err(StoreError::Corrupt(_))));
    }

    #[test]
    fn only_corruption_codes_count_as_corrupt() {
        use rusqlite::ffi;
        let classify = |code| StoreError::from(rusqlite::Error::SqliteFailure(ffi::Error::new(code), None));

        assert!(matches!(classify(ffi::SQLITE_CORRUPT), StoreError::Corrupt(_)));
        assert!(matches!(classify(ffi::SQLITE_NOTADB), StoreError::Corrupt(_)));
        for code in [ffi::SQLITE_BUSY, ffi::SQLITE_PERM, ffi::SQLITE_CANTOPEN, ffi::SQLITE_READONLY, ffi::SQLITE_FULL] {
            assert!(matches!(classify(code), StoreError::Sqlite(_)), "code {code} is not corruption");
        }
    }

    /// Pins D-224: the mark of lost session deletes holds at least until
    /// every stored session expires (one stored with a longer
    /// `--sessions_ttl`, say), and never moves back.
    #[test]
    fn deviation_d224_a_lost_delete_mark_outlasts_every_stored_session() {
        let dir = TempDir::new();
        let mut conn = open(&dir.file("cabby.db")).unwrap();
        write_batch(&mut conn, &[commit("a", 5_000)], &StreamMaxima::new(), 300, i64::MAX, T0, false).unwrap();

        mark_sessions_dropped(&conn, 1_000).unwrap();
        assert_eq!(Some("5000".to_owned()), meta_get(&conn, SESSIONS_DROPPED).unwrap(), "the stored session's expiry");
        mark_sessions_dropped(&conn, 9_000).unwrap();
        assert_eq!(Some("9000".to_owned()), meta_get(&conn, SESSIONS_DROPPED).unwrap());
        mark_sessions_dropped(&conn, 2_000).unwrap();
        assert_eq!(Some("9000".to_owned()), meta_get(&conn, SESSIONS_DROPPED).unwrap(), "not moved back");

        assert!(forget_dropped_sessions(&mut conn, 8_999).unwrap());
        assert_eq!(None, meta_get(&conn, SESSIONS_DROPPED).unwrap());
    }

    #[test]
    fn mark_running_records_the_epoch_and_an_unclean_state() {
        let dir = TempDir::new();
        let mut conn = open(&dir.file("cabby.db")).unwrap();
        meta_set(&conn, "clean_shutdown", "1").unwrap();

        mark_running(&mut conn, "e1", false).unwrap();

        assert_eq!(Some("e1".to_owned()), meta_get(&conn, "epoch").unwrap());
        assert_eq!(Some("0".to_owned()), meta_get(&conn, "clean_shutdown").unwrap());
    }

    fn history_rows(conn: &Connection) -> Vec<(String, i64, i64, String)> {
        let sql = "SELECT stream, seq, ts, data FROM history ORDER BY stream, seq";
        conn.prepare(sql)
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect()
    }

    fn stream_rows(conn: &Connection) -> Vec<(String, i64, i64)> {
        let sql = "SELECT stream, max_seq, deadline FROM streams ORDER BY stream";
        conn.prepare(sql)
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect()
    }

    fn session_rows(conn: &Connection) -> Vec<(String, Vec<u8>, i64)> {
        let sql = "SELECT sid, data, expires_at_ms FROM sessions ORDER BY sid";
        conn.prepare(sql)
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect()
    }

    #[test]
    fn a_batch_writes_history_sessions_and_its_streams() {
        let dir = TempDir::new();
        let mut conn = open(&dir.file("cabby.db")).unwrap();
        let ops = vec![
            history("s", 1),
            history("s", 2),
            history_at("t", 1, T0 + 5),
            commit("a", 10),
            touch("a", 20),
            touch("missing", 30),
        ];

        write_batch(&mut conn, &ops, &StreamMaxima::new(), 300, i64::MAX, T0, false).unwrap();

        assert_eq!(
            vec![
                ("s".to_owned(), 1, T0, "m1".to_owned()),
                ("s".to_owned(), 2, T0, "m2".to_owned()),
                ("t".to_owned(), 1, T0 + 5, "m1".to_owned()),
            ],
            history_rows(&conn)
        );
        // Deadlines are ten history TTLs after each stream's newest message.
        assert_eq!(vec![("s".to_owned(), 2, T0 + 3000), ("t".to_owned(), 1, T0 + 5 + 3000)], stream_rows(&conn));
        // The commit, then its touch; a touch for an unknown session changes nothing.
        assert_eq!(vec![("a".to_owned(), b"a".to_vec(), 20)], session_rows(&conn));
        assert_eq!(None, meta_get(&conn, "clean_shutdown").unwrap());
    }

    #[test]
    fn clean_shutdown_is_written_with_the_batch() {
        let dir = TempDir::new();
        let mut conn = open(&dir.file("cabby.db")).unwrap();

        write_batch(&mut conn, &[history("s", 1)], &StreamMaxima::new(), 300, i64::MAX, T0, true).unwrap();

        assert_eq!(Some("1".to_owned()), meta_get(&conn, "clean_shutdown").unwrap());
        assert_eq!(1, history_rows(&conn).len());
    }

    #[test]
    fn a_failed_batch_leaves_nothing_behind() {
        let dir = TempDir::new();
        let path = dir.file("cabby.db");
        let conn = open(&path).unwrap();
        let mut read_only = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();

        assert!(
            write_batch(
                &mut read_only,
                &[history("s", 1), commit("a", 1)],
                &StreamMaxima::new(),
                300,
                i64::MAX,
                T0,
                true
            )
            .is_err()
        );

        assert!(history_rows(&conn).is_empty());
        assert!(session_rows(&conn).is_empty());
        assert_eq!(None, meta_get(&conn, "clean_shutdown").unwrap());
    }

    #[test]
    fn a_stream_keeps_its_highest_offset_when_ops_arrive_out_of_order() {
        let dir = TempDir::new();
        let mut conn = open(&dir.file("cabby.db")).unwrap();

        write_batch(&mut conn, &[history("s", 5)], &StreamMaxima::new(), 300, i64::MAX, T0, false).unwrap();
        write_batch(&mut conn, &[history("s", 4)], &StreamMaxima::new(), 300, i64::MAX, T0, false).unwrap();

        assert_eq!(vec![("s".to_owned(), 5, T0 + 3000)], stream_rows(&conn));
    }

    #[test]
    fn a_stream_past_its_deadline_restarts_its_offsets() {
        // The memory broker drops a stream ten TTLs after its last message;
        // the next broadcast starts again at offset 1.
        let dir = TempDir::new();
        let mut conn = open(&dir.file("cabby.db")).unwrap();
        write_batch(&mut conn, &[history_at("s", 9, T0)], &StreamMaxima::new(), 300, i64::MAX, T0, false).unwrap();

        write_batch(&mut conn, &[history_at("s", 1, T0 + 4000)], &StreamMaxima::new(), 300, i64::MAX, T0 + 4000, false)
            .unwrap();

        assert_eq!(vec![("s".to_owned(), 1, T0 + 7000)], stream_rows(&conn));
    }

    /// So does a stream whose deadline passed between two of its messages in
    /// one batch (a batch that waited, or a TTL of 0): the stream's offset is
    /// the later message's. The batch used to store the higher offset, of the
    /// stream the memory broker had dropped, which a restart then restored.
    #[test]
    fn a_stream_past_its_deadline_within_a_batch_restarts_its_offsets() {
        let dir = TempDir::new();
        let mut conn = open(&dir.file("cabby.db")).unwrap();
        let ops = [history_at("s", 9, T0), history_at("s", 1, T0 + 4000), history_at("s", 2, T0 + 4000)];

        write_batch(&mut conn, &ops, &StreamMaxima::new(), 300, i64::MAX, T0 + 4000, false).unwrap();

        assert_eq!(vec![("s".to_owned(), 2, T0 + 7000)], stream_rows(&conn));
    }

    /// The `EXPLAIN QUERY PLAN` details of `sql`, one line per step.
    fn plan(conn: &Connection, sql: &str, params: impl rusqlite::Params) -> String {
        let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        stmt.query_map(params, |r| r.get::<_, String>(3)).unwrap().map(Result::unwrap).collect::<Vec<_>>().join("\n")
    }

    #[test]
    fn prune_and_load_statements_use_indexes() {
        let dir = TempDir::new();
        let conn = open(&dir.file("cabby.db")).unwrap();
        let single: [(&str, &str); 6] = [
            (PRUNE_STREAMS, "streams_deadline"),
            (PRUNE_SESSIONS, "sessions_expires"),
            (PRUNE_REVOCATIONS, "revocations_expires"),
            (LOAD_REVOCATIONS, "revocations_expires"),
            (LOAD_STREAMS, "streams_deadline"),
            (LOAD_SESSIONS, "sessions_expires"),
        ];
        let mut plans: Vec<(&str, &str, String)> =
            single.iter().map(|(sql, index)| (*sql, *index, plan(&conn, sql, [0_i64]))).collect();
        plans.push((PRUNE_BY_TTL, "history_ts", plan(&conn, PRUNE_BY_TTL, [0_i64, 10])));
        plans.push((PRUNE_BY_LIMIT, "history_stream_seq", plan(&conn, PRUNE_BY_LIMIT, params!["s", 2_i64])));
        plans.push((LOAD_TAIL, "history_stream_seq", plan(&conn, LOAD_TAIL, params!["s", 9_i64, 100_i64])));

        for (sql, index, plan) in plans {
            assert!(plan.contains(&format!("INDEX {index}")), "{sql}\nuses {index}, plan:\n{plan}");
            assert!(!plan.contains("SCAN "), "{sql}\nscans, plan:\n{plan}");
            assert!(!plan.contains("TEMP B-TREE"), "{sql}\nsorts, plan:\n{plan}");
        }
    }

    #[test]
    fn pruning_drops_expired_history_entries_beyond_the_limit_stale_streams_and_expired_sessions() {
        let dir = TempDir::new();
        let mut conn = open(&dir.file("cabby.db")).unwrap();
        let mut ops: Vec<WriteOp> = (1..=5).map(|offset| history("s", offset)).collect();
        ops.extend([history_at("old", 1, T0 - 100), commit("live", (T0 + 1) * 1000), commit("gone", T0 * 1000 - 1)]);
        write_batch(&mut conn, &ops, &StreamMaxima::new(), 300, i64::MAX, T0, false).unwrap();
        conn.execute("INSERT INTO streams (stream, max_seq, deadline) VALUES ('stale', 1, ?1)", [T0 - 1]).unwrap();

        let streams = Touched::from(["s".to_owned()]);
        let prune_at =
            Prune { history_cutoff: T0 - 60, now_secs: T0, now_ms: T0 * 1000, history_limit: 2, streams: &streams };
        prune(&mut conn, &prune_at).unwrap();

        let history: Vec<(String, i64)> = history_rows(&conn).into_iter().map(|(s, seq, ..)| (s, seq)).collect();
        assert_eq!(vec![("s".to_owned(), 4), ("s".to_owned(), 5)], history, "TTL and limit");
        let streams: Vec<String> = stream_rows(&conn).into_iter().map(|(s, ..)| s).collect();
        assert_eq!(vec!["old", "s"], streams, "the stale stream row is gone; 'old' is within its deadline");
        let sessions: Vec<String> = session_rows(&conn).into_iter().map(|(sid, ..)| sid).collect();
        assert_eq!(vec!["live"], sessions);
    }

    #[test]
    fn pruning_by_limit_visits_only_the_streams_it_is_given() {
        let dir = TempDir::new();
        let mut conn = open(&dir.file("cabby.db")).unwrap();
        let ops: Vec<WriteOp> = (1..=5).flat_map(|offset| [history("s", offset), history("t", offset)]).collect();
        write_batch(&mut conn, &ops, &StreamMaxima::new(), 300, i64::MAX, T0, false).unwrap();

        let streams = Touched::from(["s".to_owned()]);
        let prune_at =
            Prune { history_cutoff: T0 - 60, now_secs: T0, now_ms: T0 * 1000, history_limit: 2, streams: &streams };
        prune(&mut conn, &prune_at).unwrap();

        let seqs = |stream: &str| -> Vec<i64> {
            history_rows(&conn).into_iter().filter(|(s, ..)| s == stream).map(|(_, seq, ..)| seq).collect()
        };
        assert_eq!(vec![4, 5], seqs("s"));
        assert_eq!(vec![1, 2, 3, 4, 5], seqs("t"));
    }

    #[test]
    fn checkpoint_empties_the_wal() {
        let dir = TempDir::new();
        let path = dir.file("cabby.db");
        let mut conn = open(&path).unwrap();
        write_batch(&mut conn, &[history("s", 1)], &StreamMaxima::new(), 300, i64::MAX, T0, false).unwrap();
        let wal = dir.file("cabby.db-wal");
        assert!(std::fs::metadata(&wal).unwrap().len() > 0);

        checkpoint(&conn).unwrap();

        assert_eq!(0, std::fs::metadata(&wal).unwrap().len());
    }

    #[test]
    fn dropped_offsets_still_move_their_streams_offset() {
        let dir = TempDir::new();
        let mut conn = open(&dir.file("cabby.db")).unwrap();
        let dropped = StreamMaxima::from([("s".to_owned(), (3, T0)), ("q".to_owned(), (2, T0 + 5))]);

        write_batch(&mut conn, &[history("s", 1)], &dropped, 300, 100, T0, false).unwrap();

        assert_eq!(vec![("q".to_owned(), 2, T0 + 5 + 3000), ("s".to_owned(), 3, T0 + 3000)], stream_rows(&conn));
        assert_eq!(vec![("s".to_owned(), 1, T0, "m1".to_owned())], history_rows(&conn), "only written ops have rows");
    }

    #[test]
    fn mark_running_reaches_the_database_file_itself() {
        // WAL with synchronous=NORMAL doesn't sync commits; mark_running
        // checkpoints, so the state is in the (synced) database file, not
        // only in the WAL.
        let dir = TempDir::new();
        let path = dir.file("cabby.db");
        let mut conn = open(&path).unwrap();
        meta_set(&conn, "clean_shutdown", "1").unwrap();

        mark_running(&mut conn, "e1", false).unwrap();

        let copy = dir.file("copy.db");
        std::fs::copy(&path, &copy).unwrap();
        let copy = Connection::open(&copy).unwrap();
        assert_eq!(Some("e1".to_owned()), meta_get(&copy, "epoch").unwrap());
        assert_eq!(Some("0".to_owned()), meta_get(&copy, "clean_shutdown").unwrap());
    }

    #[test]
    fn a_non_numeric_schema_version_is_an_error_not_corruption() {
        let dir = TempDir::new();
        let path = dir.file("cabby.db");
        meta_set(&open(&path).unwrap(), "schema_version", "one").unwrap();

        match open(&path) {
            Err(StoreError::Other(why)) => assert!(why.contains("schema_version \"one\""), "{why}"),
            other => panic!("expected a startup error, got {other:?}"),
        }
    }

    fn pragma_i64(conn: &Connection, name: &str) -> i64 {
        conn.pragma_query_value(None, name, |r| r.get(0)).unwrap()
    }

    /// Writes `n` expired history entries of 4 KiB each to stream `s`.
    fn write_expired_history(conn: &mut Connection, n: u64) {
        let payload = "x".repeat(4096);
        let ops: Vec<WriteOp> = (1..=n)
            .map(|offset| WriteOp::History { stream: "s".into(), offset, ts_secs: T0 - 1000, data: payload.clone() })
            .collect();
        write_batch(conn, &ops, &StreamMaxima::new(), 300, i64::MAX, T0, false).unwrap();
    }

    #[test]
    fn pruning_then_vacuuming_returns_the_freed_pages() {
        let dir = TempDir::new();
        let mut conn = open(&dir.file("cabby.db")).unwrap();
        write_expired_history(&mut conn, 80);
        let pages_before = pragma_i64(&conn, "page_count");
        assert!(pages_before > 40, "pages_before={pages_before}");

        let touched = Touched::from(["s".to_owned()]);
        let p = Prune { history_cutoff: T0, now_secs: T0, now_ms: T0 * 1000, history_limit: 100, streams: &touched };
        prune(&mut conn, &p).unwrap();
        let freed = pragma_i64(&conn, "freelist_count");
        assert!(freed > 40 && freed < 256, "freed={freed}");
        assert_eq!(u64::try_from(freed).unwrap(), incremental_vacuum(&conn, Some(256), None).unwrap());

        assert_eq!(0, pragma_i64(&conn, "freelist_count"));
        assert_eq!(pages_before - freed, pragma_i64(&conn, "page_count"));
    }

    #[test]
    fn incremental_vacuum_frees_the_requested_number_of_pages() {
        let dir = TempDir::new();
        let mut conn = open(&dir.file("cabby.db")).unwrap();
        write_expired_history(&mut conn, 80);
        conn.execute("DELETE FROM history", []).unwrap();
        let free = pragma_i64(&conn, "freelist_count");
        assert!(free > 20, "free={free}");

        assert_eq!(10, incremental_vacuum(&conn, Some(10), None).unwrap());
        assert_eq!(free - 10, pragma_i64(&conn, "freelist_count"));

        assert_eq!(u64::try_from(free - 10).unwrap(), incremental_vacuum(&conn, None, None).unwrap());
        assert_eq!(0, pragma_i64(&conn, "freelist_count"));
    }

    #[test]
    fn incremental_vacuum_stops_at_its_deadline() {
        let dir = TempDir::new();
        let mut conn = open(&dir.file("cabby.db")).unwrap();
        write_expired_history(&mut conn, 80);
        conn.execute("DELETE FROM history", []).unwrap();
        let free = pragma_i64(&conn, "freelist_count");

        assert_eq!(0, incremental_vacuum(&conn, None, Some(Instant::now())).unwrap());
        assert_eq!(free, pragma_i64(&conn, "freelist_count"), "a passed deadline frees nothing");

        let later = Instant::now() + Duration::from_secs(60);
        assert_eq!(u64::try_from(free).unwrap(), incremental_vacuum(&conn, None, Some(later)).unwrap());
        assert_eq!(0, pragma_i64(&conn, "freelist_count"));
    }

    #[test]
    fn a_file_without_auto_vacuum_is_converted_once_at_open() {
        let dir = TempDir::new();
        let path = dir.file("cabby.db");
        {
            // A file written before Cabby set auto_vacuum: the SQLite default (NONE), in WAL mode.
            let conn = Connection::open(&path).unwrap();
            let _: String = conn.pragma_update_and_check(None, "journal_mode", "WAL", |r| r.get(0)).unwrap();
            migrate(&conn, MIGRATIONS).unwrap();
            let mut conn = conn;
            write_expired_history(&mut conn, 40);
            conn.execute("DELETE FROM history WHERE seq > 20", []).unwrap();
            meta_set(&conn, "epoch", "abcd").unwrap();
            assert_eq!(0, pragma_i64(&conn, "auto_vacuum"));
        }
        let conn = Connection::open(&path).unwrap();
        let pages_before = pragma_i64(&conn, "page_count");
        assert!(pragma_i64(&conn, "freelist_count") > 0);

        let mut announced = None;
        let converted = convert_to_incremental_auto_vacuum(&conn, |pages| {
            // Called before the VACUUM: the file is still unconverted.
            announced = Some((pages, pragma_i64(&conn, "auto_vacuum")));
        })
        .unwrap();

        assert_eq!(Some((pages_before, 0)), announced, "announced before converting, with the page count");
        let pages_after = pragma_i64(&conn, "page_count");
        assert_eq!(Some((pages_before, pages_after)), converted);
        assert!(pages_after < pages_before, "{pages_before} -> {pages_after}");
        assert_eq!(2, pragma_i64(&conn, "auto_vacuum"), "auto_vacuum=INCREMENTAL");
        let again = convert_to_incremental_auto_vacuum(&conn, |_| panic!("nothing to convert")).unwrap();
        assert_eq!(None, again, "converted only once");
        drop(conn);

        let conn = open(&path).unwrap();
        assert_eq!(2, pragma_i64(&conn, "auto_vacuum"));
        let mode: String = conn.pragma_query_value(None, "journal_mode", |r| r.get(0)).unwrap();
        assert_eq!("wal", mode);
        assert_eq!(Some("abcd".to_owned()), meta_get(&conn, "epoch").unwrap(), "data survives");
        let rows: i64 = conn.query_row("SELECT COUNT(*) FROM history", [], |r| r.get(0)).unwrap();
        assert_eq!(20, rows);
    }

    #[test]
    fn open_converts_a_file_without_auto_vacuum() {
        let dir = TempDir::new();
        let path = dir.file("cabby.db");
        {
            let conn = Connection::open(&path).unwrap();
            let _: String = conn.pragma_update_and_check(None, "journal_mode", "WAL", |r| r.get(0)).unwrap();
            migrate(&conn, MIGRATIONS).unwrap();
            assert_eq!(0, pragma_i64(&conn, "auto_vacuum"));
        }

        let conn = open(&path).unwrap();

        assert_eq!(2, pragma_i64(&conn, "auto_vacuum"));
    }

    /// A file written before Cabby set auto_vacuum: the SQLite default (NONE),
    /// in WAL mode, with `n` history entries of 4 KiB and its WAL checkpointed.
    fn unconverted_file(path: &Path, n: u64, configure: impl FnOnce(&Connection)) {
        let mut conn = Connection::open(path).unwrap();
        let _: String = conn.pragma_update_and_check(None, "journal_mode", "WAL", |r| r.get(0)).unwrap();
        migrate(&conn, MIGRATIONS).unwrap();
        write_expired_history(&mut conn, n);
        configure(&conn);
        checkpoint(&conn).unwrap();
        assert_eq!(0, pragma_i64(&conn, "auto_vacuum"));
    }

    fn wal_len(path: &Path) -> u64 {
        let mut wal = path.as_os_str().to_owned();
        wal.push("-wal");
        std::fs::metadata(wal).map_or(0, |m| m.len())
    }

    #[test]
    fn the_conversion_at_open_is_checkpointed_at_once() {
        let dir = TempDir::new();
        let path = dir.file("cabby.db");
        unconverted_file(&path, 200, |conn| {
            conn.execute("DELETE FROM history WHERE seq > 100", []).unwrap();
        });
        let size_before = std::fs::metadata(&path).unwrap().len();
        assert!(size_before > 600 * 1024, "size_before={size_before}");

        let conn = open(&path).unwrap();

        assert_eq!(2, pragma_i64(&conn, "auto_vacuum"));
        assert!(wal_len(&path) < 64 * 1024, "the VACUUM copy is still in the WAL: {} bytes", wal_len(&path));
        let size_after = std::fs::metadata(&path).unwrap().len();
        assert!(size_after < size_before * 3 / 4, "the space comes back at once: {size_before} -> {size_after}");
    }

    #[test]
    fn a_file_that_open_refuses_is_never_converted() {
        for (version, newer) in [("99", true), ("one", false)] {
            let dir = TempDir::new();
            let path = dir.file("cabby.db");
            unconverted_file(&path, 20, |conn| {
                conn.execute("DELETE FROM history WHERE seq > 10", []).unwrap();
                meta_set(conn, "schema_version", version).unwrap();
            });
            let bytes_before = std::fs::read(&path).unwrap();

            match open(&path) {
                Err(StoreError::NewerSchema { found: 99, .. }) if newer => {}
                Err(StoreError::Other(why)) if !newer => assert!(why.contains("invalid schema_version"), "{why}"),
                other => panic!("schema_version {version}: expected a refusal, got {other:?}"),
            }

            let conn = Connection::open(&path).unwrap();
            assert_eq!(0, pragma_i64(&conn, "auto_vacuum"), "schema_version {version}: not converted");
            assert!(pragma_i64(&conn, "freelist_count") > 0, "schema_version {version}: not vacuumed");
            drop(conn);
            assert_eq!(bytes_before, std::fs::read(&path).unwrap(), "schema_version {version}: file unchanged");
        }
    }

    #[test]
    fn the_connections_are_tuned_for_what_they_do() {
        let dir = TempDir::new();
        let path = dir.file("cabby.db");
        let conn = open(&path).unwrap();
        let tuned = ["cache_size", "temp_store", "mmap_size", "journal_size_limit"].map(|name| pragma_i64(&conn, name));
        assert_eq!([-16_000, 2, 64 << 20, 64 << 20], tuned);

        let side = open_side(&path).unwrap();
        let tuned = ["cache_size", "mmap_size", "synchronous", "fullfsync"].map(|name| pragma_i64(&side, name));
        assert_eq!([-512, 0, 2, 1], tuned, "a small cache; every commit still synced");
    }

    fn total_changes(conn: &Connection) -> i64 {
        conn.query_row("SELECT total_changes()", [], |r| r.get(0)).unwrap()
    }

    #[test]
    fn a_batch_writes_each_session_once_and_no_history_beyond_the_limit() {
        let dir = TempDir::new();
        let mut conn = open(&dir.file("cabby.db")).unwrap();
        let delete = |sid: &str| WriteOp::SessionDelete { sid: sid.into() };
        write_batch(&mut conn, &[commit("gone", 1)], &StreamMaxima::new(), 300, 3, T0, false).unwrap();
        let mut ops: Vec<WriteOp> = (1..=10).map(|offset| history("s", offset)).collect();
        ops.extend((1..=10).map(|expiry| commit("a", expiry)));
        ops.extend((11..=20).map(|expiry| touch("a", expiry)));
        ops.extend([touch("gone", 5), delete("gone"), touch("gone", 6)]);
        ops.extend([delete("back"), commit("back", 7)]);
        let before = total_changes(&conn);

        let past_limit = write_batch(&mut conn, &ops, &StreamMaxima::new(), 300, 3, T0, false).unwrap();

        // The last 3 entries, the stream, and a write for each of `a`, `gone` and `back`.
        assert_eq!(3 + 1 + 3, total_changes(&conn) - before);
        let seqs: Vec<i64> = history_rows(&conn).into_iter().map(|(_, seq, ..)| seq).collect();
        assert_eq!(vec![8, 9, 10], seqs);
        assert_eq!(vec![("s".to_owned(), 10, T0 + 3000)], stream_rows(&conn));
        let expected = [("a", 20), ("back", 7)].map(|(sid, at)| (sid.to_owned(), sid.as_bytes().to_vec(), at));
        assert_eq!(expected.to_vec(), session_rows(&conn));
        assert_eq!(BTreeSet::from(["s".to_owned()]), past_limit);
    }

    /// A prune by limit has nothing to do in a stream whose offset is within
    /// the limit; one past it, by its stored offset, is visited.
    #[test]
    fn only_streams_past_the_limit_are_pruned_by_it() {
        let dir = TempDir::new();
        let mut conn = open(&dir.file("cabby.db")).unwrap();
        let mut write = |ops: &[WriteOp]| write_batch(&mut conn, ops, &StreamMaxima::new(), 300, 3, T0, false).unwrap();

        assert_eq!(BTreeSet::new(), write(&[history("s", 3)]), "at the limit");
        assert_eq!(BTreeSet::from(["s".to_owned()]), write(&[history("s", 4)]));
        assert_eq!(BTreeSet::from(["s".to_owned()]), write(&[history("s", 2)]), "late, in a stream past it");
    }

    /// Whatever the ops, a batch leaves the file as writing them one by one
    /// does, once pruned by the limit.
    #[test]
    fn a_batch_leaves_the_file_as_its_ops_one_by_one() {
        const LIMIT: i64 = 4;
        // A fixed sequence (a linear congruential generator).
        let mut state = 7_u64;
        let mut next = move |n: u64| {
            state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            (state >> 33) % n
        };
        let dir = TempDir::new();
        let mut together = open(&dir.file("together.db")).unwrap();
        let mut single = open(&dir.file("single.db")).unwrap();
        let mut offsets = [0_u64; 3];
        for round in 0..40 {
            let now = T0 + round;
            let ops: Vec<WriteOp> = (0..50)
                .map(|i| {
                    let sid = format!("sid-{}", next(5));
                    let expires_at_ms = i64::try_from(next(1_000)).unwrap();
                    match next(5) {
                        0 => WriteOp::SessionCommit { sid, data: vec![i; 3], expires_at_ms },
                        1 => WriteOp::SessionTouch { sid, expires_at_ms },
                        2 => WriteOp::SessionDelete { sid },
                        _ => {
                            let stream = usize::try_from(next(3)).unwrap();
                            offsets[stream] += 1;
                            history_at(&format!("s{stream}"), offsets[stream], now)
                        }
                    }
                })
                .collect();

            let none = StreamMaxima::new();
            let streams = write_batch(&mut together, &ops, &none, 300, LIMIT, now, false).unwrap();
            let each = ops.iter().flat_map(|op| {
                write_batch(&mut single, std::slice::from_ref(op), &none, 300, LIMIT, now, false).unwrap()
            });
            let each: Touched = each.collect();
            for (conn, streams) in [(&mut together, &streams), (&mut single, &each)] {
                let p = Prune { history_cutoff: 0, now_secs: 0, now_ms: 0, history_limit: LIMIT, streams };
                prune(conn, &p).unwrap();
            }
            assert_eq!(history_rows(&single), history_rows(&together), "round {round}");
            assert_eq!(stream_rows(&single), stream_rows(&together), "round {round}");
            assert_eq!(session_rows(&single), session_rows(&together), "round {round}");
        }
        assert!(!session_rows(&together).is_empty() && history_rows(&together).len() == 12, "something to compare");
    }

    #[test]
    fn expired_history_is_deleted_a_batch_at_a_time_the_oldest_first() {
        let dir = TempDir::new();
        let mut conn = open(&dir.file("cabby.db")).unwrap();
        let batch = u64::try_from(TTL_BATCH_ROWS).unwrap();
        // Written newest first: the order of the table is not that of the times.
        let expired = (1..=2 * batch + 10).rev();
        let mut ops: Vec<_> = expired.map(|i| history_at("s", i, T0 - 100_000 + i64::try_from(i).unwrap())).collect();
        ops.push(history("live", 1));
        write_batch(&mut conn, &ops, &StreamMaxima::new(), 300, i64::MAX, T0, false).unwrap();
        let left = |conn: &Connection| -> (u64, i64) {
            conn.query_row("SELECT count(*), min(seq) FROM history WHERE stream = 's'", [], |r| {
                Ok((r.get::<_, i64>(0)?.unsigned_abs(), r.get::<_, Option<i64>>(1)?.unwrap_or(0)))
            })
            .unwrap()
        };

        let streams = Touched::new();
        let p =
            Prune { history_cutoff: T0 - 300, now_secs: T0, now_ms: T0 * 1000, history_limit: 9, streams: &streams };
        assert!(prune(&mut conn, &p).unwrap(), "more is left");
        assert_eq!((batch + 10, i64::try_from(batch).unwrap() + 1), left(&conn));
        assert!(prune_expired_history(&conn, p.history_cutoff).unwrap());
        assert!(!prune_expired_history(&conn, p.history_cutoff).unwrap());
        assert_eq!((0, 0), left(&conn));
        assert_eq!(1, history_rows(&conn).len(), "the live entry stays");
    }
}
