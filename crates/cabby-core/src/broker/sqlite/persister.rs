//! The writer thread.
//!
//! Live delivery never waits for the disk: a failing disk only fills the
//! bounded queue (which then drops history first, and session deletes past
//! their own bound) and the log (the first failure, then at most one line per
//! interval, then the recovery). A dropped session delete is recorded in the
//! file with the next write that goes through, so the next start restores no
//! session.

use std::fs::File;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use rusqlite::Connection;

use super::queue::{self, StreamMaxima, WriteOp, WriteQueue};
use super::store::{self, StoreError, Touched};
use super::{SqliteObserver, log, units};
use crate::broker::{Clock, Config};
use crate::{log_error, log_info, log_warn};

/// A batch is written as soon as this many ops are queued.
pub(super) const BATCH_SIZE: usize = 1_000;
/// How many batches of expired history ([`store::TTL_BATCH_ROWS`]) a tick
/// deletes while more is left: four ops for each one a full batch writes, so
/// the deletes outpace the writes.
const TTL_BATCHES: usize = 4;
/// The fewest free pages a prune has returned to the file system (1 MiB at the
/// default 4 KiB page size); with more than twice as many free, it has half of
/// them returned. The rest takes the next writes, which would grow the
/// file again.
const MIN_VACUUM_PAGES: u32 = 256;
/// How many of those pages a tick returns (8 MiB): a bounded step so the write
/// lock stays well below the busy timeout.
const VACUUM_STEP_PAGES: u32 = 2_048;
/// The end of the shutdown budget the final vacuum leaves to the checkpoint
/// and the close.
const CLOSE_MARGIN: Duration = Duration::from_millis(250);
/// At most this many free pages are returned at shutdown (100 MiB at the
/// default 4 KiB page size); the rest goes after later prunes.
const SHUTDOWN_VACUUM_PAGES: u32 = 25_600;
/// Pause between attempts of the final write.
const FINAL_RETRY: Duration = Duration::from_millis(100);

/// The open database, its lock file (shared with the broker) and its path.
pub(super) struct Database {
    pub(super) conn: Connection,
    pub(super) lock: Arc<File>,
    pub(super) path: PathBuf,
}

/// The file's record of the session deletes the queue dropped.
struct SessionsMark {
    /// How many lost deletes the record covers.
    marked: u64,
    /// Deletes taken from the queue that the final flush could not write.
    unwritten: u64,
    sessions_ttl: i64,
}

impl SessionsMark {
    /// The deletes lost so far: dropped by the queue, or not written.
    fn lost(&self, queue: &WriteQueue) -> u64 {
        queue.sessions_dropped() + self.unwritten
    }

    /// Whether deletes were lost since the last record.
    fn due(&self, queue: &WriteQueue) -> bool {
        self.lost(queue) > self.marked
    }

    /// Records in the file the session deletes lost since the last call
    /// ([`store::mark_sessions_dropped`]), until the later of `--sessions_ttl`
    /// from now and the expiries in `batch`, the ops written next.
    fn record(
        &mut self,
        queue: &WriteQueue,
        clock: &dyn Clock,
        conn: &Connection,
        batch: &[WriteOp],
    ) -> Result<(), StoreError> {
        let dropped = self.lost(queue);
        if dropped > self.marked {
            let until_ms = batch
                .iter()
                .filter_map(|op| match op {
                    WriteOp::SessionCommit { expires_at_ms, .. } | WriteOp::SessionTouch { expires_at_ms, .. } => {
                        Some(*expires_at_ms)
                    }
                    _ => None,
                })
                .fold(units::session_horizon(units::now_millis(clock), self.sessions_ttl), i64::max);
            store::mark_sessions_dropped(conn, until_ms)?;
            self.marked = dropped;
        }
        Ok(())
    }
}

/// The persister's intervals, fixed in production.
#[derive(Debug, Clone, Copy)]
pub(super) struct Timing {
    /// A partial batch is written after this long.
    pub(super) flush_interval: Duration,
    pub(super) prune_interval: Duration,
    /// At most one log line per interval while writes keep failing.
    pub(super) error_log_interval: Duration,
}

impl Timing {
    pub(super) fn standard() -> Self {
        Self {
            flush_interval: Duration::from_millis(50),
            prune_interval: Duration::from_secs(30),
            error_log_interval: Duration::from_secs(10),
        }
    }
}

/// Rate-limits write-failure logs: the first failure of a run, then at most one
/// per `interval`; the recovery once.
#[derive(Debug)]
pub(super) struct ErrorLog {
    interval: Duration,
    failing: bool,
    last_logged: Option<Instant>,
}

impl ErrorLog {
    pub(super) fn new(interval: Duration) -> Self {
        Self { interval, failing: false, last_logged: None }
    }

    /// Records a failure at `now`; true when it should be logged.
    pub(super) fn failed(&mut self, now: Instant) -> bool {
        let log = !self.failing || self.last_logged.is_none_or(|t| now.duration_since(t) >= self.interval);
        self.failing = true;
        if log {
            self.last_logged = Some(now);
        }
        log
    }

    /// Records a success; true when it ends a run of failures.
    pub(super) fn succeeded(&mut self) -> bool {
        std::mem::replace(&mut self.failing, false)
    }
}

/// The batch the writer holds: taken from the queue, not written yet (a
/// failed one is retried before anything newer). Dropped while the writer
/// panics, its ops are counted as dropped, as the queue counts those it still
/// holds ([`SqliteObserver::dropped`] must not panic).
struct InHand {
    ops: Vec<WriteOp>,
    observer: Arc<dyn SqliteObserver>,
}

impl InHand {
    /// Counts each op as dropped and lets them go.
    fn drop_all(&mut self) {
        for op in self.ops.drain(..) {
            self.observer.dropped(op.kind());
        }
    }
}

impl Drop for InHand {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.drop_all();
        }
    }
}

/// Where a writer panics, in tests of a writer that died.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PanicAt {
    /// At the start of a tick.
    Tick,
    /// In a write, holding its batch.
    Write,
    /// At the start of the final flush.
    Finish,
}

/// What is left to do of the last prune, a step per tick.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Cleanup {
    Done,
    /// Expired history is left to delete.
    Expired,
    /// This many free pages are left to return to the file system.
    Vacuum(u32),
}

pub(super) struct Persister {
    db: Database,
    queue: Arc<WriteQueue>,
    history_ttl: i64,
    history_limit: i64,
    clock: Arc<dyn Clock>,
    observer: Arc<dyn SqliteObserver>,
    timing: Timing,
    pending: InHand,
    /// Streams past `history_limit` written since the last prune.
    touched: Touched,
    /// Offsets of dropped history ops not written to `streams` yet.
    dropped: StreamMaxima,
    last_prune: Instant,
    cleanup: Cleanup,
    errors: ErrorLog,
    sessions_mark: SessionsMark,
    #[cfg(test)]
    pub(super) panic_at: Option<PanicAt>,
}

impl Persister {
    pub(super) fn new(
        db: Database,
        queue: Arc<WriteQueue>,
        config: &Config,
        clock: Arc<dyn Clock>,
        observer: Arc<dyn SqliteObserver>,
        timing: Timing,
    ) -> Self {
        Self {
            db,
            queue,
            history_ttl: config.history_ttl,
            history_limit: i64::try_from(config.history_limit).unwrap_or(i64::MAX),
            clock,
            observer: observer.clone(),
            timing,
            pending: InHand { ops: Vec::new(), observer },
            touched: Touched::new(),
            dropped: StreamMaxima::new(),
            last_prune: Instant::now(),
            cleanup: Cleanup::Done,
            errors: ErrorLog::new(timing.error_log_interval),
            sessions_mark: SessionsMark { marked: 0, unwritten: 0, sessions_ttl: config.sessions_ttl },
            #[cfg(test)]
            panic_at: None,
        }
    }

    /// The thread body: ticks until the queue closes, then the final flush.
    /// Returns whether the shutdown was marked clean.
    pub(super) fn run(mut self) -> bool {
        while self.queue.closed().is_none() {
            self.tick();
        }
        let deadline = self.queue.closed().unwrap_or_else(Instant::now);
        self.finish(deadline)
    }

    /// One step: write the next batch (or retry the failed one after a pause),
    /// report the queue size, and prune when due (or take the next step of the
    /// last prune).
    pub(super) fn tick(&mut self) {
        #[cfg(test)]
        self.panic_if_at(PanicAt::Tick);
        if self.pending.ops.is_empty() {
            self.pending.ops = self.queue.take_batch(self.timing.flush_interval);
        } else {
            self.queue.pause(self.timing.flush_interval);
        }
        self.take_dropped();
        if !self.pending.ops.is_empty() || !self.dropped.is_empty() || self.sessions_mark.due(&self.queue) {
            self.write(false);
        }
        self.observer.queue_size(self.queue.len() + self.pending.ops.len());
        self.clean_up();
    }

    /// Merges the offsets of history ops the queue dropped since the last call.
    fn take_dropped(&mut self) {
        for (stream, (offset, ts)) in self.queue.take_dropped_streams() {
            queue::raise(&mut self.dropped, &stream, offset, ts);
        }
    }

    /// Panics when the test asks for a panic `at` this point.
    #[cfg(test)]
    fn panic_if_at(&self, at: PanicAt) {
        if self.panic_at == Some(at) {
            panic!("a writer panic for the test ({at:?})");
        }
    }

    /// The batch in hand, with the dropped offsets; true when it was written
    /// (the batch is then let go).
    fn write(&mut self, clean_shutdown: bool) -> bool {
        #[cfg(test)]
        self.panic_if_at(PanicAt::Write);
        let started = Instant::now();
        let ops = &self.pending.ops;
        let now_secs = units::now_secs(self.clock.as_ref());
        let written = self.sessions_mark.record(&self.queue, self.clock.as_ref(), &self.db.conn, ops).and_then(|()| {
            store::write_batch(
                &mut self.db.conn,
                ops,
                &self.dropped,
                self.history_ttl,
                self.history_limit,
                now_secs,
                clean_shutdown,
            )
        });
        match written {
            Ok(touched) => {
                // First: once committed, the batch is never counted as dropped.
                self.pending.ops.clear();
                self.observer.batch_written(started.elapsed());
                self.touched.extend(touched);
                self.dropped.clear();
                if self.errors.succeeded() {
                    log_info!(log(), "SQLite writes recovered", "path" => self.db.path.display().to_string());
                }
                true
            }
            Err(e) => {
                self.observer.write_failed();
                if self.errors.failed(Instant::now()) {
                    log_error!(log(), "failed to write to the SQLite database, retrying",
                        "path" => self.db.path.display().to_string(), "ops" => ops.len(), "error" => e.to_string());
                }
                false
            }
        }
    }

    /// Prunes when due, else goes on with the last prune.
    fn clean_up(&mut self) {
        let ready_to_vacuum = if self.last_prune.elapsed() >= self.timing.prune_interval {
            self.prune()
        } else if self.cleanup == Cleanup::Expired {
            self.prune_expired()
        } else {
            Ok(false)
        };
        match ready_to_vacuum {
            Ok(true) => match self.vacuum_due() {
                Ok(next) => self.cleanup = next,
                Err(e) => {
                    self.cleanup = Cleanup::Done;
                    log_warn!(log(), "failed to return free SQLite pages to the file system", "error" => e.to_string());
                }
            },
            Ok(false) => {}
            Err(e) => {
                // The next prune starts over.
                self.cleanup = Cleanup::Done;
                log_warn!(log(), "failed to prune the SQLite database", "error" => e.to_string());
            }
        }
        // The prune is committed whatever happens here.
        if let Cleanup::Vacuum(pages) = self.cleanup
            && let Err(e) = self.vacuum(pages)
        {
            self.cleanup = Cleanup::Done;
            log_warn!(log(), "failed to return free SQLite pages to the file system", "error" => e.to_string());
        }
    }

    /// Returns `true` when expired history is finished and vacuuming is due.
    fn prune(&mut self) -> Result<bool, StoreError> {
        self.last_prune = Instant::now();
        let now = self.clock.now();
        let now_secs = units::secs(now);
        let prune = store::Prune {
            history_cutoff: units::history_cutoff(now_secs, self.history_ttl),
            now_secs,
            now_ms: units::millis(now),
            history_limit: self.history_limit,
            streams: &self.touched,
        };
        let more = store::prune(&mut self.db.conn, &prune)?;
        self.touched.clear();
        if more {
            self.cleanup = Cleanup::Expired;
            Ok(false)
        } else {
            Ok(true)
        }
    }

    /// The next batches of expired history; returns `true` when finished.
    fn prune_expired(&mut self) -> Result<bool, StoreError> {
        let cutoff = units::history_cutoff(units::now_secs(self.clock.as_ref()), self.history_ttl);
        for _ in 0..TTL_BATCHES {
            if !store::prune_expired_history(&self.db.conn, cutoff)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// What to return to the file system once the prune is done: in
    /// proportion to what is free, so the file shrinks within a few prunes
    /// whatever the burst, and the rate of writes.
    fn vacuum_due(&self) -> Result<Cleanup, StoreError> {
        Ok(match store::free_pages(&self.db.conn)? {
            0 => Cleanup::Done,
            free => Cleanup::Vacuum((free / 2).max(MIN_VACUUM_PAGES)),
        })
    }

    /// Returns the next of `pages` free pages to the file system.
    fn vacuum(&mut self, pages: u32) -> Result<(), StoreError> {
        let step = pages.min(VACUUM_STEP_PAGES);
        let freed = store::incremental_vacuum(&self.db.conn, Some(step), None)?;
        let left = if freed < u64::from(step) { 0 } else { pages - step };
        self.cleanup = if left == 0 { Cleanup::Done } else { Cleanup::Vacuum(left) };
        Ok(())
    }

    /// Writes everything still queued, marking the shutdown clean only if that
    /// succeeds before `deadline` and no history op was dropped during the
    /// run; then checkpoints the WAL, closes the database and releases the
    /// lock. Returns whether it marked it clean.
    pub(super) fn finish(mut self, deadline: Instant) -> bool {
        #[cfg(test)]
        self.panic_if_at(PanicAt::Finish);
        self.pending.ops.extend(self.queue.take_all());
        self.take_dropped();
        // A dropped history op is a gap a client may have seen past: keep the
        // file unclean so the next start rotates the epoch.
        let complete = !self.queue.history_dropped();
        let mut written = false;
        while Instant::now() < deadline {
            let left = deadline.saturating_duration_since(Instant::now());
            let _ = self.db.conn.busy_timeout(left.min(store::BUSY_TIMEOUT));
            if self.write(complete) {
                written = true;
                break;
            }
            std::thread::sleep(FINAL_RETRY.min(deadline.saturating_duration_since(Instant::now())));
        }
        let mut clean = written && complete;
        let path = self.db.path.display().to_string();
        if !written {
            log_warn!(log(), "the final SQLite write did not finish in time; the next start uses a new epoch",
                "path" => path.clone(), "ops" => self.pending.ops.len());
            let deletes = self.pending.ops.iter().filter(|op| matches!(op, WriteOp::SessionDelete { .. })).count();
            self.sessions_mark.unwritten += deletes as u64;
            self.pending.drop_all();
        } else if !complete {
            log_warn!(log(), "history writes were dropped during this run (the write queue was full); the next start uses a new epoch",
                "path" => path.clone());
        }
        let Database { conn, lock, .. } = self.db;
        let _ = conn.busy_timeout(deadline.saturating_duration_since(Instant::now()));
        // Only what fits in the shutdown budget, minus the margin for the
        // checkpoint and the close.
        let vacuum_until = deadline.checked_sub(CLOSE_MARGIN).unwrap_or_else(Instant::now);
        if let Err(e) = store::incremental_vacuum(&conn, Some(SHUTDOWN_VACUUM_PAGES), Some(vacuum_until)) {
            log_warn!(log(), "failed to return free SQLite pages to the file system", "path" => path.clone(),
                "error" => e.to_string());
        }
        // Checked as late as possible, after the vacuum: a history op that
        // arrived (and was dropped) since the final write was decided takes
        // the clean mark back.
        if clean && self.queue.history_dropped() {
            clean = false;
            if let Err(e) = store::meta_set(&conn, "clean_shutdown", "0") {
                log_warn!(log(), "failed to take back the clean SQLite shutdown mark", "path" => path.clone(),
                    "error" => e.to_string());
            }
        }
        if let Err(e) = self.sessions_mark.record(&self.queue, self.clock.as_ref(), &conn, &[]) {
            log_warn!(log(), "failed to record the dropped SQLite session deletes", "path" => path.clone(),
                "error" => e.to_string());
        }
        if self.sessions_mark.marked > 0 {
            log_warn!(log(), "session deletes were dropped during this run (the write queue was full); a start within --sessions_ttl restores no session",
                "path" => path.clone());
        }
        if let Err(e) = store::checkpoint(&conn) {
            log_warn!(log(), "failed to checkpoint the SQLite WAL", "path" => path.clone(), "error" => e.to_string());
        }
        if let Err((_, e)) = conn.close() {
            log_warn!(log(), "failed to close the SQLite database", "path" => path, "error" => e.to_string());
        }
        drop(lock);
        clean
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use rusqlite::OpenFlags;
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

    use super::queue::OpKind;
    use super::*;
    use crate::broker::sqlite::testing::{Recording, TempDir, history};
    use crate::broker::test_clock::{T0, TestClock};

    fn timing(flush_interval: Duration) -> Timing {
        Timing {
            flush_interval,
            prune_interval: Duration::from_secs(3600),
            error_log_interval: Duration::from_secs(10),
        }
    }

    fn persister(
        dir: &TempDir,
        conn: Connection,
        queue: &Arc<WriteQueue>,
        observer: &Arc<Recording>,
        config: &Config,
        timing: Timing,
    ) -> Persister {
        let lock = File::create(dir.file("cabby.db.lock")).unwrap();
        let db = Database { conn, lock: Arc::new(lock), path: dir.file("cabby.db") };
        Persister::new(db, queue.clone(), config, TestClock::new(), observer.clone(), timing)
    }

    fn query_i64s(path: &Path, sql: &str) -> Vec<i64> {
        let conn = Connection::open(path).unwrap();
        let mut stmt = conn.prepare(sql).unwrap();
        stmt.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect()
    }

    fn history_count(dir: &TempDir) -> i64 {
        query_i64s(&dir.file("cabby.db"), "SELECT count(*) FROM history")[0]
    }

    #[test]
    fn write_failures_are_logged_first_then_every_interval_and_the_recovery_once() {
        let t0 = Instant::now();
        let mut log = ErrorLog::new(Duration::from_secs(10));
        assert!(log.failed(t0), "the first failure");
        assert!(!log.failed(t0 + Duration::from_secs(1)));
        assert!(!log.failed(t0 + Duration::from_secs(9)));
        assert!(log.failed(t0 + Duration::from_secs(10)), "one line per interval");
        assert!(!log.failed(t0 + Duration::from_secs(11)));
        assert!(log.succeeded(), "the recovery");
        assert!(!log.succeeded(), "logged once");
        assert!(log.failed(t0 + Duration::from_secs(12)), "a new run of failures is logged at once");
    }

    #[test]
    fn a_full_batch_is_written_without_waiting_for_the_tick() {
        let dir = TempDir::new();
        let queue = Arc::new(WriteQueue::new(100, 3));
        let observer = Arc::new(Recording::default());
        let conn = store::open(&dir.file("cabby.db")).unwrap();
        let mut p = persister(&dir, conn, &queue, &observer, &Config::new(), timing(Duration::from_secs(60)));
        for offset in 1..=3 {
            queue.push(history("s", offset));
        }

        let started = Instant::now();
        p.tick();

        assert!(started.elapsed() < Duration::from_secs(30), "did not wait for the 60 s tick");
        assert_eq!(3, history_count(&dir));
        assert_eq!(1, observer.batches());
    }

    /// Pins D-224: the mark of a lost session delete, written with a batch,
    /// holds until the latest expiry of the batch's sessions too (one written
    /// before the clock was set back, say).
    #[test]
    fn deviation_d224_a_lost_delete_mark_outlasts_the_sessions_written_with_it() {
        let dir = TempDir::new();
        let queue = Arc::new(WriteQueue::new(1, 1000));
        let observer = Arc::new(Recording::default());
        let conn = store::open(&dir.file("cabby.db")).unwrap();
        let config = Config::new();
        let mut p = persister(&dir, conn, &queue, &observer, &config, timing(Duration::from_millis(1)));
        let later_ms = units::session_horizon(T0 * 1000, config.sessions_ttl) + 3_600_000;
        for sid in ["a", "b"] {
            queue.push(WriteOp::SessionDelete { sid: sid.into() });
        }
        queue.push(WriteOp::SessionCommit { sid: "c".into(), data: vec![1], expires_at_ms: later_ms });
        assert_eq!(1, queue.sessions_dropped(), "the oldest delete went");

        p.tick();

        let conn = Connection::open(dir.file("cabby.db")).unwrap();
        assert_eq!(Some(later_ms.to_string()), store::meta_get(&conn, "sessions_dropped").unwrap());
    }

    #[test]
    fn a_partial_batch_is_written_after_the_flush_interval() {
        let dir = TempDir::new();
        let queue = Arc::new(WriteQueue::new(100, 1000));
        let observer = Arc::new(Recording::default());
        let conn = store::open(&dir.file("cabby.db")).unwrap();
        let mut p = persister(&dir, conn, &queue, &observer, &Config::new(), timing(Duration::from_millis(50)));
        queue.push(history("s", 1));

        let started = Instant::now();
        p.tick();

        assert!(started.elapsed() >= Duration::from_millis(50), "waited for the tick");
        assert_eq!(1, history_count(&dir));
    }

    #[test]
    fn each_batch_upserts_the_streams_it_wrote() {
        let dir = TempDir::new();
        let queue = Arc::new(WriteQueue::new(100, 3));
        let observer = Arc::new(Recording::default());
        let conn = store::open(&dir.file("cabby.db")).unwrap();
        let mut p = persister(&dir, conn, &queue, &observer, &Config::new(), timing(Duration::from_secs(60)));
        for op in [history("s", 1), history("s", 2), history("t", 1)] {
            queue.push(op);
        }

        p.tick();

        let path = dir.file("cabby.db");
        assert_eq!(vec![2, 1], query_i64s(&path, "SELECT max_seq FROM streams ORDER BY stream"));
        assert_eq!(vec![T0 + 3000, T0 + 3000], query_i64s(&path, "SELECT deadline FROM streams ORDER BY stream"));
    }

    #[test]
    fn a_failed_batch_is_kept_and_retried_on_the_next_tick() {
        let dir = TempDir::new();
        let path = dir.file("cabby.db");
        let conn = store::open(&path).unwrap();
        conn.busy_timeout(Duration::from_millis(20)).unwrap();
        let queue = Arc::new(WriteQueue::new(100, 1));
        let observer = Arc::new(Recording::default());
        let mut p = persister(&dir, conn, &queue, &observer, &Config::new(), timing(Duration::from_millis(20)));
        // Another connection holds SQLite's write lock: the batch fails with SQLITE_BUSY.
        let blocker = Connection::open(&path).unwrap();
        blocker.execute_batch("BEGIN EXCLUSIVE").unwrap();
        queue.push(history("s", 1));

        p.tick();
        assert_eq!(1, observer.failures());
        assert_eq!(Some(&1), observer.queue_sizes().last(), "the failed op is still waiting");

        blocker.execute_batch("ROLLBACK").unwrap();
        p.tick();
        assert_eq!(1, history_count(&dir));
        assert_eq!((1, 1), (observer.failures(), observer.batches()));
        assert_eq!(Some(&0), observer.queue_sizes().last());
    }

    #[test]
    fn pruning_runs_when_due() {
        let dir = TempDir::new();
        let mut config = Config::new();
        config.history_limit = 2;
        let mut t = timing(Duration::from_millis(10));
        t.prune_interval = Duration::ZERO;
        let queue = Arc::new(WriteQueue::new(100, 5));
        let observer = Arc::new(Recording::default());
        let mut conn = store::open(&dir.file("cabby.db")).unwrap();
        write_unpruned(&mut conn, (1..=3).map(|offset| history("s", offset)));
        let mut p = persister(&dir, conn, &queue, &observer, &config, t);
        for offset in 4..=5 {
            queue.push(history("s", offset));
        }

        p.tick();

        assert_eq!(vec![4, 5], query_i64s(&dir.file("cabby.db"), "SELECT seq FROM history ORDER BY seq"));
    }

    fn freelist_count(path: &Path) -> i64 {
        query_i64s(path, "PRAGMA freelist_count")[0]
    }

    fn big_history(offset: u64) -> queue::WriteOp {
        queue::WriteOp::History { stream: "s".into(), offset, ts_secs: T0, data: "x".repeat(4096) }
    }

    /// Writes history without a limit: what is beyond the persister's is left
    /// for its prune.
    fn write_unpruned(conn: &mut Connection, ops: impl Iterator<Item = WriteOp>) {
        let ops: Vec<_> = ops.collect();
        store::write_batch(conn, &ops, &StreamMaxima::new(), 300, i64::MAX, T0, false).unwrap();
    }

    /// A database with free pages: 40 history entries of 4 KiB written, then deleted.
    fn with_free_pages(dir: &TempDir) -> Connection {
        let mut conn = store::open(&dir.file("cabby.db")).unwrap();
        write_unpruned(&mut conn, (1..=40).map(big_history));
        conn.execute("DELETE FROM history", []).unwrap();
        let free: i64 = conn.pragma_query_value(None, "freelist_count", |r| r.get(0)).unwrap();
        assert!(free > 40, "free={free}");
        conn
    }

    #[test]
    fn a_prune_returns_the_freed_pages() {
        let dir = TempDir::new();
        let mut config = Config::new();
        config.history_limit = 2;
        let mut t = timing(Duration::from_millis(10));
        t.prune_interval = Duration::ZERO;
        let queue = Arc::new(WriteQueue::new(100, 30));
        let observer = Arc::new(Recording::default());
        let mut conn = store::open(&dir.file("cabby.db")).unwrap();
        write_unpruned(&mut conn, (1..=29).map(big_history));
        let mut p = persister(&dir, conn, &queue, &observer, &config, t);
        queue.push(big_history(30));

        p.tick();

        assert_eq!(vec![29, 30], query_i64s(&dir.file("cabby.db"), "SELECT seq FROM history ORDER BY seq"));
        assert_eq!(0, freelist_count(&dir.file("cabby.db")), "the pages freed by the prune are returned");
    }

    #[test]
    fn the_final_flush_returns_free_pages_within_its_deadline() {
        let dir = TempDir::new();
        let conn = with_free_pages(&dir);
        let queue = Arc::new(WriteQueue::new(100, 1000));
        let observer = Arc::new(Recording::default());
        let p = persister(&dir, conn, &queue, &observer, &Config::new(), timing(Duration::from_millis(10)));

        assert!(p.finish(Instant::now() + Duration::from_secs(5)));

        assert_eq!(0, freelist_count(&dir.file("cabby.db")));
    }

    #[test]
    fn the_final_flush_leaves_the_end_of_its_budget_to_the_checkpoint_and_close() {
        let dir = TempDir::new();
        let conn = with_free_pages(&dir);
        let free: i64 = conn.pragma_query_value(None, "freelist_count", |r| r.get(0)).unwrap();
        let queue = Arc::new(WriteQueue::new(100, 1000));
        let observer = Arc::new(Recording::default());
        let p = persister(&dir, conn, &queue, &observer, &Config::new(), timing(Duration::from_millis(10)));

        // Less than the margin left: the write and the checkpoint, no vacuum.
        assert!(p.finish(Instant::now() + CLOSE_MARGIN / 2));

        assert_eq!(free, freelist_count(&dir.file("cabby.db")), "nothing vacuumed inside the margin");
        assert!(!dir.file("cabby.db-wal").exists(), "checkpointed and closed");
    }

    #[test]
    fn a_failed_vacuum_after_a_committed_prune_still_clears_the_touched_streams() {
        let dir = TempDir::new();
        let mut config = Config::new();
        config.history_limit = 2;
        let mut t = timing(Duration::from_millis(10));
        t.prune_interval = Duration::ZERO;
        let queue = Arc::new(WriteQueue::new(100, 5));
        let observer = Arc::new(Recording::default());
        let mut conn = store::open(&dir.file("cabby.db")).unwrap();
        write_unpruned(&mut conn, (1..=3).map(big_history));
        conn.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
            AuthAction::Pragma { pragma_name: "incremental_vacuum", .. } => Authorization::Deny,
            _ => Authorization::Allow,
        }))
        .unwrap();
        let mut p = persister(&dir, conn, &queue, &observer, &config, t);
        assert!(store::incremental_vacuum(&p.db.conn, None, None).is_err(), "the vacuum fails");
        for offset in 4..=5 {
            queue.push(history("s", offset));
        }

        p.tick();

        assert_eq!(vec![4, 5], query_i64s(&dir.file("cabby.db"), "SELECT seq FROM history ORDER BY seq"));
        assert!(freelist_count(&dir.file("cabby.db")) > 0, "nothing vacuumed");
        assert!(p.touched.is_empty(), "the committed prune clears the touched streams");
    }

    #[test]
    fn the_final_flush_writes_everything_marks_the_shutdown_clean_and_leaves_no_wal() {
        let dir = TempDir::new();
        let queue = Arc::new(WriteQueue::new(100, 1000));
        let observer = Arc::new(Recording::default());
        let conn = store::open(&dir.file("cabby.db")).unwrap();
        let p = persister(&dir, conn, &queue, &observer, &Config::new(), timing(Duration::from_millis(10)));
        queue.push(history("s", 1));
        queue.push(history("s", 2));

        assert!(p.finish(Instant::now() + Duration::from_secs(5)));

        assert!(!dir.file("cabby.db-wal").exists(), "checkpointed and closed");
        assert_eq!(2, history_count(&dir));
        let conn = store::open(&dir.file("cabby.db")).unwrap();
        assert_eq!(Some("1".to_owned()), store::meta_get(&conn, "clean_shutdown").unwrap());
    }

    #[test]
    fn a_final_flush_to_a_read_only_database_leaves_the_shutdown_unclean() {
        let dir = TempDir::new();
        let path = dir.file("cabby.db");
        let setup = store::open(&path).unwrap();
        store::meta_set(&setup, "clean_shutdown", "0").unwrap();
        let read_only = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        let queue = Arc::new(WriteQueue::new(100, 1000));
        let observer = Arc::new(Recording::default());
        let p = persister(&dir, read_only, &queue, &observer, &Config::new(), timing(Duration::from_millis(10)));
        queue.push(history("s", 1));

        assert!(!p.finish(Instant::now() + Duration::from_millis(300)));

        assert!(observer.failures() >= 1);
        assert_eq!(Some("0".to_owned()), store::meta_get(&setup, "clean_shutdown").unwrap());
        assert_eq!(0, history_count(&dir));
    }

    #[test]
    fn without_time_left_the_final_write_is_not_attempted() {
        let dir = TempDir::new();
        let queue = Arc::new(WriteQueue::new(100, 1000));
        let observer = Arc::new(Recording::default());
        let conn = store::open(&dir.file("cabby.db")).unwrap();
        let p = persister(&dir, conn, &queue, &observer, &Config::new(), timing(Duration::from_millis(10)));
        queue.push(history("s", 1));

        assert!(!p.finish(Instant::now()));

        assert_eq!(0, history_count(&dir));
        let conn = store::open(&dir.file("cabby.db")).unwrap();
        assert_eq!(None, store::meta_get(&conn, "clean_shutdown").unwrap());
    }

    /// A writer that panics while it holds a batch (writing it in a tick or
    /// in the final flush, or keeping it to retry after a failed write)
    /// counts the batch's ops as dropped, as the queue counts those it still
    /// holds. Before, they went uncounted.
    #[test]
    fn a_batch_the_writer_holds_when_it_panics_is_counted_as_dropped() {
        #[derive(Debug, Clone, Copy)]
        enum Held {
            Writing,
            InTheFinalFlush,
            ToRetry,
        }
        for held in [Held::Writing, Held::InTheFinalFlush, Held::ToRetry] {
            let dir = TempDir::new();
            let path = dir.file("cabby.db");
            let mut conn = store::open(&path).unwrap();
            if let Held::ToRetry = held {
                conn = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
            }
            let queue = Arc::new(WriteQueue::new(100, 1000));
            let observer = Arc::new(Recording::default());
            let mut p = persister(&dir, conn, &queue, &observer, &Config::new(), timing(Duration::from_millis(10)));
            queue.push(history("s", 1));
            match held {
                Held::Writing => p.panic_at = Some(PanicAt::Write),
                Held::InTheFinalFlush => {
                    p.panic_at = Some(PanicAt::Write);
                    queue.close(Instant::now() + Duration::from_secs(5));
                }
                Held::ToRetry => {
                    p.tick();
                    assert_eq!(1, observer.failures(), "the write failed, the batch is kept");
                    p.panic_at = Some(PanicAt::Tick);
                }
            }

            let ran = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || p.run()));

            assert!(ran.is_err(), "the writer panicked ({held:?})");
            assert_eq!(0, queue.len(), "the op was taken ({held:?})");
            assert_eq!(vec![OpKind::History], observer.dropped(), "{held:?}");
        }
    }

    #[test]
    fn run_ends_with_the_final_flush_once_the_queue_closes() {
        let dir = TempDir::new();
        let queue = Arc::new(WriteQueue::new(100, 1000));
        let observer = Arc::new(Recording::default());
        let conn = store::open(&dir.file("cabby.db")).unwrap();
        let p = persister(&dir, conn, &queue, &observer, &Config::new(), timing(Duration::from_millis(10)));
        let writer = std::thread::spawn(move || p.run());

        queue.push(history("s", 1));
        queue.close(Instant::now() + Duration::from_secs(5));

        assert!(writer.join().unwrap(), "marked clean");
        assert_eq!(1, history_count(&dir));
    }

    /// A history op that arrives while the shutdown returns free pages to
    /// the file system (after the final write marked the shutdown clean) is
    /// dropped, and takes the clean mark back: the next start uses a new
    /// epoch. Before, the mark was checked before that step and stayed.
    #[test]
    fn a_history_op_during_the_shutdown_vacuum_leaves_the_shutdown_unclean() {
        let dir = TempDir::new();
        let queue = Arc::new(WriteQueue::new(100, 1000));
        let observer = Arc::new(Recording::default());
        let mut conn = store::open(&dir.file("cabby.db")).unwrap();
        let late = Arc::clone(&queue);
        conn.authorizer(Some(move |ctx: AuthContext<'_>| {
            if let AuthAction::Pragma { pragma_name: "incremental_vacuum", .. } = ctx.action {
                late.push(history("s", 2));
            }
            Authorization::Allow
        }))
        .unwrap();
        let p = persister(&dir, conn, &queue, &observer, &Config::new(), timing(Duration::from_millis(10)));
        queue.push(history("s", 1));
        queue.close(Instant::now() + Duration::from_secs(5));

        assert!(!p.finish(Instant::now() + Duration::from_secs(5)));

        assert_eq!(1, history_count(&dir));
        let conn = store::open(&dir.file("cabby.db")).unwrap();
        assert_eq!(Some("0".to_owned()), store::meta_get(&conn, "clean_shutdown").unwrap());
    }

    #[test]
    fn a_history_op_after_close_leaves_the_shutdown_unclean() {
        let dir = TempDir::new();
        let queue = Arc::new(WriteQueue::new(100, 1000));
        let observer = Arc::new(Recording::default());
        let conn = store::open(&dir.file("cabby.db")).unwrap();
        let p = persister(&dir, conn, &queue, &observer, &Config::new(), timing(Duration::from_millis(10)));
        queue.push(history("s", 1));
        queue.close(Instant::now() + Duration::from_secs(5));
        queue.push(history("s", 2));

        assert!(!p.finish(Instant::now() + Duration::from_secs(5)));

        assert_eq!(1, history_count(&dir), "what was queued before the close is written");
        let path = dir.file("cabby.db");
        assert_eq!(vec![2], query_i64s(&path, "SELECT max_seq FROM streams"), "the late offset still counts");
        let conn = store::open(&path).unwrap();
        assert_eq!(None, store::meta_get(&conn, "clean_shutdown").unwrap());
    }

    /// A persister over a file with `rows` expired history entries of `bytes`
    /// each, whose first tick prunes; the next prune is an hour later.
    fn with_expired_history(dir: &TempDir, rows: usize, bytes: usize) -> Persister {
        let mut conn = store::open(&dir.file("cabby.db")).unwrap();
        let expired =
            |offset| WriteOp::History { stream: "s".into(), offset, ts_secs: T0 - 1_000, data: "x".repeat(bytes) };
        write_unpruned(&mut conn, (1..=rows as u64).map(expired));
        let queue = Arc::new(WriteQueue::new(100, 1));
        let observer = Arc::new(Recording::default());
        let mut p = persister(dir, conn, &queue, &observer, &Config::new(), timing(Duration::ZERO));
        p.timing.prune_interval = Duration::ZERO;
        p
    }

    /// Many entries expiring at once are deleted over several ticks: none
    /// deletes more than its batches, and between two the file takes the writes
    /// of the other connection.
    #[test]
    fn a_large_expiry_is_deleted_over_several_ticks() {
        let dir = TempDir::new();
        let path = dir.file("cabby.db");
        let per_tick = TTL_BATCHES * store::TTL_BATCH_ROWS;
        let mut p = with_expired_history(&dir, store::TTL_BATCH_ROWS + per_tick + 10, 10);
        let side = store::open_side(&path).unwrap();
        side.busy_timeout(Duration::ZERO).unwrap();

        p.tick();
        p.timing.prune_interval = Duration::from_secs(3600);
        for (tick, left) in [per_tick + 10, 10, 0].into_iter().enumerate() {
            assert_eq!(left, usize::try_from(history_count(&dir)).unwrap(), "after tick {tick}");
            store::record_revocation(&side, "k", 1, 2, 0).expect("no lock is held between ticks");
            p.tick();
        }
        assert_ne!(Cleanup::Expired, p.cleanup);
    }

    /// The pages a prune returns grow with what is free: half of it, over
    /// several ticks. Before, each prune returned 256 pages.
    #[test]
    fn a_prune_returns_free_pages_in_proportion() {
        let dir = TempDir::new();
        let path = dir.file("cabby.db");
        let mut p = with_expired_history(&dir, 900, 40_000);
        store::checkpoint(&p.db.conn).unwrap();
        let pages = || query_i64s(&path, "PRAGMA page_count")[0];
        let before = pages();

        p.tick();
        p.timing.prune_interval = Duration::from_secs(3600);
        let step = i64::from(VACUUM_STEP_PAGES);
        let free = freelist_count(&path) + step;
        assert!(before - pages() >= step, "a tick returns a step: {before} -> {}", pages());
        assert!(free / 2 > 2 * step, "free={free}");
        while p.cleanup != Cleanup::Done {
            let was = freelist_count(&path);
            p.tick();
            assert!(was - freelist_count(&path) <= step);
        }
        assert_eq!(free - free / 2, freelist_count(&path), "half is kept for the next writes");
        assert!(before - pages() >= free / 2);

        // The next prunes halve the rest, then return all of it.
        p.timing.prune_interval = Duration::ZERO;
        for _ in 0..40 {
            p.tick();
        }
        assert_eq!(0, freelist_count(&path));
    }
}
