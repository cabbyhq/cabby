//! The SQLite broker: a Cabby addition (deviation D-065 in `compat/deviations.md`
//! describes its observable behavior).
//!
//! The memory broker stays the live path: it serves every read, assigns
//! offsets and fans out. Beside it, a bounded write queue (`queue`) feeds one
//! persister thread (`persister`) that writes batches to a WAL-mode SQLite
//! file (`store`); at startup the loader (`loader`) fills the memory broker
//! from the file before Cabby accepts connections. A graceful shutdown writes
//! the last batch and marks the file clean, so the next start keeps the
//! epoch; after a crash the next start rotates it and discards cached sessions.
//!
//! Remote disconnects (D-084) do not go through the queue: they are written
//! to the file before `record_revocation` returns, on a connection of their
//! own that syncs every commit (`revocations`), so a server killed right
//! after keeps them. The file is this process's alone, so restores read
//! them from a copy in memory (`kept_revocations`), loaded at open and
//! updated with each write.
//!
//! Units: history timestamps and stream deadlines are unix seconds, session
//! expiries unix milliseconds (`units`).

use std::collections::HashMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use serde_json::Value;

use super::{
    Broadcaster, Broker, BrokerError, Cacheable, Clock, Config, Memory, PresenceInfoOptions, Presenter, TouchFailures,
    lock, read, revocation_key, revocation_ttl_ms, write,
};
use crate::common::{PresenceEvent, PresenceInfo, RemoteCommandMessage, StreamMessage};
use crate::logger::Logger;
use crate::{log_error, log_warn};
use persister::{Persister, Timing};
use queue::{WriteOp, WriteQueue};

pub use files::{journal_paths, lock_path};
pub use loader::{LoadReport, Previous};
pub use queue::OpKind;

mod files;
mod loader;
mod persister;
mod queue;
mod store;
mod units;
#[cfg(test)]
mod upgrade_tests;

/// Why a revocation call fails once the broker has stopped.
fn shut_down() -> store::StoreError {
    store::StoreError::Other("the SQLite broker is shut down".to_owned())
}

/// The broker's logger (`context=broker provider=sqlite`).
fn log() -> &'static Logger {
    static LOG: OnceLock<Logger> = OnceLock::new();
    LOG.get_or_init(|| Logger::default().with("context", "broker").with("provider", "sqlite"))
}

/// Where the broker reports its write path; the server turns these into
/// metrics. Calls come from the broadcast path and the persister
/// thread, so they must be cheap.
pub trait SqliteObserver: Send + Sync {
    /// Ops waiting to be written, after each write attempt.
    fn queue_size(&self, ops: usize);
    /// A batch was written in `took`.
    fn batch_written(&self, took: Duration);
    /// A batch write failed; the batch is kept and retried.
    fn write_failed(&self);
    /// An op of `kind` was dropped: the queue was full, the writer had
    /// stopped (shutdown or a panic) when it arrived, it was queued or being
    /// written when the writer panicked, or the final write did not finish.
    /// Must not panic: it is also called while the writer unwinds from a
    /// panic, where a second one aborts the process.
    fn dropped(&self, kind: OpKind);
}

/// Reports nothing.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopObserver;

impl SqliteObserver for NoopObserver {
    fn queue_size(&self, _ops: usize) {}
    fn batch_written(&self, _took: Duration) {}
    fn write_failed(&self) {}
    fn dropped(&self, _kind: OpKind) {}
}

/// How long opening waits for another process to release the database.
pub const LOCK_TIMEOUT: Duration = Duration::from_secs(10);
/// The write queue's op-count bound.
pub const QUEUE_CAPACITY: usize = 100_000;
/// The write queue's payload byte bound (64 MiB): the most broadcast and
/// session data that waits in memory while disk writes are slow.
pub const QUEUE_MAX_BYTES: usize = 64 * 1024 * 1024;

/// Where the database lives and how the broker treats it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqliteOptions {
    pub path: PathBuf,
    pub lock_timeout: Duration,
    pub queue_capacity: usize,
    pub queue_max_bytes: usize,
}

impl SqliteOptions {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            lock_timeout: LOCK_TIMEOUT,
            queue_capacity: QUEUE_CAPACITY,
            queue_max_bytes: QUEUE_MAX_BYTES,
        }
    }
}

/// What `Broker::shutdown` gives the final write when no runner deadline
/// applies (the default `shutdown_timeout`).
pub const SHUTDOWN_BUDGET: Duration = Duration::from_secs(30);
/// How long `shutdown_within` waits past its budget for the writer to close
/// the file.
const FINISH_GRACE: Duration = Duration::from_secs(1);

/// The memory broker plus a write-behind SQLite copy (see the module docs).
pub struct SqliteBroker {
    memory: Memory,
    config: Config,
    path: PathBuf,
    queue: Arc<WriteQueue>,
    observer: Arc<dyn SqliteObserver>,
    report: LoadReport,
    writer: Mutex<Writer>,
    /// Held while a session change is made in memory and queued, so the file
    /// gets session changes in the order memory had them.
    session_writes: Mutex<()>,
    /// The connection revocations are written on (and a writer panic,
    /// [`record_writer_panic`]); `None` once the broker stops (the persister
    /// closes the file last).
    revocations: Arc<Mutex<Option<rusqlite::Connection>>>,
    /// The file's lock, shared with the persister: held until both are done
    /// with the file, also when the writer panicked.
    file_lock: Mutex<Option<Arc<std::fs::File>>>,
    /// The live revocations of the file, which restores read; updated while
    /// `revocations` is held, so it follows the file's order. `None` once
    /// the broker stops.
    kept_revocations: RwLock<Option<KeptRevocations>>,
    clock: Arc<dyn Clock>,
}

/// Revocations by key ([`revocation_key`]): the time kept and the expiry
/// (unix milliseconds).
struct KeptRevocations {
    by_key: HashMap<String, (i64, i64)>,
    /// How many there were after the last sweep of expired ones.
    swept_len: usize,
    /// When the last sweep ran (unix milliseconds).
    swept_at_ms: i64,
    /// No entry expires before this (unix milliseconds): until then a sweep
    /// has nothing to do.
    earliest_expiry_ms: i64,
}

impl KeptRevocations {
    /// At least this many are kept before expired ones are swept.
    const SWEEP_FLOOR: usize = 512;
    /// How long after a sweep expired ones are swept, whatever their number.
    const SWEEP_INTERVAL_MS: i64 = 60_000;

    fn new(rows: Vec<(String, i64, i64)>, now_ms: i64) -> Self {
        let by_key: HashMap<_, _> = rows.into_iter().map(|(key, at, expires_ms)| (key, (at, expires_ms))).collect();
        let earliest_expiry_ms = Self::earliest(&by_key);
        Self { swept_len: by_key.len(), by_key, swept_at_ms: now_ms, earliest_expiry_ms }
    }

    fn earliest(by_key: &HashMap<String, (i64, i64)>) -> i64 {
        by_key.values().map(|(_, expires_ms)| *expires_ms).min().unwrap_or(i64::MAX)
    }

    fn get(&self, key: &str, now_ms: i64) -> Option<i64> {
        self.by_key.get(key).filter(|(_, expires_ms)| *expires_ms > now_ms).map(|(at, _)| *at)
    }

    /// Sets what the file keeps under `key` ([`Self::sweep_if_due`]).
    fn set(&mut self, key: String, at: i64, expires_ms: i64, now_ms: i64) {
        self.by_key.insert(key, (at, expires_ms));
        self.earliest_expiry_ms = self.earliest_expiry_ms.min(expires_ms);
        self.sweep_if_due(now_ms);
    }

    /// Whether [`Self::sweep_if_due`] has anything to do at `now_ms`.
    fn sweep_due(&self, now_ms: i64) -> bool {
        let len = self.by_key.len();
        let grown = len > 2 * self.swept_len.max(Self::SWEEP_FLOOR);
        let stale = len > Self::SWEEP_FLOOR && now_ms >= self.swept_at_ms.saturating_add(Self::SWEEP_INTERVAL_MS);
        now_ms < self.swept_at_ms || ((grown || stale) && now_ms >= self.earliest_expiry_ms)
    }

    /// Sweeps expired ones once their number has doubled since the last
    /// sweep, or [`Self::SWEEP_INTERVAL_MS`] after it, so that a burst does
    /// not stay once expired; then gives back most of the memory they held.
    /// Before any has expired, it does nothing.
    fn sweep_if_due(&mut self, now_ms: i64) {
        // A clock set back counts the minute from now.
        self.swept_at_ms = self.swept_at_ms.min(now_ms);
        if !self.sweep_due(now_ms) {
            return;
        }
        self.by_key.retain(|_, (_, expires_ms)| *expires_ms > now_ms);
        self.earliest_expiry_ms = Self::earliest(&self.by_key);
        if self.by_key.capacity() > 4 * self.by_key.len().max(Self::SWEEP_FLOOR) {
            self.by_key.shrink_to(2 * self.by_key.len());
        }
        self.swept_len = self.by_key.len();
        self.swept_at_ms = now_ms;
    }
}

enum Writer {
    /// Loaded; the thread is not started yet.
    Ready(Box<Persister>),
    /// The thread runs and reports whether its final flush marked the
    /// shutdown clean; nothing is sent if it panicked.
    Running {
        done: Receiver<bool>,
        thread: JoinHandle<()>,
    },
    Stopped,
}

/// How [`SqliteBroker::stop`] ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ending {
    /// The final write went through and marked the shutdown clean.
    Clean,
    /// The final write failed, ran out of time or history was dropped.
    Unclean,
    /// The writer did not report back within the budget plus the grace.
    TimedOut,
    /// The writer thread panicked earlier.
    WriterDied,
    /// A second call.
    AlreadyStopped,
}

impl SqliteBroker {
    /// Opens (creating if needed) the database at `options.path`, takes its
    /// lock and loads it into a new memory broker. Errors name the path:
    /// another process holds it, it can't be created or read, or its schema
    /// is newer. A corrupt file is moved aside instead.
    pub fn open(
        broadcaster: Option<Arc<dyn Broadcaster>>,
        presenter: Option<Arc<dyn Presenter>>,
        config: &Config,
        options: &SqliteOptions,
        clock: Arc<dyn Clock>,
        observer: Arc<dyn SqliteObserver>,
    ) -> Result<Self, BrokerError> {
        let memory = Memory::new(broadcaster, presenter, config, clock.clone());
        let loaded = loader::load(&memory, config, options, clock.as_ref())?;
        let opened = store::open_side(&options.path).and_then(|conn| {
            let now_ms = units::now_millis(clock.as_ref());
            let kept = store::load_revocations(&conn, now_ms)?;
            Ok((conn, KeptRevocations::new(kept, now_ms)))
        });
        let (revocations, kept_revocations) = opened.map_err(|e| BrokerError {
            message: format!("failed to open the SQLite database {}: {e}", options.path.display()),
        })?;
        let queue = Arc::new(WriteQueue::with_max_bytes(
            options.queue_capacity,
            options.queue_max_bytes,
            persister::BATCH_SIZE,
        ));
        let file_lock = loaded.db.lock.clone();
        let persister =
            Persister::new(loaded.db, queue.clone(), config, clock.clone(), observer.clone(), Timing::standard());
        Ok(Self {
            memory,
            config: config.clone(),
            path: options.path.clone(),
            queue,
            observer,
            report: loaded.report,
            writer: Mutex::new(Writer::Ready(Box::new(persister))),
            session_writes: Mutex::new(()),
            revocations: Arc::new(Mutex::new(Some(revocations))),
            file_lock: Mutex::new(Some(file_lock)),
            kept_revocations: RwLock::new(Some(kept_revocations)),
            clock,
        })
    }

    /// Writes a revocation to the file, off the runtime (it may wait for
    /// the persister's transaction, [`store::BUSY_TIMEOUT`]), then to
    /// [`SqliteBroker::kept_revocations`], still holding the connection.
    fn write_revocation(&self, key: String, at: i64) -> Result<(), store::StoreError> {
        crate::utils::blocking::wait(|| {
            let conn = lock(&self.revocations);
            let conn = conn.as_ref().ok_or_else(shut_down)?;
            // Read under the lock, so writes set expiries in the order they run.
            let now_ms = units::now_millis(self.clock.as_ref());
            let expires_ms = now_ms.saturating_add(revocation_ttl_ms(&self.config));
            let kept = store::record_revocation(conn, &key, at, expires_ms, now_ms)?;
            write(&self.kept_revocations).as_mut().ok_or_else(shut_down)?.set(key, kept, expires_ms, now_ms);
            Ok(())
        })
    }

    /// What `open` restored.
    pub fn report(&self) -> &LoadReport {
        &self.report
    }

    pub fn epoch(&self) -> String {
        self.memory.epoch()
    }

    /// Stops the broker: the writer writes everything still queued and marks
    /// the shutdown clean if that finishes within `budget`, then checkpoints,
    /// closes the database and releases the lock. Returns whether the shutdown
    /// was marked clean (false for a second call).
    pub fn shutdown_within(&self, budget: Duration) -> bool {
        self.stop(budget) == Ending::Clean
    }

    /// [`SqliteBroker::shutdown_within`], saying how the writer ended.
    fn stop(&self, budget: Duration) -> Ending {
        let _ = Broker::shutdown(&self.memory);
        // Closed before the persister's last close, which removes the WAL.
        lock(&self.revocations).take();
        write(&self.kept_revocations).take();
        let deadline = Instant::now() + budget;
        self.queue.close(deadline);
        let path = self.path.display().to_string();
        let ended = |clean: bool| if clean { Ending::Clean } else { Ending::Unclean };
        let ending = match std::mem::replace(&mut *lock(&self.writer), Writer::Stopped) {
            Writer::Stopped => Ending::AlreadyStopped,
            Writer::Ready(persister) => ended(persister.finish(deadline)),
            Writer::Running { done, thread } => match done.recv_timeout(budget + FINISH_GRACE) {
                Ok(clean) => {
                    let _ = thread.join();
                    ended(clean)
                }
                Err(RecvTimeoutError::Timeout) => {
                    log_warn!(log(), &format!("the SQLite writer did not finish within {} ms; the next start uses a new epoch",
                        (budget + FINISH_GRACE).as_millis()), "path" => path);
                    Ending::TimedOut
                }
                Err(RecvTimeoutError::Disconnected) => {
                    let _ = thread.join();
                    log_warn!(log(), "the SQLite writer had stopped after a panic; the next start uses a new epoch",
                        "path" => path);
                    Ending::WriterDied
                }
            },
        };
        // A writer still running (timed out) keeps the lock until it ends.
        lock(&self.file_lock).take();
        ending
    }

    fn enqueue(&self, op: WriteOp) {
        self.queue.push_with_drops(op, |kind| self.observer.dropped(kind));
    }
}

/// Records in the file that session deletes are lost (those the writer held
/// when it panicked, and every one dropped since), so a start within
/// `until_ms` restores no session: through the revocations connection, or a
/// connection of its own once the broker has closed that one.
fn record_writer_panic(side: &Mutex<Option<rusqlite::Connection>>, path: &std::path::Path, until_ms: i64) {
    let side = lock(side);
    let recorded = match side.as_ref() {
        Some(conn) => store::mark_sessions_dropped(conn, until_ms),
        None => store::open_side(path).and_then(|conn| store::mark_sessions_dropped(&conn, until_ms)),
    };
    if let Err(e) = recorded {
        log_error!(log(), "failed to record the lost SQLite session deletes; the next start may restore deleted sessions",
            "path" => path.display().to_string(), "error" => e.to_string());
    }
}

impl Drop for SqliteBroker {
    /// Without `shutdown` (a failed startup, a test), the writer stops at once,
    /// as after a crash: nothing more is written and the next start rotates
    /// the epoch.
    fn drop(&mut self) {
        // Closed before the persister's last close, as in `stop`.
        lock(&self.revocations).take();
        self.queue.close(Instant::now());
    }
}

impl Broker for SqliteBroker {
    /// Starts the memory broker's expiration loop and the writer thread.
    fn start(&self) -> Result<(), BrokerError> {
        let mut writer = lock(&self.writer);
        let persister = match std::mem::replace(&mut *writer, Writer::Stopped) {
            Writer::Ready(persister) => persister,
            other => {
                *writer = other;
                return Ok(());
            }
        };
        Broker::start(&self.memory)?;
        let (done, finished) = mpsc::channel();
        let path = self.path.display().to_string();
        let (queue, observer) = (self.queue.clone(), self.observer.clone());
        let (side, file, clock, sessions_ttl) =
            (self.revocations.clone(), self.path.clone(), self.clock.clone(), self.config.sessions_ttl);
        let file_lock = lock(&self.file_lock).clone();
        let thread = std::thread::Builder::new()
            .name("cabby-sqlite".into())
            .spawn(move || {
                match catch_unwind(AssertUnwindSafe(|| persister.run())) {
                    Ok(clean) => {
                        let _ = done.send(clean);
                    }
                    Err(panic) => {
                        let why = panic
                            .downcast_ref::<&str>()
                            .map(|s| (*s).to_owned())
                            .or_else(|| panic.downcast_ref::<String>().cloned())
                            .unwrap_or_else(|| "unknown panic".to_owned());
                        log_error!(log(), "the SQLite writer panicked; nothing more is written to the database",
                            "path" => path, "error" => why);
                        queue.abandon(|kind| observer.dropped(kind));
                        observer.queue_size(0);
                        let until_ms = units::session_horizon(units::now_millis(clock.as_ref()), sessions_ttl);
                        record_writer_panic(&side, &file, until_ms);
                    }
                }
                // Released last: after a panic (the persister's copy went as
                // it unwound), once the record above is written.
                drop(file_lock);
            })
            .map_err(|e| BrokerError { message: format!("failed to start the SQLite writer: {e}") })?;
        *writer = Writer::Running { done: finished, thread };
        Ok(())
    }

    fn shutdown(&self) -> Result<(), BrokerError> {
        Broker::shutdown_within(self, SHUTDOWN_BUDGET)
    }

    fn shutdown_within(&self, remaining: Duration) -> Result<(), BrokerError> {
        SqliteBroker::shutdown_within(self, remaining);
        Ok(())
    }

    fn announce(&self) -> String {
        let c = &self.config;
        format!(
            "Using SQLite broker: {} (epoch: {}, history limit: {}, history ttl: {}s, sessions ttl: {}s, presence ttl: {}s)",
            self.path.display(),
            self.memory.epoch(),
            c.history_limit,
            c.history_ttl,
            c.sessions_ttl,
            c.presence_ttl,
        )
    }

    fn handle_broadcast(&self, msg: &StreamMessage) -> Result<(), BrokerError> {
        if let Some(recorded) = self.memory.handle_broadcast_recorded(msg)? {
            self.enqueue(WriteOp::History {
                stream: msg.stream.clone(),
                offset: recorded.offset,
                ts_secs: recorded.timestamp,
                data: msg.data.clone(),
            });
        }
        Ok(())
    }

    fn handle_command(&self, msg: &RemoteCommandMessage) -> Result<(), BrokerError> {
        self.memory.handle_command(msg)
    }

    fn subscribe(&self, stream: &str) -> String {
        self.memory.subscribe(stream)
    }

    fn unsubscribe(&self, stream: &str) -> String {
        self.memory.unsubscribe(stream)
    }

    fn history_from(&self, stream: &str, epoch: &str, offset: u64) -> Result<Vec<StreamMessage>, BrokerError> {
        self.memory.history_from(stream, epoch, offset)
    }

    fn history_since(&self, stream: &str, ts: i64) -> Result<Option<Vec<StreamMessage>>, BrokerError> {
        self.memory.history_since(stream, ts)
    }

    fn commit_session(&self, sid: &str, session: &dyn Cacheable) -> Result<(), BrokerError> {
        let data = session.to_cache_entry()?;
        let _order = lock(&self.session_writes);
        let expires_at_ms = self.memory.commit_session_data(sid, data.clone())?;
        self.enqueue(WriteOp::SessionCommit { sid: sid.to_owned(), data, expires_at_ms });
        Ok(())
    }

    fn restore_session(&self, sid: &str) -> Result<Option<Vec<u8>>, BrokerError> {
        self.memory.restore_session(sid)
    }

    fn take_session(&self, sid: &str, take: &mut dyn FnMut(&[u8]) -> bool) -> Result<Option<Vec<u8>>, BrokerError> {
        let _order = lock(&self.session_writes);
        let taken = self.memory.take_session(sid, take)?;
        if taken.is_some() {
            self.enqueue(WriteOp::SessionDelete { sid: sid.to_owned() });
            // A concurrent shutdown may already have taken the final batch
            // and marked it clean. Never acknowledge a take past that point.
            if self.queue.closed().is_some() {
                return Err(BrokerError { message: shut_down().to_string() });
            }
        }
        Ok(taken)
    }

    fn touch_session(&self, sid: &str) -> Result<(), BrokerError> {
        let _order = lock(&self.session_writes);
        if let Some(expires_at_ms) = self.memory.touch_session_deadline(sid)? {
            self.enqueue(WriteOp::SessionTouch { sid: sid.to_owned(), expires_at_ms });
        }
        Ok(())
    }

    /// In one step: each lock on the way (the order of session changes, the
    /// memory broker's sessions, the write queue) is taken once.
    fn touch_sessions(&self, sids: &[String]) -> Result<Vec<String>, TouchFailures> {
        let _order = lock(&self.session_writes);
        let touched = self.memory.touch_session_deadlines(sids);
        let ops: Vec<_> = (sids.iter().zip(&touched))
            .filter_map(|(sid, touched)| {
                let expires_at_ms = touched.as_ref().ok().copied().flatten()?;
                Some(WriteOp::SessionTouch { sid: sid.clone(), expires_at_ms })
            })
            .collect();
        self.queue.push_all(ops, |kind| self.observer.dropped(kind));
        TouchFailures::of(sids, touched.into_iter().map(|touched| touched.map(drop)))
    }

    fn delete_session(&self, sid: &str) -> Result<(), BrokerError> {
        let _order = lock(&self.session_writes);
        self.memory.delete_session(sid)?;
        self.enqueue(WriteOp::SessionDelete { sid: sid.to_owned() });
        Ok(())
    }

    /// Written to the file, and synced, before it returns
    /// ([`store::record_revocation`]).
    fn record_revocation(&self, identifiers: &str, at: i64) -> Result<(), BrokerError> {
        self.write_revocation(revocation_key(identifiers), at)
            .map_err(|e| BrokerError { message: format!("failed to keep a remote disconnect in SQLite, cause: {e}") })
    }

    /// Read from memory ([`SqliteBroker::kept_revocations`]), beside other
    /// reads; alone only to sweep it, when that is due.
    fn revoked_at(&self, identifiers: &str) -> Result<Option<i64>, BrokerError> {
        let now_ms = units::now_millis(self.clock.as_ref());
        match read(&self.kept_revocations).as_ref() {
            // Without any, the identifiers need no hashing.
            Some(kept) if kept.by_key.is_empty() => return Ok(None),
            Some(kept) if !kept.sweep_due(now_ms) => return Ok(kept.get(&revocation_key(identifiers), now_ms)),
            _ => {}
        }
        match write(&self.kept_revocations).as_mut() {
            Some(kept) => {
                kept.sweep_if_due(now_ms);
                Ok(kept.get(&revocation_key(identifiers), now_ms))
            }
            None => Err(BrokerError {
                message: format!("failed to read remote disconnects from SQLite, cause: {}", shut_down()),
            }),
        }
    }

    /// Presence lives in memory only: every connection drops on restart.
    fn supports_presence(&self) -> bool {
        self.memory.supports_presence()
    }

    fn presence_add(
        &self,
        stream: &str,
        sid: &str,
        pid: &str,
        info: Value,
    ) -> Result<Option<PresenceEvent>, BrokerError> {
        self.memory.presence_add(stream, sid, pid, info)
    }

    fn presence_remove(&self, stream: &str, sid: &str) -> Result<Option<PresenceEvent>, BrokerError> {
        self.memory.presence_remove(stream, sid)
    }

    fn presence_replace(
        &self,
        stream: &str,
        sid: &str,
        pid: &str,
        info: Value,
    ) -> Result<Option<PresenceEvent>, BrokerError> {
        self.memory.presence_replace(stream, sid, pid, info)
    }

    fn presence_info(&self, stream: &str, opts: Option<&PresenceInfoOptions>) -> Result<PresenceInfo, BrokerError> {
        self.memory.presence_info(stream, opts)
    }

    fn touch_presence(&self, sid: &str) -> Result<(), BrokerError> {
        self.memory.touch_presence(sid)
    }

    fn peak(&self, stream: &str) -> Result<Option<StreamMessage>, BrokerError> {
        self.memory.peak(stream)
    }

    fn latest_message(&self, stream: &str) -> Result<Option<StreamMessage>, BrokerError> {
        self.memory.latest_message(stream)
    }

    fn stream_incarnation(&self, stream: &str) -> Result<Option<i128>, BrokerError> {
        self.memory.stream_incarnation(stream)
    }
}

/// Helpers shared by the module's tests.
#[cfg(test)]
pub(crate) mod testing {
    use std::path::{Path, PathBuf};
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use super::SqliteObserver;
    use super::queue::{OpKind, WriteOp};
    use crate::broker::lock;
    use crate::broker::test_clock::T0;

    /// A history op at the test clock's start.
    pub(crate) fn history(stream: &str, offset: u64) -> WriteOp {
        history_at(stream, offset, T0)
    }

    pub(crate) fn history_at(stream: &str, offset: u64, ts_secs: i64) -> WriteOp {
        WriteOp::History { stream: stream.into(), offset, ts_secs, data: format!("m{offset}") }
    }

    /// A session commit whose data is the session ID's bytes.
    pub(crate) fn commit(sid: &str, expires_at_ms: i64) -> WriteOp {
        WriteOp::SessionCommit { sid: sid.into(), data: sid.as_bytes().to_vec(), expires_at_ms }
    }

    pub(crate) fn touch(sid: &str, expires_at_ms: i64) -> WriteOp {
        WriteOp::SessionTouch { sid: sid.into(), expires_at_ms }
    }

    /// A fresh directory under the system temp dir, removed on drop.
    pub(crate) struct TempDir(PathBuf);

    impl TempDir {
        pub(crate) fn new() -> Self {
            static SEQ: AtomicUsize = AtomicUsize::new(0);
            let dir = std::env::temp_dir().join(format!(
                "cabby-sqlite-test-{}-{}",
                std::process::id(),
                SEQ.fetch_add(1, Ordering::SeqCst)
            ));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).expect("creating a temp dir");
            Self(dir)
        }

        pub(crate) fn path(&self) -> &Path {
            &self.0
        }

        /// A file directly in the directory.
        pub(crate) fn file(&self, name: &str) -> PathBuf {
            self.0.join(name)
        }

        /// A database path whose parent directory does not exist yet.
        pub(crate) fn db(&self) -> PathBuf {
            self.0.join("data").join("cabby.db")
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// Records what the broker reports.
    #[derive(Default)]
    pub(crate) struct Recording {
        queue_sizes: Mutex<Vec<usize>>,
        batches: Mutex<u64>,
        failures: Mutex<u64>,
        dropped: Mutex<Vec<OpKind>>,
    }

    impl Recording {
        pub(crate) fn queue_sizes(&self) -> Vec<usize> {
            lock(&self.queue_sizes).clone()
        }

        pub(crate) fn batches(&self) -> u64 {
            *lock(&self.batches)
        }

        pub(crate) fn failures(&self) -> u64 {
            *lock(&self.failures)
        }

        pub(crate) fn dropped(&self) -> Vec<OpKind> {
            lock(&self.dropped).clone()
        }
    }

    impl SqliteObserver for Recording {
        fn queue_size(&self, ops: usize) {
            lock(&self.queue_sizes).push(ops);
        }

        fn batch_written(&self, _took: Duration) {
            *lock(&self.batches) += 1;
        }

        fn write_failed(&self) {
            *lock(&self.failures) += 1;
        }

        fn dropped(&self, kind: OpKind) {
            lock(&self.dropped).push(kind);
        }
    }

    /// Session state for `commit_session`.
    pub(crate) struct Bytes(pub(crate) Vec<u8>);

    impl crate::broker::Cacheable for Bytes {
        fn to_cache_entry(&self) -> Result<Vec<u8>, crate::broker::BrokerError> {
            Ok(self.0.clone())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::persister::PanicAt;
    use super::testing::{Bytes, Recording, TempDir};
    use super::*;
    use crate::broker::test_clock::{T0, TestClock};
    use crate::common::StreamMessageMetadata;

    fn msg(stream: &str, data: &str, transient: bool) -> StreamMessage {
        StreamMessage {
            stream: stream.into(),
            data: data.into(),
            meta: transient.then(|| StreamMessageMetadata { transient: true, ..Default::default() }),
            ..Default::default()
        }
    }

    fn open(dir: &TempDir, clock: &Arc<TestClock>) -> SqliteBroker {
        open_with(dir, clock, &Config::new())
    }

    fn open_with(dir: &TempDir, clock: &Arc<TestClock>, config: &Config) -> SqliteBroker {
        let options = SqliteOptions::new(dir.db());
        SqliteBroker::open(None, None, config, &options, clock.clone(), Arc::new(NoopObserver)).unwrap()
    }

    fn history(broker: &SqliteBroker, stream: &str) -> Vec<(u64, String)> {
        broker.history_since(stream, 0).unwrap().unwrap_or_default().into_iter().map(|m| (m.offset, m.data)).collect()
    }

    /// D-252: the latest message is there after a restart, for as long as the
    /// TTL allows, also before the expiry pass removes it.
    #[test]
    fn deviation_d252_latest_message_survives_a_restart_until_it_expires() {
        let dir = TempDir::new();
        let clock = TestClock::new();
        let broker = open(&dir, &clock);
        broker.start().unwrap();
        assert_eq!(None, broker.latest_message("s").unwrap());
        for data in ["a", "b"] {
            broker.handle_broadcast(&msg("s", data, false)).unwrap();
        }
        broker.handle_broadcast(&msg("s", "whisper", true)).unwrap();
        let expected = StreamMessage { offset: 2, epoch: broker.epoch(), ..msg("s", "b", false) };
        assert_eq!(Some(&expected), broker.latest_message("s").unwrap().as_ref());
        assert!(broker.shutdown_within(SHUTDOWN_BUDGET));
        drop(broker);

        let broker = open(&dir, &clock);
        assert_eq!(Some(expected), broker.latest_message("s").unwrap());
        clock.advance(Duration::from_secs(Config::new().history_ttl.unsigned_abs() + 1));
        assert_eq!(None, broker.latest_message("s").unwrap());
    }

    /// D-252: a restored stream keeps the deadline it was written with. Past
    /// it the last message is gone, though the entry is within a longer
    /// `history_ttl` and no expiry pass has run.
    #[test]
    fn deviation_d252_a_restored_stream_past_its_deadline_has_no_latest_message() {
        let dir = TempDir::new();
        let clock = TestClock::new();
        let with_ttl = |history_ttl| {
            let config = Config { history_ttl, ..Config::new() };
            open_with(&dir, &clock, &config)
        };
        let broker = with_ttl(1);
        broker.start().unwrap();
        broker.handle_broadcast(&msg("s", "a", false)).unwrap();
        assert!(broker.shutdown_within(SHUTDOWN_BUDGET));
        drop(broker);

        let broker = with_ttl(300);
        clock.advance(Duration::from_secs(10));
        assert_eq!(Some("a"), broker.latest_message("s").unwrap().as_ref().map(|m| m.data.as_str()), "at the deadline");
        clock.advance(Duration::from_secs(1));
        assert_eq!(None, broker.latest_message("s").unwrap());
    }

    const AT: i64 = T0 * 1_000_000;

    /// Pins D-084: a remote disconnect keeps the later time of those written
    /// (a server that writes an earlier one later leaves the later one).
    #[test]
    fn deviation_d084_a_revocation_keeps_the_later_time() {
        let dir = TempDir::new();
        let broker = open(&dir, &TestClock::new());
        assert_eq!(None, broker.revoked_at("x").unwrap());

        broker.record_revocation("x", AT + 5).unwrap();
        broker.record_revocation("x", AT).unwrap();
        assert_eq!(Some(AT + 5), broker.revoked_at("x").unwrap(), "the later time stays");
        broker.record_revocation("x", AT + 9).unwrap();
        assert_eq!(Some(AT + 9), broker.revoked_at("x").unwrap());
        assert_eq!(None, broker.revoked_at("y").unwrap(), "other identifiers");
    }

    /// The revocation rows of the file at `dir`, read on a connection of
    /// their own: key, time and expiry.
    fn revocation_rows(dir: &TempDir) -> Vec<(String, i64, i64)> {
        store::load_revocations(&rusqlite::Connection::open(dir.db()).unwrap(), 0).unwrap()
    }

    /// Pins D-084: a revocation is on disk once written, without the write
    /// queue (the persister is not even running): another connection reads
    /// it before the broker goes, and a server that stops without a shutdown
    /// (a crash) keeps it for the next start.
    #[test]
    fn deviation_d084_a_revocation_is_on_disk_when_the_write_returns() {
        let dir = TempDir::new();
        let clock = TestClock::new();
        let broker = open(&dir, &clock);
        broker.record_revocation("x", AT).unwrap();
        let expires_ms = units::now_millis(clock.as_ref()) + super::super::revocation_ttl_ms(&Config::new());
        assert_eq!(vec![(revocation_key("x"), AT, expires_ms)], revocation_rows(&dir));
        drop(broker);

        assert_eq!(Some(AT), open(&dir, &clock).revoked_at("x").unwrap());
    }

    /// Pins D-084: a revocation lasts the sessions TTL and 30 s from its
    /// latest write; an expired one is replaced by the next write, whatever
    /// its time, and the sweep removes it.
    #[test]
    fn deviation_d084_a_revocation_expires_after_the_sessions_ttl_and_a_margin() {
        let dir = TempDir::new();
        let clock = TestClock::new();
        let broker = open(&dir, &clock);
        let ttl = super::super::revocation_ttl(&Config::new());
        broker.record_revocation("x", AT + 5).unwrap();

        clock.advance(ttl - Duration::from_millis(1));
        assert_eq!(Some(AT + 5), broker.revoked_at("x").unwrap());
        clock.advance(Duration::from_millis(1));
        assert_eq!(None, broker.revoked_at("x").unwrap(), "expired");

        broker.record_revocation("x", AT).unwrap();
        assert_eq!(Some(AT), broker.revoked_at("x").unwrap(), "an expired one is replaced");

        clock.advance(ttl + Duration::from_millis(1));
        let conn = rusqlite::Connection::open(dir.db()).unwrap();
        conn.execute(store::PRUNE_REVOCATIONS, [units::now_millis(clock.as_ref())]).unwrap();
        assert!(revocation_rows(&dir).is_empty(), "swept");
    }

    /// The copy restores read sweeps expired revocations once their number
    /// has doubled since its last sweep, and keeps the live ones.
    #[test]
    fn kept_revocations_sweep_expired_ones_as_they_grow() {
        let mut kept = KeptRevocations::new(vec![("live".to_owned(), 1, 1_000)], 0);
        let floor = KeptRevocations::SWEEP_FLOOR;
        for i in 1..2 * floor {
            kept.set(format!("old-{i}"), 1, 10, 5);
        }
        assert_eq!(2 * floor, kept.by_key.len(), "not swept yet");
        assert_eq!(None, kept.get("old-1", 10), "expired");
        kept.set("late".to_owned(), 2, 1_000, 20);
        assert_eq!(2, kept.by_key.len(), "swept: {:?}", kept.by_key.keys().collect::<Vec<_>>());
        assert_eq!((Some(1), Some(2)), (kept.get("live", 20), kept.get("late", 20)));
    }

    /// The copy restores read also sweeps expired revocations a minute after
    /// its last sweep, on a write or a read, without waiting for their number
    /// to double, and gives back the memory they held: a burst of remote
    /// disconnects does not stay in memory once it has expired.
    #[test]
    fn kept_revocations_sweep_expired_ones_a_minute_after_the_last_sweep() {
        let burst = 4 * KeptRevocations::SWEEP_FLOOR;
        let mut kept = KeptRevocations::new((0..burst).map(|i| (format!("burst-{i}"), 1, 10)).collect(), 0);
        kept.set("live".to_owned(), 1, 120_000, 20);
        let capacity = kept.by_key.capacity();
        assert_eq!(burst + 1, kept.by_key.len(), "live when written");

        kept.sweep_if_due(59_999);
        assert_eq!(burst + 1, kept.by_key.len(), "not a minute yet");
        assert_eq!(0, kept.swept_at_ms);
        kept.sweep_if_due(60_000);
        assert_eq!(vec![&"live".to_owned()], kept.by_key.keys().collect::<Vec<_>>(), "swept");
        assert!(kept.by_key.capacity() < capacity / 4, "{} of {capacity}", kept.by_key.capacity());
        assert_eq!(Some(1), kept.get("live", 60_000));
    }

    /// Before any has expired, a due sweep does nothing (it would visit
    /// every entry and keep them all).
    #[test]
    fn kept_revocations_are_not_swept_before_one_expires() {
        let mut kept = KeptRevocations::new(Vec::new(), 0);
        for i in 0..4 * KeptRevocations::SWEEP_FLOOR {
            kept.set(format!("k-{i}"), 1, 120_000 + i64::try_from(i).unwrap(), 1_000);
        }
        assert_eq!(0, kept.swept_at_ms, "grown, but none expired");
        kept.sweep_if_due(119_999);
        assert_eq!(0, kept.swept_at_ms, "a minute later, none expired");
        kept.sweep_if_due(120_000);
        assert_eq!((120_000, 4 * KeptRevocations::SWEEP_FLOOR - 1), (kept.swept_at_ms, kept.by_key.len()));
        assert_eq!(120_001, kept.earliest_expiry_ms);
    }

    /// With the clock set back, the next sweep is due a minute after the
    /// time it was set to.
    #[test]
    fn kept_revocations_sweep_a_minute_after_a_clock_set_back() {
        let burst = 4 * KeptRevocations::SWEEP_FLOOR;
        let mut kept = KeptRevocations::new((0..burst).map(|i| (format!("b-{i}"), 1, 10)).collect(), 3_600_000);
        kept.sweep_if_due(20);
        assert_eq!(burst, kept.by_key.len(), "not a minute yet");
        kept.sweep_if_due(60_020);
        assert!(kept.by_key.is_empty());
    }

    /// A read of the remote disconnects sweeps the expired ones too, a
    /// minute after the last sweep.
    #[test]
    fn a_restore_sweeps_expired_remote_disconnects_a_minute_after_the_last_sweep() {
        let dir = TempDir::new();
        let clock = TestClock::new();
        let broker = open(&dir, &clock);
        let now_ms = units::now_millis(clock.as_ref());
        // As loaded at open.
        let burst = (0..2 * KeptRevocations::SWEEP_FLOOR).map(|i| (format!("burst-{i}"), 1, now_ms + 10)).collect();
        *write(&broker.kept_revocations) = Some(KeptRevocations::new(burst, now_ms));
        broker.record_revocation("live", AT).unwrap();
        let kept = || read(&broker.kept_revocations).as_ref().unwrap().by_key.len();
        assert_eq!(2 * KeptRevocations::SWEEP_FLOOR + 1, kept());

        clock.advance(Duration::from_millis(59_999));
        assert_eq!(Some(AT), broker.revoked_at("live").unwrap());
        assert_eq!(2 * KeptRevocations::SWEEP_FLOOR + 1, kept(), "not a minute yet");
        clock.advance(Duration::from_millis(1));
        assert_eq!(Some(AT), broker.revoked_at("live").unwrap());
        assert_eq!(1, kept(), "swept");
    }

    /// Pins D-084: a write the file does not commit is an error, and
    /// restores do not see it.
    #[test]
    fn deviation_d084_a_revocation_that_fails_to_commit_is_not_kept_in_memory() {
        let dir = TempDir::new();
        let broker = open(&dir, &TestClock::new());
        let (side, _reader) = store::uncommittable_side(&dir.file("journal.db"));
        *lock(&broker.revocations) = Some(side);
        assert!(broker.record_revocation("x", AT).is_err());
        assert_eq!(None, broker.revoked_at("x").unwrap());
    }

    /// Pins D-084: a remote disconnect whose time on disk is not one
    /// refuses every restore of its identifiers after a restart.
    #[test]
    fn deviation_d084_a_revocation_that_is_not_a_time_refuses_the_restore() {
        let dir = TempDir::new();
        let clock = TestClock::new();
        drop(open(&dir, &clock));
        rusqlite::Connection::open(dir.db())
            .unwrap()
            .execute(
                "INSERT INTO revocations VALUES (?1, 'not a time', ?2)",
                rusqlite::params![revocation_key("x"), i64::MAX],
            )
            .unwrap();
        assert_eq!(Some(i64::MAX), open(&dir, &clock).revoked_at("x").unwrap());
    }

    /// A broker that has stopped answers revocation calls with an error
    /// (its file is closed): a restore is then refused.
    #[test]
    fn revocations_fail_once_the_broker_has_stopped() {
        let dir = TempDir::new();
        let broker = open(&dir, &TestClock::new());
        broker.start().unwrap();
        broker.shutdown().unwrap();
        assert!(broker.revoked_at("x").is_err());
        assert!(broker.record_revocation("x", AT).is_err());
    }

    #[test]
    fn a_graceful_restart_restores_history_offsets_sessions_and_the_epoch() {
        let dir = TempDir::new();
        let clock = TestClock::new();
        let broker = open(&dir, &clock);
        broker.start().unwrap();
        let epoch = broker.epoch();
        for data in ["a", "b", "c"] {
            broker.handle_broadcast(&msg("s", data, false)).unwrap();
        }
        broker.handle_broadcast(&msg("s", "transient", true)).unwrap();
        broker.commit_session("sid", &Bytes(b"state".to_vec())).unwrap();
        assert!(broker.shutdown_within(Duration::from_secs(5)), "marked clean");
        assert!(!files::sibling(&dir.db(), "-wal").exists(), "no WAL left after a graceful shutdown");
        drop(broker);

        let broker = open(&dir, &clock);
        assert_eq!(epoch, broker.epoch());
        assert_eq!(Previous::Clean, broker.report().previous);
        let expected: Vec<(u64, String)> = vec![(1, "a".into()), (2, "b".into()), (3, "c".into())];
        assert_eq!(expected, history(&broker, "s"), "transient broadcasts are not persisted");
        assert_eq!(2, broker.history_from("s", &epoch, 1).unwrap().len(), "resumable by offset");
        assert_eq!(Some(b"state".to_vec()), broker.restore_session("sid").unwrap());
        broker.start().unwrap();
        broker.handle_broadcast(&msg("s", "d", false)).unwrap();
        assert_eq!(Some(4), broker.peak("s").unwrap().map(|m| m.offset));
        assert!(broker.shutdown_within(Duration::from_secs(5)));
    }

    /// Session changes reach the file in the order they changed memory: a
    /// delete made while a commit of the same session is on its way to the
    /// write queue is written after the commit, so a restart does not bring
    /// the deleted session back.
    #[test]
    fn session_changes_reach_the_file_in_the_order_memory_had_them() {
        use std::sync::Barrier;
        use std::sync::atomic::{AtomicBool, Ordering};

        let dir = TempDir::new();
        let clock = TestClock::new();
        let broker = open(&dir, &clock);
        broker.start().unwrap();
        // The commit's write waits on its way to the queue until released.
        let (held, release) = (Arc::new(Barrier::new(2)), Arc::new(Barrier::new(2)));
        let (h, r, first) = (held.clone(), release.clone(), AtomicBool::new(true));
        let hook = move |op: &WriteOp| {
            if matches!(op, WriteOp::SessionCommit { .. }) && first.swap(false, Ordering::SeqCst) {
                h.wait();
                r.wait();
            }
        };
        assert!(broker.queue.before_push.set(Box::new(hook)).is_ok());

        std::thread::scope(|t| {
            let commit = t.spawn(|| broker.commit_session("sid", &Bytes(b"state".to_vec())).unwrap());
            held.wait();
            let delete = t.spawn(|| broker.delete_session("sid").unwrap());
            // The delete goes as far as it can meanwhile.
            std::thread::sleep(Duration::from_millis(100));
            release.wait();
            commit.join().unwrap();
            delete.join().unwrap();
        });
        assert_eq!(None, broker.restore_session("sid").unwrap());
        assert!(broker.shutdown_within(Duration::from_secs(5)));
        drop(broker);

        let broker = open(&dir, &clock);
        assert_eq!(None, broker.restore_session("sid").unwrap(), "the deleted session is back");
    }

    #[test]
    fn a_session_touch_reaches_the_file_with_its_new_expiry() {
        let dir = TempDir::new();
        let clock = TestClock::new();
        let broker = open(&dir, &clock);
        broker.start().unwrap();
        broker.commit_session("sid", &Bytes(b"state".to_vec())).unwrap();
        clock.advance(Duration::from_secs(5));
        broker.touch_session("sid").unwrap();
        broker.touch_session("unknown").unwrap();
        assert!(broker.shutdown_within(Duration::from_secs(5)));
        drop(broker);

        let conn = store::open(&dir.db()).unwrap();
        let expiry: i64 =
            conn.query_row("SELECT expires_at_ms FROM sessions WHERE sid = 'sid'", [], |r| r.get(0)).unwrap();
        assert_eq!((T0 + 5) * 1000 + 300_000, expiry);
        let rows: i64 = conn.query_row("SELECT count(*) FROM sessions", [], |r| r.get(0)).unwrap();
        assert_eq!(1, rows, "a touch for an unknown session writes nothing");
    }

    /// A batch of touches is one push to the write queue, and answers as the
    /// touches one by one: the moved sessions, nothing for an unknown one.
    #[test]
    fn a_batch_of_touches_is_queued_in_one_step() {
        let dir = TempDir::new();
        let clock = TestClock::new();
        let broker = open(&dir, &clock);
        let sids: Vec<String> = (0..512).map(|i| format!("sid-{i}")).collect();
        for sid in &sids {
            broker.commit_session(sid, &Bytes(b"state".to_vec())).unwrap();
        }
        assert!(broker.take_session("sid-7", &mut |_| true).unwrap().is_some());
        broker.queue.take_all();
        let pushes = broker.queue.pushes();

        clock.advance(Duration::from_secs(5));
        let batch: Vec<String> = std::iter::once("unknown".to_owned()).chain(sids.iter().cloned()).collect();
        assert_eq!(Ok(vec!["sid-7".to_owned()]), broker.touch_sessions(&batch));

        assert_eq!(1, broker.queue.pushes() - pushes);
        let expires_at_ms = (T0 + 5) * 1000 + 300_000;
        let live = sids.iter().filter(|sid| *sid != "sid-7");
        let expected: Vec<_> = live.map(|sid| WriteOp::SessionTouch { sid: sid.clone(), expires_at_ms }).collect();
        assert_eq!(expected, broker.queue.take_all());
        clock.advance(Duration::from_secs(299));
        broker.memory.expire();
        assert!(broker.restore_session("sid-0").unwrap().is_some(), "touched in memory too");
    }

    /// Restores read the remote disconnects beside each other.
    #[test]
    fn reads_of_remote_disconnects_do_not_wait_for_each_other() {
        let dir = TempDir::new();
        let broker = open(&dir, &TestClock::new());
        broker.record_revocation("x", AT).unwrap();
        let (tx, answer) = mpsc::channel();
        std::thread::scope(|t| {
            let reading = read(&broker.kept_revocations);
            t.spawn(|| tx.send(broker.revoked_at("x")));
            let answer = answer.recv_timeout(Duration::from_secs(5));
            drop(reading);
            assert_eq!(Ok(Ok(Some(AT))), answer);
        });
    }

    #[test]
    fn a_deleted_session_is_gone_at_once_and_after_a_restart() {
        let dir = TempDir::new();
        let clock = TestClock::new();
        let broker = open(&dir, &clock);
        broker.start().unwrap();
        broker.commit_session("gone", &Bytes(b"state".to_vec())).unwrap();
        broker.commit_session("kept", &Bytes(b"kept".to_vec())).unwrap();
        broker.delete_session("gone").unwrap();
        broker.delete_session("unknown").unwrap();
        assert_eq!(None, broker.restore_session("gone").unwrap());
        assert!(broker.shutdown_within(Duration::from_secs(5)));
        drop(broker);

        let broker = open(&dir, &clock);
        assert_eq!(None, broker.restore_session("gone").unwrap());
        assert_eq!(Some(b"kept".to_vec()), broker.restore_session("kept").unwrap());
        assert!(broker.shutdown_within(Duration::from_secs(5)));
    }

    /// A take for a restore removes the session at once and after a restart;
    /// one the caller refuses stays.
    #[test]
    fn a_taken_session_is_gone_at_once_and_after_a_restart() {
        let dir = TempDir::new();
        let clock = TestClock::new();
        let broker = open(&dir, &clock);
        broker.start().unwrap();
        broker.commit_session("taken", &Bytes(b"state".to_vec())).unwrap();
        broker.commit_session("refused", &Bytes(b"kept".to_vec())).unwrap();
        assert_eq!(Some(b"state".to_vec()), broker.take_session("taken", &mut |_| true).unwrap());
        assert_eq!(None, broker.take_session("refused", &mut |_| false).unwrap());
        assert_eq!(None, broker.restore_session("taken").unwrap());
        assert_eq!(None, broker.take_session("taken", &mut |_| true).unwrap(), "taken once");
        assert!(broker.shutdown_within(Duration::from_secs(5)));
        drop(broker);

        let broker = open(&dir, &clock);
        assert_eq!(None, broker.restore_session("taken").unwrap());
        assert_eq!(Some(b"kept".to_vec()), broker.restore_session("refused").unwrap());
        assert!(broker.shutdown_within(Duration::from_secs(5)));
    }

    #[test]
    fn a_taken_session_cannot_be_replayed_after_a_crash_before_the_delete_flushes() {
        let (dir, clock) = (TempDir::new(), TestClock::new());
        with_kept_session(&dir, &clock);
        let broker = open(&dir, &clock);
        // Leave the writer unstarted so the delete cannot reach the file.
        let mut accept = |data: &[u8]| data == b"kept";
        assert_eq!(Some(b"kept".to_vec()), broker.take_session("kept", &mut accept).unwrap());
        drop(broker);

        let broker = open(&dir, &clock);
        assert_eq!(Previous::Unclean, broker.report().previous);
        assert_eq!(None, broker.take_session("kept", &mut accept).unwrap());
        assert!(broker.shutdown_within(Duration::from_secs(5)));
        drop(broker);

        // A later clean restart must not bring the old row back either.
        assert_eq!(None, open(&dir, &clock).take_session("kept", &mut accept).unwrap());
    }

    #[test]
    fn a_take_after_the_final_flush_cannot_report_success() {
        let (dir, clock) = (TempDir::new(), TestClock::new());
        let broker = open(&dir, &clock);
        broker.commit_session("sid", &Bytes(b"state".to_vec())).unwrap();
        assert!(broker.shutdown_within(Duration::from_secs(5)));
        assert!(broker.take_session("sid", &mut |_| true).is_err());
    }

    #[test]
    fn dropping_the_broker_without_shutdown_rotates_the_epoch() {
        let dir = TempDir::new();
        let clock = TestClock::new();
        let broker = open(&dir, &clock);
        broker.start().unwrap();
        let epoch = broker.epoch();
        drop(broker);

        // Waits (up to LOCK_TIMEOUT) for the old writer to release the lock.
        let broker = open(&dir, &clock);
        assert_ne!(epoch, broker.epoch());
        assert_eq!(Previous::Unclean, broker.report().previous);
    }

    #[test]
    fn a_shutdown_without_start_still_writes_and_marks_it_clean() {
        let dir = TempDir::new();
        let clock = TestClock::new();
        let broker = open(&dir, &clock);
        broker.handle_broadcast(&msg("s", "a", false)).unwrap();

        assert!(broker.shutdown_within(Duration::from_secs(5)));
        assert!(!broker.shutdown_within(Duration::from_secs(5)), "a second shutdown does nothing");
        drop(broker);

        let broker = open(&dir, &clock);
        assert_eq!(Previous::Clean, broker.report().previous);
        assert_eq!(vec![(1, "a".to_owned())], history(&broker, "s"));
    }

    #[test]
    fn queue_overflow_is_reported_to_the_observer() {
        let dir = TempDir::new();
        let observer = Arc::new(Recording::default());
        let mut options = SqliteOptions::new(dir.db());
        options.queue_capacity = 2;
        let broker =
            SqliteBroker::open(None, None, &Config::new(), &options, TestClock::new(), observer.clone()).unwrap();

        // Not started: nothing drains the queue.
        broker.commit_session("a", &Bytes(b"a".to_vec())).unwrap();
        broker.handle_broadcast(&msg("s", "x", false)).unwrap();
        broker.handle_broadcast(&msg("s", "y", false)).unwrap();
        broker.touch_session("a").unwrap();

        assert_eq!(vec![OpKind::History, OpKind::History], observer.dropped());
        assert_eq!(2, broker.history_since("s", 0).unwrap().unwrap_or_default().len(), "live history is unaffected");
    }

    /// Pins D-224: a session deleted while the write queue is full of
    /// session commits is gone from the file too: the next start does not
    /// restore it.
    #[test]
    fn deviation_d224_a_session_deleted_on_a_full_queue_is_not_restored_after_a_restart() {
        let dir = TempDir::new();
        let clock = TestClock::new();
        let broker = open(&dir, &clock);
        broker.commit_session("a", &Bytes(b"a".to_vec())).unwrap();
        assert!(broker.shutdown_within(Duration::from_secs(5)));
        drop(broker);

        let mut options = SqliteOptions::new(dir.db());
        options.queue_capacity = 2;
        let observer = Arc::new(Recording::default());
        let broker = SqliteBroker::open(None, None, &Config::new(), &options, clock.clone(), observer.clone()).unwrap();
        assert!(broker.restore_session("a").unwrap().is_some(), "loaded");
        // Not started: nothing drains the queue.
        broker.delete_session("a").unwrap();
        for sid in ["b", "c", "d"] {
            broker.commit_session(sid, &Bytes(sid.as_bytes().to_vec())).unwrap();
        }
        assert_eq!(vec![OpKind::SessionCommit], observer.dropped(), "the commit of b");
        assert!(broker.shutdown_within(Duration::from_secs(5)));
        drop(broker);

        let broker = open(&dir, &clock);
        assert_eq!(None, broker.restore_session("a").unwrap(), "deleted");
        assert!(broker.restore_session("d").unwrap().is_some(), "the newest commit is kept");
        assert!(broker.shutdown_within(Duration::from_secs(5)));
    }

    /// Pins D-224: past their own bound (`queue_capacity` deletes), the
    /// oldest session delete is dropped and reported; the file then may
    /// hold a session the broker deleted, so the next start restores none.
    /// The start after that restores sessions again.
    #[test]
    fn deviation_d224_after_a_dropped_session_delete_the_next_start_restores_no_session() {
        let dir = TempDir::new();
        let clock = TestClock::new();
        let broker = open(&dir, &clock);
        for sid in ["a", "b", "c"] {
            broker.commit_session(sid, &Bytes(sid.as_bytes().to_vec())).unwrap();
        }
        assert!(broker.shutdown_within(Duration::from_secs(5)));
        drop(broker);

        let mut options = SqliteOptions::new(dir.db());
        options.queue_capacity = 2;
        let observer = Arc::new(Recording::default());
        let broker = SqliteBroker::open(None, None, &Config::new(), &options, clock.clone(), observer.clone()).unwrap();
        // Not started: nothing drains the queue.
        for sid in ["a", "b", "c"] {
            broker.delete_session(sid).unwrap();
        }
        assert_eq!(vec![OpKind::SessionCommit], observer.dropped(), "the delete of a");
        broker.commit_session("d", &Bytes(b"d".to_vec())).unwrap();
        assert!(broker.shutdown_within(Duration::from_secs(5)), "the epoch is kept");
        drop(broker);

        let broker = open(&dir, &clock);
        assert_eq!(Previous::Clean, broker.report().previous);
        assert_eq!(0, broker.report().sessions);
        for sid in ["a", "d"] {
            assert_eq!(None, broker.restore_session(sid).unwrap(), "{sid}");
        }
        broker.commit_session("e", &Bytes(b"e".to_vec())).unwrap();
        assert!(broker.shutdown_within(Duration::from_secs(5)));
        drop(broker);

        let broker = open(&dir, &clock);
        assert!(broker.restore_session("e").unwrap().is_some(), "restored again");
        assert!(broker.shutdown_within(Duration::from_secs(5)));
    }

    #[test]
    fn announce_names_the_file_and_the_settings() {
        let dir = TempDir::new();
        let broker = open(&dir, &TestClock::new());
        assert_eq!(
            format!(
                "Using SQLite broker: {} (epoch: {}, history limit: 100, history ttl: 300s, sessions ttl: 300s, presence ttl: 15s)",
                dir.db().display(),
                broker.epoch()
            ),
            broker.announce()
        );
        assert!(broker.supports_presence());
    }

    #[test]
    fn dropped_history_rotates_the_epoch_and_keeps_the_streams_offset() {
        let dir = TempDir::new();
        let clock = TestClock::new();
        let mut options = SqliteOptions::new(dir.db());
        options.queue_capacity = 2;
        let broker =
            SqliteBroker::open(None, None, &Config::new(), &options, clock.clone(), Arc::new(NoopObserver)).unwrap();
        let epoch = broker.epoch();
        // Not started, so the writer is stalled: loud's broadcasts push quiet's 1-3 out of the queue.
        for data in ["q1", "q2", "q3"] {
            broker.handle_broadcast(&msg("quiet", data, false)).unwrap();
        }
        for data in ["l1", "l2"] {
            broker.handle_broadcast(&msg("loud", data, false)).unwrap();
        }
        assert!(!broker.shutdown_within(Duration::from_secs(5)), "not marked clean after dropping history");
        drop(broker);

        let broker = open(&dir, &clock);
        assert_eq!(Previous::Unclean, broker.report().previous);
        assert_ne!(epoch, broker.epoch(), "clients that saw quiet 1-3 must resync");
        assert_eq!(Some(vec![]), broker.history_since("quiet", 0).unwrap(), "quiet loads empty at its offset");
        assert_eq!(vec![(1, "l1".to_owned()), (2, "l2".to_owned())], history(&broker, "loud"));
        broker.handle_broadcast(&msg("quiet", "q4", false)).unwrap();
        assert_eq!(Some(4), broker.peak("quiet").unwrap().map(|m| m.offset), "the dropped offsets are not reused");
        assert!(broker.shutdown_within(Duration::from_secs(5)));
    }

    #[test]
    fn a_writer_stuck_past_the_budget_times_out() {
        let dir = TempDir::new();
        let clock = TestClock::new();
        let broker = open(&dir, &clock);
        broker.start().unwrap();
        // Another connection holds SQLite's write lock: the writer's next batch
        // waits out its 5 s busy timeout, longer than the budget plus the grace.
        let blocker = rusqlite::Connection::open(dir.db()).unwrap();
        blocker.execute_batch("BEGIN EXCLUSIVE").unwrap();
        broker.handle_broadcast(&msg("s", "a", false)).unwrap();
        // Stop only once the writer has taken the op: it then writes it whether
        // or not the queue is closed. Closed first, the writer would skip to its
        // final flush, whose deadline has already passed (`Unclean`).
        let deadline = Instant::now() + Duration::from_secs(5);
        while broker.queue.len() > 0 {
            assert!(Instant::now() < deadline, "the writer takes the op");
            std::thread::sleep(Duration::from_millis(1));
        }

        let started = Instant::now();
        assert_eq!(Ending::TimedOut, broker.stop(Duration::ZERO));
        let waited = started.elapsed();
        assert!(waited >= FINISH_GRACE && waited < Duration::from_secs(4), "waited {waited:?}");
        blocker.execute_batch("ROLLBACK").unwrap();
        assert_eq!(Ending::AlreadyStopped, broker.stop(Duration::ZERO));
    }

    /// Writes session `kept` to the file at `dir` in a run that stops cleanly.
    fn with_kept_session(dir: &TempDir, clock: &Arc<TestClock>) {
        let broker = open(dir, clock);
        broker.commit_session("kept", &Bytes(b"kept".to_vec())).unwrap();
        assert!(broker.shutdown_within(Duration::from_secs(5)));
    }

    /// A broker on the file at `dir` whose writer panics `at` its first
    /// chance, with session `a` queued; `observer` counts its drops.
    fn panicking(dir: &TempDir, clock: &Arc<TestClock>, observer: Arc<Recording>, at: PanicAt) -> SqliteBroker {
        let broker =
            SqliteBroker::open(None, None, &Config::new(), &SqliteOptions::new(dir.db()), clock.clone(), observer)
                .unwrap();
        if let Writer::Ready(persister) = &mut *lock(&broker.writer) {
            persister.panic_at = Some(at);
        }
        broker.commit_session("a", &Bytes(b"a".to_vec())).unwrap();
        broker.start().unwrap();
        broker
    }

    /// Waits until the writer thread of `broker` has ended.
    fn wait_for_the_panic(broker: &SqliteBroker) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !matches!(&*lock(&broker.writer), Writer::Running { thread, .. } if thread.is_finished()) {
            assert!(Instant::now() < deadline, "the writer did not panic");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Pins D-224: once the writer has panicked, writes are dropped and
    /// counted, queued ones included, and the next start restores no
    /// session.
    #[test]
    fn a_writer_that_panicked_is_reported_as_such() {
        let (dir, clock) = (TempDir::new(), TestClock::new());
        with_kept_session(&dir, &clock);
        let observer = Arc::new(Recording::default());
        let broker = panicking(&dir, &clock, observer.clone(), PanicAt::Tick);
        wait_for_the_panic(&broker);

        // Nothing takes ops any more: they are dropped, queued or late.
        assert_eq!(0, broker.queue.len());
        broker.delete_session("a").unwrap();
        assert_eq!(0, broker.queue.len());
        assert_eq!(1, broker.queue.sessions_dropped());
        assert_eq!(vec![OpKind::SessionCommit, OpKind::SessionCommit], observer.dropped(), "the commit and the delete");

        assert_eq!(Ending::WriterDied, broker.stop(Duration::from_secs(5)));
        drop(broker);
        let broker = open(&dir, &clock);
        assert_eq!(Previous::Unclean, broker.report().previous);
        assert_eq!(None, broker.restore_session("kept").unwrap(), "the file may hold deleted sessions");
    }

    /// The batch the writer holds when it panics is counted as dropped, once,
    /// with the rest. Before, only the ops still queued were counted.
    #[test]
    fn a_batch_the_writer_holds_when_it_panics_is_counted_as_dropped() {
        let (dir, clock) = (TempDir::new(), TestClock::new());
        let observer = Arc::new(Recording::default());
        let broker = panicking(&dir, &clock, observer.clone(), PanicAt::Write);
        wait_for_the_panic(&broker);

        assert_eq!(vec![OpKind::SessionCommit], observer.dropped(), "the commit the writer held");
        broker.delete_session("a").unwrap();
        assert_eq!(vec![OpKind::SessionCommit, OpKind::SessionCommit], observer.dropped(), "and the late delete");
        assert_eq!(Ending::WriterDied, broker.stop(Duration::from_secs(5)));
    }

    /// Pins D-224: the writer's panic is recorded in the file at once: a
    /// server that then ends without stopping (killed, say) restores no
    /// session at its next start either. Until the broker stops, the file
    /// stays locked.
    #[test]
    fn a_writer_panic_is_recorded_before_the_broker_stops() {
        let (dir, clock) = (TempDir::new(), TestClock::new());
        with_kept_session(&dir, &clock);
        let broker = panicking(&dir, &clock, Arc::new(Recording::default()), PanicAt::Tick);
        wait_for_the_panic(&broker);
        assert!(
            matches!(files::acquire_lock(&dir.db(), Duration::from_millis(100)), Err(files::LockError::Held)),
            "the file stays locked"
        );

        drop(broker);
        assert_eq!(None, open(&dir, &clock).restore_session("kept").unwrap(), "the file may hold deleted sessions");
    }

    /// Pins D-224: a writer that panics in its final flush, which the stop
    /// started, is recorded too.
    #[test]
    fn a_writer_panic_in_the_final_flush_is_recorded() {
        let (dir, clock) = (TempDir::new(), TestClock::new());
        with_kept_session(&dir, &clock);
        let broker = panicking(&dir, &clock, Arc::new(Recording::default()), PanicAt::Finish);
        assert_eq!(Ending::WriterDied, broker.stop(Duration::from_secs(5)));
        drop(broker);
        assert_eq!(None, open(&dir, &clock).restore_session("kept").unwrap(), "the file may hold deleted sessions");
    }

    /// Pins D-224: a dropped session delete is recorded while the broker
    /// runs, also when nothing else is written (a queue without room).
    #[test]
    fn a_dropped_session_delete_is_recorded_while_the_broker_runs() {
        let (dir, clock) = (TempDir::new(), TestClock::new());
        let mut options = SqliteOptions::new(dir.db());
        options.queue_capacity = 0;
        let broker =
            SqliteBroker::open(None, None, &Config::new(), &options, clock.clone(), Arc::new(Recording::default()))
                .unwrap();
        broker.start().unwrap();
        broker.delete_session("a").unwrap();
        let reader = rusqlite::Connection::open(dir.db()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while store::meta_get(&reader, "sessions_dropped").unwrap().is_none() {
            assert!(Instant::now() < deadline, "not recorded");
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(broker.shutdown_within(Duration::from_secs(5)));
    }

    /// Pins D-224: session deletes the final flush could not write (no time
    /// left) are recorded as lost.
    #[test]
    fn session_deletes_the_final_flush_does_not_write_are_recorded() {
        let (dir, clock) = (TempDir::new(), TestClock::new());
        with_kept_session(&dir, &clock);
        let observer = Arc::new(Recording::default());
        let broker = SqliteBroker::open(
            None,
            None,
            &Config::new(),
            &SqliteOptions::new(dir.db()),
            clock.clone(),
            observer.clone(),
        )
        .unwrap();
        broker.delete_session("kept").unwrap();
        assert!(!broker.shutdown_within(Duration::ZERO), "nothing written");
        assert_eq!(vec![OpKind::SessionCommit], observer.dropped(), "the delete");
        drop(broker);
        assert_eq!(None, open(&dir, &clock).restore_session("kept").unwrap(), "the file still has it");
    }

    #[test]
    fn a_graceful_stop_reports_clean() {
        let dir = TempDir::new();
        let broker = open(&dir, &TestClock::new());
        broker.start().unwrap();
        assert_eq!(Ending::Clean, broker.stop(Duration::from_secs(5)));
    }

    #[test]
    fn broadcasts_after_shutdown_are_counted_as_dropped() {
        let dir = TempDir::new();
        let observer = Arc::new(Recording::default());
        let broker = SqliteBroker::open(
            None,
            None,
            &Config::new(),
            &SqliteOptions::new(dir.db()),
            TestClock::new(),
            observer.clone(),
        )
        .unwrap();
        assert!(broker.shutdown_within(Duration::from_secs(5)));

        broker.handle_broadcast(&msg("s", "late", false)).unwrap();
        broker.commit_session("sid", &Bytes(b"late".to_vec())).unwrap();

        assert_eq!(vec![OpKind::History, OpKind::SessionCommit], observer.dropped());
    }

    #[test]
    fn concurrent_broadcasts_across_streams_restart_contiguous_at_their_live_offsets() {
        let dir = TempDir::new();
        let clock = TestClock::new();
        let broker = open(&dir, &clock);
        broker.start().unwrap();
        let streams = ["a", "b", "c"];
        std::thread::scope(|s| {
            for worker in 0..4 {
                let broker = &broker;
                s.spawn(move || {
                    for i in 0..150 {
                        let stream = streams[(worker + i) % streams.len()];
                        broker.handle_broadcast(&msg(stream, &format!("{worker}-{i}"), false)).unwrap();
                    }
                });
            }
        });
        let live: Vec<u64> = streams.iter().map(|s| broker.peak(s).unwrap().unwrap().offset).collect();
        let tails: Vec<Vec<(u64, String)>> = streams.iter().map(|s| history(&broker, s)).collect();
        assert_eq!(600, live.iter().sum::<u64>());
        assert!(broker.shutdown_within(Duration::from_secs(5)));
        drop(broker);

        let broker = open(&dir, &clock);
        assert_eq!(Previous::Clean, broker.report().previous);
        for ((stream, live), tail) in streams.iter().zip(&live).zip(&tails) {
            let restored = history(&broker, stream);
            assert_eq!(tail, &restored, "{stream}: the restored tail is the live one");
            let offsets: Vec<u64> = restored.iter().map(|(o, _)| *o).collect();
            let expected: Vec<u64> = (live + 1 - offsets.len() as u64..=*live).collect();
            assert_eq!(expected, offsets, "{stream}: contiguous up to its live offset");
            assert_eq!(Some(*live), broker.peak(stream).unwrap().map(|m| m.offset));
        }
        assert!(broker.shutdown_within(Duration::from_secs(5)));
    }
}
