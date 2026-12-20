//! Utilities (upstream package `utils`): worker pool, message verifier,
//! priority queue and the session send queue.

pub mod backpressure;
pub mod blocking;
mod compact_map;
mod duration;
mod gopool;
mod idle_workers;
pub mod localtime;
mod message_verifier;
mod nanoid;
mod priority_queue;
mod queue;
mod redact;

pub use compact_map::{CompactMap, shrink_sparse};
pub use duration::go_duration;
pub use gopool::{
    GoPool, PoolInfo, SPAWN_RETRY, ScheduleTimeoutError, Task, WORKER_IDLE_TIMEOUT, WORKER_RESPAWN_THRESHOLD, WorkerId,
    all_pools,
};
#[cfg(any(test, feature = "test-support"))]
pub use idle_workers::contention;
pub use idle_workers::{IdleWorkers, Wake, Wakeup, unlock_and_send};
pub use localtime::LocalTime;
pub use message_verifier::{MessageVerifier, VerifierError};
pub use nanoid::{nanoid, try_nanoid};
pub use priority_queue::{ItemId, PriorityQueue, PriorityQueueItem};
pub use queue::{Item, PushResult, Queue, shrink_drained};
pub use redact::{
    Shown, at_after_authority, at_after_authority_outside_query_values, listed_scheme_len, redact_refused_listed_url,
    redact_refused_url, url_list, userinfo_may_be_cut,
};

/// `bytes` in lowercase hex.
pub fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push(char::from(DIGITS[usize::from(b >> 4)]));
        out.push(char::from(DIGITS[usize::from(b & 15)]));
    }
    out
}

/// Byte-slice comparison through `subtle::ConstantTimeEq`.
///
/// Slices of different lengths compare unequal right away. For equal lengths
/// the comparison is constant-time on a best-effort basis: `subtle` uses
/// optimization barriers so the compiler is unlikely to turn it back into an
/// early-exit loop, but neither it nor Rust guarantees constant-time code.
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    subtle::ConstantTimeEq::ct_eq(a, b).into()
}
