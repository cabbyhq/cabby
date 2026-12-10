//! Synchronous waits on threads that other work shares.
//!
//! Cabby's synchronous interfaces (a hub gate's queue, the remote-commands
//! pool, the brokers' and pub/sub adapters' network calls) are called from
//! plain threads and from the workers of Tokio runtimes. A worker that parks
//! in a synchronous wait runs none of its runtime's other tasks meanwhile; as
//! many of them as the runtime has workers stop every connection on it. A
//! caller that may wait for long therefore goes through [`wait`], which tells
//! the owner of the calling thread first:
//!
//! * a thread whose owner installed a hook ([`set_thread_hook`]) runs the
//!   wait through it: the node's command pool gives the thread's seat up
//!   meanwhile, so other sessions' commands start (deviation D-036);
//! * on a multi-threaded runtime, the wait runs through
//!   `tokio::task::block_in_place`, so the runtime hands its other tasks to
//!   another thread for the duration;
//! * anywhere else (a plain thread, a current-thread runtime, where
//!   `block_in_place` panics) the wait just runs.
//!
//! [`lock`] takes a mutex that may be held across such a wait the same way.
//!
//! Callers try the operation without waiting first and call [`wait`] only
//! when they must wait, so the common path pays nothing for it.

use std::cell::Cell;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::{Mutex, MutexGuard, PoisonError, TryLockError};

use tokio::runtime::{Handle, RuntimeFlavor};

use crate::log_warn;
use crate::logger::Logger;

/// How long [`lock`] spins on a runtime worker or a hooked thread between
/// its tries of a held mutex (in spin-loop hints, doubling): 7 more tries
/// over about 127 hints before it waits.
const LOCK_BACKOFF: [u32; 7] = [1, 2, 4, 8, 16, 32, 64];

/// Runs a wait on behalf of the owner of the calling thread: it calls its
/// argument once, around which the owner gives up and takes back what the
/// thread holds.
pub type WaitHook = fn(&mut dyn FnMut());

thread_local! {
    static HOOK: Cell<Option<WaitHook>> = const { Cell::new(None) };
}

/// Installs (or, with `None`, removes) the calling thread's [`WaitHook`].
pub fn set_thread_hook(hook: Option<WaitHook>) {
    HOOK.with(|h| h.set(hook));
}

/// Runs `f`, a synchronous wait, so that it holds no thread or seat that
/// other work needs meanwhile (see the module docs).
///
/// The runtime is the innermost one the calling thread has entered: its
/// worker threads and its `block_on` thread, where `block_in_place` is
/// allowed, or a thread that entered its handle without running it, where
/// `block_in_place` runs `f` as it is. A thread that runs a current-thread
/// runtime's task and entered a multi-threaded runtime's handle there looks
/// the same, but Tokio refuses `block_in_place` on it (with a panic, before
/// running anything; no public API tells the two apart beforehand): the
/// refusal is reported, by the panic hook and a warning that names the
/// cause, and `f` runs as it is.
pub fn wait<R>(f: impl FnOnce() -> R) -> R {
    let Some(hook) = HOOK.with(Cell::get) else { return off_runtime(f) };
    let (mut f, mut out) = (Some(f), None);
    hook(&mut || out = f.take().map(off_runtime));
    out.expect("a wait hook runs the wait")
}

/// Runs `f` through `block_in_place` on a multi-threaded runtime (see
/// [`wait`] for the one case where Tokio refuses it).
fn off_runtime<R>(f: impl FnOnce() -> R) -> R {
    if !on_multi_thread_runtime() {
        return f();
    }
    let mut f = Some(f);
    let placed = catch_unwind(AssertUnwindSafe(|| tokio::task::block_in_place(|| f.take().map(|f| f()))));
    match (placed, f) {
        (Ok(out), _) => out.expect("block_in_place runs the wait"),
        // Refused before the wait ran.
        (Err(_), Some(f)) => {
            log_warn!(
                Logger::default(),
                "a synchronous wait runs on a thread that runs a current-thread Tokio runtime's task and entered a multi-threaded runtime's handle; it holds that thread meanwhile"
            );
            f()
        }
        (Err(panic), None) => resume_unwind(panic),
    }
}

/// Whether the innermost Tokio runtime the calling thread has entered is a
/// multi-threaded one.
fn on_multi_thread_runtime() -> bool {
    Handle::try_current().is_ok_and(|h| h.runtime_flavor() == RuntimeFlavor::MultiThread)
}

/// Locks `mutex` (poisoning ignored, as elsewhere), for mutexes held across
/// a hand-off that may wait for long (a hub gate's queue), so that the
/// threads queued behind the holder leave their runtime too.
///
/// A free mutex costs one atomic operation, as with `Mutex::lock`. A held one
/// is taken with `Mutex::lock` (which spins briefly, then parks) on a thread
/// that nothing else needs. On a multi-threaded runtime's worker or a thread
/// with a [`WaitHook`] (a command pool thread), whose wait costs a hand-off
/// (of the worker's other tasks, of the seat), the mutex is tried a few more
/// times with a doubling backoff first, so that a mutex held for a moment is
/// taken without one; then it is waited for through [`wait`].
pub fn lock<T: ?Sized>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    if let Some(guard) = try_lock(mutex) {
        return guard;
    }
    if HOOK.with(Cell::get).is_none() && !on_multi_thread_runtime() {
        return mutex.lock().unwrap_or_else(PoisonError::into_inner);
    }
    for spins in LOCK_BACKOFF {
        (0..spins).for_each(|_| std::hint::spin_loop());
        if let Some(guard) = try_lock(mutex) {
            return guard;
        }
    }
    wait(|| mutex.lock().unwrap_or_else(PoisonError::into_inner))
}

/// `Mutex::try_lock`, poisoning ignored.
fn try_lock<T: ?Sized>(mutex: &Mutex<T>) -> Option<MutexGuard<'_, T>> {
    match mutex.try_lock() {
        Ok(guard) => Some(guard),
        Err(TryLockError::Poisoned(e)) => Some(e.into_inner()),
        Err(TryLockError::WouldBlock) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::time::Duration;

    #[test]
    fn waits_run_on_every_kind_of_caller() {
        assert_eq!(1, wait(|| 1));
        let current = tokio::runtime::Builder::new_current_thread().build().unwrap();
        assert_eq!(2, current.block_on(async { wait(|| 2) }));
        let multi = tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap();
        assert_eq!(3, multi.block_on(async { wait(|| 3) }));
        assert_eq!(4, multi.block_on(multi.spawn(async { wait(|| 4) })).unwrap());
        assert_eq!(5, multi.block_on(multi.spawn_blocking(|| wait(|| 5))).unwrap());
        let _entered = multi.enter();
        assert_eq!(6, wait(|| 6));
    }

    /// A thread that runs a current-thread runtime's task and entered a
    /// multi-threaded runtime's handle looks multi-threaded, but Tokio
    /// refuses `block_in_place` there: the wait runs as it is.
    #[test]
    fn a_wait_inside_a_current_thread_runtime_with_a_multi_threaded_handle_runs() {
        let multi = tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap();
        let current = tokio::runtime::Builder::new_current_thread().build().unwrap();
        let ran = current.block_on(async {
            let _entered = multi.enter();
            wait(|| 9)
        });
        assert_eq!(9, ran);
    }

    #[test]
    fn a_thread_hook_runs_the_wait() {
        thread_local! {
            static AROUND: Cell<usize> = const { Cell::new(0) };
        }
        fn hook(wait: &mut dyn FnMut()) {
            AROUND.with(|a| a.set(a.get() + 1));
            wait();
        }
        set_thread_hook(Some(hook));
        assert_eq!(7, wait(|| 7));
        set_thread_hook(None);
        assert_eq!(8, wait(|| 8));
        assert_eq!(1, AROUND.with(Cell::get));
    }

    #[test]
    fn lock_takes_a_free_a_poisoned_and_a_released_mutex() {
        let mutex = Arc::new(Mutex::new(0));
        *lock(&mutex) += 1;

        let held = lock(&mutex);
        let other = std::thread::spawn({
            let mutex = mutex.clone();
            move || *lock(&mutex) += 1
        });
        std::thread::sleep(Duration::from_millis(20));
        assert!(!other.is_finished(), "took a held mutex");
        drop(held);
        other.join().unwrap();

        let poisoner = mutex.clone();
        let _ = std::thread::spawn(move || {
            let _guard = poisoner.lock().unwrap();
            panic!("poisons the mutex");
        })
        .join();
        assert_eq!(2, *lock(&mutex));
    }
}
