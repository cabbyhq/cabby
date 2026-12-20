//! Growable FIFO with blocking wait and size accounting (upstream generic `utils.Queue`).
//!
//! Upstream is a ring buffer guarded by an RW mutex and a condition variable. Cabby keeps
//! the ring layout and growth policy (double when full, halve when at most half full but
//! never below the initial capacity; the translated tests pin `cap`, `head` and `tail`),
//! and improves the synchronization:
//!
//! * A plain mutex: every accessor is a few loads, so reader/writer locking costs more
//!   than it saves.
//! * Producers signal the condition variable only when a consumer is actually waiting,
//!   so the common case (a writer loop that is busy sending) costs no wake-up syscall.
//! * [`Queue::wait`] tolerates spurious wake-ups and reports `false` when it is woken by
//!   [`Queue::close`] (upstream returns `true` and lets the following `Remove` fail; the
//!   callers observe the same thing either way).
//! * Slots are `Option`s: a removed item is moved out and its slot cleared, so payloads
//!   are released as soon as they leave the queue.
//!
//! [`Queue::lazy`] allocates its buffer at the first item (not when created) and
//! halves it only when at most a quarter of it is used, so a queue that fills and
//! drains around a power of two keeps its buffer instead of reallocating on every
//! few items. [`Queue::reclaiming`] is the same for per-session write queues and
//! additionally gives its buffer back when the last item leaves. [`Queue::new`]
//! keeps upstream's layout and policy.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex, MutexGuard};

/// Gives back most of the buffer of a queue that has drained: once at most a
/// quarter of it is used, down to twice what is used, where room for `floor`
/// items always counts as used. Called as items leave, each shrink is paid for
/// by the items that left, and a queue that fills and drains around one size
/// keeps its buffer.
pub fn shrink_drained<T>(queue: &mut VecDeque<T>, floor: usize) {
    let used = queue.len().max(floor);
    if queue.capacity() > 4 * used {
        queue.shrink_to(2 * used);
    }
}

/// A queued element with its accounted size (upstream `utils.Item`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Item<T> {
    pub size: u64,
    pub data: T,
}

/// Outcome of [`Queue::push`] (upstream `PushResult`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PushResult {
    /// The item was enqueued.
    Ok,
    /// The queue is closed; the item was dropped.
    Closed,
    /// The size limit was reached; the queue was cleared and the item dropped.
    Overflow,
}

#[derive(Debug)]
struct Ring<T> {
    nodes: Vec<Option<Item<T>>>,
    head: usize,
    tail: usize,
    cnt: usize,
    size: u64,
    closed: bool,
    waiters: usize,
    /// [`Queue::lazy`] / [`Queue::reclaiming`]: allocates lazily and shrinks with
    /// quarter-capacity hysteresis.
    lazy: bool,
    /// [`Queue::reclaiming`]: also frees the buffer when the queue becomes empty.
    reclaim_when_empty: bool,
}

impl<T> Ring<T> {
    fn slots(n: usize) -> Vec<Option<Item<T>>> {
        let mut nodes = Vec::with_capacity(n);
        nodes.resize_with(n, || None);
        nodes
    }

    fn resize(&mut self, n: usize) {
        let mut nodes = Self::slots(n);
        let len = self.nodes.len();
        for (i, slot) in nodes.iter_mut().enumerate().take(self.cnt) {
            *slot = self.nodes[(self.head + i) % len].take();
        }
        self.tail = self.cnt % n;
        self.head = 0;
        self.nodes = nodes;
    }

    /// Appends; the caller checked that the queue is open.
    fn append(&mut self, item: Item<T>, init_cap: usize) {
        if self.cnt == self.nodes.len() {
            // Upstream doubles; an empty buffer (initial capacity 0) grows to one slot.
            // A lazy queue's first buffer has the initial capacity.
            let floor = if self.lazy { init_cap } else { 1 };
            self.resize((self.cnt * 2).max(floor).max(1));
        }
        self.size += item.size;
        self.nodes[self.tail] = Some(item);
        self.tail = (self.tail + 1) % self.nodes.len();
        self.cnt += 1;
    }

    /// Gives the buffer back; the queue is empty.
    fn release(&mut self) {
        self.nodes = Vec::new();
        self.head = 0;
        self.tail = 0;
    }

    fn clear(&mut self, init_cap: usize) {
        self.closed = false;
        self.cnt = 0;
        self.size = 0;
        self.release();
        if !self.reclaim_when_empty {
            self.nodes = Self::slots(init_cap);
        }
    }
}

/// Unbounded FIFO with blocking wait and size accounting, shared between threads
/// (upstream generic `utils.Queue`, a growable ring buffer).
#[derive(Debug)]
pub struct Queue<T> {
    ring: Mutex<Ring<T>>,
    cond: Condvar,
    init_cap: usize,
    /// Mirrors `ring.cnt` (updated under `ring`) for lock-free empty checks.
    cnt: AtomicUsize,
    /// Mirrors `ring.closed` (updated under `ring`) for lock-free closed checks.
    closed: AtomicBool,
}

impl<T: Send> Queue<T> {
    pub fn new(initial_capacity: usize) -> Self {
        Self::with(initial_capacity, false, false)
    }

    /// A queue that allocates its buffer of `initial_capacity` at its first item
    /// and halves it only when at most a quarter of it is used, keeping
    /// `initial_capacity` once allocated so low-churn callers do not reallocate on
    /// every empty-to-one transition.
    pub fn lazy(initial_capacity: usize) -> Self {
        Self::with(initial_capacity, true, false)
    }

    /// Like [`Queue::lazy`], and also gives its buffer back when the last item
    /// leaves (used by per-session write queues so idle connections hold no buffer).
    pub fn reclaiming(initial_capacity: usize) -> Self {
        Self::with(initial_capacity, true, true)
    }

    fn with(initial_capacity: usize, lazy: bool, reclaim_when_empty: bool) -> Self {
        Queue {
            ring: Mutex::new(Ring {
                nodes: Ring::slots(if lazy { 0 } else { initial_capacity }),
                head: 0,
                tail: 0,
                cnt: 0,
                size: 0,
                closed: false,
                waiters: 0,
                lazy,
                reclaim_when_empty,
            }),
            cond: Condvar::new(),
            init_cap: initial_capacity,
            cnt: AtomicUsize::new(0),
            closed: AtomicBool::new(false),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Ring<T>> {
        // No user code runs under the lock; a poisoned lock still holds a valid ring.
        self.ring.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn signal(&self, ring: &Ring<T>) {
        if ring.waiters > 0 {
            self.cond.notify_one();
        }
    }

    /// Appends an item; `false` (item dropped) if the queue is closed.
    pub fn add(&self, item: Item<T>) -> bool {
        let mut ring = self.lock();
        if ring.closed {
            return false;
        }
        ring.append(item, self.init_cap);
        self.cnt.store(ring.cnt, Ordering::SeqCst);
        self.signal(&ring);
        true
    }

    /// Appends an item unless closed or `max_size > 0` and the current size reached it.
    pub fn push(&self, item: Item<T>, max_size: u64) -> PushResult {
        let mut ring = self.lock();
        if ring.closed {
            return PushResult::Closed;
        }
        if max_size > 0 && ring.size >= max_size {
            ring.clear(self.init_cap);
            self.cnt.store(0, Ordering::SeqCst);
            self.closed.store(false, Ordering::SeqCst);
            return PushResult::Overflow;
        }
        ring.append(item, self.init_cap);
        self.cnt.store(ring.cnt, Ordering::SeqCst);
        self.signal(&ring);
        PushResult::Ok
    }

    /// Closes the queue, discarding its contents and waking waiters.
    pub fn close(&self) {
        let mut ring = self.lock();
        ring.closed = true;
        ring.cnt = 0;
        ring.nodes = Vec::new();
        ring.size = 0;
        self.cnt.store(0, Ordering::SeqCst);
        self.closed.store(true, Ordering::SeqCst);
        if ring.waiters > 0 {
            self.cond.notify_all();
        }
    }

    pub fn closed(&self) -> bool {
        self.lock().closed
    }

    /// Lock-free check of whether [`Queue::close`] has been called.
    #[inline]
    pub fn is_closed_atomic(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    /// Lock-free check of whether the queue currently has no queued items.
    #[inline]
    pub fn is_empty_atomic(&self) -> bool {
        self.cnt.load(Ordering::SeqCst) == 0
    }

    /// Removes all items without closing (upstream `Clear`; like upstream, this also
    /// reopens a closed queue).
    pub fn clear(&self) {
        let mut ring = self.lock();
        ring.clear(self.init_cap);
        self.cnt.store(0, Ordering::SeqCst);
        self.closed.store(false, Ordering::SeqCst);
    }

    /// Blocks until an item is available (`true`) or the queue is closed (`false`).
    pub fn wait(&self) -> bool {
        let mut ring = self.lock();
        while !ring.closed && ring.cnt == 0 {
            ring.waiters += 1;
            ring = self.cond.wait(ring).unwrap_or_else(|e| e.into_inner());
            ring.waiters -= 1;
        }
        !ring.closed
    }

    /// Removes the front item, if any and the queue is open.
    pub fn remove(&self) -> Option<Item<T>> {
        let mut ring = self.lock();
        if ring.cnt == 0 {
            return None;
        }
        let head = ring.head;
        let item = ring.nodes[head].take().expect("occupied ring slot");
        ring.head = (head + 1) % ring.nodes.len();
        ring.cnt -= 1;
        ring.size -= item.size;
        self.cnt.store(ring.cnt, Ordering::SeqCst);

        if ring.reclaim_when_empty && ring.cnt == 0 {
            ring.release();
            return Some(item);
        }
        let n = ring.nodes.len() / 2;
        let used = if ring.lazy { n / 2 } else { n };
        if n >= self.init_cap && ring.cnt <= used && n > 0 {
            ring.resize(n);
        }
        Some(item)
    }

    /// Current buffer capacity.
    pub fn cap(&self) -> usize {
        self.lock().nodes.len()
    }

    pub fn len(&self) -> usize {
        self.lock().cnt
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Sum of the queued items' sizes.
    pub fn size(&self) -> u64 {
        self.lock().size
    }

    /// Ring-buffer read position (upstream unexported `head`; exposed for the
    /// translated layout assertions).
    pub fn head(&self) -> usize {
        self.lock().head
    }

    /// Ring-buffer write position (upstream unexported `tail`).
    pub fn tail(&self) -> usize {
        self.lock().tail
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn item(n: u64) -> Item<u64> {
        Item { size: 1, data: n }
    }

    #[test]
    fn a_drained_buffer_shrinks_to_its_floor_and_keeps_its_items() {
        let mut q: VecDeque<usize> = (0..10_000).collect();
        let full = q.capacity();
        shrink_drained(&mut q, 16);
        assert_eq!(full, q.capacity(), "a full buffer stays");
        for next in 0..10_000 {
            assert_eq!(Some(next), q.pop_front());
            shrink_drained(&mut q, 16);
            assert!(q.capacity() <= 4 * q.len().max(16), "{} for {}", q.capacity(), q.len());
        }
        assert!(q.capacity() >= 16, "{}", q.capacity());
    }

    #[test]
    fn keeps_fifo_order_across_wraparound_and_resizes() {
        let q = Queue::new(2);
        let mut next_out = 0;
        let mut next_in = 0;
        for round in 0..50 {
            for _ in 0..(round % 7) + 1 {
                q.add(item(next_in));
                next_in += 1;
            }
            for _ in 0..(round % 5) {
                if let Some(i) = q.remove() {
                    assert_eq!(next_out, i.data);
                    next_out += 1;
                }
            }
        }
        while let Some(i) = q.remove() {
            assert_eq!(next_out, i.data);
            next_out += 1;
        }
        assert_eq!(next_in, next_out);
        assert_eq!(2, q.cap());
    }

    #[test]
    fn zero_initial_capacity_grows() {
        let q = Queue::new(0);
        assert!(q.add(item(1)));
        assert!(q.add(item(2)));
        assert_eq!(Some(1), q.remove().map(|i| i.data));
        assert_eq!(Some(2), q.remove().map(|i| i.data));
        assert!(q.remove().is_none());
    }

    #[test]
    fn a_lazy_queue_allocates_at_its_first_item() {
        let q = Queue::lazy(16);
        assert_eq!(0, q.cap());
        assert!(q.add(item(1)));
        assert_eq!(16, q.cap());
        assert_eq!(Some(1), q.remove().map(|i| i.data));
        assert_eq!(16, q.cap(), "non-reclaiming lazy queue keeps its initial buffer once allocated");
        assert_eq!(None, q.remove());

        let r = Queue::reclaiming(16);
        assert_eq!(0, r.cap());
        assert!(r.add(item(1)));
        assert_eq!(16, r.cap());
        assert_eq!(Some(1), r.remove().map(|i| i.data));
        assert_eq!((0, 0, 0), (r.cap(), r.head(), r.tail()), "empty, it holds no buffer");
        assert_eq!(None, r.remove());
        for i in 0..3 {
            assert!(r.add(item(i)));
        }
        assert_eq!(Some(0), r.remove().map(|i| i.data));
        assert_eq!(16, r.cap(), "never below the initial capacity while it holds items");
        r.clear();
        assert_eq!(0, r.cap(), "cleared, it holds no buffer");
        assert!(r.add(item(2)));
        assert_eq!((16, 1), (r.cap(), r.size() as usize));
        r.close();
        assert!(!r.add(item(3)));
        assert_eq!(0, r.cap());
    }

    /// Filling and draining around a power of two: the eager queue halves as soon
    /// as it is half empty and grows again; the lazy one keeps its buffer until a
    /// quarter of it is used.
    #[test]
    fn a_lazy_queue_shrinks_with_hysteresis() {
        let lazy = Queue::reclaiming(2);
        let eager = Queue::new(2);
        for q in [&lazy, &eager] {
            for i in 0..9 {
                q.add(item(i));
            }
            assert_eq!(16, q.cap());
        }
        let mut resizes = [0, 0];
        for round in 0..20 {
            for (k, q) in [&lazy, &eager].into_iter().enumerate() {
                for step in 0..4 {
                    let before = q.cap();
                    if step % 2 == 0 {
                        q.remove();
                    } else {
                        q.add(item(100 * step + round));
                    }
                    resizes[k] += usize::from(q.cap() != before);
                }
            }
        }
        assert_eq!(0, resizes[0], "the lazy queue keeps its buffer");
        assert!(resizes[1] > 10, "the eager queue reallocates: {}", resizes[1]);
        // Drained to a quarter, the lazy queue halves, but never below 2 until it is empty.
        while lazy.len() > 4 {
            lazy.remove();
        }
        assert_eq!(8, lazy.cap());
        while lazy.len() > 1 {
            lazy.remove();
        }
        assert_eq!(2, lazy.cap());
        lazy.remove();
        assert_eq!(0, lazy.cap());
    }

    /// Items come out in order across growth, wrap-around and shrinking, as with
    /// [`Queue::new`], and the size accounting and limit work the same.
    #[test]
    fn a_lazy_queue_keeps_fifo_order_and_sizes() {
        let q = Queue::lazy(4);
        let (mut next_in, mut next_out) = (0, 0);
        for round in 0..200u64 {
            for _ in 0..(round * 7 % 13) {
                q.add(item(next_in));
                next_in += 1;
            }
            for _ in 0..(round * 5 % 11) {
                if let Some(i) = q.remove() {
                    assert_eq!(next_out, i.data);
                    next_out += 1;
                }
            }
            assert_eq!((next_in - next_out) as usize, q.len());
            assert_eq!(next_in - next_out, q.size());
        }
        let q = Queue::reclaiming(4);
        assert_eq!(PushResult::Ok, q.push(item(1), 2));
        assert_eq!(PushResult::Ok, q.push(item(2), 2));
        assert_eq!(PushResult::Overflow, q.push(item(3), 2));
        assert_eq!((0, 0), (q.len(), q.cap()));
    }

    #[test]
    fn close_wakes_waiters() {
        let q = Arc::new(Queue::<u64>::new(2));
        let waiter = {
            let q = q.clone();
            std::thread::spawn(move || q.wait())
        };
        while q.lock().waiters == 0 {
            std::thread::yield_now();
        }
        q.close();
        assert!(!waiter.join().unwrap());
    }
}
