//! Concurrency limit for RPC calls (upstream `rpc/barrier.go`).

use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use tokio::sync::{Mutex as AsyncMutex, Notify, Semaphore};
use tokio::time::Instant;

use super::{BoxFuture, Context, RpcError};

/// Limits concurrent RPC calls. Implementations may adapt their capacity
/// (`exhausted` is called on ResourceExhausted responses).
pub trait Barrier: Send + Sync {
    /// Waits for a free slot or until `ctx` is cancelled / past its deadline.
    fn acquire<'a>(&'a self, ctx: &'a Context) -> BoxFuture<'a, Result<(), RpcError>>;
    fn release(&self);
    fn busy_count(&self) -> usize;
    fn capacity(&self) -> usize;
    fn capacity_info(&self) -> String;
    fn exhausted(&self);
    /// Records a single transport attempt, excluding queue time and retry delays.
    fn observe(&self, _latency: Duration, _succeeded: bool) {}
    fn has_dynamic_capacity(&self) -> bool;
    fn start(&self);
    fn stop(&self);
}

/// Fixed number of slots (upstream `FixedSizeBarrier`): a fair (FIFO) semaphore.
/// Taking a free slot is a single atomic operation; waiters queue in order.
#[derive(Debug)]
pub struct FixedSizeBarrier {
    capacity: usize,
    capacity_info: String,
    sem: Semaphore,
}

impl FixedSizeBarrier {
    /// Fails unless `capacity > 0`.
    pub fn new(capacity: i64) -> Result<Self, RpcError> {
        let capacity = usize::try_from(capacity)
            .ok()
            .filter(|c| *c > 0 && *c <= Semaphore::MAX_PERMITS)
            .ok_or_else(|| RpcError::Other("RPC concurrency must be > 0".into()))?;
        Ok(Self { capacity, capacity_info: capacity.to_string(), sem: Semaphore::new(capacity) })
    }

    /// Takes a slot, waiting until one is free or `ctx` is done.
    pub async fn wait(&self, ctx: &Context) -> Result<(), RpcError> {
        if let Ok(permit) = self.sem.try_acquire() {
            permit.forget();
            return Ok(());
        }
        tokio::select! {
            permit = self.sem.acquire() => {
                // The semaphore is never closed.
                if let Ok(p) = permit { p.forget() }
                Ok(())
            }
            e = ctx.done() => Err(RpcError::Other(e.to_string())),
        }
    }

    /// Frees a slot taken with [`FixedSizeBarrier::wait`].
    pub fn release(&self) {
        self.sem.add_permits(1);
    }

    /// In-flight calls: the capacity minus the free slots.
    pub fn busy_count(&self) -> usize {
        self.capacity.saturating_sub(self.sem.available_permits())
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn capacity_info(&self) -> String {
        self.capacity_info.clone()
    }

    pub fn exhausted(&self) {}

    pub fn has_dynamic_capacity(&self) -> bool {
        false
    }

    pub fn start(&self) {}

    pub fn stop(&self) {}
}

impl Barrier for FixedSizeBarrier {
    fn acquire<'a>(&'a self, ctx: &'a Context) -> BoxFuture<'a, Result<(), RpcError>> {
        Box::pin(self.wait(ctx))
    }
    fn release(&self) {
        FixedSizeBarrier::release(self);
    }
    fn busy_count(&self) -> usize {
        FixedSizeBarrier::busy_count(self)
    }
    fn capacity(&self) -> usize {
        FixedSizeBarrier::capacity(self)
    }
    fn capacity_info(&self) -> String {
        FixedSizeBarrier::capacity_info(self)
    }
    fn exhausted(&self) {
        FixedSizeBarrier::exhausted(self);
    }
    fn has_dynamic_capacity(&self) -> bool {
        FixedSizeBarrier::has_dynamic_capacity(self)
    }
    fn start(&self) {
        FixedSizeBarrier::start(self);
    }
    fn stop(&self) {
        FixedSizeBarrier::stop(self);
    }
}

// Require both elapsed time and enough attempts to smooth isolated failures.
const WINDOW: Duration = Duration::from_secs(1);
const EXHAUSTION_COOLDOWN: Duration = Duration::from_secs(1);
const MIN_SAMPLES: usize = 8;
const BASELINE_LIFETIME: Duration = Duration::from_secs(60);

/// The async mutex is a FIFO queue. Only its head waits on `available`;
/// dropping either wait hands the turn to the next caller, which always
/// checks the current limit. Notifications never own slots.
pub struct DynamicBarrier {
    initial: usize,
    min: usize,
    max: usize,
    queue: AsyncMutex<()>,
    available: Notify,
    state: Mutex<State>,
}

struct State {
    in_flight: usize,
    limit: usize,
    cooldown_until: Instant,
    window: Window,
    rtt: Option<Rtt>,
}

struct Window {
    start: Instant,
    samples: usize,
    failures: usize,
    peak: usize,
}

impl Window {
    fn new(start: Instant) -> Self {
        Self { start, samples: 0, failures: 0, peak: 0 }
    }
}

struct Rtt {
    since: Instant,
    min: f64,
    ewma: f64,
}

impl Rtt {
    fn update(&mut self, now: Instant, sample: f64) {
        if now.duration_since(self.since) >= BASELINE_LIFETIME {
            *self = Self { since: now, min: sample, ewma: sample };
        } else {
            self.min = self.min.min(sample);
            self.ewma += (sample - self.ewma) / 8.0;
        }
    }

    fn gradient(&self) -> f64 {
        (self.min / self.ewma).min(1.0)
    }
}

impl DynamicBarrier {
    /// A zero maximum selects twice the initial capacity, at least 100.
    pub fn new(initial: i64, min: i64, max: i64) -> Result<Self, RpcError> {
        let max = Self::check_bounds(initial, min, max).map_err(RpcError::Other)?;
        let initial = initial as usize;
        let now = Instant::now();
        Ok(Self {
            initial,
            min: min as usize,
            max,
            queue: AsyncMutex::new(()),
            available: Notify::new(),
            state: Mutex::new(State {
                in_flight: 0,
                limit: initial,
                cooldown_until: now,
                window: Window::new(now),
                rtt: None,
            }),
        })
    }

    pub(super) fn check_bounds(initial: i64, min: i64, max: i64) -> Result<usize, String> {
        if min < 1 {
            return Err(format!("--rpc_min_concurrency must be at least 1, got {min}"));
        }
        let max = if max == 0 { initial.saturating_mul(2).max(100) } else { max };
        if max < min {
            return Err(format!("--rpc_max_concurrency ({max}) must be at least --rpc_min_concurrency ({min})"));
        }
        let ceiling = Semaphore::MAX_PERMITS;
        if max > ceiling as i64 {
            return Err(format!("effective --rpc_max_concurrency ({max}) exceeds {ceiling}"));
        }
        if !(min..=max).contains(&initial) {
            return Err(format!("--rpc_concurrency ({initial}) must be within the dynamic range {min}..={max}"));
        }
        Ok(max as usize)
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    async fn wait(&self, ctx: &Context) -> Result<(), RpcError> {
        let take = async {
            let _turn = self.queue.lock().await;
            loop {
                {
                    let mut state = self.state();
                    if state.in_flight < state.limit {
                        state.in_flight += 1;
                        return;
                    }
                }
                // notify_one stores a permit even between the check and this wait.
                self.available.notified().await;
            }
        };
        tokio::select! {
            biased;
            e = ctx.done() => Err(RpcError::Other(e.to_string())),
            () = take => Ok(()),
        }
    }
}

impl Barrier for DynamicBarrier {
    fn acquire<'a>(&'a self, ctx: &'a Context) -> BoxFuture<'a, Result<(), RpcError>> {
        Box::pin(self.wait(ctx))
    }

    fn release(&self) {
        let mut state = self.state();
        // Only the transition from full to available can unblock the head.
        let was_full = state.in_flight == state.limit;
        state.in_flight -= 1;
        drop(state);
        if was_full {
            self.available.notify_one();
        }
    }

    fn busy_count(&self) -> usize {
        self.state().in_flight
    }

    fn capacity(&self) -> usize {
        self.state().limit
    }

    fn capacity_info(&self) -> String {
        format!("dynamic(initial={}, min={}, max={})", self.initial, self.min, self.max)
    }

    fn exhausted(&self) {
        let mut state = self.state();
        let now = Instant::now();
        if now < state.cooldown_until {
            return;
        }
        state.cooldown_until = now + EXHAUSTION_COOLDOWN;
        state.limit = (state.limit * 3 / 4).max(self.min);
        state.window = Window::new(state.cooldown_until);
    }

    fn observe(&self, latency: Duration, succeeded: bool) {
        let mut state = self.state();
        let now = Instant::now();
        // Don't also apply a failure-rate decrease for the same burst.
        if now < state.cooldown_until {
            return;
        }
        // Discard an incomplete sample after a long idle period.
        if now.duration_since(state.window.start) >= BASELINE_LIFETIME {
            state.window = Window::new(now);
        }
        // Only successes contribute latency. Fast errors would bias the floor.
        if succeeded {
            let sample = latency.as_secs_f64().max(1e-9);
            state.rtt.get_or_insert(Rtt { since: now, min: sample, ewma: sample }).update(now, sample);
        }
        state.window.samples += 1;
        state.window.failures += usize::from(!succeeded);
        state.window.peak = state.window.peak.max(state.in_flight);
        if state.window.samples < MIN_SAMPLES || now.duration_since(state.window.start) < WINDOW {
            return;
        }

        let window = std::mem::replace(&mut state.window, Window::new(now));
        let limit = state.limit;
        let loaded = window.peak * 4 >= limit * 3;
        let gradient = state.rtt.as_ref().map_or(1.0, Rtt::gradient);
        if window.failures * 4 >= window.samples || (loaded && gradient < 0.5) {
            state.limit = self.min.max(limit - (limit / 8).max(1));
        } else if loaded && window.failures == 0 && gradient >= 0.85 && limit < self.max {
            state.limit = self.max.min(limit + (limit / 10).max(1));
            drop(state);
            self.available.notify_one();
        }
    }

    fn has_dynamic_capacity(&self) -> bool {
        true
    }

    // Adaptation runs on completions, so there is no background task to manage.
    fn start(&self) {}
    fn stop(&self) {}
}

#[cfg(test)]
mod tests {
    use futures_util::FutureExt;
    use tokio::time::advance;

    use super::*;

    #[test]
    fn automatic_max_tracks_large_initial_limits_safely() {
        let barrier = DynamicBarrier::new(80, 1, 0).unwrap();
        assert_eq!(barrier.capacity_info(), "dynamic(initial=80, min=1, max=160)");
        assert!(DynamicBarrier::new(i64::MAX, 1, 0).is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_and_dropped_waiters_pass_the_turn_in_order() {
        let barrier = DynamicBarrier::new(1, 1, 2).unwrap();
        let ctx = Context::default();
        barrier.acquire(&ctx).await.unwrap();
        let cancelled = Context::default();
        let mut first = barrier.acquire(&cancelled);
        let mut second = barrier.acquire(&ctx);
        let mut third = barrier.acquire(&ctx);
        let mut fourth = barrier.acquire(&ctx);
        for waiter in [&mut first, &mut second, &mut third, &mut fourth] {
            assert!(waiter.now_or_never().is_none());
        }

        // Both the notification and cancellation are ready. Neither the
        // cancelled head nor a dropped successor may strand the free slot.
        barrier.release();
        cancelled.cancel.cancel();
        assert!(first.await.is_err());
        assert!((&mut third).now_or_never().is_none());
        drop(second);
        assert!((&mut fourth).now_or_never().is_none());
        third.await.unwrap();
        assert_eq!(barrier.busy_count(), 1);
        assert!((&mut fourth).now_or_never().is_none());
        barrier.release();
        fourth.await.unwrap();
        barrier.release();
        assert_eq!(barrier.busy_count(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn expired_deadline_and_dropped_notified_head_leave_a_slot() {
        let barrier = DynamicBarrier::new(1, 1, 1).unwrap();
        let ctx = Context::default();
        barrier.acquire(&ctx).await.unwrap();
        let deadline = ctx.with_timeout(WINDOW);
        let mut first = barrier.acquire(&ctx);
        let mut expired = barrier.acquire(&deadline);
        let mut last = barrier.acquire(&ctx);
        assert!((&mut first).now_or_never().is_none());
        assert!((&mut expired).now_or_never().is_none());
        assert!((&mut last).now_or_never().is_none());
        advance(WINDOW).await;
        assert!(expired.await.is_err());
        barrier.release();
        drop(first);
        last.await.unwrap();
        barrier.release();
        assert_eq!(barrier.busy_count(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn exhaustion_cools_down_and_stops_at_the_floor() {
        let barrier = DynamicBarrier::new(8, 3, 0).unwrap();
        assert!(barrier.has_dynamic_capacity());
        assert_eq!(barrier.capacity_info(), "dynamic(initial=8, min=3, max=100)");
        barrier.start();
        barrier.start();
        for limit in [6, 4, 3, 3] {
            for _ in 0..100 {
                barrier.exhausted();
                barrier.observe(Duration::ZERO, false);
            }
            assert_eq!(barrier.capacity(), limit);
            advance(EXHAUSTION_COOLDOWN).await;
        }
        barrier.stop();
        barrier.stop();
    }

    #[tokio::test(start_paused = true)]
    async fn shrink_drains_active_calls_before_admitting_a_waiter() {
        let barrier = DynamicBarrier::new(8, 1, 8).unwrap();
        let ctx = Context::default();
        for _ in 0..8 {
            barrier.acquire(&ctx).await.unwrap();
        }
        let mut next = barrier.acquire(&ctx);
        assert!((&mut next).now_or_never().is_none());
        barrier.exhausted();
        assert_eq!(barrier.capacity(), 6);
        for busy in [8, 7, 6] {
            assert_eq!(barrier.busy_count(), busy);
            assert!((&mut next).now_or_never().is_none());
            barrier.release();
        }
        next.await.unwrap();
        assert_eq!(barrier.busy_count(), 6);
        for _ in 0..6 {
            barrier.release();
        }
        assert_eq!(barrier.busy_count(), 0);
    }

    async fn sample_window(barrier: &DynamicBarrier, millis: u64, successes: usize) {
        for i in 0..MIN_SAMPLES {
            advance(WINDOW / MIN_SAMPLES as u32).await;
            barrier.observe(Duration::from_millis(millis), i < successes);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn growth_requires_load_wakes_waiters_and_stops_at_the_ceiling() {
        let barrier = DynamicBarrier::new(20, 2, 23).unwrap();
        let ctx = Context::default();
        barrier.acquire(&ctx).await.unwrap();
        sample_window(&barrier, 10, MIN_SAMPLES).await;
        assert_eq!(barrier.capacity(), 20);
        for _ in 1..20 {
            barrier.acquire(&ctx).await.unwrap();
        }
        let mut first = barrier.acquire(&ctx);
        let mut second = barrier.acquire(&ctx);
        assert!((&mut first).now_or_never().is_none());
        assert!((&mut second).now_or_never().is_none());
        sample_window(&barrier, 10, MIN_SAMPLES).await;
        assert_eq!(barrier.capacity(), 22);
        first.await.unwrap();
        second.await.unwrap();
        for _ in 0..2 {
            sample_window(&barrier, 10, MIN_SAMPLES).await;
            assert_eq!(barrier.capacity(), 23);
        }
        for _ in 0..22 {
            barrier.release();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn latency_and_failures_reduce_capacity_and_the_baseline_expires() {
        let barrier = DynamicBarrier::new(16, 2, 16).unwrap();
        let ctx = Context::default();
        for _ in 0..12 {
            barrier.acquire(&ctx).await.unwrap();
        }
        sample_window(&barrier, 10, MIN_SAMPLES).await;
        sample_window(&barrier, 50, MIN_SAMPLES).await;
        assert_eq!(barrier.capacity(), 14);
        advance(BASELINE_LIFETIME).await;
        // The first observation after a long idle period starts a fresh window.
        barrier.observe(Duration::from_millis(50), true);
        sample_window(&barrier, 50, MIN_SAMPLES).await;
        assert_eq!(barrier.capacity(), 15);
        sample_window(&barrier, 50, MIN_SAMPLES / 2).await;
        assert_eq!(barrier.capacity(), 14);
        for _ in 0..12 {
            barrier.release();
        }
    }
}
