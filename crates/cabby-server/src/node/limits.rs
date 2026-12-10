//! Per-connection limits (D-200): how many subscriptions a session may hold,
//! and token buckets for its commands and its whispers.
//!
//! Each bucket holds up to `burst` tokens and gains one every `interval`.
//! It is kept as the instant it is full again (the generic cell rate
//! algorithm), so a charge is one comparison and nothing runs between
//! charges. A client refused `3 × burst` times within
//! [`OVERRUN_WINDOW`] of its first refusal is disconnected.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use super::Config;

/// How long the refusals that disconnect a client may spread over, from the
/// first one.
pub const OVERRUN_WINDOW: Duration = Duration::from_secs(10);

/// Refusals per token of burst, within [`OVERRUN_WINDOW`], that disconnect
/// the client.
pub const OVERRUNS_PER_BURST: u32 = 3;

/// The highest rate a bucket can keep (one token a nanosecond); a higher
/// setting is no limit.
const MAX_RATE: i64 = 1_000_000_000;

/// A token bucket: one token every `interval`, at most `burst` kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Rate {
    pub interval: Duration,
    pub burst: u32,
}

impl Rate {
    /// `per_second` tokens a second, at most `burst` kept (`per_second` when
    /// `burst` is 0 or less); `None`, no limit, when `per_second` is 0 or
    /// less, or over [`MAX_RATE`].
    fn from_settings(per_second: i64, burst: i64) -> Option<Self> {
        let per_second = u32::try_from(per_second).ok().filter(|v| *v > 0 && i64::from(*v) <= MAX_RATE)?;
        let burst = u32::try_from(burst.min(i64::from(u32::MAX))).ok().filter(|v| *v > 0).unwrap_or(per_second);
        Some(Self { interval: Duration::from_secs(1) / per_second, burst })
    }

    /// How long a full bucket takes to fill up from empty.
    fn span(self) -> Duration {
        self.interval.checked_mul(self.burst).unwrap_or(Duration::MAX)
    }
}

/// The per-connection limits of a node's sessions; each `None` is off.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Limits {
    /// The most subscriptions a session holds.
    pub max_subscriptions: Option<usize>,
    /// Client commands (one that frees what the session holds takes a token only when there is one).
    pub commands: Option<Rate>,
    /// Whispers (Pusher client events).
    pub whispers: Option<Rate>,
}

impl Limits {
    /// The limits of the node settings (`0` turns each off).
    pub fn from_config(c: &Config) -> Self {
        Self {
            max_subscriptions: usize::try_from(c.max_subscriptions_per_session).ok().filter(|n| *n > 0),
            commands: Rate::from_settings(c.client_command_rate, c.client_command_burst),
            whispers: Rate::from_settings(c.whisper_rate, c.whisper_burst),
        }
    }

    /// What the node settings leave without a limit though they look set:
    /// one start-up warning each.
    pub fn warnings(c: &Config) -> Vec<String> {
        let mut warnings = Vec::new();
        let negative = |key: &str, v: i64| format!("{key} is {v}: a negative value is no limit");
        if c.max_subscriptions_per_session < 0 {
            warnings.push(negative("max_subscriptions_per_session", c.max_subscriptions_per_session));
        }
        for (rate_key, rate, burst_key, burst) in [
            ("client_command_rate", c.client_command_rate, "client_command_burst", c.client_command_burst),
            ("whisper_rate", c.whisper_rate, "whisper_burst", c.whisper_burst),
        ] {
            if rate < 0 {
                warnings.push(negative(rate_key, rate));
            } else if rate > MAX_RATE {
                warnings.push(format!("{rate_key} is {rate}: a rate over {MAX_RATE} a second is no limit"));
            }
            let limited = rate > 0 && rate <= MAX_RATE;
            if burst < 0 && limited {
                warnings.push(format!("{burst_key} is {burst}: a negative burst is the rate, {rate}"));
            } else if burst != 0 && !limited {
                warnings.push(format!("{burst_key} is {burst}, but {rate_key} is no limit: no limit"));
            }
        }
        warnings
    }

    /// The bucket's rate, if it is limited.
    pub(crate) fn rate(&self, bucket: Bucket) -> Option<Rate> {
        match bucket {
            Bucket::Command => self.commands,
            Bucket::Whisper => self.whispers,
        }
    }
}

/// The token buckets of a session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Bucket {
    Command,
    Whisper,
}

/// What charging a token came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Charge {
    Taken,
    Refused,
    /// Refused, and the refusals reached `3 × burst` within the window: the
    /// client is to be disconnected.
    Overrun,
}

/// One bucket of a session.
#[derive(Debug, Default)]
struct BucketState {
    /// When the bucket is full again; none for a bucket never charged.
    full_at: Option<Instant>,
    /// The first refusal of the current window, and the refusals since.
    refusals: Option<(Instant, u32)>,
}

impl BucketState {
    /// Takes a token if the bucket has one.
    fn take(&mut self, rate: Rate, now: Instant) -> bool {
        let full_at = self.full_at.map_or(now, |at| at.max(now)) + rate.interval;
        let taken = full_at.saturating_duration_since(now) <= rate.span();
        if taken {
            self.full_at = Some(full_at);
        }
        taken
    }

    /// Takes a token, or counts a refusal.
    fn charge(&mut self, rate: Rate, now: Instant) -> Charge {
        if self.take(rate, now) {
            return Charge::Taken;
        }
        let refusals = match self.refusals {
            Some((first, n)) if now.saturating_duration_since(first) <= OVERRUN_WINDOW => (first, n + 1),
            _ => (now, 1),
        };
        if refusals.1 >= OVERRUNS_PER_BURST.saturating_mul(rate.burst) {
            self.refusals = None;
            return Charge::Overrun;
        }
        self.refusals = Some(refusals);
        Charge::Refused
    }
}

/// A session's token buckets, made at its first charge, and the presences
/// its client joined (a leave of one is never refused).
#[derive(Debug, Default)]
pub(crate) struct SessionLimits {
    buckets: Mutex<[BucketState; 2]>,
    joined: Mutex<HashSet<String>>,
    /// A command token taken before the decode of the message being
    /// handled, which its command uses instead of taking one (D-216).
    prepaid: AtomicBool,
}

impl SessionLimits {
    /// Charges a token of `bucket`, which has `rate`, at `now`.
    pub(crate) fn charge(&self, bucket: Bucket, rate: Rate, now: Instant) -> Charge {
        self.with(bucket, |b| b.charge(rate, now))
    }

    /// Takes a token of `bucket` if it has one; no refusal is counted.
    pub(crate) fn take(&self, bucket: Bucket, rate: Rate, now: Instant) {
        self.with(bucket, |b| b.take(rate, now));
    }

    /// Keeps a command token taken for the message being handled, for its
    /// command to use.
    pub(crate) fn prepay(&self) {
        self.prepaid.store(true, Ordering::Relaxed);
    }

    /// Whether a command token was taken for the message being handled and
    /// not used yet; it is used up.
    pub(crate) fn take_prepaid(&self) -> bool {
        self.prepaid.swap(false, Ordering::Relaxed)
    }

    /// The client joined the presence of the subscription `id`.
    pub(crate) fn join(&self, id: &str) {
        self.joined.lock().unwrap_or_else(PoisonError::into_inner).insert(id.to_owned());
    }

    /// The presence of the subscription `id` ends; whether the client had
    /// joined it.
    pub(crate) fn leave(&self, id: &str) -> bool {
        self.joined.lock().unwrap_or_else(PoisonError::into_inner).remove(id)
    }

    fn with<T>(&self, bucket: Bucket, f: impl FnOnce(&mut BucketState) -> T) -> T {
        f(&mut self.buckets.lock().unwrap_or_else(PoisonError::into_inner)[bucket as usize])
    }

    /// The tokens taken from `bucket`, of `rate`, and not back by `now`.
    #[cfg(test)]
    pub(crate) fn taken(&self, bucket: Bucket, rate: Rate, now: Instant) -> u32 {
        self.with(bucket, |b| {
            let missing = b.full_at.map_or(Duration::ZERO, |at| at.saturating_duration_since(now));
            u32::try_from(missing.as_nanos().div_ceil(rate.interval.as_nanos())).unwrap_or(u32::MAX)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECOND: Duration = Duration::from_secs(1);

    fn rate(per_second: u32, burst: u32) -> Rate {
        Rate { interval: SECOND / per_second, burst }
    }

    /// `n` charges at `now`.
    fn charges(b: &mut BucketState, rate: Rate, now: Instant, n: usize) -> Vec<Charge> {
        (0..n).map(|_| b.charge(rate, now)).collect()
    }

    #[test]
    fn settings_of_zero_or_less_turn_limits_off() {
        let c = Config::new();
        assert_eq!(Limits::default(), Limits::from_config(&c));
        let c = Config {
            max_subscriptions_per_session: -1,
            client_command_rate: -5,
            client_command_burst: 9,
            whisper_rate: 0,
            whisper_burst: 9,
            ..Config::new()
        };
        assert_eq!(Limits::default(), Limits::from_config(&c));
    }

    #[test]
    fn the_burst_defaults_to_the_rate() {
        let c = Config {
            max_subscriptions_per_session: 20,
            client_command_rate: 50,
            whisper_rate: 4,
            whisper_burst: 10,
            ..Config::new()
        };
        assert_eq!(
            Limits {
                max_subscriptions: Some(20),
                commands: Some(Rate { interval: Duration::from_millis(20), burst: 50 }),
                whispers: Some(Rate { interval: Duration::from_millis(250), burst: 10 }),
            },
            Limits::from_config(&c)
        );
    }

    #[test]
    fn a_full_bucket_takes_its_burst_then_refuses() {
        let (mut b, now) = (BucketState::default(), Instant::now());
        let r = rate(1, 3);
        assert_eq!(vec![Charge::Taken; 3], charges(&mut b, r, now, 3));
        assert_eq!(Charge::Refused, b.charge(r, now));
    }

    #[test]
    fn tokens_come_back_at_the_rate_up_to_the_burst() {
        let (mut b, now) = (BucketState::default(), Instant::now());
        let r = rate(2, 4);
        assert_eq!(vec![Charge::Taken; 4], charges(&mut b, r, now, 4));
        assert_eq!(Charge::Refused, b.charge(r, now + Duration::from_millis(499)));
        assert_eq!(Charge::Taken, b.charge(r, now + Duration::from_millis(500)));
        assert_eq!(Charge::Refused, b.charge(r, now + Duration::from_millis(500)));
        // An hour idle refills the burst, no more.
        let later = now + Duration::from_secs(3600);
        assert_eq!(vec![Charge::Taken; 4], charges(&mut b, r, later, 4));
        assert_eq!(Charge::Refused, b.charge(r, later));
    }

    #[test]
    fn the_window_is_ten_seconds() {
        assert_eq!(Duration::from_secs(10), OVERRUN_WINDOW);
        assert_eq!(3, OVERRUNS_PER_BURST);
    }

    #[test]
    fn three_times_burst_refusals_within_the_window_are_an_overrun() {
        let (mut b, now) = (BucketState::default(), Instant::now());
        let r = Rate { interval: Duration::from_secs(3600), burst: 2 };
        assert_eq!(vec![Charge::Taken; 2], charges(&mut b, r, now, 2));
        assert_eq!(vec![Charge::Refused; 5], charges(&mut b, r, now, 5));
        assert_eq!(Charge::Overrun, b.charge(r, now + OVERRUN_WINDOW));
        // A new window starts.
        assert_eq!(Charge::Refused, b.charge(r, now + OVERRUN_WINDOW));
    }

    #[test]
    fn refusals_spread_over_more_than_the_window_are_no_overrun() {
        let (mut b, now) = (BucketState::default(), Instant::now());
        let r = Rate { interval: Duration::from_secs(3600), burst: 1 };
        assert_eq!(Charge::Taken, b.charge(r, now));
        assert_eq!(vec![Charge::Refused; 2], charges(&mut b, r, now, 2));
        // The third comes after the window of the first: it starts a new one.
        let next = now + OVERRUN_WINDOW + Duration::from_millis(1);
        assert_eq!(vec![Charge::Refused; 2], charges(&mut b, r, next, 2));
        assert_eq!(Charge::Overrun, b.charge(r, next));
    }

    #[test]
    fn session_buckets_are_apart() {
        let (limits, now) = (SessionLimits::default(), Instant::now());
        let r = rate(1, 1);
        assert_eq!(Charge::Taken, limits.charge(Bucket::Command, r, now));
        assert_eq!(Charge::Taken, limits.charge(Bucket::Whisper, r, now));
        assert_eq!(Charge::Refused, limits.charge(Bucket::Command, r, now));
        assert_eq!((1, 1), (limits.taken(Bucket::Command, r, now), limits.taken(Bucket::Whisper, r, now)));
    }

    #[test]
    fn a_take_counts_no_refusal() {
        let (mut b, now) = (BucketState::default(), Instant::now());
        let r = Rate { interval: Duration::from_secs(3600), burst: 1 };
        assert!(b.take(r, now));
        for _ in 0..10 {
            assert!(!b.take(r, now));
        }
        assert_eq!(None, b.refusals);
        assert_eq!(vec![Charge::Refused; 2], charges(&mut b, r, now, 2));
        assert_eq!(Charge::Overrun, b.charge(r, now));
    }

    #[test]
    fn rates_over_one_a_nanosecond_are_no_limit() {
        assert_eq!(None, Rate::from_settings(MAX_RATE + 1, 0));
        assert_eq!(Some(Rate { interval: Duration::from_nanos(1), burst: 5 }), Rate::from_settings(MAX_RATE, 5));
        assert_eq!(Some(Rate { interval: SECOND, burst: u32::MAX }), Rate::from_settings(1, i64::MAX));
    }

    #[test]
    fn settings_that_are_no_limit_are_warned_of() {
        assert_eq!(Vec::<String>::new(), Limits::warnings(&Config::new()));
        let c = Config {
            max_subscriptions_per_session: -1,
            client_command_rate: MAX_RATE + 1,
            whisper_rate: -2,
            whisper_burst: 5,
            ..Config::new()
        };
        assert_eq!(
            vec![
                "max_subscriptions_per_session is -1: a negative value is no limit".to_owned(),
                "client_command_rate is 1000000001: a rate over 1000000000 a second is no limit".to_owned(),
                "whisper_rate is -2: a negative value is no limit".to_owned(),
                "whisper_burst is 5, but whisper_rate is no limit: no limit".to_owned(),
            ],
            Limits::warnings(&c)
        );
        // A negative burst with a rate set is the rate.
        let c = Config { client_command_rate: 20, client_command_burst: -3, ..Config::new() };
        assert_eq!(
            vec!["client_command_burst is -3: a negative burst is the rate, 20".to_owned()],
            Limits::warnings(&c)
        );
        assert_eq!(Some(Rate { interval: Duration::from_millis(50), burst: 20 }), Limits::from_config(&c).commands);
    }
}
