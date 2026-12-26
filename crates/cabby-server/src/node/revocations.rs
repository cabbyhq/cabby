//! Identifiers disconnected remotely, and the cached sessions this makes
//! unusable (D-084).
//!
//! A remote disconnect for identifiers X is recorded with the wall-clock time
//! it arrived. Until the record expires, a cached session of X authenticated
//! before that time is authenticated by the application instead of restored:
//! its snapshot predates the disconnect. A session of X authenticated
//! afterwards is a new one and is restored as usual. Sessions authenticated
//! within [`CLOCK_MARGIN_MICROS`] after the record count as older, which covers
//! small clock differences between nodes.
//!
//! The record lasts the sessions TTL plus [`EXPIRY_MARGIN`], so it outlives
//! every cache entry written before it: brokers may return an entry a little
//! after its TTL (the memory and SQLite brokers until their once-a-second sweep
//! removes it, NATS KV until the server's age check runs).
//!
//! The record holds at most `capacity` identifiers. Expired records are
//! dropped as they are met and whenever the earliest one has expired. When the
//! record is full, the oldest revocation is folded into one overflow record
//! that refuses every session authenticated before it, whatever its
//! identifiers: a full record refuses more restores (they fall back to
//! authentication), never fewer.
//!
//! A broker that keeps revocations (`Broker::record_revocation`) holds them
//! across restarts and for every server that shares it: a restore that this
//! record does not refuse asks it ([`covers`] decides with its time).
//!
//! Revocations are numbered as they are recorded, so that a session whose
//! authentication was in flight when one arrived can tell
//! ([`Revocations::mark`], [`Revocations::revoked_since`]) without comparing
//! clocks.
//!
//! The end of a Pusher user's connections (D-251) carries the time it was
//! asked for, so that a node it reaches late ([`Revocations::revoke_late`])
//! leaves the connections made since alone: they are told apart by the clocks
//! ([`ends`]).

use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

/// Identifiers kept in the record.
pub(super) const CAPACITY: usize = 16_384;

/// Sessions authenticated up to this long after a revocation (by the wall
/// clocks of the nodes involved) count as authenticated before it.
pub(super) const CLOCK_MARGIN_MICROS: i64 = 1_000_000;

/// How long a record outlives the sessions TTL: covers brokers that return an
/// entry after its TTL, with room to spare (brokers keep theirs as long).
pub(super) const EXPIRY_MARGIN: Duration = cabby_core::broker::REVOCATION_TTL_MARGIN;

/// How much longer than the broker's copy a racing write must keep a record
/// before [`Revocations::extend`] asks for that copy to be written again: the
/// many sessions of one identifiers written together ask once, and the
/// broker's copy still outlives their entries by [`EXPIRY_MARGIN`] less this.
const REWRITE_AFTER: Duration = Duration::from_secs(1);

/// Where expiries beyond what `Instant` can represent go.
const FAR_FUTURE: Duration = Duration::from_secs(30 * 365 * 24 * 60 * 60);

/// Whether a session authenticated at `authenticated_at` (`None`: at an
/// unknown time) predates a revocation at `at` (unix microseconds), within
/// [`CLOCK_MARGIN_MICROS`].
pub(super) fn covers(at: i64, authenticated_at: Option<i64>) -> bool {
    authenticated_at.is_none_or(|t| t <= at.saturating_add(CLOCK_MARGIN_MICROS))
}

/// Whether a revocation at `at` ends a connection made at `connected_at`,
/// and then whether its client may reconnect: within
/// [`CLOCK_MARGIN_MICROS`] after `at`, which of the two came first is
/// unknown, so the client connects again and is later than both.
pub(super) fn ends(at: i64, connected_at: Option<i64>) -> Option<bool> {
    covers(at, connected_at).then(|| connected_at.is_some_and(|t| t > at))
}

/// A remote disconnect that reached this node some time after it was asked
/// for ([`Revocations::revoke_late`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Late {
    seq: u64,
    at: i64,
    reconnect: bool,
}

/// How many [`Late`] ones a record keeps apart. More that arrive in the
/// reverse order count as the earliest of them does, at its later time.
const MAX_LATE: usize = 4;

#[derive(Debug, Clone, PartialEq, Eq)]
struct Revocation {
    /// Wall-clock time of the remote disconnect (unix microseconds).
    at: i64,
    /// The record is dropped from then on.
    until: Instant,
    /// Until when the broker's copy, written by this server, keeps it. It
    /// moves when the write is asked for, before the write succeeds: a write
    /// that fails is retried once and counted
    /// (`failed_revocation_writes_total`), and the racing writes of the next
    /// second do not ask again.
    written_until: Instant,
    /// The number of the latest remote disconnect merged in, and whether it
    /// let its clients reconnect.
    seq: u64,
    reconnect: bool,
    /// The latest one that this node was asked for or carried out at once:
    /// it ends the connections made before it was recorded, which makes the
    /// earlier ones, late or not, redundant.
    prompt: Option<Late>,
    /// The late ones recorded since, each at an earlier time than the one
    /// before it: a later time covers more connections.
    late: Vec<Late>,
}

impl Revocation {
    /// Whether a session authenticated at `authenticated_at` (`None`: at an
    /// unknown time) predates this revocation.
    fn covers(&self, authenticated_at: Option<i64>, now: Instant) -> bool {
        now < self.until && covers(self.at, authenticated_at)
    }

    fn merge(&mut self, other: Revocation) {
        self.at = self.at.max(other.at);
        self.until = self.until.max(other.until);
        self.written_until = self.written_until.max(other.written_until);
        if other.seq > self.seq {
            (self.seq, self.reconnect) = (other.seq, other.reconnect);
        }
        if other.prompt.is_some() {
            (self.prompt, self.late) = (other.prompt, other.late);
        } else {
            other.late.into_iter().for_each(|late| self.add_late(late));
        }
    }

    fn add_late(&mut self, late: Late) {
        self.late.retain(|l| l.at > late.at);
        match self.late.get_mut(MAX_LATE - 1) {
            Some(last) => last.seq = late.seq,
            None => self.late.push(late),
        }
    }

    fn all(&self) -> impl Iterator<Item = &Late> {
        self.prompt.iter().chain(&self.late)
    }

    /// Whether one recorded after `mark` ends a connection made at
    /// `connected_at`, and then whether its client may reconnect: not if any
    /// of them says so.
    fn ends(&self, mark: u64, connected_at: Option<i64>, now: Instant) -> Option<bool> {
        if now >= self.until {
            return None;
        }
        let prompt = self.prompt.iter().filter(|p| p.seq > mark).map(|p| p.reconnect);
        let late = self.late.iter().filter(|l| l.seq > mark);
        prompt.chain(late.filter_map(|l| ends(l.at, connected_at).map(|unsure| unsure || l.reconnect))).min()
    }

    /// Its `reconnect` flag, when it was recorded after `mark` and is still
    /// kept at `now`.
    fn since(&self, mark: u64, now: Instant) -> Option<bool> {
        (self.seq > mark && now < self.until).then_some(self.reconnect)
    }
}

#[derive(Default)]
struct State {
    by_identifiers: HashMap<Arc<str>, Revocation>,
    /// `by_identifiers` by time and expiry: a full record evicts the first.
    oldest: BTreeSet<(i64, Instant, Arc<str>)>,
    /// `by_identifiers` by expiry.
    expiring: BTreeSet<(Instant, Arc<str>)>,
    /// Revocations evicted from a full record, merged.
    overflow: Option<Revocation>,
}

impl State {
    fn prune(&mut self, now: Instant) {
        while let Some((_, identifiers)) = self.expiring.first().filter(|(until, _)| *until <= now) {
            let identifiers = Arc::clone(identifiers);
            self.remove(&identifiers);
        }
        if self.overflow.as_ref().is_some_and(|r| r.until <= now) {
            self.overflow = None;
        }
    }

    fn insert(&mut self, identifiers: Arc<str>, revocation: Revocation) {
        self.oldest.insert((revocation.at, revocation.until, Arc::clone(&identifiers)));
        self.expiring.insert((revocation.until, Arc::clone(&identifiers)));
        self.by_identifiers.insert(identifiers, revocation);
    }

    fn remove(&mut self, identifiers: &str) -> Option<(Arc<str>, Revocation)> {
        let (identifiers, revocation) = self.by_identifiers.remove_entry(identifiers)?;
        self.oldest.remove(&(revocation.at, revocation.until, Arc::clone(&identifiers)));
        self.expiring.remove(&(revocation.until, Arc::clone(&identifiers)));
        Some((identifiers, revocation))
    }

    fn is_empty(&self) -> bool {
        self.by_identifiers.is_empty() && self.overflow.is_none()
    }

    /// The overflow record stands for any identifiers, so it lets clients
    /// reconnect.
    fn overflow_since(&self, mark: u64, now: Instant) -> Option<bool> {
        self.overflow.as_ref()?.since(mark, now).map(|_| true)
    }

    fn covers(&self, identifiers: &str, authenticated_at: Option<i64>, now: Instant) -> bool {
        self.by_identifiers.get(identifiers).is_some_and(|r| r.covers(authenticated_at, now))
            || self.overflow.as_ref().is_some_and(|r| r.covers(authenticated_at, now))
    }
}

/// The node's record of remote disconnects (see the module docs).
pub(super) struct Revocations {
    capacity: usize,
    /// Something is recorded: without it, checks take no lock.
    active: AtomicBool,
    /// The number of the latest revocation recorded.
    seq: AtomicU64,
    state: Mutex<State>,
}

fn lock(m: &Mutex<State>) -> MutexGuard<'_, State> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// When a record kept for the sessions TTL `ttl` from `now` expires.
fn expiry(now: Instant, ttl: Duration) -> Instant {
    let keep = ttl.saturating_add(EXPIRY_MARGIN);
    now.checked_add(keep).or_else(|| now.checked_add(FAR_FUTURE)).unwrap_or(now)
}

impl Revocations {
    pub(super) fn new() -> Self {
        Self::with_capacity(CAPACITY)
    }

    pub(super) fn with_capacity(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            active: AtomicBool::new(false),
            seq: AtomicU64::new(0),
            state: Mutex::new(State::default()),
        }
    }

    /// Records a remote disconnect of `identifiers` at wall-clock time `at`
    /// (unix microseconds) that lets its clients `reconnect` or not, kept for
    /// the sessions TTL `ttl` (plus [`EXPIRY_MARGIN`]) from `now`.
    pub(super) fn revoke(&self, identifiers: &str, at: i64, reconnect: bool, now: Instant, ttl: Duration) {
        self.record(lock(&self.state), identifiers, (at, false), reconnect, now, ttl);
    }

    /// [`Revocations::revoke`] for a remote disconnect that another node, or
    /// this one, was asked for at `at`. False, and nothing recorded, when it
    /// is known already. In whatever order they come, none undoes another.
    pub(super) fn revoke_late(&self, identifiers: &str, at: i64, reconnect: bool, now: Instant, ttl: Duration) -> bool {
        let st = lock(&self.state);
        let new = st.by_identifiers.get(identifiers).is_none_or(|r| r.all().all(|known| known.at != at));
        if new {
            self.record(st, identifiers, (at, true), reconnect, now, ttl);
        }
        new
    }

    fn record(
        &self,
        mut st: MutexGuard<'_, State>,
        identifiers: &str,
        (at, late): (i64, bool),
        reconnect: bool,
        now: Instant,
        ttl: Duration,
    ) {
        let seq = self.seq.fetch_add(1, Ordering::AcqRel) + 1;
        let until = expiry(now, ttl);
        let one = Late { seq, at, reconnect };
        let (prompt, late) = if late { (None, vec![one]) } else { (Some(one), Vec::new()) };
        let revocation = Revocation { at, until, written_until: until, seq, reconnect, prompt, late };
        st.prune(now);
        if let Some((identifiers, mut existing)) = st.remove(identifiers) {
            existing.merge(revocation);
            st.insert(identifiers, existing);
        } else {
            if st.by_identifiers.len() >= self.capacity
                && let Some((_, _, oldest)) = st.oldest.first().cloned()
                && let Some((_, evicted)) = st.remove(&oldest)
            {
                match &mut st.overflow {
                    Some(overflow) => overflow.merge(evicted),
                    overflow => *overflow = Some(evicted),
                }
            }
            st.insert(identifiers.into(), revocation);
        }
        self.active.store(true, Ordering::Release);
    }

    /// Whether a cached session of `identifiers`, authenticated at
    /// `authenticated_at` (`None`: at an unknown time), must not be restored
    /// or written to the cache.
    pub(super) fn refuses(&self, identifiers: &str, authenticated_at: Option<i64>, now: Instant) -> bool {
        if !self.active.load(Ordering::Acquire) {
            return false;
        }
        let mut st = lock(&self.state);
        st.prune(now);
        if st.is_empty() {
            self.active.store(false, Ordering::Release);
            return false;
        }
        st.covers(identifiers, authenticated_at, now)
    }

    /// Where the record stands, for [`Revocations::revoked_since`].
    pub(super) fn mark(&self) -> u64 {
        self.seq.load(Ordering::Acquire)
    }

    /// When a remote disconnect of `identifiers` was recorded after `mark`
    /// (and is still kept at `now`), whether it lets its clients reconnect:
    /// a session whose authentication started at `mark` predates it. The
    /// overflow record, which stands for any identifiers, lets them
    /// reconnect, so that the application decides.
    pub(super) fn revoked_since(&self, identifiers: &str, mark: u64, now: Instant) -> Option<bool> {
        if self.mark() == mark {
            return None;
        }
        let st = lock(&self.state);
        let overflow = || st.overflow_since(mark, now);
        st.by_identifiers.get(identifiers).and_then(|r| r.since(mark, now)).or_else(overflow)
    }

    /// [`Revocations::revoked_since`] for a connection made at
    /// `connected_at`, when the record stood at `mark`: a remote disconnect
    /// recorded late ends it only if the connection is the older one
    /// ([`ends`]).
    pub(super) fn ended_since(
        &self,
        identifiers: &str,
        (mark, connected_at): (u64, Option<i64>),
        now: Instant,
    ) -> Option<bool> {
        if self.mark() == mark {
            return None;
        }
        let st = lock(&self.state);
        let recorded = st.by_identifiers.get(identifiers).and_then(|r| r.ends(mark, connected_at, now));
        recorded.or_else(|| st.overflow_since(mark, now))
    }

    /// Whether a remote disconnect of `identifiers` at `at`, or a later one,
    /// was recorded here before `mark`: a connection made then came after it,
    /// whatever the clocks say.
    pub(super) fn knew(&self, identifiers: &str, at: i64, mark: u64) -> bool {
        lock(&self.state)
            .by_identifiers
            .get(identifiers)
            .is_some_and(|r| r.all().any(|known| known.seq <= mark && known.at >= at))
    }

    /// After a cache write of such a session that raced with a remote
    /// disconnect (it was allowed, then the disconnect was recorded), keeps
    /// what refuses it for the sessions TTL `ttl` (plus [`EXPIRY_MARGIN`])
    /// from `now`, longer than the entry it wrote. Returns the time of the
    /// record of `identifiers` when this kept it longer by more than
    /// [`REWRITE_AFTER`], so that the broker keeps it as long.
    pub(super) fn extend(
        &self,
        identifiers: &str,
        authenticated_at: Option<i64>,
        now: Instant,
        ttl: Duration,
    ) -> Option<i64> {
        if !self.active.load(Ordering::Acquire) {
            return None;
        }
        let until = expiry(now, ttl);
        let mut st = lock(&self.state);
        if let Some(r) = st.overflow.as_mut()
            && r.covers(authenticated_at, now)
        {
            r.until = r.until.max(until);
        }
        st.by_identifiers.get(identifiers).filter(|r| r.covers(authenticated_at, now))?;
        let (identifiers, mut r) = st.remove(identifiers)?;
        r.until = r.until.max(until);
        let rewrite = until.saturating_duration_since(r.written_until) > REWRITE_AFTER;
        // Moved before the write is made ([`Revocation::written_until`]).
        if rewrite {
            r.written_until = until;
        }
        let at = r.at;
        st.insert(identifiers, r);
        rewrite.then_some(at)
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        lock(&self.state).by_identifiers.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TTL: Duration = Duration::from_secs(300);
    /// How long a record revoked with [`TTL`] lasts.
    const KEPT: Duration = TTL.saturating_add(EXPIRY_MARGIN);
    const T0: i64 = 1_800_000_000_000_000;
    const SEC: i64 = 1_000_000;

    #[test]
    fn refuses_sessions_authenticated_before_the_revocation_until_it_expires() {
        let r = Revocations::new();
        let now = Instant::now();
        assert!(!r.refuses("x", Some(T0), now), "nothing recorded");

        r.revoke("x", T0, true, now, TTL);
        assert!(r.refuses("x", Some(T0 - 60 * SEC), now));
        assert!(r.refuses("x", None, now), "authenticated at an unknown time");
        assert!(r.refuses("x", Some(T0 + CLOCK_MARGIN_MICROS), now), "within the clock margin");
        assert!(!r.refuses("x", Some(T0 + CLOCK_MARGIN_MICROS + 1), now), "authenticated afterwards");
        assert!(!r.refuses("y", Some(T0 - 60 * SEC), now), "other identifiers");

        assert!(r.refuses("x", None, now + TTL + Duration::from_secs(1)), "an entry read just after its TTL");
        assert!(r.refuses("x", None, now + KEPT - Duration::from_millis(1)));
        assert!(!r.refuses("x", None, now + KEPT), "expired");
        assert_eq!(0, r.len(), "expired records are dropped");
    }

    /// Clocks are trusted within the margin only, as documented (the
    /// servers' clocks must agree within 1 s): a session authenticated
    /// 0.5 s before a revocation, on a server whose clock runs 2 s ahead of
    /// the one that recorded it, reads as authenticated after it.
    #[test]
    fn a_clock_ahead_by_more_than_the_margin_is_not_covered() {
        let authenticated_at = T0 - SEC / 2 + 2 * SEC;
        assert!(!covers(T0, Some(authenticated_at)));
        assert!(covers(T0, Some(T0 - SEC / 2 + SEC)), "1 s ahead is within the margin");
    }

    #[test]
    fn tells_the_revocations_recorded_since_a_mark() {
        let r = Revocations::new();
        let now = Instant::now();
        let before = r.mark();
        assert_eq!(None, r.revoked_since("x", before, now), "nothing recorded");

        r.revoke("x", T0, false, now, TTL);
        assert_eq!(Some(false), r.revoked_since("x", before, now));
        assert_eq!(None, r.revoked_since("y", before, now), "other identifiers");
        let after = r.mark();
        assert_eq!(None, r.revoked_since("x", after, now), "recorded before the mark");
        r.revoke("y", T0, true, now, TTL);
        assert_eq!(None, r.revoked_since("x", after, now), "recorded before the mark, others after it");
        assert_eq!(Some(true), r.revoked_since("y", after, now));

        r.revoke("x", T0 - SEC, true, now, TTL);
        assert_eq!(Some(true), r.revoked_since("x", after, now), "the latest one, whatever its time");
        assert_eq!(None, r.revoked_since("x", before, now + KEPT), "expired");
    }

    #[test]
    fn deviation_d251_a_late_revocation_ends_the_connections_older_than_it() {
        let r = Revocations::new();
        let now = Instant::now();
        let mark = r.mark();
        let ended = |mark, at| r.ended_since("x", (mark, Some(at)), now);
        assert!(r.revoke_late("x", T0, false, now, TTL));
        assert!(!r.revoke_late("x", T0, false, now, TTL), "the same one again");
        assert_eq!(Some(false), ended(mark, T0));
        assert_eq!(Some(true), ended(mark, T0 + CLOCK_MARGIN_MICROS), "unsure: the client connects again");
        assert_eq!(None, ended(mark, T0 + CLOCK_MARGIN_MICROS + 1), "made while it was on its way");
        assert_eq!(Some(false), r.ended_since("x", (mark, None), now));
        assert_eq!(None, ended(r.mark(), T0), "made once it was known");
        assert!(r.knew("x", T0, r.mark()) && !r.knew("x", T0, mark) && !r.knew("x", T0 + 1, r.mark()));

        // An earlier one that a node with a slower clock asked for later.
        let mark = r.mark();
        assert!(r.revoke_late("x", T0 - SEC / 2, false, now, TTL));
        assert_eq!(Some(false), ended(mark, T0 - SEC));
        assert!(r.knew("x", T0, r.mark()), "the later time stays");

        // One asked for here: whatever is older than the record is older.
        let mark = r.mark();
        r.revoke("x", T0 + SEC, false, now, TTL);
        assert_eq!(Some(false), ended(mark, T0 + 60 * SEC), "the clock was set back meanwhile");
        assert!(!r.revoke_late("x", T0 + SEC, false, now, TTL), "it came back to this node");
        assert_eq!(None, r.ended_since("y", (mark, Some(T0)), now), "other identifiers");
    }

    /// Remote disconnects that arrive in another order than they were asked
    /// for: each ends the connections it would have ended alone.
    #[test]
    fn deviation_d251_a_late_revocation_does_not_undo_a_newer_one() {
        let r = Revocations::new();
        let now = Instant::now();
        let ended = |mark, at| r.ended_since("x", (mark, Some(at)), now);
        let first = r.mark();
        r.revoke("x", T0, false, now, TTL);
        let since = r.mark();
        assert!(r.revoke_late("x", T0 - 10 * SEC, false, now, TTL));
        assert_eq!(Some(false), ended(first, T0 - 5 * SEC), "older than the one asked for here");
        assert_eq!(None, ended(since, T0), "newer than both");
        assert!(r.knew("x", T0, since), "known before the late one came");

        // Late ones only, the latest first, and more than are kept apart.
        let before = r.mark();
        assert!(r.revoke_late("x", T0 + 100 * SEC, false, now, TTL));
        let between = r.mark();
        for i in 1..=2 * MAX_LATE as i64 {
            assert!(r.revoke_late("x", T0 + (100 - 10 * i) * SEC, false, now, TTL));
            assert_eq!(Some(false), ended(before, T0 + 95 * SEC));
            assert_eq!(None, ended(between, T0 + 95 * SEC), "made once the latest one was known");
            assert_eq!(Some(false), ended(between, T0 + 5 * SEC));
        }
        assert!(lock(&r.state).by_identifiers["x"].late.len() <= MAX_LATE);

        // One that lets the client reconnect does not soften a final one.
        r.revoke("x", T0 + 200 * SEC, true, now, TTL);
        assert_eq!(Some(true), ended(before, T0));
        assert!(r.revoke_late("x", T0 + 150 * SEC, false, now, TTL));
        assert_eq!(Some(false), ended(before, T0));
    }

    #[test]
    fn an_overflow_record_tells_what_it_holds_since_a_mark() {
        let r = Revocations::with_capacity(1);
        let now = Instant::now();
        let before = r.mark();
        r.revoke("a", T0, false, now, TTL);
        r.revoke("b", T0 + SEC, true, now, TTL);
        assert_eq!(Some(true), r.revoked_since("z", before, now), "covers any identifiers, and lets them reconnect");
        let after = r.mark();
        assert_eq!(None, r.revoked_since("z", after, now));
    }

    #[test]
    fn a_second_revocation_moves_the_time_and_the_expiry() {
        let r = Revocations::new();
        let now = Instant::now();
        r.revoke("x", T0, true, now, TTL);
        r.revoke("x", T0 + 10 * SEC, true, now + Duration::from_secs(10), TTL);
        assert_eq!(1, r.len());
        assert!(r.refuses("x", Some(T0 + 5 * SEC), now + KEPT), "the later revocation's time and expiry");
        assert!(!r.refuses("x", None, now + KEPT + Duration::from_secs(10)));
    }

    #[test]
    fn a_racing_write_extends_the_record() {
        let r = Revocations::new();
        let now = Instant::now();
        r.revoke("x", T0, true, now, TTL);
        let later = now + Duration::from_secs(100);
        assert_eq!(Some(T0), r.extend("x", Some(T0 - SEC), later, TTL), "kept longer");
        assert_eq!(None, r.extend("x", Some(T0 - SEC), later, TTL), "kept as long already");
        let soon = |ms| later + Duration::from_millis(ms);
        assert_eq!(None, r.extend("x", Some(T0 - SEC), soon(40), TTL), "a write just after it");
        assert_eq!(None, r.extend("x", Some(T0 - SEC), soon(1000), TTL), "within the slack of the broker's copy");
        assert_eq!(Some(T0), r.extend("x", Some(T0 - SEC), soon(1001), TTL), "past it");
        assert_eq!(None, r.extend("x", Some(T0 - SEC), soon(1002), TTL), "written again just now");

        // Another remote disconnect of the same identifiers is written to the
        // broker too: a racing write within a second of it asks for nothing.
        let again = soon(10_000);
        r.revoke("x", T0, true, again, TTL);
        let later = again + Duration::from_millis(500);
        assert_eq!(None, r.extend("x", Some(T0 - SEC), later, TTL), "within a second of the second write");
        assert!(r.refuses("x", Some(T0 - SEC), later + KEPT - Duration::from_millis(1)));
        assert!(!r.refuses("x", Some(T0 - SEC), later + KEPT));

        // Writes of sessions it does not refuse leave it as it is.
        r.revoke("y", T0, true, now, TTL);
        assert_eq!(None, r.extend("y", Some(T0 + 10 * SEC), later, TTL));
        assert!(!r.refuses("y", None, now + KEPT));
    }

    #[test]
    fn stays_bounded_and_refuses_more_when_full() {
        let r = Revocations::with_capacity(3);
        let now = Instant::now();
        for (i, ids) in ["a", "b", "c", "d", "e"].iter().enumerate() {
            r.revoke(ids, T0 + i as i64 * 10 * SEC, true, now, TTL);
            assert!(r.len() <= 3);
        }
        assert_eq!(3, r.len());

        // "a" and "b" were evicted: sessions authenticated before the later of
        // them are refused whatever their identifiers.
        assert!(r.refuses("a", Some(T0), now));
        assert!(r.refuses("b", Some(T0 + 10 * SEC), now));
        assert!(r.refuses("z", Some(T0 + 5 * SEC), now));
        assert!(!r.refuses("z", Some(T0 + 15 * SEC), now));
        assert!(r.refuses("e", Some(T0 + 35 * SEC), now), "kept records still apply");

        assert!(!r.refuses("a", None, now + KEPT), "the overflow record expires too");
        assert!(!r.refuses("e", None, now + KEPT));
        assert_eq!(0, r.len());
    }

    #[test]
    fn expired_records_make_room() {
        let r = Revocations::with_capacity(2);
        let now = Instant::now();
        r.revoke("a", T0, true, now, TTL);
        r.revoke("b", T0, true, now, TTL);
        let later = now + KEPT;
        r.revoke("c", T0 + 400 * SEC, true, later, TTL);
        assert_eq!(1, r.len(), "the expired records are dropped, nothing is evicted");
        assert!(!r.refuses("z", None, later), "no overflow record");
        assert!(r.refuses("c", None, later));
    }

    /// The orders by time and by expiry follow every change of a record.
    #[test]
    fn the_orders_have_what_the_record_has() {
        let r = Revocations::with_capacity(3);
        let now = Instant::now();
        let at = |secs| now + Duration::from_secs(secs);
        let in_step = |what: &str, len: usize| {
            let st = lock(&r.state);
            let mut oldest: Vec<_> = st.by_identifiers.iter().map(|(ids, r)| (r.at, r.until, ids.clone())).collect();
            let mut expiring: Vec<_> = st.by_identifiers.iter().map(|(ids, r)| (r.until, ids.clone())).collect();
            oldest.sort();
            expiring.sort();
            assert!(st.oldest.iter().eq(&oldest) && st.expiring.iter().eq(&expiring), "{what}");
            assert_eq!(len, st.by_identifiers.len(), "{what}");
        };
        for (i, ids) in ["a", "b", "c"].iter().enumerate() {
            r.revoke(ids, T0 + i as i64 * SEC, true, at(i as u64), TTL);
        }
        in_step("recorded", 3);
        r.revoke("a", T0 + 10 * SEC, true, at(10), TTL);
        in_step("revoked again", 3);
        assert_eq!(Some(T0 + SEC), r.extend("b", Some(T0), at(20), TTL));
        in_step("extended", 3);
        r.revoke("d", T0 + 20 * SEC, true, at(20), TTL);
        in_step("evicted", 3);
        assert!(!lock(&r.state).by_identifiers.contains_key("b"), "the oldest, though it expires last");
        r.revoke("e", T0 + 30 * SEC, true, now + KEPT + Duration::from_secs(5), TTL);
        in_step("expired", 3);
        assert!(!lock(&r.state).by_identifiers.contains_key("c"), "the only one that expired");
    }
}
