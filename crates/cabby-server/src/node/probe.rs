//! Probes of a session's connection for a restore that finds the session
//! still connected (D-195): its client is pinged, and a client that does not
//! answer in time is gone (a connection left half-open when the client moved
//! to another network). See [`super::Session::probe`].

use std::collections::HashMap;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use cabby_core::broker::Broker;
use cabby_core::common::RemoteCommandMessage;
use serde::{Deserialize, Serialize};

use super::Clock;

/// How long a probed session's client has to answer, from when the ping has
/// been written to the socket. A client that is there answers within a round
/// trip, well under a second on a mobile network, while one coming back on
/// another network presents its session ID about a second after it lost the
/// old one: the probe settles before it gives up. The pong timeout
/// (`--pong_timeout`, off by default) is a bound for a client between periodic
/// pings, of several seconds, and cannot stand for it.
pub(super) const PROBE_TIMEOUT: Duration = Duration::from_secs(1);

/// How much longer than [`PROBE_TIMEOUT`] a restore waits for the cache entry
/// of a session probed on another server: for the probe to get there through
/// pub/sub, and for the session's disconnect to write the entry (about 70 ms
/// in all between two servers on one machine, with room for busy servers).
pub(super) const PROBE_MARGIN: Duration = Duration::from_millis(300);

/// How long a restore waits for the server a session is connected to to
/// confirm a probe ([`ProbeAnswer::Pending`]): one that does not (stopped, or
/// a server that does not know the command) leaves the session as it is.
pub(super) const PROBE_ACK_TIMEOUT: Duration = Duration::from_millis(150);

/// The least time a session that stayed through a probe is not probed
/// again, however short the sessions TTL.
pub(super) const PROBE_HOLDOFF_FLOOR: Duration = Duration::from_secs(60);

/// How often a restore takes the entry again while a probe is pending.
pub(super) const PROBE_POLL: Duration = Duration::from_millis(100);

/// The remote commands of a probe for a restore on another server (Cabby,
/// between servers only: the node drops them from the application's
/// broadcasts; a server that does not know them ignores them):
/// - [`PROBE_COMMAND`], from the restoring server: probe the session;
/// - [`PROBE_REPLY_COMMAND`], its answer: probing, or the session stays;
/// - [`PROBE_CHECK_COMMAND`], from the session's server before it
///   disconnects the session: does the restore still wait?
/// - [`PROBE_WAITING_COMMAND`], the restoring server's answer when it does.
pub(super) const PROBE_COMMAND: &str = "probe_session";
pub(super) const PROBE_REPLY_COMMAND: &str = "probe_session_reply";
pub(super) const PROBE_CHECK_COMMAND: &str = "probe_session_check";
pub(super) const PROBE_WAITING_COMMAND: &str = "probe_session_waiting";

/// The commands only servers send one another.
pub(super) const SERVER_COMMANDS: [&str; 4] =
    [PROBE_COMMAND, PROBE_REPLY_COMMAND, PROBE_CHECK_COMMAND, PROBE_WAITING_COMMAND];

/// How long after its [`PROBE_CHECK_COMMAND`] the session's server takes the
/// restore's answer, by its own clock. The restore answers only after the
/// question was sent, and then waits this long and [`PROBE_MARGIN`] more by
/// its own clock: the disconnect is decided while it waits, and the entry
/// the disconnect writes comes within the margin, whatever the two servers'
/// clocks read (only how long each waits counts, each by its own clock).
pub(super) const PROBE_CHECK_WINDOW: Duration = Duration::from_millis(150);

/// How long after its first [`PROBE_CHECK_COMMAND`]s a probe looks at
/// restores that join while it asks ([`Probe::confirm_gone`]): three check
/// rounds, as long as a restore that answers promises to wait. The first
/// round asks the restores waiting at the verdict, the next two those that
/// joined meanwhile (one presenting the session again soon after). Restores
/// that keep coming after that leave the session as it is, so its decision
/// comes within this bound and one window more (600 ms).
pub(super) const PROBE_CONFIRM_LIMIT: Duration = Duration::from_millis(450);

/// What a [`PROBE_COMMAND`] carries: the session, its identifiers (to find it
/// in the hub), the run of the server its cache entry names, the run of the
/// server that asks (`from`), which the answer goes to, and the restore's
/// attempt there, which the answer names.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct ProbeRequest {
    pub(super) sid: String,
    pub(super) identifiers: String,
    pub(super) run: String,
    pub(super) from: String,
    pub(super) attempt: u64,
}

/// How the server a session is connected to answers a [`ProbeRequest`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum ProbeAnswer {
    /// The session is being probed (or is leaving): its entry is written
    /// again once it has gone.
    Pending,
    /// The session stays: its client answered, or the probe could not tell.
    Alive,
}

/// What a [`PROBE_REPLY_COMMAND`] carries: the session, the run of the
/// server that asked, the attempt it answers and the answer.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct ProbeReply {
    pub(super) sid: String,
    pub(super) to: String,
    pub(super) attempt: u64,
    pub(super) answer: ProbeAnswer,
}

/// A remote command with `payload` serialized as its JSON payload.
fn command(name: &str, payload: &impl Serialize) -> RemoteCommandMessage {
    let payload = serde_json::to_string(payload).expect("strings serialize");
    RemoteCommandMessage { command: name.to_owned(), payload }
}

impl ProbeRequest {
    pub(super) fn command(&self) -> RemoteCommandMessage {
        command(PROBE_COMMAND, self)
    }

    /// The session's server asks whether the restore still waits.
    pub(super) fn check(&self) -> RemoteCommandMessage {
        command(PROBE_CHECK_COMMAND, self)
    }

    /// The restoring server's answer to [`ProbeRequest::check`]: it waits.
    pub(super) fn waiting(&self) -> RemoteCommandMessage {
        command(PROBE_WAITING_COMMAND, self)
    }

    /// The asking server's run and attempt.
    pub(super) fn attempt_key(&self) -> (String, u64) {
        (self.from.clone(), self.attempt)
    }

    /// The reply to this request.
    pub(super) fn reply(&self, answer: ProbeAnswer) -> RemoteCommandMessage {
        let reply = ProbeReply { sid: self.sid.clone(), to: self.from.clone(), attempt: self.attempt, answer };
        command(PROBE_REPLY_COMMAND, &reply)
    }
}

/// The JSON payload of `cmd`.
pub(super) fn decode<T: for<'de> Deserialize<'de>>(cmd: &RemoteCommandMessage) -> serde_json::Result<T> {
    serde_json::from_str(&cmd.payload)
}

/// Where a probe stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ProbeState {
    /// Asked of another server, which has not confirmed it yet.
    Asked,
    /// The ping is out: its answer is awaited.
    Pending,
    /// The session stays: its client answered, or the probe could not tell
    /// (the connection was not free to read the answer).
    Stays,
    /// The session has gone: its client did not answer, or it closed.
    Gone,
}

impl ProbeState {
    pub(super) fn is_settled(self) -> bool {
        matches!(self, ProbeState::Stays | ProbeState::Gone)
    }
}

type Observer = Box<dyn FnOnce(ProbeState) + Send>;

/// Who awaits a probe ([`Probe::awaited_by`]).
pub(super) enum Awaiting {
    /// A restore on this server.
    Here,
    /// The restore on another server that sent the request: asked through
    /// these checks and this broker before the session is disconnected.
    Remote(ProbeRequest, Arc<ProbeChecks>, Arc<dyn Broker>),
}

/// A probe's state, for whoever awaits it (a restore) or wants to hear of
/// its outcome (the answer to another server).
pub(super) struct Probe {
    state: Mutex<ProbeInner>,
    changed: Condvar,
}

struct ProbeInner {
    state: ProbeState,
    observers: Vec<Observer>,
    /// A restore's probe: until when the restore has promised to wait (it
    /// answered a [`PROBE_CHECK_COMMAND`]).
    held_until: Option<Instant>,
    /// A probe for restores on other servers: whom to ask before the session
    /// is disconnected, and how.
    askers: Vec<ProbeRequest>,
    ask: Option<(Arc<ProbeChecks>, Arc<dyn Broker>)>,
    /// A restore on this server awaits the probe: it settles the probe when
    /// it stops (unless a restore on another server awaits it too), so while
    /// the probe is not settled it waits.
    awaited_here: bool,
    /// Restores on other servers that asked for the probe are being asked
    /// whether they still wait ([`Probe::confirm_gone`]), out of `askers`.
    checking: bool,
}

impl ProbeInner {
    /// The restore on this server stops awaiting the probe: whether no
    /// restore awaits it any more.
    fn leave_here(&mut self) -> bool {
        self.awaited_here = false;
        self.only_here()
    }

    /// Whether no restore on another server asked for the probe, nor is
    /// being asked whether it still waits.
    fn only_here(&self) -> bool {
        self.askers.is_empty() && !self.checking
    }
}

/// While it lives, restores on other servers are being asked whether they
/// still wait ([`ProbeInner::checking`]).
struct Checking<'a>(&'a Probe);

impl Drop for Checking<'_> {
    fn drop(&mut self) {
        self.0.lock().checking = false;
    }
}

impl Probe {
    pub(super) fn new(state: ProbeState) -> Self {
        let inner = ProbeInner {
            state,
            observers: Vec::new(),
            held_until: None,
            askers: Vec::new(),
            ask: None,
            awaited_here: false,
            checking: false,
        };
        Self { state: Mutex::new(inner), changed: Condvar::new() }
    }

    fn lock(&self) -> MutexGuard<'_, ProbeInner> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn state(&self) -> ProbeState {
        self.lock().state
    }

    /// The other server confirmed it: [`ProbeState::Asked`] becomes
    /// [`ProbeState::Pending`].
    pub(super) fn acknowledge(&self) {
        let mut st = self.lock();
        if st.state == ProbeState::Asked {
            st.state = ProbeState::Pending;
            self.changed.notify_all();
        }
    }

    /// Records the outcome (`Stays` or `Gone`); the first one stays. Whether
    /// it was the first.
    pub(super) fn settle(&self, outcome: ProbeState) -> bool {
        self.settle_if(outcome, |_| true)
    }

    /// Records `outcome` if the probe is not settled and `may` allows it.
    fn settle_if(&self, outcome: ProbeState, may: impl FnOnce(&mut ProbeInner) -> bool) -> bool {
        debug_assert!(outcome.is_settled());
        let observers = {
            let mut st = self.lock();
            if st.state.is_settled() || !may(&mut st) {
                return false;
            }
            st.state = outcome;
            st.askers.clear();
            st.ask = None;
            self.changed.notify_all();
            std::mem::take(&mut st.observers)
        };
        observers.into_iter().for_each(|observe| observe(outcome));
        true
    }

    /// The restore awaiting this probe stops at `now`: the session stays,
    /// unless restores on other servers asked for the probe too (on the
    /// session's server): the probe goes on for them, and they are asked
    /// before the session is disconnected ([`Probe::confirm_gone`]). Whether
    /// the restore stops: not when the session has gone meanwhile (its entry
    /// comes within a broker round trip), nor while it has promised to wait
    /// ([`Probe::hold`]).
    pub(super) fn give_up(&self, now: Instant) -> bool {
        let mut stops = false;
        let settled = self.settle_if(ProbeState::Stays, |st| {
            stops = st.held_until.is_none_or(|until| until <= now);
            stops && st.leave_here()
        });
        settled
            || match self.state() {
                ProbeState::Stays => true,
                ProbeState::Gone => false,
                ProbeState::Asked | ProbeState::Pending => stops,
            }
    }

    /// The restore on this server that awaited the probe has ended, however
    /// it did; restores on this server that join the probe from now on are
    /// not this one ([`Probe::release`] follows).
    pub(super) fn leave_here(&self) {
        self.lock().leave_here();
    }

    /// Once no restore awaits the probe (after [`Probe::leave_here`]), it is
    /// settled: the session stays, the probe can no longer disconnect it.
    /// One that restores on other servers asked for goes on for them.
    pub(super) fn release(&self) {
        self.settle_if(ProbeState::Stays, |st| !st.awaited_here && st.only_here());
    }

    /// The restore awaiting this probe promises to wait until `until`, if it
    /// still waits (the probe is not settled). Whether it does. The question
    /// it answers shows the other server probes the session: a probe still
    /// [`ProbeState::Asked`] is confirmed, as by a `pending` reply.
    pub(super) fn hold(&self, until: Instant) -> bool {
        let mut st = self.lock();
        if st.state.is_settled() {
            return false;
        }
        st.held_until = Some(st.held_until.map_or(until, |held| held.max(until)));
        if st.state == ProbeState::Asked {
            st.state = ProbeState::Pending;
            self.changed.notify_all();
        }
        true
    }

    /// Until when the restore awaiting this probe has promised to wait.
    pub(super) fn held_until(&self) -> Option<Instant> {
        self.lock().held_until
    }

    /// Records who awaits the probe (before its ping goes out, for a new one).
    pub(super) fn awaited_by(&self, awaiting: Awaiting) {
        let mut st = self.lock();
        match awaiting {
            Awaiting::Here => st.awaited_here = true,
            Awaiting::Remote(request, checks, broker) => {
                if !st.state.is_settled() {
                    st.askers.push(request);
                    st.ask.get_or_insert((checks, broker));
                }
            }
        }
    }

    /// Settles the probe as gone if a restore still waits for it: one on this
    /// server, seen under the same lock as the settling (so it cannot stop in
    /// between), or one on another server that answers when asked (all of
    /// them are asked at once). Whether it did: the session is disconnected.
    /// Otherwise, once no restore is known to wait, the probe is settled: the
    /// session stays. While restores on other servers are asked, a restore
    /// here that stops leaves the probe to them; one that joins is looked at
    /// in turn, for up to [`PROBE_CONFIRM_LIMIT`] from the first questions.
    pub(super) fn confirm_gone(&self) -> bool {
        let mut first_asked = None;
        loop {
            if self.settle_if(ProbeState::Gone, |st| st.awaited_here) {
                return true;
            }
            let (askers, ask, late) = {
                let mut st = self.lock();
                if st.state.is_settled() {
                    return false;
                }
                if st.awaited_here {
                    // A restore here joined since: it is looked at.
                    continue;
                }
                let late = st.ask.as_ref().zip(first_asked).is_some_and(|((checks, _), asked)| {
                    checks.clock.now().saturating_duration_since(asked) >= PROBE_CONFIRM_LIMIT
                });
                let askers = std::mem::take(&mut st.askers);
                // In the same step as they are taken out, so that a restore
                // here that stops meanwhile does not take them for none.
                st.checking = !askers.is_empty() && !late && st.ask.is_some();
                (askers, st.ask.clone(), late)
            };
            let Some((checks, broker)) = ask.filter(|_| !askers.is_empty() && !late) else {
                // Unless a restore joined since, in time: then it is looked at.
                let nobody = |st: &mut ProbeInner| !st.awaited_here && (late || st.askers.is_empty());
                if self.settle_if(ProbeState::Stays, nobody) || self.state().is_settled() {
                    return false;
                }
                continue;
            };
            let checking = Checking(self);
            first_asked.get_or_insert_with(|| checks.clock.now());
            let waits = checks.ask(&askers, broker.as_ref());
            // Settled before the check ends: a restore here that stops in
            // between would find the probe awaited by none and settle it.
            let gone = waits && self.settle(ProbeState::Gone);
            drop(checking);
            if waits {
                return gone;
            }
        }
    }

    /// Runs `observe` with the outcome once there is one (now, if there is).
    pub(super) fn on_settled(&self, observe: Observer) {
        let mut st = self.lock();
        if st.state.is_settled() {
            let outcome = st.state;
            drop(st);
            observe(outcome);
        } else {
            st.observers.push(observe);
        }
    }

    /// Waits up to `max` for the state to change from `from`; the state then.
    pub(super) fn wait_change(&self, from: ProbeState, max: Duration) -> ProbeState {
        let st = self.lock();
        let (st, _) =
            self.changed.wait_timeout_while(st, max, |st| st.state == from).unwrap_or_else(PoisonError::into_inner);
        st.state
    }
}

/// Where a [`PROBE_CHECK_COMMAND`] stands.
#[derive(Clone, Copy, PartialEq, Eq)]
enum CheckState {
    Asked,
    /// The restore answered that it waits (whether within
    /// [`PROBE_CHECK_WINDOW`] is decided by the clock read then).
    Waiting,
    /// [`PROBE_CHECK_WINDOW`] passed without its answer.
    Expired,
}

type CheckKey = (String, u64);

/// The [`PROBE_CHECK_COMMAND`]s this server awaits answers to, by the
/// asking restore's run and attempt, timed by the server's clock.
pub(super) struct ProbeChecks {
    checks: Mutex<HashMap<CheckKey, CheckState>>,
    changed: Condvar,
    clock: Arc<dyn Clock>,
}

impl ProbeChecks {
    pub(super) fn new(clock: Arc<dyn Clock>) -> Self {
        Self { checks: Mutex::new(HashMap::new()), changed: Condvar::new(), clock }
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<CheckKey, CheckState>> {
        self.checks.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The checks of `keys` still asked move on `to` `Waiting` (answered) or
    /// `Expired`.
    fn update(&self, keys: &[CheckKey], to: CheckState) {
        let mut checks = self.lock();
        for key in keys {
            if let Some(state) = checks.get_mut(key).filter(|state| **state == CheckState::Asked) {
                *state = to;
            }
        }
        self.changed.notify_all();
    }

    /// Asks the restores that sent `requests`, all at once, whether they
    /// still wait: whether an answer comes, and this server decides, within
    /// [`PROBE_CHECK_WINDOW`] of the questions. The window's timer ends the
    /// wait; whether the decision came in time is read from the clock then,
    /// so a late timer does not stretch the window. Gives the command pool
    /// seat up while it waits (D-036).
    fn ask(self: &Arc<Self>, requests: &[ProbeRequest], broker: &dyn Broker) -> bool {
        let keys: Vec<CheckKey> = requests.iter().map(ProbeRequest::attempt_key).collect();
        let asked = self.clock.now();
        self.lock().extend(keys.iter().map(|key| (key.clone(), CheckState::Asked)));
        let (me, expiring) = (self.clone(), keys.clone());
        let timer = self.clock.after(PROBE_CHECK_WINDOW, Box::new(move || me.update(&expiring, CheckState::Expired)));
        for (request, key) in requests.iter().zip(&keys) {
            if broker.handle_command(&request.check()).is_err() {
                self.update(std::slice::from_ref(key), CheckState::Expired);
            }
        }
        let waiting = |checks: &HashMap<CheckKey, CheckState>| {
            keys.iter().any(|key| checks.get(key) == Some(&CheckState::Waiting))
        };
        let asking =
            |checks: &HashMap<CheckKey, CheckState>| keys.iter().any(|key| checks.get(key) == Some(&CheckState::Asked));
        let answered = cabby_core::utils::blocking::wait(|| {
            let checks = self.lock();
            let checks = self
                .changed
                .wait_while(checks, |checks| !waiting(checks) && asking(checks))
                .unwrap_or_else(PoisonError::into_inner);
            waiting(&checks)
        });
        timer.stop();
        let mut checks = self.lock();
        keys.iter().for_each(|key| {
            checks.remove(key);
        });
        answered && self.clock.now().saturating_duration_since(asked) <= PROBE_CHECK_WINDOW
    }

    /// The restore of `key` answered that it waits.
    pub(super) fn answered(&self, key: &CheckKey) {
        self.update(std::slice::from_ref(key), CheckState::Waiting);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn probe_requests_and_replies_travel_as_remote_commands() {
        let request = ProbeRequest {
            sid: "s1".into(),
            identifiers: r#"{"user":"a"}"#.into(),
            run: "r1".into(),
            from: "r2".into(),
            attempt: 7,
        };
        let cmd = request.command();
        assert_eq!(PROBE_COMMAND, cmd.command);
        assert_eq!(r#"{"sid":"s1","identifiers":"{\"user\":\"a\"}","run":"r1","from":"r2","attempt":7}"#, cmd.payload);
        assert_eq!(request, decode::<ProbeRequest>(&cmd).expect("decodes"));

        let reply = request.reply(ProbeAnswer::Pending);
        assert_eq!(PROBE_REPLY_COMMAND, reply.command);
        assert_eq!(r#"{"sid":"s1","to":"r2","attempt":7,"answer":"pending"}"#, reply.payload);
        let reply = decode::<ProbeReply>(&request.reply(ProbeAnswer::Alive)).expect("decodes");
        assert_eq!(ProbeReply { sid: "s1".into(), to: "r2".into(), attempt: 7, answer: ProbeAnswer::Alive }, reply);
    }

    #[test]
    fn the_check_and_its_answer_carry_the_request() {
        let request = ProbeRequest {
            sid: "s1".into(),
            identifiers: "{}".into(),
            run: "r1".into(),
            from: "r2".into(),
            attempt: 7,
        };
        for (cmd, kind) in [(request.check(), PROBE_CHECK_COMMAND), (request.waiting(), PROBE_WAITING_COMMAND)] {
            assert_eq!(kind, cmd.command);
            assert_eq!(request, decode::<ProbeRequest>(&cmd).expect("decodes"));
        }
        assert_eq!(("r2".to_owned(), 7), request.attempt_key());
    }

    /// A restore that stops settles its probe as the session staying, unless
    /// the session went first or it promised to wait longer.
    #[test]
    fn a_restore_gives_up_unless_it_promised_to_wait_or_the_session_went() {
        let now = Instant::now();
        let promised = Probe::new(ProbeState::Pending);
        assert!(promised.hold(now + Duration::from_millis(450)));
        assert!(!promised.give_up(now), "it promised to wait");
        assert_eq!(ProbeState::Pending, promised.state());
        assert!(promised.give_up(now + Duration::from_millis(450)));
        assert_eq!(ProbeState::Stays, promised.state());
        assert!(!promised.hold(now + Duration::from_secs(1)), "no promise once settled");

        let gone = Probe::new(ProbeState::Pending);
        assert!(gone.settle(ProbeState::Gone));
        assert!(!gone.give_up(now), "the session went first");
        assert_eq!(ProbeState::Gone, gone.state());
    }

    /// A clock whose timers are late: they never fire.
    struct LateClock(Mutex<Instant>);

    struct Late;

    impl super::super::Timer for Late {
        fn stop(&self) -> bool {
            true
        }
    }

    impl Clock for LateClock {
        fn now(&self) -> Instant {
            *self.0.lock().unwrap()
        }
        fn after(&self, _: Duration, _: Box<dyn FnOnce() + Send>) -> Box<dyn super::super::Timer> {
            Box::new(Late)
        }
        fn ticker(&self, _: Duration) -> Arc<dyn super::super::Ticker> {
            unreachable!("no tickers")
        }
    }

    /// The window of a check is kept by the clock read when the decision is
    /// made, not only by its timer: an answer later than the window does not
    /// count, though the timer has not fired.
    #[test]
    fn an_answer_after_the_window_does_not_count_though_its_timer_is_late() {
        let clock = Arc::new(LateClock(Mutex::new(Instant::now())));
        let checks = Arc::new(ProbeChecks::new(clock.clone()));
        let broker = memory_broker(None);
        for (attempt, after, waits) in
            [(1, PROBE_CHECK_WINDOW, true), (2, PROBE_CHECK_WINDOW + Duration::from_millis(1), false)]
        {
            let request = ProbeRequest {
                sid: "s1".into(),
                identifiers: "{}".into(),
                run: "r1".into(),
                from: "r2".into(),
                attempt,
            };
            let key = request.attempt_key();
            let asking = {
                let (checks, broker) = (checks.clone(), broker.clone());
                std::thread::spawn(move || checks.ask(&[request], broker.as_ref()))
            };
            let deadline = Instant::now() + Duration::from_secs(10);
            while !checks.lock().contains_key(&key) {
                assert!(Instant::now() < deadline, "the question");
                std::thread::yield_now();
            }
            *clock.0.lock().unwrap() += after;
            checks.answered(&key);
            assert_eq!(waits, asking.join().unwrap(), "answered {after:?} after the question");
        }
    }

    /// Before a disconnect, a restore here confirms it; with no restore
    /// known to wait, nothing does, and the session stays.
    #[test]
    fn a_disconnect_needs_a_restore_that_waits() {
        let waited = Probe::new(ProbeState::Pending);
        waited.awaited_by(Awaiting::Here);
        assert!(waited.confirm_gone(), "a restore here waits");
        assert_eq!(ProbeState::Gone, waited.state(), "settled where the restore was seen");

        let unwaited = Probe::new(ProbeState::Pending);
        assert!(!unwaited.confirm_gone(), "nobody waits");
        assert_eq!(ProbeState::Stays, unwaited.state());
    }

    /// [`Probe::confirm_gone`] on another thread: what it returns, or a failure
    /// if it does not return.
    fn confirmed_in_time(probe: &Arc<Probe>) -> bool {
        let (tx, rx) = std::sync::mpsc::channel();
        let probe = probe.clone();
        std::thread::spawn(move || tx.send(probe.confirm_gone()));
        rx.recv_timeout(Duration::from_secs(10)).expect("the decision")
    }

    /// A probe settled before its disconnect is decided keeps its outcome,
    /// and the decision ends: the session is not disconnected for it.
    #[test]
    fn a_probe_settled_first_is_not_confirmed() {
        for outcome in [ProbeState::Stays, ProbeState::Gone] {
            let probe = Arc::new(Probe::new(ProbeState::Pending));
            assert!(probe.settle(outcome));
            assert!(!confirmed_in_time(&probe), "settled {outcome:?} first");
            assert_eq!(outcome, probe.state());
        }
    }

    /// The server a probe asks through: each question goes unanswered for
    /// [`PROBE_CHECK_WINDOW`], while another restore joins the probe (when
    /// there is one).
    struct Joiners {
        probe: std::sync::Weak<Probe>,
        checks: Arc<ProbeChecks>,
        clock: Arc<LateClock>,
        asked: Mutex<Vec<u64>>,
    }

    impl cabby_core::broker::Broadcaster for Joiners {
        fn broadcast(&self, _: &cabby_core::common::StreamMessage) {}
        fn broadcast_command(&self, cmd: &RemoteCommandMessage) {
            let request: ProbeRequest = decode(cmd).expect("a check");
            let attempt = request.attempt;
            self.asked.lock().unwrap().push(attempt);
            *self.clock.0.lock().unwrap() += PROBE_CHECK_WINDOW;
            if let Some(probe) = self.probe.upgrade() {
                let joiner = ProbeRequest { attempt: attempt + 1, ..request.clone() };
                probe.awaited_by(Awaiting::Remote(joiner, self.checks.clone(), memory_broker(None)));
            }
            self.checks.update(&[request.attempt_key()], CheckState::Expired);
        }
        fn subscribe(&self, _: &str) {}
        fn unsubscribe(&self, _: &str) {}
    }

    fn memory_broker(broadcaster: Option<Arc<dyn cabby_core::broker::Broadcaster>>) -> Arc<dyn Broker> {
        use cabby_core::broker::{Config as BrokerConfig, Memory, SystemClock as BrokerClock};
        Arc::new(Memory::new(broadcaster, None, &BrokerConfig::new(), Arc::new(BrokerClock)))
    }

    /// Restores that keep joining, one per check window, are looked at for
    /// [`PROBE_CONFIRM_LIMIT`] (three rounds); then the session stays.
    #[test]
    fn restores_that_keep_joining_are_looked_at_for_a_bounded_time() {
        let clock = Arc::new(LateClock(Mutex::new(Instant::now())));
        let checks = Arc::new(ProbeChecks::new(clock.clone()));
        let probe = Arc::new(Probe::new(ProbeState::Pending));
        let joiners = Arc::new(Joiners {
            probe: Arc::downgrade(&probe),
            checks: checks.clone(),
            clock,
            asked: Mutex::new(Vec::new()),
        });
        let request = ProbeRequest {
            sid: "s1".into(),
            identifiers: "{}".into(),
            run: "r1".into(),
            from: "r2".into(),
            attempt: 1,
        };
        probe.awaited_by(Awaiting::Remote(request, checks, memory_broker(Some(joiners.clone()))));
        assert!(!confirmed_in_time(&probe), "no restore answered");
        assert_eq!(ProbeState::Stays, probe.state());
        assert_eq!(vec![1, 2, 3], *joiners.asked.lock().unwrap(), "three rounds");
    }

    /// A restore that promises to wait has its probe confirmed: the question
    /// came from the server probing the session.
    #[test]
    fn a_promise_confirms_a_probe_still_asked() {
        let probe = Probe::new(ProbeState::Asked);
        assert!(probe.hold(Instant::now() + Duration::from_millis(450)));
        assert_eq!(ProbeState::Pending, probe.wait_change(ProbeState::Asked, Duration::ZERO));
    }

    /// A restore here that stops, by giving up or however it ends, leaves a
    /// probe a restore on another server asked for to that one: the probe
    /// is not settled, and its disconnect is no longer confirmed by the
    /// restore here. Without such a request it settles the probe.
    #[test]
    fn a_restore_here_leaves_a_probe_other_servers_asked_for_to_them() {
        let checks = Arc::new(ProbeChecks::new(Arc::new(LateClock(Mutex::new(Instant::now())))));
        let request = ProbeRequest {
            sid: "s1".into(),
            identifiers: "{}".into(),
            run: "r1".into(),
            from: "r2".into(),
            attempt: 1,
        };
        let shared = || {
            let probe = Probe::new(ProbeState::Pending);
            probe.awaited_by(Awaiting::Here);
            probe.awaited_by(Awaiting::Remote(request.clone(), checks.clone(), memory_broker(None)));
            probe
        };
        let given_up = shared();
        assert!(given_up.give_up(Instant::now()), "the restore here stops");
        let ended = shared();
        ended.leave_here();
        ended.release();
        for probe in [given_up, ended] {
            assert_eq!(ProbeState::Pending, probe.state());
            assert!(!probe.lock().awaited_here);
        }

        let alone = Probe::new(ProbeState::Pending);
        alone.awaited_by(Awaiting::Here);
        alone.leave_here();
        alone.release();
        assert_eq!(ProbeState::Stays, alone.state());
    }

    /// The server a probe asks through: a restore here joins the probe
    /// while the restores on other servers are asked, and stops (by giving
    /// up, or however it ends); then the asked restore answers if `answers`.
    struct JoinsAndStops {
        probe: std::sync::Weak<Probe>,
        checks: Arc<ProbeChecks>,
        gives_up: bool,
        answers: bool,
        /// The probe's state once the restore here has stopped.
        seen: Mutex<Option<ProbeState>>,
    }

    impl cabby_core::broker::Broadcaster for JoinsAndStops {
        fn broadcast(&self, _: &cabby_core::common::StreamMessage) {}
        fn broadcast_command(&self, cmd: &RemoteCommandMessage) {
            let request: ProbeRequest = decode(cmd).expect("a check");
            let probe = self.probe.upgrade().expect("the probe");
            probe.awaited_by(Awaiting::Here);
            if self.gives_up {
                assert!(probe.give_up(Instant::now()), "the restore here stops");
            } else {
                probe.leave_here();
                probe.release();
            }
            *self.seen.lock().unwrap() = Some(probe.state());
            let to = if self.answers { CheckState::Waiting } else { CheckState::Expired };
            self.checks.update(&[request.attempt_key()], to);
        }
        fn subscribe(&self, _: &str) {}
        fn unsubscribe(&self, _: &str) {}
    }

    /// Pins D-218: a restore here that joins a probe while the restores on
    /// other servers that asked for it are asked, and then stops, leaves the
    /// probe to them: it is not settled as staying meanwhile, and their
    /// answer decides.
    #[test]
    fn deviation_d218_a_restore_here_that_stops_while_others_are_asked_leaves_it_to_them() {
        for (gives_up, answers) in [(true, true), (false, true), (true, false), (false, false)] {
            let checks = Arc::new(ProbeChecks::new(Arc::new(LateClock(Mutex::new(Instant::now())))));
            let probe = Arc::new(Probe::new(ProbeState::Pending));
            let server = Arc::new(JoinsAndStops {
                probe: Arc::downgrade(&probe),
                checks: checks.clone(),
                gives_up,
                answers,
                seen: Mutex::new(None),
            });
            let request = ProbeRequest {
                sid: "s1".into(),
                identifiers: "{}".into(),
                run: "r1".into(),
                from: "r2".into(),
                attempt: 1,
            };
            probe.awaited_by(Awaiting::Remote(request, checks, memory_broker(Some(server.clone()))));
            let case = format!("gives up: {gives_up}, the other restore answers: {answers}");
            assert_eq!(answers, confirmed_in_time(&probe), "{case}");
            assert_eq!(Some(ProbeState::Pending), *server.seen.lock().unwrap(), "{case}: not settled meanwhile");
            let outcome = if answers { ProbeState::Gone } else { ProbeState::Stays };
            assert_eq!(outcome, probe.state(), "{case}");
        }
    }

    /// The server a probe asks through: the asked restore answers at once
    /// that it waits.
    struct AnswersAtOnce(Arc<ProbeChecks>);

    impl cabby_core::broker::Broadcaster for AnswersAtOnce {
        fn broadcast(&self, _: &cabby_core::common::StreamMessage) {}
        fn broadcast_command(&self, cmd: &RemoteCommandMessage) {
            let request: ProbeRequest = decode(cmd).expect("a check");
            self.0.answered(&request.attempt_key());
        }
        fn subscribe(&self, _: &str) {}
        fn unsubscribe(&self, _: &str) {}
    }

    /// Pins D-218: once a restore on another server answers that it waits,
    /// the probe is settled as gone, whatever a restore here that ends does
    /// meanwhile: the end of the check and the settling leave it no moment
    /// in which the probe looks awaited by none. Many probes, each with a
    /// thread ending a restore here all along (bounded in time).
    #[test]
    fn deviation_d218_an_answer_that_waits_settles_the_probe_whatever_ends_here() {
        let checks = Arc::new(ProbeChecks::new(Arc::new(LateClock(Mutex::new(Instant::now())))));
        let broker = memory_broker(Some(Arc::new(AnswersAtOnce(checks.clone()))));
        let current: Arc<Mutex<Option<Arc<Probe>>>> = Arc::default();
        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let ending = {
            let (current, done) = (current.clone(), done.clone());
            std::thread::spawn(move || {
                while !done.load(std::sync::atomic::Ordering::Relaxed) {
                    let probe = current.lock().unwrap().clone();
                    if let Some(probe) = probe {
                        probe.leave_here();
                        probe.release();
                    }
                }
            })
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut probes = 0;
        while probes < 20_000 && Instant::now() < deadline {
            probes += 1;
            let probe = Arc::new(Probe::new(ProbeState::Pending));
            let request = ProbeRequest {
                sid: "s1".into(),
                identifiers: "{}".into(),
                run: "r1".into(),
                from: "r2".into(),
                attempt: probes,
            };
            probe.awaited_by(Awaiting::Remote(request, checks.clone(), broker.clone()));
            *current.lock().unwrap() = Some(probe.clone());
            let gone = probe.confirm_gone();
            if !gone || probe.state() != ProbeState::Gone {
                done.store(true, std::sync::atomic::Ordering::Relaxed);
                panic!("probe {probes}: confirmed {gone}, {:?}, though the other restore waits", probe.state());
            }
        }
        done.store(true, std::sync::atomic::Ordering::Relaxed);
        ending.join().unwrap();
        assert!(probes >= 1_000, "{probes} probes in time");
    }

    /// Pins D-218: a restore here that stops before the disconnect is decided
    /// leaves a probe a restore on another server asked for to that one,
    /// which is asked before the session is disconnected.
    #[test]
    fn deviation_d218_the_decision_asks_other_servers_once_the_restore_here_stopped() {
        let clock = Arc::new(LateClock(Mutex::new(Instant::now())));
        let checks = Arc::new(ProbeChecks::new(clock.clone()));
        let probe = Arc::new(Probe::new(ProbeState::Pending));
        let joiners = Arc::new(Joiners {
            probe: std::sync::Weak::new(),
            checks: checks.clone(),
            clock,
            asked: Mutex::new(Vec::new()),
        });
        let request = ProbeRequest {
            sid: "s1".into(),
            identifiers: "{}".into(),
            run: "r1".into(),
            from: "r2".into(),
            attempt: 1,
        };
        probe.awaited_by(Awaiting::Here);
        probe.awaited_by(Awaiting::Remote(request, checks, memory_broker(Some(joiners.clone()))));
        assert!(probe.give_up(Instant::now()), "the restore here stops");
        assert!(!confirmed_in_time(&probe), "the other restore does not answer");
        assert_eq!(vec![1], *joiners.asked.lock().unwrap(), "it was asked");
        assert_eq!(ProbeState::Stays, probe.state());
    }

    /// A settled probe lets go of the checks and the broker it would have
    /// asked through.
    #[test]
    fn a_settled_probe_lets_go_of_its_askers() {
        let checks = Arc::new(ProbeChecks::new(Arc::new(LateClock(Mutex::new(Instant::now())))));
        let broker = memory_broker(None);
        let request = ProbeRequest {
            sid: "s1".into(),
            identifiers: "{}".into(),
            run: "r1".into(),
            from: "r2".into(),
            attempt: 1,
        };
        let probe = Probe::new(ProbeState::Pending);
        probe.awaited_by(Awaiting::Remote(request, checks.clone(), broker.clone()));
        assert_eq!((2, 2), (Arc::strong_count(&checks), Arc::strong_count(&broker)));
        assert!(probe.settle(ProbeState::Stays));
        assert_eq!((1, 1), (Arc::strong_count(&checks), Arc::strong_count(&broker)));
    }

    #[test]
    fn a_probe_keeps_its_first_outcome_and_tells_its_observers() {
        let probe = Probe::new(ProbeState::Asked);
        let (tx, rx) = std::sync::mpsc::channel();
        let early = tx.clone();
        probe.on_settled(Box::new(move |outcome| early.send(outcome).unwrap()));
        probe.acknowledge();
        assert_eq!(ProbeState::Pending, probe.wait_change(ProbeState::Asked, Duration::ZERO));
        assert!(probe.settle(ProbeState::Gone));
        assert!(!probe.settle(ProbeState::Stays));
        assert_eq!(ProbeState::Gone, probe.state());
        probe.acknowledge();
        assert_eq!(ProbeState::Gone, probe.state());
        probe.on_settled(Box::new(move |outcome| tx.send(outcome).unwrap()));
        assert_eq!(vec![ProbeState::Gone, ProbeState::Gone], rx.try_iter().collect::<Vec<_>>());
    }

    #[test]
    fn a_wait_ends_when_the_state_changes() {
        let probe = std::sync::Arc::new(Probe::new(ProbeState::Pending));
        let settling = probe.clone();
        let thread = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            settling.settle(ProbeState::Gone);
        });
        assert_eq!(ProbeState::Gone, probe.wait_change(ProbeState::Pending, Duration::from_secs(5)));
        thread.join().unwrap();
    }
}
