//! Live messages held while the history requested with a subscription is
//! sent (D-106).
//!
//! A subscribe command with `history` installs the subscription, then reads
//! the history from the broker and sends it. A message published in between
//! is delivered live at once, before the history batch, and is in that batch
//! too: the client gets it twice, and out of order. So, as Durable Streams do
//! (D-089), the session holds the subscription's live messages from before
//! the subscription is installed until the history is sent, then delivers
//! those the history did not contain (another epoch, or an offset past the
//! last one it delivered for the stream), in arrival order.
//!
//! Held messages count toward the session's pending size limit
//! (`max_pending_size`), as queued ones do: a message that finds the
//! session's holds at the limit together disconnects the session as too slow,
//! and what was held is dropped, as an overflowing queue is. A session that
//! closes for any reason drops what it holds at once ([`LiveHolds::close`]).
//!
//! A replay of the stream's last message ([`LiveHolds::replayed`], D-252) also
//! leaves a mark at its position when the hold ends: a live message at or
//! before it that is still on its way (queued in the hub, or late from
//! pub/sub) would come after a newer one, and is dropped. The mark counts for
//! its stream and epoch only, and is kept until the subscription ends.
//!
//! With the memory, SQLite and NATS brokers, a stream that was dropped starts
//! again at offset 1 in the same epoch: a message at or before the mark is
//! then either late or new. The broker tells
//! ([`stream_incarnation`](cabby_core::broker::Broker::stream_incarnation)),
//! over the network for NATS, so it is not asked while a message is delivered:
//! the message starts a hold and the caller gets a [`Check`] to run on another
//! thread ([`LiveHolds::check`]). When the stream is still the one replayed,
//! what the mark covers is dropped. Otherwise the mark goes, and everything
//! held is delivered. So it is when the broker cannot be asked: a late message
//! does less harm than a lost one.
//!
//! Only sessions with a hold in progress or a mark look further than one
//! atomic load when a message is delivered.

use std::collections::HashMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering, fence};
use std::sync::{Arc, Mutex, PoisonError, TryLockError, Weak};

use cabby_core::broker::{Broker, BrokerError};
use cabby_core::common::StreamMessage;
use cabby_core::encoders::{EncodedMessageJson, SentFrame};

use super::Session;

/// A held message: its stream position (stream, epoch, offset), if it has
/// one, and its frame.
type Held = (Option<(String, String, u64)>, Arc<SentFrame>);

/// How many times [`Latest::read`] reads a stream that starts
/// again meanwhile.
const READ_ATTEMPTS: usize = 3;

/// The stream a message was read from, among those that had its name in the
/// same epoch.
#[derive(Clone)]
pub(crate) struct Incarnation {
    broker: Weak<dyn Broker>,
    number: i128,
}

impl Incarnation {
    /// Whether the broker still holds this one (it may wait for the network).
    fn is_current(&self, stream: &str) -> Result<bool, BrokerError> {
        let Some(broker) = self.broker.upgrade() else { return Ok(false) };
        Ok(unless_it_panics(|| broker.stream_incarnation(stream))? == Some(self.number))
    }
}

/// What `ask` gets from the broker. One that panics could not be asked: the
/// subscription that waits for the answer goes on without it.
fn unless_it_panics<T>(ask: impl FnOnce() -> Result<T, BrokerError>) -> Result<T, BrokerError> {
    catch_unwind(AssertUnwindSafe(ask)).unwrap_or_else(|_| Err(BrokerError { message: "the broker panicked".into() }))
}

/// The last message of a stream, to be sent to a new subscription.
pub(crate) struct Latest {
    pub(crate) msg: StreamMessage,
    /// Of the stream it was read from; `None`: its epoch tells.
    incarnation: Option<Incarnation>,
    /// How many messages the subscription held when the read began. They were
    /// stored before, so `msg` is newer, or one of them, whatever their offsets:
    /// the stream may have started again since.
    held: usize,
    /// Whether every server shares one history (D-146). With independent
    /// histories (memory, SQLite), a held message from another epoch came from
    /// another server and is not covered by the local replay.
    shared_history: bool,
}

impl Latest {
    /// Reads the last message of `stream`; `held` counts the messages held for
    /// the subscription. The broker is asked for the incarnation before and
    /// after the read, and the message is of that one when both answers are
    /// the same. Otherwise the stream started again meanwhile, and all is read
    /// again. It fails for a stream that does so at every attempt.
    pub(crate) fn read(
        stream: &str,
        broker: &Arc<dyn Broker>,
        held: impl Fn() -> usize,
    ) -> Result<Option<Self>, BrokerError> {
        unless_it_panics(|| {
            let shared_history = broker.shares_history();
            let mut before = broker.stream_incarnation(stream)?;
            for _ in 0..READ_ATTEMPTS {
                let held = held();
                let Some(msg) = broker.latest_message(stream)? else { return Ok(None) };
                if before.is_none() {
                    return Ok(Some(Self { msg, incarnation: None, held, shared_history }));
                }
                let after = broker.stream_incarnation(stream)?;
                if let Some(number) = after.filter(|number| *number != 0 && after == before) {
                    let incarnation = Some(Incarnation { broker: Arc::downgrade(broker), number });
                    return Ok(Some(Self { msg, incarnation, held, shared_history }));
                }
                before = after;
            }
            Err(BrokerError { message: format!("the stream started again during each of {READ_ATTEMPTS} reads") })
        })
    }
}

/// The position of the message a subscription's replay ended with.
struct Mark {
    stream: String,
    epoch: String,
    offset: u64,
    incarnation: Option<Incarnation>,
}

impl Mark {
    fn covers(&self, stream: &str, epoch: &str, offset: u64) -> bool {
        offset > 0 && offset <= self.offset && epoch == self.epoch && stream == self.stream
    }

    fn covers_held(&self, (position, _): &Held) -> bool {
        position.as_ref().is_some_and(|(stream, epoch, offset)| self.covers(stream, epoch, *offset))
    }
}

struct Hold {
    identifier: String,
    held: Vec<Held>,
    /// Bytes of the held frames.
    bytes: u64,
    /// The [`Check`] that ends it; `None`: the subscribe command does.
    check: Option<u64>,
}

/// Ends a hold on a message that is late, or of a stream that started again:
/// to be given to [`LiveHolds::check`] on a thread that may wait.
#[derive(Debug, PartialEq, Eq)]
#[must_use = "the hold lasts until the check is done"]
pub(super) struct Check {
    identifier: String,
    id: u64,
}

/// What [`LiveHolds::keep`] did with a message.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Keep {
    /// Its subscription is not held: it is to be delivered now.
    Deliver,
    /// Held until the history is sent.
    Held,
    /// Its subscription's replay covers it: it is not to be delivered.
    Covered,
    /// Held until the check tells whether the replay covers it.
    Check(Check),
    /// The session's holds had reached the pending size limit: they are over
    /// and what they held is dropped; the session is too slow.
    Full,
}

/// The holds of one session, and the marks its replays left.
#[derive(Default)]
struct State {
    holds: Vec<Hold>,
    /// By subscription identifier. Few sessions have any: the others keep a
    /// null pointer.
    marks: Option<Box<Marks>>,
}

#[derive(Default)]
struct Marks(HashMap<String, Mark>);

impl State {
    fn position(&self, identifier: &str) -> Option<usize> {
        self.holds.iter().position(|h| h.identifier == identifier)
    }

    /// The hold of `identifier` that `check` ends (`None`: the subscribe command).
    fn ended_by(&self, identifier: &str, check: Option<u64>) -> Option<usize> {
        self.holds.iter().position(|h| h.check == check && h.identifier == identifier)
    }

    /// Ends the hold at `i`; returns what it held.
    fn take(&mut self, i: usize) -> Vec<Held> {
        let hold = self.holds.swap_remove(i);
        if self.holds.is_empty() {
            self.holds = Vec::new();
        }
        hold.held
    }

    /// Bytes held for the session. Added up from the holds, of which there
    /// are few, so whatever ends one needs no accounting.
    fn bytes(&self) -> u64 {
        self.holds.iter().map(|h| h.bytes).sum()
    }

    fn mark(&self, identifier: &str) -> Option<&Mark> {
        self.marks.as_ref()?.0.get(identifier)
    }

    /// Delivers `held`, live messages of `identifier`, without those its mark
    /// covers. When the stream may have started again, the first of those and
    /// what follows are held for the check returned.
    fn deliver(
        &mut self,
        identifier: &str,
        mut held: Vec<Held>,
        mut deliver: impl FnMut(Arc<SentFrame>),
    ) -> Option<Check> {
        static CHECKS: AtomicU64 = AtomicU64::new(0);
        let mark = self.mark(identifier);
        let covers = |held: &Held| mark.is_some_and(|mark| mark.covers_held(held));
        let unsure = match mark {
            Some(Mark { incarnation: Some(_), .. }) => held.iter().position(covers).map(|i| held.split_off(i)),
            _ => None,
        };
        held.into_iter().filter(|held| !covers(held)).for_each(|(_, frame)| deliver(frame));
        let held = unsure?;
        let id = CHECKS.fetch_add(1, Ordering::Relaxed);
        let bytes = held.iter().map(|(_, frame)| frame.payload.len() as u64).sum();
        self.holds.push(Hold { identifier: identifier.to_owned(), held, bytes, check: Some(id) });
        Some(Check { identifier: identifier.to_owned(), id })
    }

    fn forget(&mut self, identifier: &str) {
        if let Some(marks) = &mut self.marks {
            marks.0.remove(identifier);
            if marks.0.is_empty() {
                self.marks = None;
            }
        }
    }

    /// Holds and marks.
    fn len(&self) -> usize {
        self.holds.len() + self.marks.as_ref().map_or(0, |marks| marks.0.len())
    }
}

/// The holds of one session.
#[derive(Default)]
pub(super) struct LiveHolds {
    /// [`State::len`], or the last one before the session closed.
    active: AtomicUsize,
    /// The session is closed: nothing is held any more.
    closed: AtomicBool,
    state: Mutex<State>,
}

impl LiveHolds {
    /// `deliver`, until the session closes (what it is given may overflow its
    /// queue): nothing follows the close frame.
    fn while_open(&self, mut deliver: impl FnMut(Arc<SentFrame>)) -> impl FnMut(Arc<SentFrame>) {
        move |frame| {
            if !self.is_closed() {
                deliver(frame);
            }
        }
    }

    /// Runs `change` with the state locked. When it ends the last hold, a
    /// message delivered from then on does not wait for the lock, so what was
    /// held has been delivered before. When the session closed meanwhile, maybe
    /// in `change` itself (what it delivers may overflow the session's queue),
    /// what is held is dropped.
    fn with<R>(&self, change: impl FnOnce(&mut State) -> R) -> R {
        let changed = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            let changed = change(&mut state);
            if !self.is_closed() {
                self.active.store(state.len(), Ordering::Release);
            }
            changed
        };
        self.drop_if_closed();
        changed
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Drops every hold and mark of a closed session, unless the lock is taken: who has it
    /// calls this after giving it back. The fence orders the flag and the lock
    /// between the two, so at least one of them sees the other.
    fn drop_if_closed(&self) {
        fence(Ordering::SeqCst);
        if !self.is_closed() {
            return;
        }
        let dropped = match self.state.try_lock() {
            Ok(mut state) => std::mem::take(&mut *state),
            Err(TryLockError::Poisoned(e)) => std::mem::take(&mut *e.into_inner()),
            Err(TryLockError::WouldBlock) => return,
        };
        drop(dropped);
    }

    /// The session closed: what is held is dropped, and nothing is held from
    /// now on. It never waits for the lock, which this thread may have: a session
    /// can close while it is given what was held.
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.drop_if_closed();
    }

    /// Whether any hold is in progress or any mark kept (one atomic load).
    pub fn is_active(&self) -> bool {
        self.active.load(Ordering::Acquire) > 0
    }

    /// Starts holding the live messages of the subscription `identifier`.
    pub fn start(&self, identifier: &str) {
        let hold = Hold { identifier: identifier.to_owned(), held: Vec::new(), bytes: 0, check: None };
        self.with(|state| state.holds.push(hold));
    }

    /// The subscription `identifier` ended: its mark goes, and what is held
    /// for a check.
    pub fn forget(&self, identifier: &str) {
        if !self.is_active() {
            return;
        }
        self.with(|state| {
            state.forget(identifier);
            state.holds.retain(|h| h.check.is_none() || h.identifier != identifier);
        });
    }

    /// Keeps `msg` if its subscription is held (`frame` encodes it), unless
    /// the session's holds have `limit` bytes already (0: no limit), as a
    /// session's queue takes no frame once it has `max_pending_size` bytes.
    pub fn keep(
        &self,
        msg: &dyn EncodedMessageJson,
        limit: u64,
        frame: impl FnOnce() -> Option<Arc<SentFrame>>,
    ) -> Keep {
        let Some(reply) = msg.as_reply() else { return Keep::Deliver };
        self.with(|state| {
            if self.is_closed() {
                return Keep::Covered;
            }
            let position = || {
                (reply.offset > 0 && !reply.epoch.is_empty())
                    .then(|| (reply.stream_id.clone(), reply.epoch.clone(), reply.offset))
            };
            let hold = state.position(&reply.identifier);
            if hold.is_none() {
                match state.mark(&reply.identifier) {
                    Some(mark) if mark.covers(&reply.stream_id, &reply.epoch, reply.offset) => {
                        if mark.incarnation.is_none() {
                            return Keep::Covered;
                        }
                    }
                    _ => return Keep::Deliver,
                }
            }
            if limit > 0 && state.bytes() >= limit {
                state.holds = Vec::new();
                return Keep::Full;
            }
            let frame = frame();
            let Some(i) = hold else {
                let Some(frame) = frame else { return Keep::Covered };
                let check = state.deliver(&reply.identifier, vec![(position(), frame)], |_| {});
                return check.map_or(Keep::Covered, Keep::Check);
            };
            if let Some(frame) = frame {
                let hold = &mut state.holds[i];
                hold.bytes += frame.payload.len() as u64;
                hold.held.push((position(), frame));
            }
            Keep::Held
        })
    }

    /// How many messages the hold of `identifier` has.
    pub fn held_for(&self, identifier: &str) -> usize {
        self.with(|state| state.position(identifier).map_or(0, |i| state.holds[i].held.len()))
    }

    /// How many messages are held (tests).
    #[cfg(test)]
    pub fn held(&self) -> usize {
        self.with(|state| state.holds.iter().map(|h| h.held.len()).sum())
    }

    /// Ends the hold of `identifier`: `deliver` gets the held messages that
    /// `history` (what was sent) does not contain, in arrival order, before
    /// any later message of the subscription is delivered.
    pub fn release(&self, identifier: &str, history: &[StreamMessage], deliver: impl FnMut(Arc<SentFrame>)) {
        if !self.is_active() {
            return;
        }
        let mut last: HashMap<(&str, &str), u64> = HashMap::new();
        for m in history {
            let offset = last.entry((m.stream.as_str(), m.epoch.as_str())).or_default();
            *offset = (*offset).max(m.offset);
        }
        let covers = |stream: &str, epoch: &str, offset| last.get(&(stream, epoch)).is_some_and(|last| offset <= *last);
        self.with(|state| {
            let Some(i) = state.ended_by(identifier, None) else { return };
            state
                .take(i)
                .into_iter()
                .filter(|(position, _)| {
                    !position.as_ref().is_some_and(|(stream, epoch, offset)| covers(stream, epoch, *offset))
                })
                .map(|(_, frame)| frame)
                .for_each(self.while_open(deliver));
        });
    }

    /// Ends the hold of `identifier` as [`LiveHolds::release`] does after
    /// `last`, the stream's last message, was sent, and drops the live
    /// messages it covers from now on too, until [`LiveHolds::forget`]. What
    /// was held before the read is covered. With an incarnation, what else
    /// `last` covers is dropped after a check.
    #[must_use = "the hold lasts until the check is done"]
    pub fn replayed(&self, identifier: &str, last: Latest, deliver: impl FnMut(Arc<SentFrame>)) -> Option<Check> {
        let Latest { msg, incarnation, held: before, shared_history } = last;
        self.with(|state| {
            // No hold: the session is closed.
            let i = state.ended_by(identifier, None)?;
            let covered = |(position, _): &Held| {
                position
                    .as_ref()
                    .is_some_and(|(stream, epoch, _)| *stream == msg.stream && (shared_history || *epoch == msg.epoch))
            };
            let held = state.take(i).into_iter().enumerate();
            let held = held.filter(|(n, held)| *n >= before || !covered(held)).map(|(_, held)| held).collect();
            let mark = Mark { stream: msg.stream, epoch: msg.epoch, offset: msg.offset, incarnation };
            state.marks.get_or_insert_default().0.insert(identifier.to_owned(), mark);
            state.deliver(identifier, held, self.while_open(deliver))
        })
    }

    /// Asks the broker whether the stream of a held message is still the one
    /// that was replayed, and delivers the held messages accordingly. Waits for the
    /// broker, without the lock. A message held meanwhile may be of a stream
    /// that started again since the answer: it is checked again. Returns the
    /// error of a broker that could not be asked.
    pub fn check(&self, mut check: Check, deliver: impl FnMut(Arc<SentFrame>)) -> Result<(), BrokerError> {
        let mut deliver = self.while_open(deliver);
        loop {
            // No hold: the subscription ended, or the session closed.
            let asked = self.with(|state| {
                let i = state.ended_by(&check.identifier, Some(check.id))?;
                let mark = state.mark(&check.identifier)?;
                Some((mark.stream.clone(), mark.incarnation.clone()?, state.holds[i].held.len()))
            });
            let Some((stream, incarnation, checked)) = asked else { return Ok(()) };
            let current = incarnation.is_current(&stream);

            let answered = self.with(|state| {
                let i = state.ended_by(&check.identifier, Some(check.id))?;
                let mut held = state.take(i);
                if let (Ok(true), Some(mark)) = (&current, state.mark(&check.identifier)) {
                    let later = held.split_off(checked);
                    held.retain(|held| !mark.covers_held(held));
                    held.into_iter().for_each(|(_, frame)| deliver(frame));
                    held = later;
                } else {
                    state.forget(&check.identifier);
                }
                Some(state.deliver(&check.identifier, held, &mut deliver))
            });
            match answered {
                Some(Some(next)) => check = next,
                Some(None) => return current.map(drop),
                None => return Ok(()),
            }
        }
    }
}

/// Ends a hold that is still in progress when dropped, delivering every held
/// message.
pub(crate) struct HoldGuard {
    session: Arc<Session>,
    identifier: String,
}

impl HoldGuard {
    pub(super) fn new(session: &Arc<Session>, identifier: &str) -> Self {
        Self { session: session.clone(), identifier: identifier.to_owned() }
    }
}

impl Drop for HoldGuard {
    fn drop(&mut self) {
        self.session.release_live(&self.identifier, &[]);
    }
}

#[cfg(test)]
mod tests {
    use cabby_core::broker::{Clock, Config, Memory};
    use cabby_core::common::{EncodedMessage, HistoryRequest, Reply};
    use cabby_core::encoders::CachedEncodedMessage;

    use super::super::test_support::{Fixture, Gate, OpenOnDrop, Stalled, wait_until};
    use super::super::{Executor, METRICS_DISCONNECTED_SLOW_CLIENTS, SessionOption};
    use super::*;
    use crate::pusher::users::{self, UserSubscription};

    /// D-106: a message published after the subscription is installed and
    /// before the history is read reaches the client once, in the history,
    /// after the confirmation. The pause: the pub/sub double delivers the
    /// stream's messages but holds the command until the test reports the
    /// subscription active (D-105).
    #[test]
    fn deviation_d106_a_live_message_inside_the_history_is_delivered_once_in_order() {
        let f = Fixture::with_history();
        f.pubsub.publish("chat", "m1");
        f.pubsub.publish("chat", "m2");
        let s = f.session("a");
        let history = HistoryRequest { since: 1, ..Default::default() };
        let subscribe = f.spawn_subscribe(&s, "chat", Some(history));
        f.pubsub.wait_requested("chat");
        wait_until("the command waits", || f.activations().waiting() > 0 || subscribe.is_finished());

        // The subscription is installed: m3 is delivered live (and stored).
        f.pubsub.deliver("chat");
        f.pubsub.publish("chat", "m3");
        wait_until("m3 reaches the session", || s.held_live() == 1 || !f.conn("a").messages().is_empty());
        assert_eq!(Vec::<String>::new(), f.conn("a").frames(), "sent before the confirmation and the history");

        f.pubsub.activate("chat");
        subscribe.join().unwrap();
        f.pubsub.publish("chat", "m4");
        f.conn("a").wait_frames(6);
        assert_eq!(
            vec![
                "confirm_subscription:chat",
                "message:m1@1",
                "message:m2@2",
                "message:m3@3",
                "confirm_history:chat",
                "message:m4@4"
            ],
            f.conn("a").frames()
        );
    }

    /// D-106: held messages count toward the session's pending size limit,
    /// as queued ones do: a message that finds the hold at the limit
    /// disconnects the session as too slow, and what was held is dropped.
    /// Before, a hold kept every message until the history was sent.
    #[test]
    fn deviation_d106_held_messages_up_to_the_pending_limit() {
        let f = Fixture::with_history();
        let s = f.client("a", vec![SessionOption::MaxPendingSize(500)]);
        f.node.authenticated(&s, "a");
        let history = HistoryRequest { since: 1, ..Default::default() };
        let subscribe = f.spawn_subscribe(&s, "chat", Some(history));
        f.pubsub.wait_requested("chat");
        wait_until("the command waits", || f.activations().waiting() > 0 || subscribe.is_finished());
        f.pubsub.deliver("chat");

        // Over 300 bytes each: two fit under the limit, the third finds it reached.
        let text = "x".repeat(300);
        for _ in 0..2 {
            f.pubsub.publish("chat", &text);
        }
        wait_until("two messages are held", || s.held_live() == 2 || s.is_closed());
        assert!(!s.is_closed());
        f.pubsub.publish("chat", &text);
        wait_until("the session is disconnected as too slow", || s.is_closed());
        assert_eq!(0, s.held_live(), "the held messages are dropped");

        assert_eq!(1, f.counter(METRICS_DISCONNECTED_SLOW_CLIENTS));
        f.conn("a").wait_frames(1);
        assert_eq!(vec!["disconnect:"], f.conn("a").frames(), "the disconnect message, and no held message");

        f.pubsub.activate("chat");
        subscribe.join().unwrap();
    }

    fn live(identifier: &str, stream: &str, epoch: &str, offset: u64) -> CachedEncodedMessage {
        CachedEncodedMessage::new(EncodedMessage::Reply(Reply {
            identifier: identifier.into(),
            stream_id: stream.into(),
            epoch: epoch.into(),
            offset,
            message: Some(serde_json::json!(offset)),
            ..Default::default()
        }))
    }

    fn frame(n: u8) -> Option<Arc<SentFrame>> {
        Some(Arc::new(SentFrame::text(vec![n])))
    }

    /// D-106: what the history covers is dropped (same stream and epoch, at or
    /// below the last offset sent); everything else is delivered in order,
    /// and other subscriptions are not held.
    #[test]
    fn deviation_d106_held_messages_follow_the_history() {
        let holds = LiveHolds::default();
        assert!(!holds.is_active());
        holds.start("chat");
        assert!(holds.is_active());
        assert_eq!(Keep::Deliver, holds.keep(&live("other", "a", "e", 1), 0, || frame(0)), "another subscription");
        assert_eq!(Keep::Held, holds.keep(&live("chat", "a", "e", 2), 0, || frame(1)));
        assert_eq!(Keep::Held, holds.keep(&live("chat", "a", "e", 3), 0, || frame(2)));
        assert_eq!(Keep::Held, holds.keep(&live("chat", "a", "f", 1), 0, || frame(3)), "another epoch");
        assert_eq!(Keep::Held, holds.keep(&live("chat", "b", "e", 2), 0, || frame(4)), "a stream without history");
        assert_eq!(Keep::Held, holds.keep(&live("chat", "a", "", 0), 0, || frame(5)), "no position");
        let history: Vec<StreamMessage> = [("a", "e", 1), ("a", "e", 2), ("c", "e", 9)]
            .iter()
            .map(|(stream, epoch, offset)| StreamMessage {
                stream: (*stream).into(),
                epoch: (*epoch).into(),
                offset: *offset,
                ..Default::default()
            })
            .collect();
        let mut delivered = Vec::new();
        holds.release("chat", &history, |f| delivered.push(f.payload[0]));
        assert_eq!(vec![2, 3, 4, 5], delivered);
        assert!(!holds.is_active());
        assert_eq!(Keep::Deliver, holds.keep(&live("chat", "a", "e", 4), 0, || frame(6)), "the hold is over");
        holds.release("chat", &[], |_| panic!("nothing is held"));
    }

    /// D-252: a replay drops the live messages it covers, held or later, in
    /// any order, until the subscription ends; those of another epoch, stream
    /// or subscription, and those without a position, are delivered.
    #[test]
    fn deviation_d252_a_replay_covers_live_messages_until_the_subscription_ends() {
        let holds = LiveHolds::default();
        let keep = |id: &str, stream: &str, epoch: &str, offset| {
            holds.keep(&live(id, stream, epoch, offset), 0, || frame(offset as u8))
        };
        let last = StreamMessage { stream: "s".into(), epoch: "e".into(), offset: 3, ..Default::default() };
        let latest = |held, shared_history| Latest { msg: last.clone(), incarnation: None, held, shared_history };
        holds.start("a");
        for (epoch, offset) in [("e", 2), ("e", 3), ("e", 5), ("f", 1), ("", 0), ("e", 4)] {
            assert_eq!(Keep::Held, keep("a", "s", epoch, offset));
        }
        let mut delivered = Vec::new();
        assert_eq!(None, holds.replayed("a", latest(0, true), |f| delivered.push(f.payload[0])));
        assert_eq!(vec![5, 1, 0, 4], delivered);

        for _ in 0..2 {
            assert_eq!([Keep::Covered, Keep::Covered], [keep("a", "s", "e", 1), keep("a", "s", "e", 3)]);
            for (id, stream, epoch, offset) in
                [("a", "s", "e", 4), ("a", "s", "f", 1), ("a", "t", "e", 1), ("b", "s", "e", 1), ("a", "s", "", 0)]
            {
                assert_eq!(Keep::Deliver, keep(id, stream, epoch, offset), "{id} {stream} {epoch} {offset}");
            }
        }
        holds.forget("b");
        assert_eq!(Keep::Covered, keep("a", "s", "e", 3));
        holds.forget("a");
        assert!(!holds.is_active());
        assert_eq!(Keep::Deliver, keep("a", "s", "e", 3));
        assert_eq!(None, holds.replayed("a", latest(0, true), |_| panic!("nothing is held")));
        assert!(!holds.is_active(), "no mark without a hold");

        // Held before the read: older than the last message, whatever the
        // offset. With shared history, another epoch on the same stream is
        // covered too (restarted stream); with independent histories, another
        // epoch came from another server and is kept.
        for (shared_history, expected) in [(true, vec![0, 1, 5, 2]), (false, vec![7, 0, 1, 5, 2])] {
            holds.start("a");
            let messages = [("s", "e", 9), ("s", "d", 7), ("s", "", 0), ("t", "e", 1), ("s", "e", 5), ("s", "f", 2)];
            for (stream, epoch, offset) in messages {
                assert_eq!(Keep::Held, keep("a", stream, epoch, offset));
            }
            assert_eq!([6, 0], [holds.held_for("a"), holds.held_for("b")]);
            let mut delivered = Vec::new();
            assert_eq!(None, holds.replayed("a", latest(4, shared_history), |f| delivered.push(f.payload[0])));
            assert_eq!(expected, delivered, "shared_history={shared_history}");
            holds.forget("a");
        }
    }

    /// D-106: a hold takes messages while it has fewer bytes than the limit;
    /// the next message ends it, and what it held is dropped.
    #[test]
    fn deviation_d106_a_hold_takes_no_message_once_it_has_the_limit() {
        let holds = LiveHolds::default();
        holds.start("chat");
        assert_eq!(Keep::Held, holds.keep(&live("chat", "a", "e", 1), 2, || frame(1)));
        assert_eq!(Keep::Held, holds.keep(&live("chat", "a", "e", 2), 2, || frame(2)));
        assert_eq!(2, holds.held());
        assert_eq!(Keep::Full, holds.keep(&live("chat", "a", "e", 3), 2, || frame(3)));
        assert!(!holds.is_active());
        assert_eq!(0, holds.held());
        holds.release("chat", &[], |_| panic!("nothing is held"));
    }

    /// D-251: an event of a user that arrives while the client signs in
    /// follows the answer to the sign-in, before which pusher-js drops it.
    #[test]
    fn deviation_d251_the_users_events_follow_the_sign_in() {
        let f = Fixture::new();
        let s = f.session("a");
        let command = UserSubscription::message("42", Some("{}".into()), SentFrame::text(r#"{"type":"signed_in"}"#));
        let stream = users::stream("42");
        let (node, session) = (f.node.clone(), s.clone());
        let sign_in = std::thread::spawn(move || Executor::handle_command(node.as_ref(), &session, &command));
        f.pubsub.wait_requested(&stream);
        wait_until("the sign-in waits", || f.activations().waiting() > 0 || sign_in.is_finished());

        // The hub has the subscription; the sign-in is not answered yet.
        f.pubsub.deliver(&stream);
        f.pubsub.publish(&stream, "early");
        wait_until("the event is held", || s.held_live() == 1 || !f.conn("a").frames().is_empty());
        f.pubsub.activate(&stream);
        sign_in.join().unwrap().unwrap();
        f.pubsub.publish(&stream, "late");
        f.conn("a").wait_frames(3);
        assert_eq!(["signed_in:", "message:early", "message:late"].map(String::from).to_vec(), f.conn("a").frames());
    }

    /// D-252: with a broker that starts dropped streams again in the same
    /// epoch, what a replay covers is held until the broker tells whether it is
    /// late or of a new stream. Only the check ends that hold, or the end of the
    /// subscription.
    #[test]
    fn deviation_d252_a_check_tells_late_messages_from_those_of_a_new_stream() {
        struct Ahead(AtomicU64);
        impl Clock for Ahead {
            fn now(&self) -> std::time::SystemTime {
                std::time::UNIX_EPOCH + std::time::Duration::from_secs(self.0.load(Ordering::SeqCst))
            }
        }
        let clock = Arc::new(Ahead(AtomicU64::new(1_000)));
        let memory = Arc::new(Memory::new(None, None, &Config::new(), clock.clone()));
        let broker: Arc<dyn Broker> = memory.clone();
        let store = |offset: u64| memory.store("s", b"x", offset, None).unwrap();
        store(3);
        let last = StreamMessage { offset: 3, epoch: "e".into(), ..broker.latest_message("s").unwrap().unwrap() };

        let holds = LiveHolds::default();
        let keep = |offset| holds.keep(&live("a", "s", "e", offset), 0, || frame(offset as u8));
        let ask = |check| {
            let mut delivered = Vec::new();
            holds.check(check, |f| delivered.push(f.payload[0])).unwrap();
            delivered
        };
        let held = |keep| match keep {
            Keep::Check(check) => check,
            keep => panic!("{keep:?}"),
        };
        let replay = |held: &[u64]| {
            holds.start("a");
            for offset in held {
                assert_eq!(Keep::Held, keep(*offset));
            }
            let mut delivered = Vec::new();
            let latest = Latest { msg: last.clone(), ..Latest::read("s", &broker, || 0).unwrap().unwrap() };
            let check = holds.replayed("a", latest, |f| delivered.push(f.payload[0]));
            (delivered, check)
        };

        // The same stream: late messages go, held with the subscription or later.
        let (delivered, check) = replay(&[4, 2, 5, 3]);
        assert_eq!(vec![4], delivered, "the others wait for the check");
        assert_eq!(vec![5], ask(check.unwrap()));
        for _ in 0..2 {
            let check = held(keep(2));
            assert_eq!([Keep::Held, Keep::Held], [keep(6), keep(3)]);
            holds.release("a", &[], |_| panic!("the subscribe command does not end it"));
            assert_eq!(vec![6], ask(check));
            assert_eq!(Keep::Deliver, keep(7));
        }

        // The subscription ends, or starts again, before the check.
        let check = held(keep(1));
        holds.forget("a");
        assert!(!holds.is_active());
        assert_eq!((Vec::new(), None), replay(&[]));
        let current = held(keep(2));
        assert_eq!(Vec::<u8>::new(), ask(check));
        assert_eq!(1, holds.held(), "an old check ends no later hold");
        assert_eq!(Vec::<u8>::new(), ask(current));

        // Another stream at the same offsets: all its messages are delivered.
        clock.0.fetch_add(10_000, Ordering::SeqCst);
        memory.expire();
        store(1);
        let check = held(keep(1));
        assert_eq!(Keep::Held, keep(2));
        assert_eq!(vec![1, 2], ask(check));
        assert!(!holds.is_active(), "the mark is gone");
        assert_eq!(Keep::Deliver, keep(3));
    }

    /// The pending size limit is for all the holds of the session: what one
    /// lets go makes room, and the message that finds them full ends them all.
    #[test]
    fn deviation_d252_the_holds_of_a_session_share_one_limit() {
        let holds = LiveHolds::default();
        let keep = |id: &str| holds.keep(&live(id, "s", "e", 1), 2, || frame(0));
        holds.start("a");
        holds.start("b");
        assert_eq!([Keep::Held, Keep::Held], [keep("a"), keep("b")]);
        holds.release("a", &[], |_| {});
        holds.start("c");
        assert_eq!(Keep::Held, keep("c"));
        assert_eq!(Keep::Deliver, keep("a"), "not held");
        assert_eq!(Keep::Full, keep("b"));
        assert!(!holds.is_active(), "every hold is over");
        assert_eq!(Keep::Deliver, keep("c"));
    }

    /// A session that closes frees what it holds, also when it closes while it
    /// is given held messages (its queue overflows), and holds nothing more.
    #[test]
    fn deviation_d252_a_closed_session_holds_nothing() {
        let holds = LiveHolds::default();
        let keep = |id: &str| {
            let kept = frame(0).unwrap();
            let weak = Arc::downgrade(&kept);
            (holds.keep(&live(id, "s", "e", 1), 0, || Some(kept)), weak)
        };
        holds.start("a");
        holds.start("b");
        assert_eq!(Keep::Held, keep("a").0);
        let (_, held) = keep("b");
        assert!(held.upgrade().is_some());
        let mut delivered = 0;
        holds.release("a", &[], |_| {
            delivered += 1;
            holds.close();
        });
        assert_eq!(1, delivered);
        assert!(held.upgrade().is_none(), "freed once the lock is given back");
        holds.start("c");
        let (kept, held) = keep("c");
        assert_eq!((Keep::Covered, true, 0), (kept, held.upgrade().is_none(), holds.held()));
    }

    /// Held messages that overflow the queue of a client that takes nothing
    /// disconnect it, and those left are dropped, not queued behind the close
    /// frame: after a history, a replay or a check.
    #[test]
    fn deviation_d252_nothing_held_follows_the_close_frame() {
        for end in ["history", "replay", "check"] {
            let f = Fixture::with_history();
            let gate = Arc::<Gate>::default();
            let _open = OpenOnDrop(vec![gate.clone()]);
            let s = f.session_over("a", Stalled::new(gate), Vec::new());
            let broker = f.node.broker();
            broker
                .handle_broadcast(&StreamMessage { stream: "s".into(), data: "1".into(), ..Default::default() })
                .unwrap();
            let mut latest = Latest::read("s", &broker, || 0).unwrap().unwrap();
            let _hold = s.hold_live("chat");
            // The first is covered by the replay: the check begins with it.
            let mut frames = Vec::new();
            for offset in 1..=5 {
                let msg = CachedEncodedMessage::new(EncodedMessage::Reply(Reply {
                    identifier: "chat".into(),
                    stream_id: "s".into(),
                    epoch: latest.msg.epoch.clone(),
                    offset,
                    message: Some(serde_json::json!("x".repeat(300))),
                    ..Default::default()
                }));
                cabby_core::hub::HubSession::send(&*s, &msg);
                frames.push(Arc::downgrade(&msg.fetch_with(&cabby_core::encoders::Json).unwrap()));
            }
            assert_eq!(5, s.held_live());
            assert!(frames.iter().all(|frame| frame.upgrade().is_some()));
            s.set_max_pending_size(200);
            match end {
                "history" => s.release_live("chat", std::slice::from_ref(&latest.msg)),
                "replay" => {
                    latest.incarnation = None;
                    s.replayed_live("chat", latest);
                }
                _ => s.replayed_live("chat", latest),
            }
            wait_until("the session is too slow", || s.is_closed());
            wait_until("what is left is dropped", || s.held_live() == 0 && frames[4].upgrade().is_none());
            assert_eq!(1, f.counter(METRICS_DISCONNECTED_SLOW_CLIENTS), "{end}");
        }
    }
}
