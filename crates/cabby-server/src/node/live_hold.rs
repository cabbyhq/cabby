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
//! (`max_pending_size`), as queued ones do: a message that finds a hold at
//! the limit disconnects the session as too slow, and what was held is
//! dropped, as an overflowing queue is.
//!
//! Only sessions with a hold in progress look further than one atomic load
//! when a message is delivered.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use cabby_core::common::StreamMessage;
use cabby_core::encoders::{EncodedMessageJson, SentFrame};

use super::Session;

/// A held message: its stream position (stream, epoch, offset), if it has
/// one, and its frame.
type Held = (Option<(String, String, u64)>, Arc<SentFrame>);

struct Hold {
    identifier: String,
    held: Vec<Held>,
    /// Bytes of the held frames.
    bytes: u64,
}

/// What [`LiveHolds::keep`] did with a message.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Keep {
    /// Its subscription is not held: it is to be delivered now.
    Deliver,
    /// Held until the history is sent.
    Held,
    /// Its hold had reached the pending size limit: the hold is over and
    /// what it held is dropped; the session is too slow.
    Full,
}

/// The holds of one session.
#[derive(Default)]
pub(super) struct LiveHolds {
    active: AtomicUsize,
    holds: Mutex<Vec<Hold>>,
}

impl LiveHolds {
    fn lock(&self) -> MutexGuard<'_, Vec<Hold>> {
        self.holds.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether any hold is in progress (one atomic load).
    pub fn is_active(&self) -> bool {
        self.active.load(Ordering::Acquire) > 0
    }

    /// Starts holding the live messages of the subscription `identifier`.
    pub fn start(&self, identifier: &str) {
        let mut holds = self.lock();
        holds.push(Hold { identifier: identifier.to_owned(), held: Vec::new(), bytes: 0 });
        self.active.store(holds.len(), Ordering::Release);
    }

    /// Keeps `msg` if its subscription is held (`frame` encodes it), unless
    /// the hold has `limit` bytes already (0: no limit), as a session's queue
    /// takes no frame once it has `max_pending_size` bytes.
    pub fn keep(
        &self,
        msg: &dyn EncodedMessageJson,
        limit: u64,
        frame: impl FnOnce() -> Option<Arc<SentFrame>>,
    ) -> Keep {
        let Some(reply) = msg.as_reply() else { return Keep::Deliver };
        let mut holds = self.lock();
        let Some(i) = holds.iter().position(|h| h.identifier == reply.identifier) else { return Keep::Deliver };
        if limit > 0 && holds[i].bytes >= limit {
            self.end(&mut holds, i, drop);
            return Keep::Full;
        }
        let hold = &mut holds[i];
        let position = (reply.offset > 0 && !reply.epoch.is_empty())
            .then(|| (reply.stream_id.clone(), reply.epoch.clone(), reply.offset));
        if let Some(frame) = frame() {
            hold.bytes += frame.payload.len() as u64;
            hold.held.push((position, frame));
        }
        Keep::Held
    }

    /// How many messages are held (tests).
    #[cfg(test)]
    pub fn held(&self) -> usize {
        self.lock().iter().map(|h| h.held.len()).sum()
    }

    /// Ends the hold of `identifier`: `deliver` gets the held messages that
    /// `history` (what was sent) does not contain, in arrival order, before
    /// any later message of the subscription is delivered.
    pub fn release(&self, identifier: &str, history: &[StreamMessage], mut deliver: impl FnMut(Arc<SentFrame>)) {
        if !self.is_active() {
            return;
        }
        let mut holds = self.lock();
        let Some(i) = holds.iter().position(|h| h.identifier == identifier) else { return };
        let mut last: HashMap<(&str, &str), u64> = HashMap::new();
        for m in history {
            let offset = last.entry((m.stream.as_str(), m.epoch.as_str())).or_default();
            *offset = (*offset).max(m.offset);
        }
        self.end(&mut holds, i, |(position, frame)| {
            let covered = position.is_some_and(|(stream, epoch, offset)| {
                last.get(&(stream.as_str(), epoch.as_str())).is_some_and(|last| offset <= *last)
            });
            if !covered {
                deliver(frame);
            }
        });
    }

    /// Ends the hold at `i`, handing its messages to `each` in arrival order
    /// before the hold stops counting as active (a message delivered
    /// meanwhile waits for the lock, and comes after them).
    fn end(&self, holds: &mut Vec<Hold>, i: usize, each: impl FnMut(Held)) {
        holds.swap_remove(i).held.into_iter().for_each(each);
        if holds.is_empty() {
            *holds = Vec::new();
        }
        self.active.store(holds.len(), Ordering::Release);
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
    use cabby_core::common::{EncodedMessage, HistoryRequest, Reply};
    use cabby_core::encoders::CachedEncodedMessage;

    use super::super::test_support::{Fixture, wait_until};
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
}
