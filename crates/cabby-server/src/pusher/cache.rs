//! Pusher cache channels (D-252), opt-in: a new subscriber gets the
//! channel's last event, which the broker's history keeps.
//!
//! The node holds the subscription's live events from before it installs the
//! subscription (as for a requested history, D-106), and reads the last event
//! once the subscription is active and before it confirms it. Then it sends
//! `pusher_internal:subscription_succeeded`, the last event (or
//! [`CACHE_MISS_TYPE`]) and the held events after it. So an event published
//! once the client has the confirmation is always delivered, and live events
//! up to the replayed one never follow it, however late they come, unless
//! their stream started again.

use std::sync::Arc;

use cabby_core::broker::{Broker, BrokerError};
use cabby_core::common::{Reply, StreamMessage};
use cabby_core::encoders::SentFrame;
use cabby_core::log_warn;

use super::webhooks::Hooks;
use super::{Encoder, JsonRef, frame, identifier_to_channel, is_cache_channel};
use crate::node::{Latest, Session};

/// Sent to a subscriber of a cache channel that has no last event. It has no
/// `data`: pusher-js calls its handlers with `undefined`.
pub const CACHE_MISS_TYPE: &str = "pusher:cache_miss";

/// The webhook event for a [`CACHE_MISS_TYPE`].
pub(crate) const CACHE_MISS_WEBHOOK: &str = "cache_miss";

/// Prefixes of the events the server itself sends.
const RESERVED_EVENT_PREFIXES: [&str; 2] = ["pusher:", "pusher_internal:"];

/// Whether `reply` carries an event an application sent to Pusher clients: it
/// has a name, and not one of the protocol's. A broadcast in another form (to
/// Action Cable clients of the same stream) and a presence event are not.
fn is_application_event(reply: &Reply) -> bool {
    JsonRef::of(reply)
        .filter(|message| message.is_object())
        .and_then(|message| message.get("event")?.as_str())
        .is_some_and(|name| !name.is_empty() && !RESERVED_EVENT_PREFIXES.iter().any(|p| name.starts_with(p)))
}

/// The frame of the last event, as its live subscribers got it.
fn event_frame(msg: &StreamMessage, identifier: &str) -> Option<SentFrame> {
    let reply = msg.to_reply_for(identifier);
    if !is_application_event(&reply) {
        return None;
    }
    Encoder::new().encode_message(&reply).ok().flatten()
}

/// The last event owed to a new subscriber of a cache channel.
pub(crate) struct Replay {
    channel: String,
}

impl Replay {
    /// `None` when `identifier` is not of a cache channel.
    pub(crate) fn of(identifier: &str) -> Option<Self> {
        identifier_to_channel(identifier)
            .ok()
            .filter(|channel| is_cache_channel(channel))
            .map(|channel| Self { channel })
    }

    /// Reads the last event of the channel for the subscription `identifier`
    /// of `session`, whose live events are held.
    pub(crate) fn read(self, broker: &Arc<dyn Broker>, session: &Session, identifier: &str) -> LastEvent {
        let latest = Latest::read(&self.channel, broker, || session.held_for(identifier));
        let event = latest.map(|latest| {
            let latest = latest?;
            event_frame(&latest.msg, identifier).map(|frame| (latest, frame))
        });
        LastEvent { channel: self.channel, event }
    }
}

/// What the broker had for a [`Replay`].
pub(crate) struct LastEvent {
    channel: String,
    event: Result<Option<(Latest, SentFrame)>, BrokerError>,
}

impl LastEvent {
    /// Sends the last event, or [`CACHE_MISS_TYPE`], to the subscriber that
    /// was just confirmed, then the live events held meanwhile.
    ///
    /// When the broker could not be read the subscription stands (live events
    /// reach it) and the client gets [`CACHE_MISS_TYPE`], for which it loads
    /// its state elsewhere. No webhook is sent then: whether the channel has a
    /// last event is not known.
    pub(crate) fn send(self, session: &Session, identifier: &str, hooks: Option<&Hooks>) {
        if session.is_closed() {
            return;
        }
        let miss = || {
            session.send_frame(frame(CACHE_MISS_TYPE, None::<()>, &self.channel));
            // Nothing was replayed: every held event follows.
            session.release_live(identifier, &[]);
        };
        match self.event {
            Ok(Some((latest, frame))) => {
                session.send_frame(frame);
                session.replayed_live(identifier, latest);
            }
            Ok(None) => {
                miss();
                if let Some(hooks) = hooks {
                    hooks.cache_miss(&self.channel);
                }
            }
            Err(e) => {
                miss();
                log_warn!(session.logger(), "failed to read the last event of a cache channel",
                    "channel" => self.channel.as_str(), "error" => e.message);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stored(data: &str) -> StreamMessage {
        StreamMessage { stream: "cache-x".into(), data: data.into(), offset: 3, epoch: "e".into(), meta: None }
    }

    fn replayed(data: &str) -> Option<String> {
        let identifier = super::super::channel_to_identifier("cache-x");
        event_frame(&stored(data), &identifier).map(|f| String::from_utf8(f.payload.to_vec()).unwrap())
    }

    /// D-252: a replayed event is the frame its live subscribers got, numbers
    /// included, without its position.
    #[test]
    fn deviation_d252_a_replayed_event_is_the_live_frame() {
        assert_eq!(
            Some(r#"{"event":"e","data":"{\"a\":1}","channel":"cache-x"}"#.to_owned()),
            replayed(r#"{"event":"e","data":"{\"a\":1}"}"#)
        );
        assert_eq!(
            Some(r#"{"event":"e","data":{"n":12345678901234567890},"channel":"cache-x"}"#.to_owned()),
            replayed(r#"{"event":"e","data":{"n":12345678901234567890}}"#)
        );
    }

    /// D-252: only events of the application are replayed.
    #[test]
    fn deviation_d252_other_messages_are_not_replayed() {
        for data in [
            "plain text",
            "null",
            "[1]",
            r#"{"body":"for Action Cable"}"#,
            r#"{"event":""}"#,
            r#"{"event":7}"#,
            r#"{"type":"join","id":"1","info":{}}"#,
            r#"{"event":"pusher:cache_miss"}"#,
            r#"{"event":"pusher_internal:member_added","data":"{}"}"#,
        ] {
            assert_eq!(None, replayed(data), "{data}");
        }
    }
}
