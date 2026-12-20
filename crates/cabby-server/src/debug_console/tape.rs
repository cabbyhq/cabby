//! The console's event tape: the most recent events, kept in memory, and a
//! live feed of new ones.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

use cabby_core::common::{StreamMessage, filtered_identifier};
use cabby_core::hub::Transition;
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;

use crate::node::Session;

/// How much of a payload an event keeps.
pub const PAYLOAD_PREVIEW_BYTES: usize = 4096;
/// How much of a name or summary an event keeps: clients choose some of them.
const TEXT_BYTES: usize = 512;
/// Live events a reader may fall behind by before it goes back to the tape.
const LIVE_BUFFER: usize = 256;

/// What an event reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Broadcast,
    Subscribe,
    Unsubscribe,
    Connect,
    Disconnect,
    Error,
    Webhook,
}

/// The protocol an event belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Protocol {
    Pusher,
    ActionCable,
    Sse,
    Ds,
    System,
}

/// The protocol of `session`'s connection.
pub(crate) fn session_protocol(session: &Session) -> Protocol {
    if session.is_pusher() {
        return Protocol::Pusher;
    }
    match session.encoder_id() {
        id if id.starts_with("sse") => Protocol::Sse,
        id if id.starts_with("ds") => Protocol::Ds,
        _ => Protocol::ActionCable,
    }
}

/// A recorded event, as the console's API returns it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DebugEvent {
    pub id: u64,
    pub ts_ms: u64,
    pub kind: Kind,
    pub protocol: Protocol,
    /// The stream or Pusher channel (empty: none).
    pub channel: String,
    pub event: String,
    pub summary: String,
    /// The start of the payload, at most [`PAYLOAD_PREVIEW_BYTES`].
    pub payload_preview: String,
    /// Whether the payload is longer than its preview.
    pub truncated: bool,
}

/// What a caller records; the tape adds the number and the time.
pub(crate) struct NewEvent<'a> {
    pub kind: Kind,
    pub protocol: Protocol,
    pub channel: &'a str,
    pub event: &'a str,
    pub summary: &'a str,
    pub payload: &'a str,
}

struct Ring {
    events: VecDeque<Arc<DebugEvent>>,
    last_id: u64,
}

/// The last `capacity` events. Recording takes one short lock and never
/// waits for a reader, so the node may record while it holds its own locks.
pub struct DebugTape {
    ring: Mutex<Ring>,
    live: broadcast::Sender<Arc<DebugEvent>>,
    capacity: usize,
    /// Whether broadcasts may be Pusher events.
    pusher: bool,
}

/// The first `max` bytes of `text`, less a character they would split.
fn preview(text: &str, max: usize) -> &str {
    &text[..text.floor_char_boundary(max)]
}

impl DebugTape {
    pub fn new(capacity: usize, pusher: bool) -> Self {
        Self {
            ring: Mutex::new(Ring { events: VecDeque::with_capacity(capacity.min(1024)), last_id: 0 }),
            live: broadcast::Sender::new(LIVE_BUFFER),
            capacity: capacity.max(1),
            pusher,
        }
    }

    fn ring(&self) -> MutexGuard<'_, Ring> {
        self.ring.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn record(&self, new: NewEvent<'_>) {
        let ts_ms = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis();
        let payload = preview(new.payload, PAYLOAD_PREVIEW_BYTES);
        let mut event = DebugEvent {
            id: 0,
            ts_ms: u64::try_from(ts_ms).unwrap_or(u64::MAX),
            kind: new.kind,
            protocol: new.protocol,
            channel: preview(new.channel, TEXT_BYTES).to_owned(),
            event: preview(new.event, TEXT_BYTES).to_owned(),
            summary: preview(new.summary, TEXT_BYTES).to_owned(),
            payload_preview: payload.to_owned(),
            truncated: payload.len() < new.payload.len(),
        };
        let oldest = {
            let mut ring = self.ring();
            ring.last_id += 1;
            event.id = ring.last_id;
            let event = Arc::new(event);
            let oldest = if ring.events.len() >= self.capacity { ring.events.pop_front() } else { None };
            ring.events.push_back(Arc::clone(&event));
            // Under the lock, so the feed has the tape's order. Fails without readers.
            let _ = self.live.send(event);
            oldest
        };
        // Freed once the lock is released.
        drop(oldest);
    }

    /// A stream message on its way to the node's sessions.
    pub(crate) fn broadcast(&self, msg: &StreamMessage) {
        let meta = msg.meta.as_ref();
        let pusher = if self.pusher { pusher_event(&msg.data) } else { None };
        let (event, summary) = match (&pusher, meta) {
            (Some(name), _) => (name.as_str(), "Pusher event"),
            (None, Some(meta)) if meta.whisper => ("whisper", "Whisper"),
            (None, Some(meta)) if !meta.broadcast_type.is_empty() => (meta.broadcast_type.as_str(), "Stream message"),
            _ => ("", "Stream message"),
        };
        self.record(NewEvent {
            kind: Kind::Broadcast,
            protocol: if pusher.is_some() { Protocol::Pusher } else { Protocol::ActionCable },
            channel: &msg.stream,
            event,
            summary,
            payload: &msg.data,
        });
    }

    /// The first subscription to a stream under an identifier, or the end of
    /// the last one (a [`cabby_core::hub::Hub::observe_subscriptions`] call).
    pub(crate) fn subscription(&self, stream: &str, identifier: &str, transition: Transition) {
        let pusher = crate::pusher::is_pusher_identifier(identifier);
        let (kind, summary) = match transition {
            Transition::Occupied => (Kind::Subscribe, "First subscriber joined"),
            Transition::Vacated => (Kind::Unsubscribe, "Last subscriber left"),
        };
        self.record(NewEvent {
            kind,
            protocol: if pusher { Protocol::Pusher } else { Protocol::ActionCable },
            channel: stream,
            event: "",
            summary,
            payload: &filtered_identifier(identifier).filtered(),
        });
    }

    /// Something about a session: its connection, its end or a failed call.
    pub(crate) fn session(&self, session: &Session, kind: Kind, event: &str, summary: &str) {
        let details = serde_json::json!({ "sid": session.get_id(), "identifiers": session.get_identifiers() });
        self.record(NewEvent {
            kind,
            protocol: session_protocol(session),
            channel: "",
            event,
            summary,
            payload: &details.to_string(),
        });
    }

    /// What became of webhook events: `sent`, `failed` or `dropped`.
    pub(crate) fn webhook(&self, outcome: &str, channel: &str, summary: &str, payload: &str) {
        self.record(NewEvent {
            kind: Kind::Webhook,
            protocol: Protocol::Pusher,
            channel,
            event: outcome,
            summary,
            payload,
        });
    }

    pub(crate) fn capacity(&self) -> usize {
        self.capacity
    }

    /// The numbers of the oldest event kept and of the last one recorded (0: none).
    pub(crate) fn range(&self) -> (u64, u64) {
        let ring = self.ring();
        (ring.events.front().map_or(0, |e| e.id), ring.last_id)
    }

    /// The oldest `limit` events numbered above `after`. A number the tape
    /// has not reached comes from before a restart: every event follows it.
    pub(crate) fn after(&self, after: u64, limit: usize) -> VecDeque<Arc<DebugEvent>> {
        let ring = self.ring();
        let after = if after > ring.last_id { 0 } else { after };
        let start = ring.events.partition_point(|e| e.id <= after);
        ring.events.iter().skip(start).take(limit).cloned().collect()
    }

    /// The last `limit` events, oldest first.
    pub(crate) fn latest(&self, limit: usize) -> VecDeque<Arc<DebugEvent>> {
        let ring = self.ring();
        let skip = ring.events.len().saturating_sub(limit);
        ring.events.iter().skip(skip).cloned().collect()
    }

    /// The events recorded from now on.
    pub(crate) fn subscribe(&self) -> broadcast::Receiver<Arc<DebugEvent>> {
        self.live.subscribe()
    }
}

impl std::fmt::Debug for DebugTape {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DebugTape").field("capacity", &self.capacity).finish_non_exhaustive()
    }
}

/// The event name of a Pusher broadcast (`{"event":"…","data":"…"}`, as the
/// REST API publishes it); `None` for any other message.
fn pusher_event(data: &str) -> Option<String> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Broadcast {
        event: String,
        #[serde(rename = "data")]
        _data: serde::de::IgnoredAny,
    }
    if !data.starts_with("{\"event\":\"") {
        return None;
    }
    serde_json::from_str::<Broadcast>(data).ok().map(|b| b.event)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(tape: &DebugTape, payload: &str) {
        tape.webhook("sent", "room", "summary", payload);
    }

    fn ids(events: &VecDeque<Arc<DebugEvent>>) -> Vec<u64> {
        events.iter().map(|e| e.id).collect()
    }

    #[test]
    fn deviation_d248_the_tape_keeps_the_last_events() {
        let tape = DebugTape::new(3, false);
        assert_eq!((0, 0), tape.range());
        for _ in 0..5 {
            record(&tape, "{}");
        }
        assert_eq!((3, 5), tape.range());
        assert_eq!(vec![3, 4, 5], ids(&tape.latest(10)));
        assert_eq!(vec![4, 5], ids(&tape.latest(2)));
        assert_eq!(vec![3, 4, 5], ids(&tape.after(0, 10)));
        assert_eq!(vec![4], ids(&tape.after(3, 1)));
        assert_eq!(Vec::<u64>::new(), ids(&tape.after(5, 10)));
        assert_eq!(vec![3, 4, 5], ids(&tape.after(99, 10)), "a number from before a restart");
    }

    #[test]
    fn deviation_d248_payload_previews_end_at_a_character() {
        let tape = DebugTape::new(10, false);
        let exact = "x".repeat(PAYLOAD_PREVIEW_BYTES);
        record(&tape, &exact);
        record(&tape, &format!("{exact}x"));
        // The last character starts one byte before the limit.
        record(&tape, &format!("{}é", &exact[1..]));
        record(&tape, &format!("{}🚕", &exact[1..]));
        let events = tape.latest(10);
        assert_eq!((exact.len(), false), (events[0].payload_preview.len(), events[0].truncated));
        assert_eq!((exact.len(), true), (events[1].payload_preview.len(), events[1].truncated));
        for event in [&events[2], &events[3]] {
            assert_eq!((&exact[1..], true), (event.payload_preview.as_str(), event.truncated));
        }
        tape.webhook("sent", &"é".repeat(600), "", "");
        assert_eq!("é".repeat(256), tape.latest(1)[0].channel);
    }

    #[test]
    fn deviation_d248_the_live_feed_has_the_order_of_the_tape() {
        let tape = DebugTape::new(1000, false);
        let mut live = tape.subscribe();
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| (0..50).for_each(|_| record(&tape, "{}")));
            }
        });
        let seen: Vec<u64> = std::iter::from_fn(|| live.try_recv().ok()).map(|e| e.id).collect();
        assert_eq!((1..=200).collect::<Vec<_>>(), seen);
    }

    #[test]
    fn deviation_d248_broadcasts_are_told_apart_by_their_form() {
        let message =
            |data: &str, meta| StreamMessage { stream: "s".into(), data: data.into(), meta, ..Default::default() };
        let event = |pusher, msg: &StreamMessage| {
            let tape = DebugTape::new(1, pusher);
            tape.broadcast(msg);
            let event = tape.latest(1).pop_front().unwrap();
            (event.protocol, event.event.clone())
        };
        let sent = message(r#"{"event":"new \"msg\"","data":"{}"}"#, None);
        assert_eq!((Protocol::Pusher, "new \"msg\"".into()), event(true, &sent));
        assert_eq!((Protocol::ActionCable, String::new()), event(false, &sent));
        for data in [r#"{"event":"a","data":1,"more":2}"#, r#"{"event":1}"#, "\"text\"", "not json"] {
            assert_eq!((Protocol::ActionCable, String::new()), event(true, &message(data, None)), "{data}");
        }
        let whisper = cabby_core::common::StreamMessageMetadata { whisper: true, ..Default::default() };
        assert_eq!((Protocol::ActionCable, "whisper".into()), event(true, &message("{}", Some(whisper))));
    }

    /// Signed stream names are masked as they are in logs.
    #[test]
    fn deviation_d248_identifiers_are_filtered() {
        let tape = DebugTape::new(1, true);
        let digest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        tape.subscription("s", &format!(r#"{{"signed_stream_name":"InMi--{digest}"}}"#), Transition::Occupied);
        let event = tape.latest(1).pop_front().unwrap();
        assert_eq!((Kind::Subscribe, Protocol::ActionCable), (event.kind, event.protocol));
        assert!(!event.payload_preview.contains(digest), "{}", event.payload_preview);
        tape.subscription("s", &crate::pusher::channel_to_identifier("s"), Transition::Vacated);
        let event = tape.latest(1).pop_front().unwrap();
        assert_eq!((Kind::Unsubscribe, Protocol::Pusher), (event.kind, event.protocol));
    }
}
