//! Cross-node pub/sub interfaces and the single-node subscriber (upstream package
//! `pubsub`). Redis and NATS subscribers live in `cabby_server::pubsub`.

use std::sync::Arc;
use std::sync::mpsc::Sender;

use crate::broker::{Broadcaster, Broker};
use crate::common::{PubSubMessage, RemoteCommandMessage, StreamMessage, WHISPER_COMMAND};
use crate::logger::{LogValue, LogValuer, Logger, compact_value_bytes};

mod activations;
mod catch_up;

pub use activations::Activations;
pub use catch_up::{
    Backlog, CATCH_UP_DEADLINE, CatchUp, DROP_ROUND_SPACING, Dropped, Generation, HOLD_BYTES, HOLD_LIMIT, READERS,
    SEED_BATCH, SEED_COOLDOWN, SEED_DELAY, SEED_QUEUE_LIMIT, SEED_TRIES,
};

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct PubSubError(pub String);

/// Upstream `RemoteCommandMessage.LogValue()`: the command and the raw payload.
pub fn remote_command_log_value(m: &RemoteCommandMessage) -> LogValue {
    m.log_value()
}

/// What subscribers log as a published message's `data` (upstream passes the
/// message, a `slog.LogValuer`).
pub enum Published<'a> {
    Stream(&'a StreamMessage),
    Command(&'a RemoteCommandMessage),
}

impl Published<'_> {
    pub fn log_value(&self) -> LogValue {
        match self {
            Published::Stream(m) => LogValuer::log_value(*m),
            Published::Command(m) => remote_command_log_value(m),
        }
    }
}

/// Hands `publish` what a subscriber publishes on `msg`'s stream channel
/// and its JSON: the message, or for a whisper (`meta.whisper`) the
/// [`crate::common::WHISPER_COMMAND`] carrying it. On the stream's channel a whisper stays
/// in order with the stream's other messages from the same server; a server
/// that does not know the command delivers it to nobody. A whisper with
/// `meta.whisper_compat_0_5` is published as the message itself: Cabby 0.5
/// servers deliver it to every subscriber of the stream, and newer ones read
/// `"whisper": true` in its metadata and deliver it as a whisper.
pub fn stream_publication<R>(msg: &StreamMessage, publish: impl FnOnce(Published<'_>, Vec<u8>) -> R) -> R {
    if msg.meta.as_ref().is_some_and(|m| m.whisper && !m.whisper_compat_0_5) {
        let cmd = RemoteCommandMessage::whisper(msg);
        let json = crate::gojson::to_vec(&cmd);
        publish(Published::Command(&cmd), json)
    } else {
        publish(Published::Stream(msg), crate::gojson::to_vec(msg))
    }
}

/// A pub/sub message as a subscriber hands it to the node.
#[derive(Debug, PartialEq)]
pub enum Received {
    Stream(StreamMessage),
    /// The whisper a [`WHISPER_COMMAND`] carries (D-155), to deliver as a
    /// stream message.
    Whisper(StreamMessage),
    /// Any other remote command, a whisper command that does not decode
    /// included (the node reports it).
    Command(RemoteCommandMessage),
    /// Not delivered.
    Batch(Vec<StreamMessage>),
}

impl From<PubSubMessage> for Received {
    fn from(msg: PubSubMessage) -> Self {
        match msg {
            PubSubMessage::Stream(m) => Received::Stream(m),
            PubSubMessage::Batch(b) => Received::Batch(b),
            PubSubMessage::RemoteCommand(cmd) if cmd.command == WHISPER_COMMAND => {
                cmd.to_whisper_message().map_or(Received::Command(cmd), Received::Whisper)
            }
            PubSubMessage::RemoteCommand(cmd) => Received::Command(cmd),
        }
    }
}

/// What a pub/sub channel carries (D-212).
pub enum Carries<'a> {
    /// The internal channel: remote commands, and messages for any stream.
    Anything,
    /// A stream's channel, or one that streams share (a Postgres shard): the
    /// messages and whispers of the streams it accepts.
    Streams(&'a dyn Fn(&str) -> bool),
}

impl Received {
    /// Whether it belongs on a channel that carries `carries`: a stream's
    /// channel takes the messages and whispers of its streams only (a
    /// batch, which is not delivered, goes anywhere).
    pub fn belongs_on(&self, carries: &Carries<'_>) -> bool {
        match (carries, self) {
            (Carries::Anything, _) | (_, Received::Batch(_)) => true,
            (Carries::Streams(accepts), Received::Stream(m) | Received::Whisper(m)) => accepts(&m.stream),
            (Carries::Streams(_), Received::Command(_)) => false,
        }
    }

    /// Hands it to `node`, logged at debug level as received on `channel`:
    /// a stream message or whisper to broadcast, a command to execute. A
    /// batch is not delivered.
    pub fn deliver(self, node: &dyn Handler, log: &Logger, channel: &str) {
        match self {
            Received::Stream(msg) => {
                crate::log_debug!(log, "received broadcast message", "channel" => channel);
                node.broadcast(&msg);
            }
            Received::Whisper(msg) => {
                crate::log_debug!(log, "received remote command", "channel" => channel);
                node.broadcast(&msg);
            }
            Received::Command(cmd) => {
                crate::log_debug!(log, "received remote command", "channel" => channel);
                node.execute_remote_command(&cmd);
            }
            Received::Batch(_) => {}
        }
    }
}

/// Drops `payload`, which arrived on `channel` and does not belong there
/// ([`Received::belongs_on`]): logged at debug level and counted by the
/// node ([`Handler::misrouted`]).
pub fn drop_misrouted(node: &dyn Handler, log: &Logger, channel: &str, payload: &[u8]) {
    crate::log_debug!(log, "dropped a message that does not belong on its channel",
        "channel" => channel, "data" => compact_value_bytes(payload).log_value());
    node.misrouted();
}

/// Receives messages from pub/sub (upstream `pubsub.Handler`, implemented by the
/// node). Messages are borrowed, as upstream passes pointers.
pub trait Handler: Send + Sync {
    fn broadcast(&self, msg: &StreamMessage);
    fn execute_remote_command(&self, cmd: &RemoteCommandMessage);

    /// Where a subscriber reports the stream subscriptions that are not
    /// active yet, so the node waits for them before confirming a
    /// subscription (D-105). `None` (the default): nothing waits.
    fn activations(&self) -> Option<Arc<Activations>> {
        None
    }

    /// The broker a subscriber reads the messages its clients missed from,
    /// after its connection comes back ([`CatchUp`], D-146): one whose
    /// history all servers share. `None` (the default): nothing is read.
    fn shared_history(&self) -> Option<Arc<dyn Broker>> {
        None
    }

    /// Counts a message that a subscriber dropped because it arrived on a
    /// channel it does not belong on ([`drop_misrouted`], D-212). The
    /// default counts nothing.
    fn misrouted(&self) {}
}

/// Subscribes to individual streams and publishes messages to streams
/// (upstream `pubsub.Subscriber`).
pub trait Subscriber: Send + Sync {
    /// Starts the subscriber; fatal errors after start are sent to `done`.
    fn start(&self, done: Sender<PubSubError>) -> Result<(), PubSubError>;
    fn shutdown(&self) -> Result<(), PubSubError>;
    /// Stops with the time left before the runner's shutdown deadline.
    fn shutdown_within(&self, _remaining: std::time::Duration) -> Result<(), PubSubError> {
        self.shutdown()
    }
    fn broadcast(&self, msg: &StreamMessage);
    fn broadcast_command(&self, cmd: &RemoteCommandMessage);
    fn subscribe(&self, stream: &str);
    fn unsubscribe(&self, stream: &str);
    fn is_multi_node(&self) -> bool;

    /// Why this subscriber cannot carry `stream`, if it cannot: the node
    /// rejects subscriptions that would stream from it. `None` (the
    /// default): every stream can be carried.
    fn stream_refusal(&self, _stream: &str) -> Option<&'static str> {
        None
    }
}

/// Single-node subscriber used with legacy broadcasters (upstream
/// `pubsub.LegacySubscriber`): publications go straight back to the node and
/// subscriptions are no-ops.
pub struct LegacySubscriber {
    node: Arc<dyn Handler>,
}

impl LegacySubscriber {
    /// Upstream `NewLegacySubscriber(node)`.
    pub fn new(node: Arc<dyn Handler>) -> Self {
        Self { node }
    }
}

impl Subscriber for LegacySubscriber {
    fn start(&self, _done: Sender<PubSubError>) -> Result<(), PubSubError> {
        Ok(())
    }

    fn shutdown(&self) -> Result<(), PubSubError> {
        Ok(())
    }

    fn broadcast(&self, msg: &StreamMessage) {
        self.node.broadcast(msg);
    }

    fn broadcast_command(&self, cmd: &RemoteCommandMessage) {
        self.node.execute_remote_command(cmd);
    }

    fn subscribe(&self, _stream: &str) {}

    fn unsubscribe(&self, _stream: &str) {}

    fn is_multi_node(&self) -> bool {
        false
    }
}

/// Brokers publish through the subscriber's `Broadcaster` subset (upstream passes
/// a `pubsub.Subscriber` where a `broker.Broadcaster` is expected).
impl Broadcaster for LegacySubscriber {
    fn broadcast(&self, msg: &StreamMessage) {
        Subscriber::broadcast(self, msg);
    }

    fn broadcast_command(&self, msg: &RemoteCommandMessage) {
        Subscriber::broadcast_command(self, msg);
    }

    fn subscribe(&self, stream: &str) {
        Subscriber::subscribe(self, stream);
    }

    fn unsubscribe(&self, stream: &str) {
        Subscriber::unsubscribe(self, stream);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::{PubSubMessage, StreamMessageMetadata, pub_sub_message_from_json};

    /// A stream message is published as itself; a whisper as the `whisper`
    /// command carrying it, which decodes back to the whisper; with
    /// `whisper_compat_0_5`, as itself, its metadata saying it is a whisper.
    #[test]
    fn a_whisper_is_published_as_the_whisper_command() {
        let meta = StreamMessageMetadata { exclude_socket: "a".into(), transient: true, ..Default::default() };
        let broadcast = StreamMessage { stream: "s".into(), data: "1".into(), meta: Some(meta), ..Default::default() };
        let json = stream_publication(&broadcast, |p, json| {
            assert!(matches!(p, Published::Stream(_)));
            json
        });
        assert_eq!(
            r#"{"stream":"s","data":"1","meta":{"exclude_socket":"a","transient":true}}"#,
            String::from_utf8(json).unwrap()
        );

        let mut whisper = broadcast.clone();
        whisper.meta.as_mut().unwrap().whisper = true;
        let json = stream_publication(&whisper, |p, json| {
            assert!(matches!(p, Published::Command(_)));
            json
        });
        assert_eq!(
            r#"{"command":"whisper","payload":{"stream":"s","data":"1","meta":{"exclude_socket":"a","transient":true,"whisper":true}}}"#,
            String::from_utf8(json.clone()).unwrap()
        );
        let Ok(PubSubMessage::RemoteCommand(cmd)) = pub_sub_message_from_json(&json) else { panic!("a command") };
        assert_eq!(Ok(whisper.clone()), cmd.to_whisper_message());

        let mut compat = whisper.clone();
        compat.meta.as_mut().unwrap().whisper_compat_0_5 = true;
        let json = stream_publication(&compat, |p, json| {
            assert!(matches!(p, Published::Stream(_)));
            json
        });
        assert_eq!(
            r#"{"stream":"s","data":"1","meta":{"exclude_socket":"a","transient":true,"whisper":true}}"#,
            String::from_utf8(json.clone()).unwrap()
        );
        assert_eq!(Ok(PubSubMessage::Stream(whisper)), pub_sub_message_from_json(&json));
    }
}
