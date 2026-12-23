//! Redis and NATS pub/sub subscribers (upstream package `pubsub`; the
//! interfaces are in `cabby_core::pubsub`).
//!
//! Status: implemented: Redis and NATS multi-node subscribers (the legacy
//! single-node subscriber lives in `cabby_core::pubsub`).

use std::sync::Arc;
use std::sync::mpsc::Sender;
use std::time::Duration;

use cabby_core::common::{RemoteCommandMessage, StreamMessage, pub_sub_message_from_json};
use cabby_core::gojson;
use cabby_core::logger::{LogValuer, Logger, compact_value_bytes};
use cabby_core::nats::NatsError;
use cabby_core::nats::client::{Connection, Incoming};
use cabby_core::pubsub::{Carries, CatchUp, Handler, PubSubError, Published, Received, Subscriber, drop_misrouted};
use cabby_core::toml_config::{self, TomlSection, toml_quote};
use cabby_core::{log_debug, log_error, log_info, log_warn};

use crate::nats::NatsConfig as NatsClientConfig;
use crate::redis::ChannelPrefix;
use crate::redis::RedisConfig as RedisClientConfig;

/// Upstream `pubsub.RedisConfig`. `Default` is Go's zero value.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RedisConfig {
    /// Internal channel for remote commands.
    pub channel: String,
    /// Prefix of every channel (`<prefix>:<name>`), so applications can share
    /// one Redis; empty: the channels are the stream names and `channel`
    /// (Cabby only).
    pub channel_prefix: String,
    pub redis: Option<RedisClientConfig>,
}

/// Upstream's internal pub/sub channel name.
const INTERNAL_CHANNEL: &str = "__anycable_internal__";

fn decode(target: &mut impl TomlSection, toml: &str) -> Result<(), PubSubError> {
    toml_config::decode(target, toml).map_err(|e| PubSubError(e.0))?;
    Ok(())
}

// Upstream's `Redis` pointer field is untagged (matched by its Go name).
cabby_core::toml_section!(RedisConfig, "pubsub.RedisConfig" {
    "channel" => channel,
    "channel_prefix" => channel_prefix,
    "Redis" => redis,
});

impl RedisConfig {
    /// Upstream `pubsub.NewRedisConfig()`.
    pub fn new() -> Self {
        Self { channel: INTERNAL_CHANNEL.to_owned(), channel_prefix: String::new(), redis: None }
    }

    /// Upstream's `channel` line, then the channel prefix (commented out
    /// when unset).
    pub fn to_toml(&self) -> String {
        let prefix = if self.channel_prefix.is_empty() {
            "# channel_prefix = \"myapp\"\n".to_owned()
        } else {
            format!("channel_prefix = {}\n", toml_quote(&self.channel_prefix))
        };
        format!(
            "channel = {}\n# Prefix of the Redis pub/sub channels, so applications can share one Redis (Cabby only)\n{prefix}\n",
            toml_quote(&self.channel)
        )
    }

    pub fn decode_toml(&mut self, toml: &str) -> Result<(), PubSubError> {
        decode(self, toml)
    }

    /// Checks the settings the subscriber can't work with.
    pub fn validate(&self) -> Result<(), PubSubError> {
        // A brace in the prefix would move the channels' Redis Cluster hash tag.
        if self.channel_prefix.contains(['{', '}']) {
            return Err(PubSubError("--redis_pubsub_channel_prefix must not contain '{' or '}'".into()));
        }
        Ok(())
    }
}

/// Upstream `pubsub.NATSConfig`. `Default` is Go's zero value.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct NatsConfig {
    pub channel: String,
    pub nats: Option<NatsClientConfig>,
}

// Upstream's `NATS` pointer field is untagged (matched by its Go name).
cabby_core::toml_section!(NatsConfig, "pubsub.NATSConfig" {
    "channel" => channel,
    "NATS" => nats,
});

impl NatsConfig {
    /// Upstream `pubsub.NewNATSConfig()`.
    pub fn new() -> Self {
        Self { channel: INTERNAL_CHANNEL.to_owned(), nats: None }
    }

    pub fn to_toml(&self) -> String {
        format!("channel = {}\n\n", toml_quote(&self.channel))
    }

    pub fn decode_toml(&mut self, toml: &str) -> Result<(), PubSubError> {
        decode(self, toml)
    }
}

/// Redis pub/sub subscriber (upstream `pubsub.RedisSubscriber`).
///
/// Streams map to Redis channels of the same name, under the channel prefix
/// when one is set; the internal channel (prefixed too) carries remote
/// commands. A stream whose channel is the internal channel or the legacy
/// Redis broadcaster's ([`RefusedStreams`]) is neither subscribed to (logged
/// as an error) nor published on (logged at debug level), and the node
/// rejects subscriptions that stream from it. Subscriptions are kept alive by
/// [`crate::redis::subscription`] (heartbeat, resubscription after unsolicited
/// unsubscribes and reconnects: deviation D-003); publishing uses a separate
/// connection. Messages reach the node through a [`CatchUp`], which delivers
/// what the streams missed while the connection was down (D-146).
pub struct RedisSubscriber {
    catch_up: Arc<CatchUp>,
    /// The internal channel, prefixed.
    channel: String,
    refused: RefusedStreams,
    prefix: ChannelPrefix,
    redis: RedisClientConfig,
    spec: crate::redis::connect::ConnectSpec,
    subscriptions: redis_sub::Subscriptions,
    publisher: std::sync::Mutex<Option<Arc<crate::redis::publisher::Publisher>>>,
    dropped: crate::redis::DroppedMessages,
    log: Logger,
}

use crate::redis::subscription as redis_sub;

/// Delivers pub/sub messages to the node (upstream `OnMessage` hook).
struct NodeSink {
    node: Arc<CatchUp>,
    log: Logger,
    /// The internal channel, prefixed.
    internal: String,
    prefix: ChannelPrefix,
    dropped: crate::redis::DroppedMessages,
}

impl redis_sub::Sink for NodeSink {
    fn message(&self, channel: &str, payload: &[u8]) {
        let stream = self.prefix.name_of(channel);
        let on = Channel { name: channel, internal: channel == self.internal, stream };
        handle_message(self.node.as_ref(), &self.log, &on, payload, false);
    }

    fn dropped(&self) {
        self.dropped.count();
    }
}

/// The Redis channel or NATS subject a message arrived on.
struct Channel<'a> {
    name: &'a str,
    internal: bool,
    /// The stream whose channel it is.
    stream: Option<&'a str>,
}

/// Upstream `OnMessage` (Redis) / `handleMessage` (NATS): stream messages and
/// remote commands go to the node; NATS warns about anything else (batches),
/// Redis ignores it. A stream's channel carries only the messages and
/// whispers of its stream; anything else there is dropped (D-212).
fn handle_message(node: &dyn Handler, log: &Logger, on: &Channel<'_>, payload: &[u8], warn_unknown: bool) {
    let channel = on.name;
    let its_stream = |stream: &str| on.stream == Some(stream);
    let carries = if on.internal { Carries::Anything } else { Carries::Streams(&its_stream) };
    match pub_sub_message_from_json(payload).map(Received::from) {
        Ok(msg) if !msg.belongs_on(&carries) => drop_misrouted(node, log, channel, payload),
        Ok(Received::Batch(_)) if warn_unknown => {
            log_warn!(log, "received unknown message", "channel" => channel, "data" => compact_value_bytes(payload).log_value());
        }
        Ok(msg) => msg.deliver(node, log, channel),
        Err(e) => {
            log_warn!(log, "failed to parse pubsub message", "data" => compact_value_bytes(payload).log_value(), "error" => e.to_string());
        }
    }
}

/// Upstream `Publish`'s debug record (`log.With("channel", stream)`).
fn log_publish(log: &Logger, channel: &str, msg: Published<'_>) {
    log_debug!(log, "publish message", "channel" => channel, "data" => msg.log_value());
}

impl RedisSubscriber {
    pub fn new(node: Arc<dyn Handler>, config: &RedisConfig) -> Result<Self, PubSubError> {
        config.validate()?;
        let prefix = ChannelPrefix::new(&config.channel_prefix);
        let channel = prefix.channel(&config.channel).into_owned();
        let mut redis = crate::redis::or_defaults(config.redis.as_ref());
        redis.to_client_options().map_err(|e| PubSubError(e.0))?;
        let spec = redis.connect_spec().map_err(|e| PubSubError(e.0))?;
        let log = Logger::default().with("context", "pubsub");
        let catch_up = CatchUp::new(node.clone(), log.clone());
        let subscriptions = redis_sub::Subscriptions::new(redis_sub::Settings {
            log: log.clone(),
            primary: channel.clone(),
            max_reconnect_attempts: redis.max_reconnect_attempts,
            connected_msg: "connected",
            reconnected_msg: "reconnected",
            exhausted_error: "failed to reconnect to Redis: attempts exceeded",
            subscribe_failed: "failed to resubscribe",
            lost: &[(cabby_core::logger::Level::Error, "Redis pub/sub disconnected")],
            activations: node.activations(),
            prefix: prefix.clone(),
            catch_up: Some(catch_up.clone()),
        });
        let refused = RefusedStreams { internal: config.channel.clone(), broadcaster: None };
        let s = Self {
            catch_up,
            channel,
            refused,
            prefix,
            redis,
            spec,
            subscriptions,
            publisher: std::sync::Mutex::new(None),
            dropped: Default::default(),
            log,
        };
        Ok(s.with_broadcast_channel(crate::broadcast::LEGACY_CHANNEL))
    }

    /// Counts the messages dropped because the node was not keeping up in
    /// `redis_dropped_total` on `metrics` (D-229).
    #[must_use]
    pub fn with_metrics(self, metrics: Arc<dyn crate::metrics::Instrumenter>) -> Self {
        Self { dropped: crate::redis::DroppedMessages::register(metrics), ..self }
    }

    /// The channel the legacy Redis broadcaster reads (`--redis_channel`,
    /// not prefixed; the default one unless set).
    pub fn with_broadcast_channel(self, channel: &str) -> Self {
        let broadcaster = self.prefix.name_of(channel).map(str::to_owned);
        Self { refused: RefusedStreams { broadcaster, ..self.refused }, ..self }
    }

    fn publish(&self, channel: &str, msg: Published<'_>, payload: Vec<u8>) {
        log_publish(&self.log, channel, msg);
        // Publishing may wait for room in the queue: not under the lock.
        let publisher = self.publisher.lock().unwrap_or_else(|e| e.into_inner()).clone();
        if let Some(p) = publisher {
            p.publish(channel, payload);
        }
    }
}

impl Subscriber for RedisSubscriber {
    fn start(&self, done: Sender<PubSubError>) -> Result<(), PubSubError> {
        log_info!(self.log, &crate::redis::pubsub_start_message("Starting Redis pub/sub", &self.redis));

        // Add internal channel to subscriptions
        self.subscriptions.subscribe(&self.channel);

        let mut publisher = self.publisher.lock().unwrap_or_else(|e| e.into_inner());
        if publisher.is_none() {
            *publisher = Some(Arc::new(crate::redis::publisher::Publisher::start(self.spec.clone(), "pubsub")));
        }
        drop(publisher);

        self.catch_up.start();
        let sink = Arc::new(NodeSink {
            node: Arc::clone(&self.catch_up),
            log: self.log.clone(),
            internal: self.channel.clone(),
            prefix: self.prefix.clone(),
            dropped: self.dropped.clone(),
        });
        self.subscriptions.start(
            self.spec.clone(),
            sink,
            Box::new(move |err| {
                let _ = done.send(PubSubError(err));
            }),
        );
        Ok(())
    }

    fn shutdown(&self) -> Result<(), PubSubError> {
        self.shutdown_within(Duration::MAX)
    }

    fn shutdown_within(&self, remaining: Duration) -> Result<(), PubSubError> {
        let started = std::time::Instant::now();
        let Some(publisher) = self.publisher.lock().unwrap_or_else(|e| e.into_inner()).take() else {
            return Ok(());
        };
        log_debug!(self.log, "shutting down Redis pub/sub");
        publisher.shutdown(remaining.saturating_sub(started.elapsed()));
        self.subscriptions.shutdown(remaining.saturating_sub(started.elapsed()).min(Duration::from_secs(2)));
        self.catch_up.shutdown();
        Ok(())
    }

    fn broadcast(&self, msg: &StreamMessage) {
        if let Some(reason) = self.stream_refusal(&msg.stream) {
            log_debug!(self.log, "failed to publish message", "channel" => &msg.stream, "error" => reason);
            return;
        }
        let channel = self.prefix.channel(&msg.stream);
        cabby_core::pubsub::stream_publication(msg, |published, json| self.publish(&channel, published, json));
    }

    fn broadcast_command(&self, cmd: &RemoteCommandMessage) {
        self.publish(&self.channel, Published::Command(cmd), cabby_core::gojson::to_vec(cmd));
    }

    fn subscribe(&self, stream: &str) {
        if let Some(reason) = self.stream_refusal(stream) {
            log_error!(self.log, "failed to subscribe", "stream" => stream, "error" => reason);
            return;
        }
        let channel = self.prefix.channel(stream);
        log_debug!(self.log, "subscribing", "channel" => channel.as_ref());
        self.catch_up.subscribed(stream);
        self.subscriptions.subscribe(&channel);
    }

    fn unsubscribe(&self, stream: &str) {
        // A stream not carried was not subscribed to (the internal channel
        // stays subscribed for the remote commands).
        if self.stream_refusal(stream).is_some() {
            return;
        }
        let channel = self.prefix.channel(stream);
        if self.subscriptions.unsubscribe(&channel) {
            log_debug!(self.log, "unsubscribing", "channel" => channel.as_ref());
            self.catch_up.unsubscribed(stream);
        }
    }

    fn is_multi_node(&self) -> bool {
        true
    }

    fn stream_refusal(&self, stream: &str) -> Option<&'static str> {
        self.refused.refusal(stream)
    }
}

/// Brokers publish through the subscriber's `Broadcaster` subset (upstream passes
/// a `pubsub.Subscriber` where a `broker.Broadcaster` is expected).
impl cabby_core::broker::Broadcaster for RedisSubscriber {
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

    fn stream_refusal(&self, stream: &str) -> Option<&'static str> {
        Subscriber::stream_refusal(self, stream)
    }
}

/// The streams whose Redis channel or NATS subject is the internal channel or
/// the legacy broadcaster's, which are not carried: every message there is a
/// remote command, or a broadcast to any stream that the broadcaster hands
/// over already. The broadcaster's is refused whether or not it is enabled.
struct RefusedStreams {
    internal: String,
    /// `None` when no stream's channel is the broadcaster's (it lacks the
    /// Redis channel prefix).
    broadcaster: Option<String>,
}

impl RefusedStreams {
    /// Why `stream` is not carried, if it is one of these.
    fn refusal(&self, stream: &str) -> Option<&'static str> {
        if stream == self.internal {
            Some("the internal channel carries remote commands")
        } else if self.broadcaster.as_deref() == Some(stream) {
            Some("the broadcaster's channel carries broadcasts to every stream")
        } else {
            None
        }
    }
}

/// Why a stream name is not used as a NATS subject, if it is not: a subject
/// has no blanks and no empty token; a `*` or `>` token makes it a pattern;
/// NATS reserves the subjects that start with `$` (JetStream's API, key-value
/// buckets, the system account), and the NATS broker keeps stream history in
/// those that start with [`cabby_core::nats::HISTORY_STREAM_PREFIX`]. One pass
/// over the name.
fn refused_subject(stream: &str) -> Option<&'static str> {
    const BLANK: &str = "a NATS subject has no blanks";
    const EMPTY_TOKEN: &str = "a NATS subject has no empty token (an empty name, or a leading, trailing or double dot)";
    const PATTERN: &str = "a stream name with a * or > token is a NATS subject pattern";
    if stream.starts_with('$') {
        return Some("NATS reserves the subjects that start with $");
    }
    if stream.starts_with(cabby_core::nats::HISTORY_STREAM_PREFIX) {
        return Some("the NATS broker keeps stream history in the subjects that start with _ac_");
    }
    // At a token's start; the token so far is a lone `*` or `>`.
    let (mut token_start, mut wildcard) = (true, false);
    for b in stream.bytes() {
        match b {
            b' ' | b'\t' | b'\r' | b'\n' => return Some(BLANK),
            b'.' if token_start => return Some(EMPTY_TOKEN),
            b'.' if wildcard => return Some(PATTERN),
            b'.' => token_start = true,
            b'*' | b'>' => (wildcard, token_start) = (token_start, false),
            _ => (wildcard, token_start) = (false, false),
        }
    }
    if token_start {
        Some(EMPTY_TOKEN)
    } else if wildcard {
        Some(PATTERN)
    } else {
        None
    }
}

/// NATS subscriber (upstream `pubsub.NATSSubscriber`): streams are NATS
/// subjects, remote commands go to the internal channel subject. A stream it
/// cannot carry ([`NatsSubscriber::stream_refusal`]: a name not used as a subject,
/// or the subject of the internal channel or of the NATS broadcaster) is
/// neither subscribed to (logged as an error) nor published on (logged at
/// debug level), and the node rejects subscriptions that stream from it.
///
/// Calls before `start` (and after `shutdown`) are ignored; upstream requires
/// `Start` first.
pub struct NatsSubscriber {
    /// The node, through the catch-up (D-146).
    catch_up: Arc<CatchUp>,
    config: NatsConfig,
    refused: RefusedStreams,
    conn: std::sync::Mutex<Option<Arc<Connection>>>,
    log: Logger,
}

impl NatsSubscriber {
    /// Upstream `NewNATSSubscriber(node, config)`.
    pub fn new(node: Arc<dyn Handler>, config: &NatsConfig) -> Result<Self, PubSubError> {
        let log = Logger::default().with("context", "pubsub");
        let refused = RefusedStreams { internal: config.channel.clone(), broadcaster: None };
        let s = Self {
            catch_up: CatchUp::new(node, log.clone()),
            config: config.clone(),
            refused,
            conn: std::sync::Mutex::new(None),
            log,
        };
        Ok(s.with_broadcast_channel(crate::broadcast::LEGACY_CHANNEL))
    }

    /// The subject the NATS broadcaster reads (`--nats_channel`; the default
    /// one unless set).
    pub fn with_broadcast_channel(self, channel: &str) -> Self {
        let broadcaster = Some(channel.to_owned());
        Self { refused: RefusedStreams { broadcaster, ..self.refused }, ..self }
    }

    fn conn(&self) -> Option<Arc<Connection>> {
        self.conn.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone()
    }

    fn publish(&self, subject: &str, msg: Published<'_>, payload: Vec<u8>) {
        log_publish(&self.log, subject, msg);
        if let Some(c) = self.conn()
            && let Err(e) = c.publish(subject, payload)
        {
            log_error!(self.log, "failed to publish message", "error" => e.0);
        }
    }
}

impl Subscriber for NatsSubscriber {
    fn start(&self, done: Sender<PubSubError>) -> Result<(), PubSubError> {
        let nats = self.config.nats.clone().ok_or_else(|| PubSubError("NATS configuration is missing".into()))?;
        self.catch_up.start();
        let (node, log, internal) = (self.catch_up.clone(), self.log.clone(), self.config.channel.clone());
        let on_message = move |msg: Incoming| {
            let on = Channel { name: &msg.subject, internal: msg.subject == internal, stream: Some(&msg.subject) };
            handle_message(node.as_ref(), &log, &on, &msg.payload, true);
        };
        // Out of reconnect attempts: fatal, as for Redis pub/sub.
        let gave_up = move |e: NatsError| {
            let _ = done.send(PubSubError(e.0));
        };
        let conn =
            Connection::open_watched(&nats, "cabby-nats-pubsub", self.log.clone(), on_message, &self.catch_up, gave_up)
                .map_err(|e| PubSubError(e.0))?;
        log_info!(self.log, &format!("Starting NATS pub/sub: {}", nats.filtered_servers()));
        conn.subscribe(&self.config.channel);
        *self.conn.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Arc::new(conn));
        Ok(())
    }

    fn shutdown(&self) -> Result<(), PubSubError> {
        self.shutdown_within(Duration::MAX)
    }

    fn shutdown_within(&self, remaining: Duration) -> Result<(), PubSubError> {
        let conn = self.conn.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take();
        if let Some(c) = conn {
            c.close_within(remaining);
        }
        self.catch_up.shutdown();
        Ok(())
    }

    fn broadcast(&self, msg: &StreamMessage) {
        if let Some(reason) = self.stream_refusal(&msg.stream) {
            log_debug!(self.log, "failed to publish message", "channel" => &msg.stream, "error" => reason);
            return;
        }
        cabby_core::pubsub::stream_publication(msg, |published, json| self.publish(&msg.stream, published, json));
    }

    fn broadcast_command(&self, cmd: &RemoteCommandMessage) {
        self.publish(&self.config.channel, Published::Command(cmd), gojson::to_vec(cmd));
    }

    fn subscribe(&self, stream: &str) {
        if let Some(c) = self.conn() {
            if let Some(reason) = self.stream_refusal(stream) {
                log_error!(self.log, "failed to subscribe", "stream" => stream, "error" => reason);
                return;
            }
            self.catch_up.subscribed(stream);
            c.subscribe(stream);
        }
    }

    fn unsubscribe(&self, stream: &str) {
        if let Some(c) = self.conn() {
            // A stream not carried was not subscribed to (the internal
            // channel's subject stays subscribed for the remote commands).
            if self.stream_refusal(stream).is_none() {
                c.unsubscribe(stream);
                self.catch_up.unsubscribed(stream);
            }
        }
    }

    fn is_multi_node(&self) -> bool {
        true
    }

    /// Its name is not used as a subject ([`refused_subject`]), or it is the
    /// subject of the internal channel or of the NATS broadcaster.
    fn stream_refusal(&self, stream: &str) -> Option<&'static str> {
        refused_subject(stream).or_else(|| self.refused.refusal(stream))
    }
}

/// Brokers publish through the subscriber (upstream passes the subscriber
/// where a `broker.Broadcaster` is expected).
impl cabby_core::broker::Broadcaster for NatsSubscriber {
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

    fn stream_refusal(&self, stream: &str) -> Option<&'static str> {
        Subscriber::stream_refusal(self, stream)
    }
}

/// Gives `node` a NATS subscriber (not started) whose internal channel is
/// `stream`: the node rejects subscriptions that stream from it (D-178).
#[cfg(test)]
pub(crate) fn refuse_stream(node: &Arc<crate::node::Node>, stream: &str) {
    let config = NatsConfig { channel: stream.to_owned(), ..NatsConfig::new() };
    node.set_subscriber(Arc::new(NatsSubscriber::new(node.weak(), &config).expect("a NATS subscriber")));
}

#[cfg(test)]
mod tests {
    use super::RedisConfig;

    /// The channel prefix prints commented out when unset and as set
    /// otherwise, and loads back.
    #[test]
    fn the_channel_prefix_prints_and_loads_back() {
        let unset = RedisConfig::new();
        let comment = "# Prefix of the Redis pub/sub channels, so applications can share one Redis (Cabby only)\n";
        assert_eq!(
            format!("channel = \"__anycable_internal__\"\n{comment}# channel_prefix = \"myapp\"\n\n"),
            unset.to_toml()
        );
        let set = RedisConfig { channel_prefix: "staging".into(), ..RedisConfig::new() };
        assert_eq!(
            format!("channel = \"__anycable_internal__\"\n{comment}channel_prefix = \"staging\"\n\n"),
            set.to_toml()
        );
        for c in [unset, set] {
            let mut back = RedisConfig::new();
            back.decode_toml(&c.to_toml()).unwrap();
            assert_eq!(c, back);
        }
    }

    /// A brace would move the channels' Redis Cluster hash tag.
    #[test]
    fn a_channel_prefix_has_no_braces() {
        for bad in ["{app}", "app{", "}"] {
            let c = RedisConfig { channel_prefix: bad.into(), ..RedisConfig::new() };
            assert_eq!("--redis_pubsub_channel_prefix must not contain '{' or '}'", c.validate().unwrap_err().0);
        }
        for good in ["", "staging", "app:prod"] {
            assert!(RedisConfig { channel_prefix: good.into(), ..RedisConfig::new() }.validate().is_ok());
        }
    }
}

/// What tests of the subscribers' delivery share: a node that records what
/// reaches it, the pub/sub JSON of messages, whispers and a command, and a
/// stream whose messages a catch-up can read back ([`Missed`]).
#[cfg(test)]
pub(crate) mod delivery_support {
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use cabby_core::broker::{Broker, Config, Memory, SystemClock};
    use cabby_core::common::{RemoteCommandMessage, StreamMessage, StreamMessageMetadata};
    use cabby_core::logger::Logger;
    use cabby_core::pubsub::{CatchUp, Handler};

    /// What reaches the node: messages and whispers by stream, commands by
    /// name, and the drops it counts.
    #[derive(Default)]
    pub(crate) struct Delivered(pub(crate) Mutex<Vec<String>>);

    impl Handler for Delivered {
        fn broadcast(&self, msg: &StreamMessage) {
            let kind = if msg.meta.as_ref().is_some_and(|m| m.whisper) { "whisper" } else { "message" };
            self.0.lock().unwrap().push(format!("{kind} {}", msg.stream));
        }

        fn execute_remote_command(&self, cmd: &RemoteCommandMessage) {
            self.0.lock().unwrap().push(format!("command {}", cmd.command));
        }

        fn misrouted(&self) {
            self.0.lock().unwrap().push("dropped".to_owned());
        }
    }

    /// The pub/sub JSON a server publishes for `msg`.
    fn published(msg: &StreamMessage) -> Vec<u8> {
        cabby_core::pubsub::stream_publication(msg, |_, json| json)
    }

    pub(crate) fn message(stream: &str) -> Vec<u8> {
        published(&StreamMessage { stream: stream.into(), data: "{}".into(), ..Default::default() })
    }

    /// A whisper, which travels as the whisper command (D-155).
    pub(crate) fn whisper(stream: &str) -> Vec<u8> {
        let meta = StreamMessageMetadata { whisper: true, ..Default::default() };
        published(&StreamMessage { stream: stream.into(), data: "{}".into(), meta: Some(meta), ..Default::default() })
    }

    pub(crate) const DISCONNECT: &[u8] = br#"{"command":"disconnect","payload":"{\"identifier\":\"x\"}"}"#;

    /// A node that records the offset and data of each message reaching it,
    /// with a broker whose history it shares (as the Redis, NATS and
    /// Postgres brokers are).
    pub(crate) struct Recorded {
        broker: Arc<Memory>,
        got: Mutex<Vec<(u64, String)>>,
    }

    impl Handler for Recorded {
        fn broadcast(&self, msg: &StreamMessage) {
            self.got.lock().unwrap().push((msg.offset, msg.data.clone()));
        }

        fn execute_remote_command(&self, _cmd: &RemoteCommandMessage) {}

        fn shared_history(&self) -> Option<Arc<dyn Broker>> {
            Some(self.broker.clone())
        }
    }

    /// Stream [`Missed::STREAM`], whose messages (offsets `1..=count`, data
    /// `history`) are in the broker's history, subscribed on a node behind a
    /// started catch-up (D-146) that has handed the first one over (so the
    /// stream has a position): what a subscriber hands over goes to
    /// `catch_up`.
    pub(crate) struct Missed {
        pub(crate) catch_up: Arc<CatchUp>,
        node: Arc<Recorded>,
        epoch: String,
        count: u64,
    }

    impl Missed {
        pub(crate) const STREAM: &'static str = "missed";

        pub(crate) fn new(count: u64) -> Self {
            Self::keeping(count, count)
        }

        /// [`Missed::new`], with a history that keeps the last `kept`
        /// messages only.
        pub(crate) fn keeping(count: u64, kept: u64) -> Self {
            let missed = Self::unseen(count, kept);
            Handler::broadcast(missed.catch_up.as_ref(), &missed.live(1));
            missed
        }

        /// [`Missed::keeping`], before the first message is handed over: the
        /// stream's position is not known yet (for the second it takes to
        /// read it).
        pub(crate) fn unseen(count: u64, kept: u64) -> Self {
            let mut config = Config::new();
            config.history_limit = usize::try_from(kept).unwrap();
            let broker = Arc::new(Memory::new(None, None, &config, Arc::new(SystemClock)));
            for _ in 0..count {
                broker.add(Self::STREAM, "history");
            }
            let epoch = broker.epoch();
            let node = Arc::new(Recorded { broker, got: Mutex::default() });
            let catch_up = CatchUp::new(node.clone(), Logger::default());
            catch_up.start();
            catch_up.subscribed(Self::STREAM);
            Self { catch_up, node, epoch, count }
        }

        /// The message at `offset`, as pub/sub carries it (data `live`).
        pub(crate) fn live(&self, offset: u64) -> StreamMessage {
            StreamMessage {
                stream: Self::STREAM.into(),
                data: "live".into(),
                offset,
                epoch: self.epoch.clone(),
                ..Default::default()
            }
        }

        /// [`Missed::live`]'s pub/sub JSON.
        pub(crate) fn live_json(&self, offset: u64) -> Vec<u8> {
            published(&self.live(offset))
        }

        /// Waits until the node has the last message (up to 20 s), and a
        /// little longer for any repeat, then stops the catch-up: what the
        /// node got.
        fn got(&self) -> Vec<(u64, String)> {
            let deadline = Instant::now() + Duration::from_secs(20);
            while !self.node.got.lock().unwrap().iter().any(|(offset, _)| *offset == self.count)
                && Instant::now() < deadline
            {
                std::thread::sleep(Duration::from_millis(10));
            }
            std::thread::sleep(Duration::from_millis(100));
            self.catch_up.shutdown();
            self.node.got.lock().unwrap().clone()
        }

        /// Checks that the node got the messages in offset order, each once,
        /// up to the last (some may be missing: the history no longer had
        /// them).
        pub(crate) fn assert_in_order(&self) {
            let offsets: Vec<u64> = self.got().iter().map(|(offset, _)| *offset).collect();
            let first_wrong = offsets.windows(2).position(|w| w[0] >= w[1]);
            assert_eq!(None, first_wrong, "out of order or repeated, at {:?}", first_wrong.map(|i| &offsets[i..i + 2]));
            assert_eq!(Some(&self.count), offsets.last(), "up to the last");
        }

        /// Checks that the node got every message once, in order, at most
        /// `most_live` of them handed over by the subscriber (the others read
        /// from the history). Returns how many were handed over.
        pub(crate) fn assert_every_message_once(&self, most_live: usize) -> u64 {
            let got = self.got();
            let live = got.iter().filter(|(_, data)| data == "live").count();
            assert!(live <= most_live, "{live} messages handed over, at most {most_live} expected");
            let offsets: Vec<u64> = got.iter().map(|(offset, _)| *offset).collect();
            let expected: Vec<u64> = (1..=self.count).collect();
            let first_difference = offsets.iter().zip(&expected).position(|(got, want)| got != want);
            assert!(
                offsets == expected,
                "not every message once, in order: {} of {} messages, first difference at index {first_difference:?}",
                offsets.len(),
                self.count
            );
            u64::try_from(live).unwrap()
        }
    }
}

#[cfg(test)]
mod channel_tests {
    use cabby_core::logger::Logger;

    use super::delivery_support::{DISCONNECT, Delivered, message, whisper};
    use super::{Channel, handle_message};

    const BAD_WHISPER: &[u8] = br#"{"command":"whisper","payload":"x"}"#;

    /// Pins D-212 (Redis, NATS): a stream's channel carries the messages and
    /// whispers of its stream only; a message or whisper of another stream,
    /// and any remote command (a whisper command that does not decode
    /// included), are dropped there and counted. The internal channel
    /// carries remote commands and messages for any stream; a channel of no
    /// stream (one without the Redis channel prefix) carries nothing.
    #[test]
    fn deviation_d212_a_stream_channel_carries_its_stream_only() {
        let node = Delivered::default();
        let log = Logger::default();
        let chat = Channel { name: "app:chat", internal: false, stream: Some("chat") };
        for payload in [message("news"), whisper("news"), DISCONNECT.to_vec(), BAD_WHISPER.to_vec()] {
            handle_message(&node, &log, &chat, &payload, true);
        }
        for payload in [message("chat"), whisper("chat")] {
            handle_message(&node, &log, &chat, &payload, true);
        }
        let internal = Channel { name: "app:__anycable_internal__", internal: true, stream: None };
        for payload in [message("news"), DISCONNECT.to_vec(), BAD_WHISPER.to_vec()] {
            handle_message(&node, &log, &internal, &payload, true);
        }
        let unprefixed = Channel { name: "chat", internal: false, stream: None };
        handle_message(&node, &log, &unprefixed, &message("chat"), true);

        assert_eq!(
            vec![
                "dropped",
                "dropped",
                "dropped",
                "dropped",
                "message chat",
                "whisper chat",
                "message news",
                "command disconnect",
                "command whisper",
                "dropped"
            ],
            *node.0.lock().unwrap()
        );
    }
}

#[cfg(test)]
mod stream_name_tests {
    use std::sync::mpsc::{self, Receiver, Sender};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use cabby_core::common::{RemoteCommandMessage, StreamMessage};
    use cabby_core::pubsub::{Handler, Subscriber};

    use super::{INTERNAL_CHANNEL, NatsClientConfig, NatsConfig, NatsSubscriber, RedisConfig, RedisSubscriber};

    /// What a subscriber handed the node.
    #[derive(Debug, PartialEq, Eq)]
    enum Got {
        Message(String, String),
        Command(String),
    }

    struct Recorder(Mutex<Sender<Got>>);

    impl Handler for Recorder {
        fn broadcast(&self, msg: &StreamMessage) {
            let _ = self.0.lock().unwrap().send(Got::Message(msg.stream.clone(), msg.data.clone()));
        }

        fn execute_remote_command(&self, cmd: &RemoteCommandMessage) {
            let _ = self.0.lock().unwrap().send(Got::Command(cmd.command.clone()));
        }
    }

    fn recorder() -> (Arc<Recorder>, Receiver<Got>) {
        let (tx, rx) = mpsc::channel();
        (Arc::new(Recorder(Mutex::new(tx))), rx)
    }

    fn message(stream: &str, data: &str) -> StreamMessage {
        StreamMessage { stream: stream.into(), data: data.into(), ..Default::default() }
    }

    fn whisper(stream: &str, data: &str) -> StreamMessage {
        let meta = cabby_core::common::StreamMessageMetadata { whisper: true, ..Default::default() };
        StreamMessage { meta: Some(meta), ..message(stream, data) }
    }

    /// A Redis subscriber that wants its internal channel, as `start` makes
    /// it (no connection is made).
    fn redis_subscriber(prefix: &str) -> RedisSubscriber {
        let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
        let mut redis = crate::redis::RedisConfig::new();
        redis.url = format!("redis://{closed}");
        let config = RedisConfig { channel_prefix: prefix.into(), redis: Some(redis), ..RedisConfig::new() };
        let s = RedisSubscriber::new(recorder().0, &config).unwrap();
        s.subscriptions.subscribe(&s.channel);
        s
    }

    /// A stream named like the internal channel is not carried (with or
    /// without a channel prefix): when it is left, the channel, which carries
    /// the remote commands, stays subscribed.
    #[test]
    fn redis_keeps_the_internal_channel_when_a_stream_of_its_name_is_left() {
        for prefix in ["", "staging"] {
            let s = redis_subscriber(prefix);
            Subscriber::subscribe(&s, INTERNAL_CHANNEL);
            Subscriber::unsubscribe(&s, INTERNAL_CHANNEL);
            assert!(!s.subscriptions.subscribe(&s.channel), "prefix {prefix:?}: the internal channel is still wanted");
        }
    }

    /// The Redis subscriber carries no stream whose channel is the internal
    /// channel (prefixed) or the legacy Redis broadcaster's (not prefixed: the
    /// default one, or the one set), and does not subscribe to it.
    #[test]
    fn redis_refuses_the_internal_and_broadcaster_channels() {
        let internal = Some("the internal channel carries remote commands");
        let broadcaster = Some("the broadcaster's channel carries broadcasts to every stream");
        let s = redis_subscriber("");
        assert_eq!(internal, s.stream_refusal(INTERNAL_CHANNEL));
        assert_eq!(broadcaster, s.stream_refusal(crate::broadcast::LEGACY_CHANNEL));
        assert_eq!(None, s.stream_refusal("chat"));
        Subscriber::subscribe(&s, crate::broadcast::LEGACY_CHANNEL);
        assert!(
            s.subscriptions.subscribe(crate::broadcast::LEGACY_CHANNEL),
            "the broadcaster's channel was subscribed"
        );

        let s = redis_subscriber("staging").with_broadcast_channel("staging:broadcasts");
        assert_eq!(internal, s.stream_refusal(INTERNAL_CHANNEL));
        assert_eq!(broadcaster, s.stream_refusal("broadcasts"));
        assert_eq!(None, s.stream_refusal(crate::broadcast::LEGACY_CHANNEL));
    }

    /// Publishing to a stream whose channel is the legacy Redis broadcaster's
    /// (the default `--redis_channel`, or one set) or the internal channel
    /// sends nothing to Redis, whatever subscriptions there are; other streams
    /// are published on their channel.
    #[test]
    fn redis_publishes_nothing_on_the_internal_and_broadcaster_channels() {
        for (prefix, broadcaster, refused, chat) in [
            ("", crate::broadcast::LEGACY_CHANNEL, crate::broadcast::LEGACY_CHANNEL, "chat"),
            ("", "broadcasts", "broadcasts", "chat"),
            ("staging", "staging:broadcasts", "broadcasts", "staging:chat"),
        ] {
            let s = redis_subscriber(prefix).with_broadcast_channel(broadcaster);
            let (publisher, mut published) = crate::redis::publisher::Publisher::recording();
            *s.publisher.lock().unwrap() = Some(Arc::new(publisher));
            for stream in [refused, INTERNAL_CHANNEL, "chat"] {
                Subscriber::broadcast(&s, &message(stream, "hi"));
            }
            let channels: Vec<String> = std::iter::from_fn(|| published.try_recv().ok()).map(|(c, _)| c).collect();
            assert_eq!(vec![chat.to_owned()], channels, "prefix {prefix:?}, broadcaster {broadcaster:?}");
        }
    }

    /// A `nats-server` of a test's own, with its monitoring endpoint; killed
    /// when dropped.
    struct NatsServer {
        child: std::process::Child,
        url: String,
        monitor: std::net::SocketAddr,
    }

    impl NatsServer {
        /// `None` (the test is skipped) without a `nats-server` binary
        /// ([`crate::enats::server_binary_found`]).
        fn start() -> Option<Self> {
            if !crate::enats::server_binary_found() {
                return None;
            }
            let free = || std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
            let (client, monitor) = (free(), free());
            let child = std::process::Command::new(crate::enats::server_binary())
                .args(["-a", "127.0.0.1", "-p", &client.port().to_string(), "-m", &monitor.port().to_string()])
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn()
                .expect("start nats-server");
            let server = Self { child, url: format!("nats://{client}"), monitor };
            eventually("nats-server to answer", || server.subjects().ok());
            Some(server)
        }

        /// The subjects of the subscriptions the server's clients hold.
        fn subjects(&self) -> std::io::Result<Vec<String>> {
            use std::io::{Read, Write};
            let mut conn = std::net::TcpStream::connect(self.monitor)?;
            conn.write_all(b"GET /connz?subs=1 HTTP/1.0\r\n\r\n")?;
            let mut response = String::new();
            conn.read_to_string(&mut response)?;
            let body = response.split_once("\r\n\r\n").map_or("", |(_, body)| body);
            let connz: serde_json::Value = serde_json::from_str(body).map_err(std::io::Error::other)?;
            let connections = connz["connections"].as_array().into_iter().flatten();
            let subjects = connections.flat_map(|c| c["subscriptions_list"].as_array().into_iter().flatten());
            Ok(subjects.filter_map(|subject| subject.as_str().map(str::to_owned)).collect())
        }

        /// The subjects once the server holds a subscription on `subject`: a
        /// subscriber's subscription changes reach the server in the order
        /// they are made, so every earlier one is applied then.
        fn subjects_with(&self, subject: &str) -> Vec<String> {
            eventually(&format!("a subscription on {subject}"), || {
                self.subjects().ok().filter(|subjects| subjects.iter().any(|s| s == subject))
            })
        }
    }

    impl Drop for NatsServer {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }

    fn eventually<T>(what: &str, mut f: impl FnMut() -> Option<T>) -> T {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(found) = f() {
                return found;
            }
            assert!(std::time::Instant::now() < deadline, "timed out waiting for {what}");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn nats_client_config(url: &str) -> NatsClientConfig {
        NatsClientConfig { servers: url.to_owned(), ..NatsClientConfig::new() }
    }

    fn nats_subscriber(url: &str) -> (NatsSubscriber, Receiver<Got>) {
        let (node, rx) = recorder();
        let config = NatsConfig { nats: Some(nats_client_config(url)), ..NatsConfig::new() };
        let s = NatsSubscriber::new(node, &config).unwrap();
        s.start(mpsc::channel().0).unwrap();
        (s, rx)
    }

    /// The NATS counterpart: the internal channel's subject stays
    /// subscribed.
    #[test]
    fn nats_keeps_the_internal_channel_when_a_stream_of_its_name_is_left() {
        let Some(server) = NatsServer::start() else { return };
        let (s, _) = nats_subscriber(&server.url);
        s.subscribe(INTERNAL_CHANNEL);
        s.unsubscribe(INTERNAL_CHANNEL);
        s.subscribe("probe");
        assert!(
            server.subjects_with("probe").iter().any(|s| s == INTERNAL_CHANNEL),
            "the internal channel is subscribed"
        );
        s.shutdown().unwrap();
    }

    /// The names NATS pub/sub uses as subjects, and the reasons it gives for
    /// the others.
    #[test]
    fn stream_names_used_as_nats_subjects() {
        let pattern = Some("a stream name with a * or > token is a NATS subject pattern");
        for name in WILDCARD_NAMES.into_iter().chain(["a.>", "*.b", "a.*.*"]) {
            assert_eq!(pattern, super::refused_subject(name), "{name}");
        }
        let reserved = Some("NATS reserves the subjects that start with $");
        for name in ["$KV.bucket.key", "$JS.API.INFO", "$SYS", "$"] {
            assert_eq!(reserved, super::refused_subject(name), "{name}");
        }
        let history = Some("the NATS broker keeps stream history in the subjects that start with _ac_");
        assert_eq!(history, super::refused_subject("_ac_chat"));
        let blank = Some("a NATS subject has no blanks");
        for name in ["a b", "a\tb", "a\r\nb", " "] {
            assert_eq!(blank, super::refused_subject(name), "{name:?}");
        }
        let empty_token =
            Some("a NATS subject has no empty token (an empty name, or a leading, trailing or double dot)");
        for name in ["", ".", "a.", ".a", "a..b"] {
            assert_eq!(empty_token, super::refused_subject(name), "{name:?}");
        }
        for name in
            ["chat", "chat.1", "a.b.c", "a*", "b>", "**", "c.*d", "e>.f", "x$", "ac_chat", "_a_chat", INTERNAL_CHANNEL]
        {
            assert_eq!(None, super::refused_subject(name), "{name}");
        }
    }

    /// Stream names with a `*` or `>` token, which NATS takes as wildcards.
    const WILDCARD_NAMES: [&str; 5] = [">", "*", "chat.>", "*.*", "a.*.b"];

    /// Stream names in the subjects NATS reserves (starting with `$`) and in
    /// the NATS broker's history subjects.
    const RESERVED_NAMES: [&str; 4] = ["$KV.bucket.key", "$JS.API.INFO", "$SYS.REQ.SERVER.PING", "_ac_chat"];

    /// A stream name that NATS takes as a pattern, or that names a subject
    /// NATS or the NATS broker uses, is not subscribed to.
    #[test]
    fn nats_does_not_subscribe_to_wildcard_or_reserved_subjects() {
        let Some(server) = NatsServer::start() else { return };
        let (s, _) = nats_subscriber(&server.url);
        for name in WILDCARD_NAMES.into_iter().chain(RESERVED_NAMES) {
            s.subscribe(name);
        }
        s.subscribe("probe");
        let subjects = server.subjects_with("probe");
        for name in WILDCARD_NAMES.into_iter().chain(RESERVED_NAMES) {
            assert!(!subjects.iter().any(|s| s == name), "{name} is subscribed: {subjects:?}");
        }
        s.shutdown().unwrap();
    }

    /// Nor is anything published on such a subject, a whisper included, or on
    /// the subjects of the internal channel and the NATS broadcaster.
    #[test]
    fn nats_does_not_publish_on_wildcard_or_reserved_subjects() {
        let Some(server) = NatsServer::start() else { return };
        let (seen_tx, seen) = mpsc::channel();
        let observe = move |msg: cabby_core::nats::client::Incoming| {
            let _ = seen_tx.send(msg.subject);
        };
        let observer = cabby_core::nats::client::Connection::open(
            &nats_client_config(&server.url),
            "cabby-test-observer",
            cabby_core::logger::Logger::root(),
            observe,
            |_| {},
        )
        .unwrap();
        observer.subscribe_sync(">").unwrap();
        server.subjects_with(">");

        let (s, _) = nats_subscriber(&server.url);
        let channels = [INTERNAL_CHANNEL, crate::broadcast::LEGACY_CHANNEL];
        for name in WILDCARD_NAMES.into_iter().chain(RESERVED_NAMES).chain(channels) {
            s.broadcast(&message(name, "1"));
            s.broadcast(&whisper(name, "2"));
        }
        s.broadcast(&message("chat", "after"));
        assert_eq!(Ok("chat".to_owned()), seen.recv_timeout(Duration::from_secs(10)));
        s.shutdown().unwrap();
        observer.close();
    }

    /// The NATS subscriber carries no stream named like the internal channel
    /// or the NATS broadcaster's subject (the default one, or the one set),
    /// nor one whose name is not used as a subject.
    #[test]
    fn nats_refuses_the_internal_and_broadcaster_channels() {
        let (node, _) = recorder();
        let s = NatsSubscriber::new(node.clone(), &NatsConfig::new()).unwrap();
        let internal = Some("the internal channel carries remote commands");
        let broadcaster = Some("the broadcaster's channel carries broadcasts to every stream");
        assert_eq!(internal, s.stream_refusal(INTERNAL_CHANNEL));
        assert_eq!(broadcaster, s.stream_refusal(crate::broadcast::LEGACY_CHANNEL));
        for name in WILDCARD_NAMES.into_iter().chain(RESERVED_NAMES) {
            assert_eq!(super::refused_subject(name), s.stream_refusal(name), "{name}");
        }
        assert_eq!(None, s.stream_refusal("chat"));
        // D-251: a Pusher user's events, whatever the user id.
        for id in ["42", "a b", "..", "*", ">", "$x", "\u{e9}\n"] {
            assert_eq!(None, s.stream_refusal(&crate::pusher::users::stream(id)), "{id:?}");
        }

        let config = NatsConfig { channel: "commands".into(), ..NatsConfig::new() };
        let s = NatsSubscriber::new(node, &config).unwrap().with_broadcast_channel("broadcasts");
        assert_eq!(internal, s.stream_refusal("commands"));
        assert_eq!(broadcaster, s.stream_refusal("broadcasts"));
        for name in [INTERNAL_CHANNEL, crate::broadcast::LEGACY_CHANNEL] {
            assert_eq!(None, s.stream_refusal(name), "{name}");
        }
    }

    /// A stream named like the NATS broadcaster's subject is not subscribed
    /// to: the broadcasts published there do not reach the node through the
    /// subscriber (the broadcaster hands them over), so a subscriber of their
    /// stream gets each once.
    #[test]
    fn nats_does_not_hand_broadcaster_payloads_to_the_node() {
        let Some(server) = NatsServer::start() else { return };
        let (s, rx) = nats_subscriber(&server.url);
        let broadcaster = crate::broadcast::LEGACY_CHANNEL;
        s.subscribe(broadcaster);
        s.subscribe(INTERNAL_CHANNEL);
        s.subscribe("chat");
        let subjects = server.subjects_with("chat");
        assert_eq!(1, subjects.iter().filter(|s| *s == INTERNAL_CHANNEL).count(), "{subjects:?}");
        assert!(!subjects.iter().any(|s| s == broadcaster), "{subjects:?}");

        let publisher = cabby_core::nats::client::Connection::open(
            &nats_client_config(&server.url),
            "cabby-test-publisher",
            cabby_core::logger::Logger::root(),
            |_| {},
            |_| {},
        )
        .unwrap();
        publisher.publish(broadcaster, br#"{"stream":"chat","data":"legacy"}"#.to_vec()).unwrap();
        s.broadcast(&message("chat", "after"));
        assert_eq!(Ok(Got::Message("chat".into(), "after".into())), rx.recv_timeout(Duration::from_secs(10)));
        assert!(rx.recv_timeout(Duration::from_millis(200)).is_err(), "the node got another message");
        s.unsubscribe(INTERNAL_CHANNEL);
        s.shutdown().unwrap();
        publisher.close();
    }

    /// Stream names with dots, and with `*` or `>` inside a token (not a
    /// wildcard to NATS), are subscribed to and published on as before.
    #[test]
    fn nats_keeps_stream_names_with_dots_and_literal_stars() {
        let Some(server) = NatsServer::start() else { return };
        let (s, rx) = nats_subscriber(&server.url);
        let names = ["chat.1", "a.b.c", "a*", "b>", "c.*d", "e>.f", "x$", "ac_chat"];
        for name in names {
            s.subscribe(name);
        }
        for name in names {
            s.broadcast(&message(name, name));
        }
        let mut got: Vec<Got> = (0..names.len())
            .map(|_| rx.recv_timeout(Duration::from_secs(10)).expect("the node gets a message"))
            .collect();
        got.sort_by_key(|g| format!("{g:?}"));
        let mut expected: Vec<Got> = names.iter().map(|n| Got::Message((*n).into(), (*n).into())).collect();
        expected.sort_by_key(|g| format!("{g:?}"));
        assert_eq!(expected, got);
        s.shutdown().unwrap();
    }
}
