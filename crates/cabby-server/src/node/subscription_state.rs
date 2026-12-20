//! Per-session channel subscriptions and their streams (upstream
//! `node/subscription_state.go`).
//!
//! Most sessions have one to a few subscriptions with one stream each, so both levels are
//! [`CompactMap`]s, and the names are shared with the hub, which has the same ones
//! ([`SubscriptionState::share_names`]).

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use cabby_core::utils::CompactMap;

type Streams = CompactMap<Arc<str>, ()>;
type Channels = CompactMap<Arc<str>, Streams>;

/// Channel identifiers (opaque strings, compared byte-for-byte) mapped to the
/// streams each subscription listens to. Safe to share between threads.
///
/// Upstream guards the map with an RW mutex; every operation here is a short
/// map access, so a plain mutex is cheaper. No user code runs under the lock.
#[derive(Debug, Default)]
pub struct SubscriptionState {
    channels: Mutex<Channels>,
}

impl SubscriptionState {
    /// Upstream `NewSubscriptionState`.
    #[allow(clippy::new_without_default)] // mirrors the upstream constructor
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, Channels> {
        self.channels.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn has_channel(&self, id: &str) -> bool {
        self.lock().contains_key(id)
    }

    /// Registers a channel (replacing its streams with an empty set).
    pub fn add_channel(&self, id: &str) {
        self.lock().insert(id.into(), Streams::default());
    }

    pub fn remove_channel(&self, id: &str) {
        self.lock().remove(id);
    }

    /// Whether a session of at most `max` channels may subscribe to `id`:
    /// it has fewer, or has `id` already.
    pub fn admits(&self, id: &str, max: usize) -> bool {
        let channels = self.lock();
        channels.len() < max || channels.contains_key(id)
    }

    pub(crate) fn channel_count(&self) -> usize {
        self.lock().len()
    }

    /// Channel identifiers in unspecified order.
    pub fn channels(&self) -> Vec<String> {
        self.lock().keys().map(|id| id.to_string()).collect()
    }

    /// Channels with their streams (upstream `ToMap`).
    pub fn to_map(&self) -> HashMap<String, Vec<String>> {
        self.lock().iter().map(|(id, streams)| (id.to_string(), names(streams))).collect()
    }

    /// Adds a stream to a known channel; unknown channels are ignored.
    pub fn add_channel_stream(&self, id: &str, stream: &str) {
        self.insert_channel_stream(id, stream);
    }

    /// [`SubscriptionState::add_channel_stream`], returning whether the stream
    /// was added: false for unknown channels and for streams the channel has.
    pub fn insert_channel_stream(&self, id: &str, stream: &str) -> bool {
        let mut channels = self.lock();
        let Some(streams) = channels.get_mut(id).filter(|streams| !streams.contains_key(stream)) else { return false };
        streams.insert(stream.into(), ());
        true
    }

    /// Whether `stream` can be added to `id`: the channel is known and does
    /// not have the stream yet.
    pub fn lacks_channel_stream(&self, id: &str, stream: &str) -> bool {
        self.lock().get(id).is_some_and(|streams| !streams.contains_key(stream))
    }

    pub fn remove_channel_stream(&self, id: &str, stream: &str) {
        self.take_channel_stream(id, stream);
    }

    /// [`SubscriptionState::remove_channel_stream`], returning whether the
    /// channel had the stream.
    pub fn take_channel_stream(&self, id: &str, stream: &str) -> bool {
        self.lock().get_mut(id).is_some_and(|streams| streams.remove(stream).is_some())
    }

    /// Clears a channel's streams and returns them (`None` for unknown channels,
    /// Go's nil slice).
    pub fn remove_channel_streams(&self, id: &str) -> Option<Vec<String>> {
        self.lock().get_mut(id).map(|streams| names(&std::mem::take(streams)))
    }

    /// A channel's streams in unspecified order (`None` for unknown channels).
    pub fn streams_for(&self, id: &str) -> Option<Vec<String>> {
        self.lock().get(id).map(names)
    }

    /// Keeps the names of a subscription as the hub has them, if the session still has
    /// the subscription.
    pub(super) fn share_names(&self, id: &Arc<str>, stream: &Arc<str>) {
        let mut channels = self.lock();
        let Some(mut streams) = channels.remove(&**id) else { return };
        if streams.remove(&**stream).is_some() {
            streams.insert(Arc::clone(stream), ());
        }
        channels.insert(Arc::clone(id), streams);
    }
}

fn names(streams: &Streams) -> Vec<String> {
    streams.keys().map(|stream| stream.to_string()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn insert_and_take_report_membership_changes() {
        let subs = SubscriptionState::new();
        assert!(!subs.lacks_channel_stream("chat", "s"), "unknown channel");
        assert!(!subs.insert_channel_stream("chat", "s"), "unknown channel");

        subs.add_channel("chat");
        assert!(subs.lacks_channel_stream("chat", "s"));
        assert!(subs.insert_channel_stream("chat", "s"));
        assert!(!subs.lacks_channel_stream("chat", "s"));
        assert!(!subs.insert_channel_stream("chat", "s"), "already there");

        assert!(subs.take_channel_stream("chat", "s"));
        assert!(!subs.take_channel_stream("chat", "s"), "already removed");
        assert!(!subs.take_channel_stream("other", "s"), "unknown channel");
        assert_eq!(Some(Vec::new()), subs.streams_for("chat"));
    }

    /// The names become the ones given; nothing is added or lost by it.
    #[test]
    fn shared_names_replace_equal_ones() {
        let subs = SubscriptionState::new();
        subs.add_channel("chat");
        subs.add_channel("other");
        for stream in ["a", "b"] {
            subs.add_channel_stream("chat", stream);
        }
        let before = subs.to_map();
        let names: [Arc<str>; 2] = ["chat".into(), "b".into()];
        subs.share_names(&names[0], &names[1]);
        assert_eq!([2, 2], names.each_ref().map(Arc::strong_count), "held here and there, once each");
        subs.share_names(&"chat".into(), &"unknown".into());
        subs.share_names(&"unknown".into(), &"b".into());

        let sorted = |map: HashMap<String, Vec<String>>| {
            let mut channels: Vec<_> = map.into_iter().collect();
            channels.iter_mut().for_each(|(_, streams)| streams.sort());
            channels.sort();
            channels
        };
        assert_eq!(sorted(before), sorted(subs.to_map()));
    }

    /// The common cases allocate nothing but the names.
    #[test]
    fn one_subscription_is_kept_inline() {
        assert!(size_of::<SubscriptionState>() <= 64, "{}", size_of::<SubscriptionState>());
    }
}
