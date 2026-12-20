//! A session's env as the session keeps it.
//!
//! [`SessionEnv`], which controllers get and answers change, has a hash map for each
//! group of values: three for a session with a header, a subscription and one value in
//! that subscription's state. A session keeps the same values in [`CompactMap`]s, which
//! hold one entry in place, and makes a [`SessionEnv`] for who needs one.

use std::collections::HashMap;
use std::sync::Arc;

use cabby_core::common::{SessionEnv, StringMap};
use cabby_core::utils::CompactMap;

type Values = CompactMap<String, String>;

/// The values of a [`SessionEnv`] (`None` where it has none).
///
/// `url` and `headers` stay shared through `Arc` so per-command RPC snapshots
/// (`for_channel`) do not clone them; mutable connection and channel states use
/// [`CompactMap`] so a session with one subscription avoids hash tables.
#[derive(Default)]
pub(super) struct KeptEnv {
    url: Arc<str>,
    headers: Option<Arc<StringMap>>,
    pub(super) identifiers: String,
    pub(super) connection_state: Option<Values>,
    pub(super) channel_states: Option<CompactMap<String, Values>>,
}

impl KeptEnv {
    /// Changes the env in place, restoring it even if `f` unwinds.
    pub(super) fn update(&mut self, f: impl FnOnce(&mut SessionEnv)) {
        struct Restore<'a> {
            target: &'a mut KeptEnv,
            env: Option<SessionEnv>,
        }
        impl Drop for Restore<'_> {
            fn drop(&mut self) {
                if let Some(env) = self.env.take() {
                    *self.target = env.into();
                }
            }
        }
        // Moved there and back: no value is copied.
        let kept = std::mem::take(self);
        let env = SessionEnv {
            url: kept.url,
            headers: kept.headers,
            identifiers: kept.identifiers,
            connection_state: kept.connection_state.map(to_map),
            channel_states: kept
                .channel_states
                .map(|states| states.into_vec().into_iter().map(|(id, state)| (id, to_map(state))).collect()),
        };
        let mut guard = Restore { target: self, env: Some(env) };
        f(guard.env.as_mut().expect("env present during update"));
    }

    /// The field of a channel's state (`""` when missing).
    pub(super) fn channel_state_field(&self, id: &str, field: &str) -> &str {
        let state = self.channel_states.as_ref().and_then(|states| states.get(id));
        state.and_then(|state| state.get(field)).map_or("", String::as_str)
    }

    pub(super) fn to_env(&self) -> SessionEnv {
        let copy = |values: &Values| values.iter().map(|(k, v)| (k.clone(), v.clone())).collect::<StringMap>();
        SessionEnv {
            url: Arc::clone(&self.url),
            headers: self.headers.as_ref().map(Arc::clone),
            identifiers: self.identifiers.clone(),
            connection_state: self.connection_state.as_ref().map(copy),
            channel_states: self
                .channel_states
                .as_ref()
                .map(|states| states.iter().map(|(id, state)| (id.clone(), copy(state))).collect()),
        }
    }

    /// Snapshot for one command. Only Disconnect needs every channel's state.
    pub(super) fn for_channel(&self, id: &str) -> SessionEnv {
        let copy = |values: &Values| values.iter().map(|(k, v)| (k.clone(), v.clone())).collect::<StringMap>();
        SessionEnv {
            url: Arc::clone(&self.url),
            headers: self.headers.as_ref().map(Arc::clone),
            identifiers: self.identifiers.clone(),
            connection_state: self.connection_state.as_ref().map(copy),
            channel_states: self.channel_states.as_ref().map(|states| {
                states.get(id).map(|state| HashMap::from([(id.to_owned(), copy(state))])).unwrap_or_default()
            }),
        }
    }
}

impl From<SessionEnv> for KeptEnv {
    fn from(env: SessionEnv) -> Self {
        Self {
            url: env.url,
            headers: env.headers,
            identifiers: env.identifiers,
            connection_state: env.connection_state.map(to_values),
            channel_states: env
                .channel_states
                .map(|states| states.into_iter().map(|(id, state)| (id, to_values(state))).collect()),
        }
    }
}

fn to_values(map: StringMap) -> Values {
    map.into_iter().collect()
}

fn to_map(values: Values) -> StringMap {
    values.into_vec().into_iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn map(entries: &[(&str, &str)]) -> StringMap {
        entries.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect()
    }

    #[test]
    fn keeps_what_a_session_env_has() {
        let full = SessionEnv {
            url: "/cable".into(),
            headers: Some(Arc::new(map(&[("cookie", "a=1"), ("x-test", "2")]))),
            identifiers: "user".into(),
            connection_state: Some(map(&[("a", "1")])),
            channel_states: Some(HashMap::from([
                ("one".into(), map(&[("$w", "stream")])),
                ("two".into(), map(&[])),
                ("three".into(), map(&[("a", "1"), ("b", "2"), ("c", "3")])),
            ])),
        };
        for env in [full.clone(), SessionEnv::default(), SessionEnv::new("/cable", None)] {
            let mut kept = KeptEnv::from(env.clone());
            assert_eq!(env, kept.to_env());
            assert_eq!(env.for_channel("one"), kept.for_channel("one"));
            assert_eq!(env.for_channel("missing"), kept.for_channel("missing"));
            kept.update(|changed| assert_eq!(env, *changed));
            assert_eq!(env, kept.to_env());
        }

        let mut kept = KeptEnv::from(full.clone());
        assert_eq!("stream", kept.channel_state_field("one", "$w"));
        assert_eq!(["", ""], [kept.channel_state_field("two", "$w"), kept.channel_state_field("four", "$w")]);
        let mut changed = full;
        let change = |env: &mut SessionEnv| {
            env.merge_channel_state("one", &map(&[("$w", ""), ("$p", "presence")]));
            env.remove_channel_state("two");
        };
        change(&mut changed);
        kept.update(change);
        assert_eq!(changed, kept.to_env());
    }

    /// A session with one subscription holds its state without a table.
    #[test]
    fn is_not_much_larger_than_a_session_env() {
        assert!(size_of::<KeptEnv>() <= size_of::<SessionEnv>() + 48, "{}", size_of::<KeptEnv>());
    }

    #[test]
    fn update_keeps_the_env_when_its_callback_panics() {
        let original = SessionEnv {
            url: "/cable?token=1".into(),
            headers: Some(Arc::new(map(&[("cookie", "sid=abc"), ("origin", "https://example.com")]))),
            identifiers: r#"{"user":"42"}"#.into(),
            connection_state: Some(map(&[("role", "admin")])),
            channel_states: Some(HashMap::from([("chat".into(), map(&[("$w", "chat_whisper")]))])),
        };
        let mut kept = KeptEnv::from(original.clone());
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            kept.update(|_env| panic!("boom"));
        }));
        assert!(panicked.is_err());
        assert_eq!(original, kept.to_env());
    }
}
