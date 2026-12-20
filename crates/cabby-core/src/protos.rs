//! Bindings generated from the pinned upstream `etc/rpc.proto` (package `anycable`).
#![allow(clippy::all)]

/// Go's encoding/json leaves a null field at its zero value.
fn null_as_default<'de, D, T>(d: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::Deserialize<'de> + Default,
{
    <Option<T> as serde::Deserialize>::deserialize(d).map(Option::unwrap_or_default)
}

/// A null RPC state map is empty. Null entries are omitted, including
/// when they replace an earlier value under the same key.
fn state_map<'de, D: serde::Deserializer<'de>>(d: D) -> Result<crate::common::StringMap, D::Error> {
    use crate::common::StringMap;
    struct State;
    impl<'de> serde::de::Visitor<'de> for State {
        type Value = StringMap;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a string map or null")
        }
        fn visit_unit<E>(self) -> Result<StringMap, E> {
            Ok(StringMap::new())
        }
        fn visit_map<M: serde::de::MapAccess<'de>>(self, mut map: M) -> Result<StringMap, M::Error> {
            let mut state = StringMap::new();
            while let Some((key, value)) = map.next_entry::<String, Option<String>>()? {
                match value {
                    Some(v) => {
                        state.insert(key, v);
                    }
                    None => {
                        state.remove(&key);
                    }
                }
            }
            Ok(state)
        }
    }
    d.deserialize_any(State)
}

tonic::include_proto!("anycable");
