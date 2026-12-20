//! A map for the many small collections of a server with many connections.
//!
//! A `HashMap` with one entry holds a table of four. Most maps kept per
//! session or per stream have one entry (the channels of a session, the streams
//! of a channel, the sessions of a user's own stream), so [`CompactMap`] keeps one
//! entry in place, without an allocation, up to [`FEW`] in a list searched from
//! the start, and more in a `HashMap`. Removals give the memory back with
//! hysteresis: a map whose size moves around a boundary does not reallocate each
//! time.

use std::borrow::Borrow;
use std::collections::HashMap;
use std::hash::{BuildHasher, Hash, RandomState};

/// The entries kept in a list, which is searched from the start.
const FEW: usize = 8;

/// A map with at most this many entries goes back to a list from a hash table.
const BACK_TO_FEW: usize = FEW / 2;

/// The capacity a hash table keeps whatever it holds (see [`shrink_sparse`]).
const KEPT_CAPACITY: usize = 64;

enum Repr<K, V, S> {
    Empty,
    One((K, V)),
    /// 1 to [`FEW`] entries, in no order.
    Few(Vec<(K, V)>),
    #[expect(clippy::box_collection, reason = "the table's fields would make every map larger")]
    Many(Box<HashMap<K, V, S>>),
}

/// The entries outside a hash table, and the table.
type Parts<'a, K, V, S> = (&'a [(K, V)], Option<&'a HashMap<K, V, S>>);

/// A map without an allocation for one entry (see the module docs).
pub struct CompactMap<K, V, S = RandomState>(Repr<K, V, S>);

impl<K, V, S> Default for CompactMap<K, V, S> {
    fn default() -> Self {
        Self(Repr::Empty)
    }
}

impl<K: std::fmt::Debug, V: std::fmt::Debug, S> std::fmt::Debug for CompactMap<K, V, S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_map().entries(self.iter()).finish()
    }
}

impl<K, V, S> CompactMap<K, V, S> {
    fn parts(&self) -> Parts<'_, K, V, S> {
        match &self.0 {
            Repr::Empty => (&[], None),
            Repr::One(entry) => (std::slice::from_ref(entry), None),
            Repr::Few(entries) => (entries, None),
            Repr::Many(map) => (&[], Some(map)),
        }
    }

    pub fn len(&self) -> usize {
        let (few, many) = self.parts();
        many.map_or(few.len(), HashMap::len)
    }

    pub fn is_empty(&self) -> bool {
        matches!(self.0, Repr::Empty)
    }

    /// The entries, in no order.
    pub fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        let (few, many) = self.parts();
        few.iter().map(|(k, v)| (k, v)).chain(many.into_iter().flatten())
    }

    pub fn keys(&self) -> impl Iterator<Item = &K> {
        self.iter().map(|(k, _)| k)
    }

    pub fn values(&self) -> impl Iterator<Item = &V> {
        self.iter().map(|(_, v)| v)
    }

    /// The entries, in no order.
    pub fn into_vec(self) -> Vec<(K, V)> {
        match self.0 {
            Repr::Empty => Vec::new(),
            Repr::One(entry) => vec![entry],
            Repr::Few(entries) => entries,
            Repr::Many(map) => map.into_iter().collect(),
        }
    }
}

impl<K: Eq + Hash, V, S: BuildHasher + Default> FromIterator<(K, V)> for CompactMap<K, V, S> {
    fn from_iter<I: IntoIterator<Item = (K, V)>>(entries: I) -> Self {
        let mut map = Self::default();
        for (key, value) in entries {
            map.insert(key, value);
        }
        map
    }
}

impl<K: Eq + Hash, V, S: BuildHasher + Default> CompactMap<K, V, S> {
    pub fn get_key_value<Q>(&self, key: &Q) -> Option<(&K, &V)>
    where
        K: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        let (few, many) = self.parts();
        match many {
            Some(map) => map.get_key_value(key),
            None => few.iter().find(|(k, _)| k.borrow() == key).map(|(k, v)| (k, v)),
        }
    }

    pub fn get<Q>(&self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        self.get_key_value(key).map(|(_, v)| v)
    }

    pub fn contains_key<Q>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        self.get_key_value(key).is_some()
    }

    pub fn get_mut<Q>(&mut self, key: &Q) -> Option<&mut V>
    where
        K: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        match &mut self.0 {
            Repr::Empty => None,
            Repr::One((k, v)) => ((*k).borrow() == key).then_some(v),
            Repr::Few(entries) => entries.iter_mut().find(|(k, _)| k.borrow() == key).map(|(_, v)| v),
            Repr::Many(map) => map.get_mut(key),
        }
    }

    /// Sets the value of `key`, returning the one it replaces (and keeping the
    /// key it has), as `HashMap::insert`.
    pub fn insert(&mut self, key: K, value: V) -> Option<V> {
        if let Some(current) = self.get_mut(&key) {
            return Some(std::mem::replace(current, value));
        }
        self.insert_new(key, value);
        None
    }

    /// Adds `key`, which the map does not have.
    fn insert_new(&mut self, key: K, value: V) {
        self.0 = match std::mem::replace(&mut self.0, Repr::Empty) {
            Repr::Empty => Repr::One((key, value)),
            Repr::One(first) => Repr::Few(vec![first, (key, value)]),
            Repr::Few(mut entries) if entries.len() < FEW => {
                entries.push((key, value));
                Repr::Few(entries)
            }
            Repr::Few(entries) => {
                let mut map = HashMap::with_capacity_and_hasher(entries.len() + 1, S::default());
                map.extend(entries);
                map.insert(key, value);
                Repr::Many(Box::new(map))
            }
            Repr::Many(mut map) => {
                map.insert(key, value);
                Repr::Many(map)
            }
        };
    }

    /// Removes `key`, returning its value, and gives back the memory of a map
    /// that has become much smaller.
    pub fn remove<Q>(&mut self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        if !self.contains_key(key) {
            return None;
        }
        let (rest, value) = match std::mem::replace(&mut self.0, Repr::Empty) {
            Repr::Empty => return None,
            Repr::One((_, value)) => (Repr::Empty, Some(value)),
            Repr::Few(mut entries) => {
                let value = entries.iter().position(|(k, _)| k.borrow() == key).map(|at| entries.swap_remove(at).1);
                if entries.capacity() >= 4 * entries.len() {
                    entries.shrink_to(2 * entries.len());
                }
                (if entries.is_empty() { Repr::Empty } else { Repr::Few(entries) }, value)
            }
            Repr::Many(mut map) => {
                let value = map.remove(key);
                if map.len() <= BACK_TO_FEW {
                    (Repr::Few(map.into_iter().collect()), value)
                } else {
                    shrink_sparse(&mut map);
                    (Repr::Many(map), value)
                }
            }
        };
        self.0 = rest;
        value
    }
}

/// Gives back most of the table of a map that uses less than a quarter of it, as
/// after a peak. What is left has room to double, so a map whose size moves around
/// a value keeps its table; small tables are kept.
pub fn shrink_sparse<K: Eq + Hash, V, S: BuildHasher>(map: &mut HashMap<K, V, S>) {
    if map.capacity() > KEPT_CAPACITY && map.len() < map.capacity() / 4 {
        map.shrink_to((2 * map.len()).max(KEPT_CAPACITY / 2));
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use super::*;

    type Map = CompactMap<Arc<str>, usize>;

    /// How many entries the map has room for outside itself.
    fn room(map: &Map) -> usize {
        match &map.0 {
            Repr::Empty | Repr::One(_) => 0,
            Repr::Few(entries) => entries.capacity(),
            Repr::Many(map) => map.capacity(),
        }
    }

    fn key(n: usize) -> Arc<str> {
        format!("key {n}").into()
    }

    /// Whatever its size, the map does what a map does.
    #[test]
    fn behaves_as_a_map_at_every_size() {
        let mut map = Map::default();
        let mut model = BTreeMap::new();
        let mut random = 7u64;
        for step in 0..20_000 {
            random = random.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            // The keys in use grow to 40 and shrink to 1, over and over.
            let spread = 1 + (step / 50) % 80;
            let k = key((random >> 33) as usize % spread.min(80 - spread).max(1));
            if random >> 60 < 8 {
                assert_eq!(model.insert(k.clone(), step), map.insert(k.clone(), step));
            } else {
                assert_eq!(model.remove(&k), map.remove(&*k));
            }
            assert_eq!(model.get(&k), map.get(&*k));
            assert_eq!(model.contains_key(&k), map.contains_key(&*k));
            assert_eq!((model.len(), model.is_empty()), (map.len(), map.is_empty()));
            if let Some(value) = map.get_mut(&*k) {
                *value += 1;
                *model.get_mut(&k).unwrap() += 1;
            }
            assert_eq!(model, map.iter().map(|(k, v)| (k.clone(), *v)).collect());
        }
        assert_eq!(model, map.into_vec().into_iter().collect());
    }

    #[test]
    fn one_entry_takes_no_allocation_and_an_emptied_map_keeps_none() {
        let mut map = Map::default();
        assert_eq!(0, room(&map));
        map.insert(key(0), 0);
        assert_eq!(0, room(&map));
        for n in 1..1000 {
            map.insert(key(n), n);
        }
        assert!(room(&map) >= 1000);
        for n in 0..1000 {
            assert_eq!(Some(n), map.remove(&*key(n)));
            assert!(room(&map) <= (8 * map.len()).max(2 * KEPT_CAPACITY), "{} for {}", room(&map), map.len());
        }
        assert_eq!(0, room(&map));
        // A list of names takes no more than a `Vec` in place.
        assert!(size_of::<CompactMap<Arc<str>, ()>>() <= 24);
    }

    /// Entries added and removed around a boundary do not reallocate each time.
    #[test]
    fn shrinks_with_hysteresis() {
        for boundary in [FEW, 112, 1000] {
            let mut map = Map::default();
            for n in 0..=boundary {
                map.insert(key(n), n);
            }
            let (before, repr) = (room(&map), std::mem::discriminant(&map.0));
            // A removal from a table can cost it room for an entry until it is cleaned up.
            let check = |map: &Map| {
                assert_eq!(repr, std::mem::discriminant(&map.0), "around {boundary}");
                assert!((before / 2 + 1..=before).contains(&room(map)), "around {boundary}: {} {before}", room(map));
            };
            for _ in 0..10 {
                map.remove(&*key(0));
                map.remove(&*key(1));
                check(&map);
                map.insert(key(0), 0);
                map.insert(key(1), 1);
                check(&map);
            }
        }
    }
}
