// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! A map that forgets what nobody has used for the longest time.

use std::borrow::Borrow;
use std::collections::HashMap;
use std::hash::Hash;

/// It holds `most` entries at most, and always the last `most / 2` that were used. Two
/// halves do that without an order of all entries: a full half replaces the older one.
pub(crate) struct Recent<K, V> {
    young: HashMap<K, V>,
    old: HashMap<K, V>,
    most: usize,
}

impl<K: Hash + Eq + Clone, V> Recent<K, V> {
    pub(crate) fn new(most: usize) -> Self {
        Self {
            young: HashMap::new(),
            old: HashMap::new(),
            most: most.max(2),
        }
    }

    pub(crate) fn get<Q>(&mut self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        if !self.young.contains_key(key) {
            let (key, value) = self.old.remove_entry(key)?;
            self.make_room();
            self.young.insert(key, value);
        }
        self.young.get(key)
    }

    /// The entry of `key`, or a new one.
    pub(crate) fn entry(&mut self, key: K, new: impl FnOnce() -> V) -> &mut V {
        if self.get(&key).is_none() {
            self.make_room();
        }
        self.young.entry(key).or_insert_with(new)
    }

    fn make_room(&mut self) {
        if self.young.len() >= self.most / 2 {
            self.old = std::mem::take(&mut self.young);
        }
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.young.len() + self.old.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_keeps_what_was_used_last() {
        let mut recent = Recent::new(10);
        for key in 0..1_000_u32 {
            *recent.entry(key, || 0) += key;
            // One that is in use stays, whatever comes.
            assert_eq!(recent.get(&0), Some(&0));
            assert!(recent.len() <= 10, "{}", recent.len());
            // The last ones are there, beside the one in use.
            for last in key.saturating_sub(3)..=key {
                assert_eq!(recent.get(&last), Some(&last));
            }
        }
        assert_eq!(recent.get(&500), None);
        assert_eq!(*recent.entry(500, || 7), 7, "a new one");
        assert_eq!(*recent.entry(500, || 8), 7);
    }
}
