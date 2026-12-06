//! Posting storage: a compact small-list path, a zero-hash-table sorted path
//! for monotonic append-only/loaded postings (`len > SMALL_LIMIT`), and a
//! lazily allocated position map (`FxHashMap<PK, usize>`) for constant-time
//! membership and swap-removal after out-of-order inserts or non-tail deletes.
//! Only the ids are persisted.
use rustc_hash::FxHashMap;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::{
    hash::Hash,
    ops::Deref,
    sync::{Arc, OnceLock},
};

const SMALL_LIMIT: usize = 8;
const MIN_RETAINED_CAPACITY: usize = 32;

#[derive(Clone, Debug)]
pub(super) struct PostingList<PK> {
    ids: Vec<PK>,
    // State machine kept in a single nullable pointer so small postings retain
    // a compact header:
    // - `None`: linear scan (`len <= SMALL_LIMIT`, or fallback after a `Hash` panic).
    // - `Some(Lookup { positions: None, .. })`: `ids` is strictly ascending
    //   (`ids[0] < ids[1] < ...`), served via binary search with zero hash-table RAM.
    // - `Some(Lookup { positions: Some(map), .. })`: `map` tracks exact `id -> index`
    //   for O(1) lookup, push, and swap-removal.
    positions: Option<Box<Lookup<PK>>>,
}

// Allocated only for large postings; singleton keys retain the compact header.
#[derive(Clone, Debug)]
struct Lookup<PK> {
    positions: Option<FxHashMap<PK, usize>>,
    ordered: OnceLock<Arc<[PK]>>,
}

impl<PK> Lookup<PK> {
    fn sorted() -> Self {
        Self {
            positions: None,
            ordered: OnceLock::new(),
        }
    }

    fn indexed(positions: FxHashMap<PK, usize>) -> Self {
        Self {
            positions: Some(positions),
            ordered: OnceLock::new(),
        }
    }

    #[cfg(test)]
    fn capacity(&self) -> usize {
        self.positions.as_ref().map_or(0, FxHashMap::capacity)
    }
}

fn build_position_map<PK: Eq + Hash + Clone>(ids: &[PK]) -> FxHashMap<PK, usize> {
    let mut map = FxHashMap::with_capacity_and_hasher(ids.len(), Default::default());
    for (i, id) in ids.iter().enumerate() {
        map.insert(id.clone(), i);
    }
    map
}

impl<PK: Ord + Clone> PostingList<PK> {
    pub(super) fn cached_ordered(&self) -> Option<Arc<[PK]>> {
        self.positions.as_ref()?.ordered.get().cloned()
    }
    pub(super) fn ordered(&self) -> Arc<[PK]> {
        match &self.positions {
            Some(lookup) => lookup
                .ordered
                .get_or_init(|| {
                    if lookup.positions.is_none() {
                        // Invariant: `positions: None` guarantees `ids` is already strictly sorted.
                        Arc::<[PK]>::from(self.ids.as_slice())
                    } else {
                        let mut ids = self.ids.clone();
                        ids.sort_unstable();
                        Arc::<[PK]>::from(ids)
                    }
                })
                .clone(),
            None => {
                let mut ids = self.ids.clone();
                ids.sort_unstable();
                Arc::<[PK]>::from(ids)
            }
        }
    }
}

impl<PK> Default for PostingList<PK> {
    fn default() -> Self {
        Self {
            ids: Vec::new(),
            positions: None,
        }
    }
}

impl<PK> Deref for PostingList<PK> {
    type Target = Vec<PK>;
    fn deref(&self) -> &Self::Target {
        &self.ids
    }
}

impl<PK: Ord + Hash + Clone> PostingList<PK> {
    pub(super) fn contains(&self, id: &PK) -> bool {
        match &self.positions {
            Some(lookup) => match &lookup.positions {
                Some(positions) => positions.contains_key(id),
                None => self.ids.binary_search(id).is_ok(),
            },
            None => self.ids.contains(id),
        }
    }

    pub(super) fn push(&mut self, id: PK) -> bool {
        if let Some(lookup) = &mut self.positions {
            if let Some(positions) = &mut lookup.positions {
                // One hash lookup on the large-posting append path.
                let std::collections::hash_map::Entry::Vacant(entry) = positions.entry(id.clone())
                else {
                    return false;
                };
                let index = self.ids.len();
                self.ids.push(id);
                entry.insert(index);
                lookup.ordered.take();
                return true;
            }
            // Strictly sorted fast path: O(1) append for monotonic ids with zero hashing.
            if let Some(last) = self.ids.last() {
                match id.cmp(last) {
                    std::cmp::Ordering::Greater => {
                        self.ids.push(id);
                        lookup.ordered.take();
                        return true;
                    }
                    std::cmp::Ordering::Equal => return false,
                    std::cmp::Ordering::Less => {}
                }
            }
            if self.ids.binary_search(&id).is_ok() {
                return false;
            }
            // Out-of-order insert on a large posting: materialize the position map.
            let mut positions =
                FxHashMap::with_capacity_and_hasher(self.ids.len() + 1, Default::default());
            for (i, existing) in self.ids.iter().enumerate() {
                positions.insert(existing.clone(), i);
            }
            let index = self.ids.len();
            positions.insert(id.clone(), index);
            self.ids.push(id);
            lookup.positions = Some(positions);
            lookup.ordered.take();
            return true;
        }
        if self.ids.contains(&id) {
            return false;
        }
        if self.ids.len() == SMALL_LIMIT {
            let strictly_sorted = self.ids.windows(2).all(|w| w[0] < w[1])
                && self.ids.last().is_none_or(|last| *last < id);
            if strictly_sorted {
                self.ids.push(id);
                self.positions = Some(Box::new(Lookup::sorted()));
                return true;
            }
            let positions = self
                .ids
                .iter()
                .cloned()
                .chain(std::iter::once(id.clone()))
                .enumerate()
                .map(|(i, id)| (id, i))
                .collect();
            self.ids.reserve(1);
            self.positions = Some(Box::new(Lookup::indexed(positions)));
        }
        self.ids.push(id);
        true
    }

    pub(super) fn remove(&mut self, id: &PK) -> Option<PK> {
        let index = match &self.positions {
            Some(lookup) => match &lookup.positions {
                Some(positions) => *positions.get(id)?,
                None => self.ids.binary_search(id).ok()?,
            },
            None => self.ids.iter().position(|candidate| candidate == id)?,
        };
        // Work on the position map out of place. If a user-defined Hash/Eq
        // implementation panics below, unwinding drops the map and leaves the
        // still-unchanged id vector as the authoritative linear fallback.
        if let Some(mut lookup) = self.positions.take() {
            lookup.ordered.take();
            if index + 1 == self.ids.len() {
                if let Some(positions) = &mut lookup.positions {
                    positions.remove(id);
                }
                self.positions = Some(lookup);
            } else {
                let mut positions = match lookup.positions.take() {
                    Some(map) => map,
                    None => build_position_map(&self.ids),
                };
                positions.remove(id);
                *positions
                    .get_mut(self.ids.last().expect("nonempty posting"))
                    .expect("position exists") = index;
                lookup.positions = Some(positions);
                self.positions = Some(lookup);
            }
        }
        let removed = self.ids.swap_remove(index);
        // Hysteresis avoids repeatedly building/dropping the map at the cutoff.
        if self.ids.len() <= SMALL_LIMIT / 2 {
            self.positions = None;
        }
        // Reclaim peak allocations after substantial deletion, with slack for
        // regrowth. Geometric thresholds amortize reallocation/rehashing over
        // many removals instead of shrinking on every delete.
        let len = self.ids.len();
        let threshold = len.max(MIN_RETAINED_CAPACITY).saturating_mul(4);
        let target = len.max(MIN_RETAINED_CAPACITY).saturating_mul(2);
        if self.ids.capacity() > threshold {
            self.ids.shrink_to(target);
        }
        if let Some(lookup) = &mut self.positions
            && let Some(positions) = &mut lookup.positions
            && positions.capacity() > threshold
        {
            positions.shrink_to(target);
        }
        Some(removed)
    }

    #[cfg(test)]
    pub(super) fn swap_remove_if(&mut self, predicate: impl FnMut(&PK) -> bool) -> Option<PK> {
        let index = self.ids.iter().position(predicate)?;
        let id = self.ids[index].clone();
        self.remove(&id)
    }
}

impl<PK: Ord + Hash + Clone> From<Vec<PK>> for PostingList<PK> {
    fn from(mut ids: Vec<PK>) -> Self {
        // Retain the input allocation, especially for singleton postings.
        if ids.len() <= SMALL_LIMIT {
            let mut unique = 0;
            for i in 0..ids.len() {
                if !ids[..unique].contains(&ids[i]) {
                    ids.swap(unique, i);
                    unique += 1;
                }
            }
            ids.truncate(unique);
            Self {
                ids,
                positions: None,
            }
        } else if ids.windows(2).all(|w| w[0] < w[1]) {
            // Already strictly ascending (common for monotonic document ids):
            // skip allocating the FxHashMap completely.
            Self {
                ids,
                positions: Some(Box::new(Lookup::sorted())),
            }
        } else {
            let mut positions = FxHashMap::default();
            let mut next = 0;
            ids.retain(|id| {
                if let std::collections::hash_map::Entry::Vacant(entry) =
                    positions.entry(id.clone())
                {
                    entry.insert(next);
                    next += 1;
                    true
                } else {
                    false
                }
            });
            let positions = (ids.len() > SMALL_LIMIT).then(|| Box::new(Lookup::indexed(positions)));
            Self { ids, positions }
        }
    }
}

impl<PK: Serialize> Serialize for PostingList<PK> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        self.ids.serialize(s)
    }
}
impl<'de, PK: Ord + Hash + Clone + Deserialize<'de>> Deserialize<'de> for PostingList<PK> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Vec::<PK>::deserialize(d).map(Self::from)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        cell::Cell,
        hash::{Hash, Hasher},
    };

    #[test]
    fn short_postings_only_pay_for_a_vector_and_optional_pointer() {
        assert_eq!(
            std::mem::size_of::<PostingList<u64>>(),
            std::mem::size_of::<Vec<u64>>() + std::mem::size_of::<usize>(),
            "an unused position table must not inflate every distinct key"
        );
    }

    #[test]
    fn monotonic_postings_skip_position_map_until_non_tail_mutation() {
        let mut posting = PostingList::default();
        for id in 0..1024u64 {
            assert!(posting.push(id));
        }
        assert_eq!(posting.positions.as_ref().unwrap().capacity(), 0);
        assert!(posting.contains(&512));
        assert!(!posting.push(512));
        // Tail removal keeps sorted mode without building a hash table.
        assert_eq!(posting.remove(&1023), Some(1023));
        assert_eq!(posting.positions.as_ref().unwrap().capacity(), 0);
        // Non-tail removal transitions to indexed swap-remove.
        assert_eq!(posting.remove(&10), Some(10));
        assert!(posting.positions.as_ref().unwrap().capacity() > 0);
        assert!(!posting.contains(&10));
        assert!(posting.contains(&1022));
    }

    #[test]
    fn heavy_deletion_reclaims_capacity_and_preserves_positions_through_regrowth() {
        let mut posting = PostingList::from((0..100_000u64).collect::<Vec<_>>());
        assert_eq!(posting.positions.as_ref().unwrap().capacity(), 0);
        for id in 0..99_995 {
            assert_eq!(posting.remove(&id), Some(id));
        }
        assert_eq!(posting.len(), 5);
        assert!(
            posting.ids.capacity() <= 128,
            "vector retained its peak capacity"
        );
        assert!(
            posting.positions.as_ref().unwrap().capacity() <= 128,
            "position map retained its peak capacity"
        );
        for id in 99_995..100_000 {
            assert!(posting.contains(&id));
            assert!(!posting.push(id));
        }
        assert_eq!(posting.remove(&99_995), Some(99_995));
        assert!(posting.positions.is_none());

        for id in 100_000..110_000 {
            assert!(posting.push(id));
        }
        // Remove non-tail ids too: shrinking must preserve swap-remove positions.
        for id in (99_996..110_000).step_by(2) {
            assert_eq!(posting.remove(&id), Some(id));
        }
        for id in (99_997..110_000).step_by(2) {
            assert!(posting.contains(&id));
            assert_eq!(posting.remove(&id), Some(id));
        }
        assert!(posting.is_empty());
        assert!(posting.ids.capacity() <= 128);
        assert!(posting.positions.is_none());
    }

    thread_local! {
        static HASH_PANIC_AFTER: Cell<Option<usize>> = const { Cell::new(None) };
    }

    #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
    struct Key(u8);

    impl Hash for Key {
        fn hash<H: Hasher>(&self, state: &mut H) {
            HASH_PANIC_AFTER.with(|countdown| {
                if let Some(remaining) = countdown.get() {
                    if remaining == 0 {
                        countdown.set(None);
                        panic!("intentional hash panic");
                    }
                    countdown.set(Some(remaining - 1));
                }
            });
            self.0.hash(state);
        }
    }

    #[test]
    fn hash_panic_during_remove_falls_back_to_the_id_vector() {
        let mut posting = PostingList::from((0..10).map(Key).collect::<Vec<_>>());
        HASH_PANIC_AFTER.with(|countdown| countdown.set(Some(2)));
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            posting.remove(&Key(3));
        }));
        HASH_PANIC_AFTER.with(|countdown| countdown.set(None));

        assert!(result.is_err());
        assert!(posting.positions.is_none());
        assert_eq!(posting.ids, (0..10).map(Key).collect::<Vec<_>>());
        assert!(
            !posting.push(Key(3)),
            "the existing id must not be duplicated"
        );
        assert_eq!(posting.remove(&Key(3)), Some(Key(3)));
    }
}
