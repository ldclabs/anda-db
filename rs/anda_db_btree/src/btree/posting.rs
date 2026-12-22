//! The ids of one key, strictly ascending. That makes membership a binary
//! search, and lets readers page through a posting without sorting it.
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::{ops::Deref, sync::Arc};

/// Longer postings are shared with readers instead of being copied for them.
const SHARED_LEN: usize = 32;
const MIN_RETAINED_CAPACITY: usize = 32;

#[derive(Clone, Debug)]
pub(super) enum PostingList<PK> {
    Short(Vec<PK>),
    /// Changed in place unless a reader still holds a snapshot of it.
    Shared(Arc<Vec<PK>>),
}

impl<PK> Default for PostingList<PK> {
    fn default() -> Self {
        Self::Short(Vec::new())
    }
}

impl<PK> Deref for PostingList<PK> {
    type Target = Vec<PK>;
    fn deref(&self) -> &Self::Target {
        match self {
            Self::Short(ids) => ids,
            Self::Shared(ids) => ids,
        }
    }
}

impl<PK: Ord + Clone> PostingList<PK> {
    pub(super) fn contains(&self, id: &PK) -> bool {
        self.binary_search(id).is_ok()
    }

    pub(super) fn snapshot(&self) -> Arc<Vec<PK>> {
        match self {
            Self::Short(ids) => Arc::new(ids.clone()),
            Self::Shared(ids) => ids.clone(),
        }
    }

    fn ids_mut(&mut self) -> &mut Vec<PK> {
        match self {
            Self::Short(ids) => ids,
            Self::Shared(ids) => Arc::make_mut(ids),
        }
    }

    pub(super) fn push(&mut self, id: PK) -> bool {
        // Document ids usually arrive in ascending order.
        let index = if self.last().is_none_or(|last| *last < id) {
            self.len()
        } else {
            match self.binary_search(&id) {
                Ok(_) => return false,
                Err(index) => index,
            }
        };
        self.ids_mut().insert(index, id);
        if let Self::Short(ids) = self
            && ids.len() > SHARED_LEN
        {
            *self = Self::Shared(Arc::new(std::mem::take(ids)));
        }
        true
    }

    pub(super) fn remove(&mut self, id: &PK) -> bool {
        let Ok(index) = self.binary_search(id) else {
            return false;
        };
        let ids = self.ids_mut();
        ids.remove(index);
        reclaim(ids);
        true
    }

    pub(super) fn retain(&mut self, keep: impl FnMut(&PK) -> bool) {
        let ids = self.ids_mut();
        ids.retain(keep);
        reclaim(ids);
    }
}

/// Releases peak allocations after substantial deletion, with slack for
/// regrowth, so that shrinking stays amortized over many removals.
fn reclaim<PK>(ids: &mut Vec<PK>) {
    let retained = ids.len().max(MIN_RETAINED_CAPACITY);
    if ids.capacity() > retained.saturating_mul(4) {
        ids.shrink_to(retained * 2);
    }
}

impl<PK: Ord> From<Vec<PK>> for PostingList<PK> {
    fn from(mut ids: Vec<PK>) -> Self {
        // Older releases stored ids in arrival order.
        if !ids.is_sorted_by(|a, b| a < b) {
            ids.sort_unstable();
            ids.dedup();
        }
        if ids.len() > SHARED_LEN {
            Self::Shared(Arc::new(ids))
        } else {
            Self::Short(ids)
        }
    }
}

impl<PK: Serialize> Serialize for PostingList<PK> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        (**self).serialize(s)
    }
}
impl<'de, PK: Ord + Deserialize<'de>> Deserialize<'de> for PostingList<PK> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Vec::<PK>::deserialize(d).map(Self::from)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn postings_cost_no_more_than_a_vector() {
        assert_eq!(size_of::<PostingList<u64>>(), size_of::<Vec<u64>>());
    }

    #[test]
    fn ids_stay_sorted_and_unique_through_any_order_of_changes() {
        let mut posting = PostingList::from(vec![9u64, 3, 3, 7]);
        assert_eq!(*posting, [3, 7, 9]);
        let mut model = std::collections::BTreeSet::from([3, 7, 9]);
        let mut state = 1u64;
        for _ in 0..4_000 {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            let id = (state >> 33) % 200;
            if state >> 63 == 0 {
                assert_eq!(posting.push(id), model.insert(id));
            } else {
                assert_eq!(posting.remove(&id), model.remove(&id));
            }
            assert_eq!(posting.contains(&id), model.contains(&id));
            assert!(posting.iter().eq(&model));
        }
    }

    #[test]
    fn snapshots_are_shared_until_the_posting_changes() {
        let mut posting = PostingList::from((0..1_000u64).collect::<Vec<_>>());
        let before = posting.snapshot();
        assert!(Arc::ptr_eq(&before, &posting.snapshot()));
        assert!(posting.remove(&0));
        assert_eq!((before[0], posting[0]), (0, 1));
        // Nobody holds the new allocation, so later changes happen in place.
        let ids = posting.as_ptr();
        assert!(posting.remove(&1));
        assert_eq!(posting.as_ptr(), ids);
    }

    #[test]
    fn heavy_deletion_reclaims_capacity() {
        let mut posting = PostingList::from((0..10_000u64).collect::<Vec<_>>());
        for id in 0..9_995 {
            assert!(posting.remove(&id));
        }
        assert_eq!(*posting, [9_995, 9_996, 9_997, 9_998, 9_999]);
        assert!(posting.capacity() <= 128, "retained its peak capacity");
    }
}
