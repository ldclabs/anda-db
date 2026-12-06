//! Named runtime state. Persistence keeps the existing tuple/array wire format.
use super::*;
use std::{borrow::Borrow, ops::Deref, sync::Arc};

/// Reference-counted key shared across `postings`, `btree`, and `buckets` so
/// each distinct indexed field value is allocated only once in memory while
/// borrowed `&FV` (and `&str` for `String`) lookups remain allocation-free.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct SharedKey<T>(Arc<T>);

impl<T> SharedKey<T> {
    #[inline]
    pub(super) fn new(value: T) -> Self {
        Self(Arc::new(value))
    }
}

impl<T> Clone for SharedKey<T> {
    #[inline]
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<T> Deref for SharedKey<T> {
    type Target = T;
    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<T> Borrow<T> for SharedKey<T> {
    #[inline]
    fn borrow(&self) -> &T {
        &self.0
    }
}

impl Borrow<str> for SharedKey<String> {
    #[inline]
    fn borrow(&self) -> &str {
        self.0.as_str()
    }
}

impl<T: Serialize> Serialize for SharedKey<T> {
    #[inline]
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(serializer)
    }
}

#[derive(Debug)]
pub(super) struct BucketState<FV> {
    pub(super) size: usize,
    pub(super) dirty: bool,
    // Bucket membership has no ordering contract; queries use the global
    // BTreeSet, and the bucket payload is serialized as a map.
    pub(super) fields: FxHashSet<SharedKey<FV>>,
    pub(super) dirty_version: u64,
}
impl<FV> Default for BucketState<FV> {
    fn default() -> Self {
        Self::new(0, false, FxHashSet::default(), 0)
    }
}
impl<FV> BucketState<FV> {
    pub(super) fn new(
        size: usize,
        dirty: bool,
        fields: FxHashSet<SharedKey<FV>>,
        dirty_version: u64,
    ) -> Self {
        Self {
            size,
            dirty,
            fields,
            dirty_version,
        }
    }
}

#[derive(Debug)]
pub(super) struct Posting<PK> {
    pub(super) bucket_id: u32,
    pub(super) docs: PostingList<PK>,
}
impl<PK: Ord + Hash + Clone> Posting<PK> {
    pub(super) fn new(bucket_id: u32, id: PK) -> Self {
        Self {
            bucket_id,
            docs: vec![id].into(),
        }
    }
}
// The persisted triple still carries the per-posting update counter that
// earlier releases kept but never read. It is ignored on load and written as
// a constant, so older releases can still decode new buckets.
impl<PK> From<StoredPosting<PK>> for Posting<PK> {
    fn from((bucket_id, _, docs): StoredPosting<PK>) -> Self {
        Self { bucket_id, docs }
    }
}
impl<PK: Serialize> Serialize for Posting<PK> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        stored_posting(self.bucket_id, &self.docs).serialize(serializer)
    }
}

/// The persisted `(bucket_id, legacy counter, doc_ids)` triple.
pub(super) fn stored_posting<D: ?Sized>(bucket_id: u32, docs: &D) -> (u32, u64, &D) {
    (bucket_id, 0, docs)
}

pub(super) struct Removal<FV> {
    pub(super) field_value: FV,
    pub(super) bucket_id: u32,
    pub(super) size_decrease: usize,
    pub(super) entry_removed: bool,
}
