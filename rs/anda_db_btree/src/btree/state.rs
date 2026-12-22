//! In-memory state: the entries that readers and the writer share, and the
//! bucket layout that only the writer sees.
use super::*;
use std::{borrow::Borrow, cmp::Ordering as Cmp, hash::Hasher, ops::Deref, sync::Arc};

/// One indexed key with its posting. The hash map, the ordered key set and
/// the key's bucket all hold the same allocation, so walking any of them
/// reaches the posting without another lookup.
#[derive(Debug)]
pub(super) struct Entry<PK, FV> {
    pub(super) key: FV,
    /// The bucket that lists this entry; only the writer uses it.
    bucket_id: AtomicU32,
    /// Never empty while the entry can be reached through the index.
    pub(super) docs: RwLock<PostingList<PK>>,
}

impl<PK, FV> Entry<PK, FV> {
    pub(super) fn bucket_id(&self) -> u32 {
        self.bucket_id.load(Ordering::Relaxed)
    }
}

/// A shared [`Entry`] that compares and hashes like its key.
#[derive(Debug)]
pub(super) struct EntryRef<PK, FV>(Arc<Entry<PK, FV>>);

impl<PK, FV> EntryRef<PK, FV> {
    pub(super) fn new(key: FV, bucket_id: u32, docs: PostingList<PK>) -> Self {
        Self(Arc::new(Entry {
            key,
            bucket_id: AtomicU32::new(bucket_id),
            docs: RwLock::new(docs),
        }))
    }
}
impl<PK, FV> Clone for EntryRef<PK, FV> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}
impl<PK, FV> Deref for EntryRef<PK, FV> {
    type Target = Entry<PK, FV>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
impl<PK, FV: Eq> Eq for EntryRef<PK, FV> {}
impl<PK, FV: PartialEq> PartialEq for EntryRef<PK, FV> {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
    }
}
impl<PK, FV: Ord> Ord for EntryRef<PK, FV> {
    fn cmp(&self, other: &Self) -> Cmp {
        self.key.cmp(&other.key)
    }
}
impl<PK, FV: Ord> PartialOrd for EntryRef<PK, FV> {
    fn partial_cmp(&self, other: &Self) -> Option<Cmp> {
        Some(self.cmp(other))
    }
}
impl<PK, FV: Hash> Hash for EntryRef<PK, FV> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.key.hash(state);
    }
}
impl<PK, FV> Borrow<FV> for EntryRef<PK, FV> {
    fn borrow(&self) -> &FV {
        &self.key
    }
}
impl<PK> Borrow<str> for EntryRef<PK, String> {
    fn borrow(&self) -> &str {
        &self.key
    }
}

/// The entries persisted together as one object.
#[derive(Debug)]
pub(super) struct Bucket<PK, FV> {
    /// Estimated CBOR size in bytes, which decides when the bucket is full.
    pub(super) size: usize,
    pub(super) dirty: bool,
    /// Bumped by every change. A flush clears `dirty` only if the version is
    /// still the one it wrote.
    pub(super) dirty_version: u64,
    // No ordering contract: queries use the ordered key set, and the bucket
    // is serialized as a map.
    pub(super) entries: FxHashSet<EntryRef<PK, FV>>,
}

impl<PK, FV> Default for Bucket<PK, FV> {
    fn default() -> Self {
        Self {
            size: 0,
            dirty: false,
            dirty_version: 0,
            entries: FxHashSet::default(),
        }
    }
}

impl<PK, FV: Eq + Hash> Bucket<PK, FV> {
    pub(super) fn mark_dirty(&mut self) {
        self.dirty_version = self.dirty_version.wrapping_add(1);
        self.dirty = true;
    }

    pub(super) fn grow(&mut self, size: usize) {
        self.size = self.size.saturating_add(size);
        self.mark_dirty();
    }

    pub(super) fn shrink(&mut self, size: usize) {
        self.size = self.size.saturating_sub(size);
        self.mark_dirty();
    }

    /// Whether the postings listed here may stay after the bucket has grown.
    ///
    /// A posting that fills a bucket on its own stays put: migrating it would
    /// only land it alone in a fresh bucket that is just as full. One that
    /// shares its bucket does move out once the bucket is over the soft limit,
    /// so a hot posting ends up isolated instead of dragging its neighbours
    /// into every rewrite.
    pub(super) fn holds(&self, limit: usize) -> bool {
        self.size < limit || self.entries.len() <= 1
    }
}

/// The bucket layout. Mutations, compaction and flushes lock it as a whole;
/// queries never do.
#[derive(Debug)]
pub(super) struct Writer<PK, FV> {
    pub(super) buckets: BTreeMap<u32, Bucket<PK, FV>>,
    /// The highest bucket id, which new and migrated postings go to.
    pub(super) current: u32,
}

impl<PK, FV: Eq + Hash> Writer<PK, FV> {
    pub(super) fn new(current: u32) -> Self {
        Self {
            buckets: BTreeMap::from([(0, Bucket::default())]),
            current,
        }
    }

    pub(super) fn bucket(&mut self, id: u32) -> &mut Bucket<PK, FV> {
        self.buckets.entry(id).or_default()
    }

    pub(super) fn has_dirty_buckets(&self) -> bool {
        self.buckets.values().any(|bucket| bucket.dirty)
    }

    /// Picks a bucket for a posting of `size` bytes that is new or leaves
    /// `source`: the current bucket while it has room, otherwise a new one.
    pub(super) fn place(&mut self, size: usize, source: Option<u32>, limit: usize) -> u32 {
        let current = self.current;
        let bucket = self.bucket(current);
        let has_room = bucket.entries.is_empty() || bucket.size.saturating_add(size) < limit;
        if source == Some(current) || !has_room {
            self.current += 1;
        }
        self.current
    }

    /// Lists `entry`, a posting of `size` bytes, in bucket `id`.
    pub(super) fn attach(&mut self, id: u32, entry: EntryRef<PK, FV>, size: usize) {
        entry.bucket_id.store(id, Ordering::Relaxed);
        let bucket = self.bucket(id);
        bucket.grow(size);
        bucket.entries.insert(entry);
    }

    /// Drops `entry`, which accounts for `size` bytes, from its bucket. The
    /// bucket gets dirty, or its durable copy would bring the posting back.
    pub(super) fn detach(&mut self, entry: &EntryRef<PK, FV>, size: usize) {
        let bucket = self.bucket(entry.bucket_id());
        bucket.entries.remove(entry);
        bucket.shrink(size);
        if bucket.entries.is_empty() {
            bucket.size = 0;
        }
    }
}
