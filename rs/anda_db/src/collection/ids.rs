//! One lock protects both query ordering and the persisted bitmap. Only the
//! mutation methods below can change membership, and only a successful bitmap
//! PUT clears `dirty` while the collection's exclusive operation gate is held.
use super::*;
use croaring::{Bitmap, bitmap::BitmapCursor};
use std::{collections::btree_map, ops::RangeInclusive};

pub(super) struct DocumentIds {
    bitmap: Treemap,
    dirty: bool,
}

impl DocumentIds {
    pub(super) fn from_bitmap(bitmap: Treemap) -> Self {
        Self {
            bitmap,
            dirty: false,
        }
    }

    pub(super) fn insert(&mut self, id: DocumentId) -> bool {
        if !self.bitmap.add_checked(id) {
            return false;
        }
        self.dirty = true;
        true
    }

    pub(super) fn contains(&self, id: &DocumentId) -> bool {
        self.bitmap.contains(*id)
    }

    pub(super) fn remove(&mut self, id: &DocumentId) -> bool {
        if !self.bitmap.remove_checked(*id) {
            return false;
        }
        self.dirty = true;
        true
    }

    pub(super) fn snapshot_if_dirty(&self) -> Option<Vec<u8>> {
        if !self.dirty {
            return None;
        }
        // Keep the mutable bitmap in its append-friendly form.
        let mut bitmap = self.bitmap.clone();
        bitmap.run_optimize();
        Some(bitmap.serialize::<Portable>())
    }

    pub(super) fn mark_saved(&mut self) {
        self.dirty = false;
    }
}

impl DocumentIds {
    pub(super) fn len(&self) -> usize {
        self.bitmap.cardinality() as usize
    }
    pub(super) fn is_empty(&self) -> bool {
        self.bitmap.is_empty()
    }
    pub(super) fn last(&self) -> Option<u64> {
        self.bitmap.maximum()
    }
    pub(super) fn iter(&self) -> impl Iterator<Item = u64> + '_ {
        self.bitmap.iter()
    }
    pub(super) fn range(&self, range: RangeInclusive<u64>) -> IdRange<'_> {
        IdRange::new(&self.bitmap, range)
    }
    pub(super) fn bitmap(&self) -> &Treemap {
        &self.bitmap
    }
}

/// Sorts ids collected from postings and drops duplicates. They come from a
/// limited range, so marking them in a bit array usually beats comparing them.
pub(super) fn sort_unique(ids: &mut Vec<DocumentId>) {
    if ids.is_sorted_by(|a, b| a < b) {
        return;
    }
    let (min, max) = ids
        .iter()
        .fold((u64::MAX, 0), |(min, max), id| (min.min(*id), max.max(*id)));
    let words = (max - min) / 64 + 1;
    if words > ids.len() as u64 {
        ids.sort_unstable();
        ids.dedup();
        return;
    }
    let mut marked = vec![0u64; words as usize];
    for id in ids.drain(..) {
        let offset = id - min;
        marked[(offset / 64) as usize] |= 1 << (offset % 64);
    }
    for (index, mut word) in marked.into_iter().enumerate() {
        let first = min + index as u64 * 64;
        while word != 0 {
            ids.push(first + u64::from(word.trailing_zeros()));
            word &= word - 1;
        }
    }
}

/// Builds an id set from ascending ids. A bulk insert is several times
/// cheaper than one insert per id.
pub(super) fn id_set(ids: &[DocumentId]) -> Treemap {
    let mut set = Treemap::new();
    let mut low = Vec::with_capacity(ids.len().min(4096));
    for bucket in ids.chunk_by(|a, b| high(*a) == high(*b)) {
        let bitmap = set.map.entry(high(bucket[0])).or_default();
        for chunk in bucket.chunks(4096) {
            low.clear();
            low.extend(chunk.iter().map(|id| *id as u32));
            bitmap.add_many(&low);
        }
    }
    set
}

fn high(id: u64) -> u32 {
    (id >> 32) as u32
}

fn join(bucket: u32, low: u32) -> u64 {
    (u64::from(bucket) << 32) | u64::from(low)
}

type Bucket<'a> = (u32, &'a Bitmap, BitmapCursor<'a>);

/// Ordered bounded ID scans without a second tree containing every id. The
/// rank difference counts the range; per-bucket cursors walk it in O(1) per
/// step (a `select` per id re-scans every container). The persisted bitmap
/// format remains unchanged.
pub(super) struct IdRange<'a> {
    buckets: btree_map::Range<'a, u32, Bitmap>,
    front: Option<Bucket<'a>>,
    back: Option<Bucket<'a>>,
    lo: u64,
    hi: u64,
    remaining: u64,
}

impl<'a> IdRange<'a> {
    pub(super) fn new(ids: &'a Treemap, range: RangeInclusive<u64>) -> Self {
        let (lo, hi) = (*range.start(), *range.end());
        if lo > hi {
            return Self {
                buckets: ids.map.range(..0),
                front: None,
                back: None,
                lo,
                hi,
                remaining: 0,
            };
        }
        let before = if lo == 0 { 0 } else { ids.rank(lo - 1) };
        Self {
            buckets: ids.map.range(high(lo)..=high(hi)),
            front: None,
            back: None,
            lo,
            hi,
            remaining: ids.rank(hi) - before,
        }
    }
}

impl Iterator for IdRange<'_> {
    type Item = u64;
    fn next(&mut self) -> Option<u64> {
        while self.remaining > 0 {
            if let Some((bucket, _, cursor)) = &mut self.front
                && let Some(low) = cursor.current()
            {
                cursor.move_next();
                self.remaining -= 1;
                return Some(join(*bucket, low));
            }
            // Past the last unopened bucket, the rest sits in the back's.
            let (bucket, bitmap) = match self.buckets.next() {
                Some((bucket, bitmap)) => (*bucket, bitmap),
                None => match (&self.front, &self.back) {
                    (Some((front, ..)), Some((back, ..))) if front == back => return None,
                    (_, Some((back, bitmap, _))) => (*back, *bitmap),
                    (_, None) => return None,
                },
            };
            let mut cursor = bitmap.cursor();
            if bucket == high(self.lo) {
                cursor.reset_at_or_after(self.lo as u32);
            }
            self.front = Some((bucket, bitmap, cursor));
        }
        None
    }
}
impl DoubleEndedIterator for IdRange<'_> {
    fn next_back(&mut self) -> Option<u64> {
        while self.remaining > 0 {
            if let Some((bucket, _, cursor)) = &mut self.back
                && let Some(low) = cursor.current()
            {
                cursor.move_prev();
                self.remaining -= 1;
                return Some(join(*bucket, low));
            }
            let (bucket, bitmap) = match self.buckets.next_back() {
                Some((bucket, bitmap)) => (*bucket, bitmap),
                None => match (&self.back, &self.front) {
                    (Some((back, ..)), Some((front, ..))) if back == front => return None,
                    (_, Some((front, bitmap, _))) => (*front, *bitmap),
                    (_, None) => return None,
                },
            };
            let mut cursor = bitmap.cursor_to_last();
            if bucket == high(self.hi) {
                // Largest id at or below `hi`: seek past it, then step back.
                let last = self.hi as u32;
                cursor.reset_at_or_after(last);
                if cursor.current() != Some(last) {
                    cursor.move_prev();
                }
            }
            self.back = Some((bucket, bitmap, cursor));
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids(values: &[u64]) -> DocumentIds {
        let mut ids = DocumentIds::from_bitmap(Treemap::new());
        for &id in values {
            ids.insert(id);
        }
        ids
    }

    #[test]
    fn ranges_walk_like_an_ordered_set_across_buckets_and_ends() {
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for round in 0..200 {
            // Dense, sparse and multi-bucket id sets, including the u64 edges.
            let mut values: Vec<u64> = (0..(next() % 300))
                .map(|_| match round % 3 {
                    0 => next() % 2_000,
                    1 => ((next() % 4) << 32) | (next() % 500),
                    _ => next(),
                })
                .collect();
            values.extend([0, u64::MAX].into_iter().filter(|_| round % 5 == 0));
            let set: BTreeSet<u64> = values.iter().copied().collect();
            let ids = ids(&values);
            for _ in 0..20 {
                let (a, b) = match round % 3 {
                    0 => (next() % 2_100, next() % 2_100),
                    1 => (
                        ((next() % 5) << 32) | (next() % 600),
                        ((next() % 5) << 32) | (next() % 600),
                    ),
                    _ => (next(), next()),
                };
                let (lo, hi) = if next() % 4 == 0 {
                    (b, a)
                } else {
                    (a.min(b), a.max(b))
                };
                let expected: Vec<u64> = if lo <= hi {
                    set.range(lo..=hi).copied().collect()
                } else {
                    Vec::new()
                };
                assert_eq!(ids.range(lo..=hi).remaining as usize, expected.len());
                assert_eq!(ids.range(lo..=hi).collect::<Vec<_>>(), expected);
                assert_eq!(
                    ids.range(lo..=hi).rev().collect::<Vec<_>>(),
                    expected.iter().rev().copied().collect::<Vec<_>>()
                );
                // Alternate ends: each id comes out exactly once.
                let mut range = ids.range(lo..=hi);
                let (mut front, mut back) = (Vec::new(), Vec::new());
                loop {
                    let item = if next() % 2 == 0 {
                        range.next().map(|id| front.push(id))
                    } else {
                        range.next_back().map(|id| back.push(id))
                    };
                    if item.is_none() {
                        break;
                    }
                }
                assert!(range.next().is_none() && range.next_back().is_none());
                front.extend(back.into_iter().rev());
                assert_eq!(front, expected);
            }
        }
    }

    #[test]
    fn posting_ids_are_sorted_and_collected_across_buckets() {
        let dense = (0..20_000u64).map(|i| 77 + i * 7919 % 9_001);
        let buckets = (0..20_000u64).map(|i| ((i / 3000 % 3) << 32) | (i * 7919 % 9_001));
        let edges = [u64::MAX, 0, 63, 64, u64::MAX];
        let top = [u64::MAX, u64::MAX - 1, u64::MAX - 64, u64::MAX - 65];
        for mut ids in [
            dense.collect::<Vec<u64>>(),
            buckets.collect(),
            edges.to_vec(),
            top.to_vec(),
            vec![5, 5],
            vec![],
        ] {
            let expected: Vec<u64> = ids
                .iter()
                .copied()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            sort_unique(&mut ids);
            assert_eq!(ids, expected);
            assert!(id_set(&ids).iter().eq(expected));
        }
    }
}
