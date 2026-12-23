//! Decoded elements and their rendered views, shared by reads of the present.
//!
//! The database caches stored bytes; decoding a row and rendering its view is
//! most of what reading a warm element costs. An entry is the row as written:
//! what a caller may see of it is decided per read, on a copy where it differs.

use anda_kip::Json;
use rustc_hash::FxHashMap;
use std::sync::Arc;

use super::Element;
use crate::id::ElementId;

/// One element as stored, with its view before any read decision.
#[derive(Debug)]
pub(crate) struct CachedRow {
    pub(crate) element: Arc<Element>,
    pub(crate) view: Arc<Json>,
    /// Roughly the bytes this entry holds: the view, and a row about as large.
    weight: usize,
}

impl CachedRow {
    pub(crate) fn new(element: Element) -> Self {
        let mut view = crate::view::render(&element);
        // A shared view must never expose an unchecked repair Activity.
        crate::repair::set_visible_reference(&mut view, None);
        Self {
            element: Arc::new(element),
            weight: 2 * weigh(&view),
            view: Arc::new(view),
        }
    }
}

fn weigh(value: &Json) -> usize {
    32 + match value {
        Json::String(text) => text.len(),
        Json::Array(items) => items.iter().map(weigh).sum(),
        Json::Object(members) => members
            .iter()
            .map(|(name, value)| 24 + name.len() + weigh(value))
            .sum(),
        _ => 0,
    }
}

/// Two generations bound the memory: a full recent one replaces the older,
/// and a hit in the older one is carried over.
#[derive(Debug, Default)]
struct Generations {
    /// Moves on every write, so a row read before one is not kept after it.
    epoch: u64,
    weight: usize,
    recent: FxHashMap<ElementId, Arc<CachedRow>>,
    older: FxHashMap<ElementId, Arc<CachedRow>>,
}

#[derive(Debug)]
pub(crate) struct RowCache {
    /// What one generation may hold.
    capacity: usize,
    rows: parking_lot::Mutex<Generations>,
}

impl RowCache {
    /// Half of what the database may keep as stored bytes, so a host that
    /// turned that cache off or bounded it has bounded this one too. A cache
    /// bounded by entries counts each as 8 KiB, about what a decoded row takes.
    pub(crate) fn new(storage: &anda_db::storage::StorageConfig) -> Self {
        let stored = storage
            .cache_max_bytes
            .unwrap_or(storage.cache_max_capacity.saturating_mul(8192));
        Self {
            capacity: usize::try_from(stored / 4).unwrap_or(usize::MAX),
            rows: Default::default(),
        }
    }

    /// The entry, or the epoch to hand back with the row read instead.
    pub(crate) fn get(&self, id: ElementId) -> Result<Arc<CachedRow>, u64> {
        let mut rows = self.rows.lock();
        if let Some(row) = rows.recent.get(&id) {
            return Ok(row.clone());
        }
        let Some(row) = rows.older.remove(&id) else {
            return Err(rows.epoch);
        };
        self.keep(&mut rows, id, row.clone());
        Ok(row)
    }

    /// Keeps a row read since `epoch`, unless a write may have replaced it.
    pub(crate) fn insert(&self, epoch: u64, id: ElementId, row: Arc<CachedRow>) {
        let mut rows = self.rows.lock();
        if rows.epoch == epoch {
            self.keep(&mut rows, id, row);
        }
    }

    fn keep(&self, rows: &mut Generations, id: ElementId, row: Arc<CachedRow>) {
        if rows.recent.contains_key(&id) {
            return;
        }
        let weight = row.weight;
        if weight > self.capacity {
            return;
        }
        if rows.weight + weight > self.capacity {
            rows.older = std::mem::take(&mut rows.recent);
            rows.weight = 0;
        }
        rows.weight += weight;
        rows.recent.insert(id, row);
    }

    /// Forgets one element when the returned guard drops: after its write,
    /// however that ended.
    pub(crate) fn forget_after(&self, id: ElementId) -> impl Drop + '_ {
        struct Forget<'a>(&'a RowCache, ElementId);
        impl Drop for Forget<'_> {
            fn drop(&mut self) {
                let mut rows = self.0.rows.lock();
                rows.epoch += 1;
                if let Some(row) = rows.recent.remove(&self.1) {
                    rows.weight -= row.weight;
                }
                rows.older.remove(&self.1);
            }
        }
        Forget(self, id)
    }

    pub(crate) fn clear(&self) {
        let mut rows = self.rows.lock();
        *rows = Generations {
            epoch: rows.epoch + 1,
            ..Default::default()
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::rows::ConceptRow;
    use anda_db::storage::StorageConfig;
    use anda_kip::ElementKind;

    fn row(seq: u64) -> (ElementId, Arc<CachedRow>) {
        let row = CachedRow::new(Element::Concept(Box::new(ConceptRow {
            _id: seq,
            name: "x".repeat(100),
            ..Default::default()
        })));
        (ElementId::new(ElementKind::Concept, seq), Arc::new(row))
    }

    #[test]
    fn a_row_read_before_a_write_is_not_kept_after_it() {
        let cache = RowCache::new(&StorageConfig::default());
        let (id, old) = row(1);
        let before = cache.get(id).unwrap_err();
        let write = cache.forget_after(id);
        cache.insert(before, id, old.clone());
        assert!(cache.get(id).is_ok(), "the write has not landed yet");
        drop(write);
        cache.insert(before, id, old.clone());
        let after = cache.get(id).unwrap_err();
        cache.insert(after, id, old);
        assert!(cache.get(id).is_ok());
        cache.clear();
        assert!(cache.get(id).is_err());
    }

    #[test]
    fn the_cache_keeps_what_is_used_and_stays_within_its_budget() {
        let weight = row(1).1.weight as u64;
        let cache = RowCache::new(&StorageConfig::default().with_cache_max_bytes(weight * 40));
        for seq in 1..=100 {
            let (id, row) = row(seq);
            let epoch = cache.get(id).unwrap_err();
            cache.insert(epoch, id, row);
            assert!(cache.get(ElementId::new(ElementKind::Concept, 1)).is_ok());
            let rows = cache.rows.lock();
            assert!(rows.recent.len() <= 10 && rows.older.len() <= 10);
        }
        let off = RowCache::new(&StorageConfig::default().with_cache_max_bytes(0));
        let (id, entry) = row(1);
        off.insert(off.get(id).unwrap_err(), id, entry.clone());
        assert!(off.get(id).is_err());

        // Concurrent cold reads inserting the same id must not double-count weight.
        let cache = RowCache::new(&StorageConfig::default().with_cache_max_bytes(weight * 40));
        let epoch = cache.get(id).unwrap_err();
        for _ in 0..20 {
            cache.insert(epoch, id, entry.clone());
        }
        let rows = cache.rows.lock();
        assert_eq!(rows.weight, entry.weight);
        assert!(rows.older.is_empty());
    }
}
