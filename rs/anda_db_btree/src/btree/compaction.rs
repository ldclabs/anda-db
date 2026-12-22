use super::*;

/// Entries with their estimated sizes.
type SizedEntries<PK, FV> = Vec<(EntryRef<PK, FV>, usize)>;

impl<PK: BTreeKey, FV: BTreeKey> BTreeIndex<PK, FV> {
    /// Compacts fragmented buckets by re-binning all field values into fewer, properly-sized
    /// buckets using a best-fit-decreasing bin-packing strategy.
    ///
    /// Useful after many deletions, or once for an index that releases before
    /// 0.15 split into many tiny buckets. After compaction all buckets are
    /// marked dirty and will be persisted on the next [`flush`](Self::flush)
    /// call.
    ///
    /// # Concurrency
    ///
    /// Concurrent `insert*` / `remove*` calls block for the duration, queries
    /// do not. Excluding *flushes* remains the caller's responsibility (see
    /// the crate-level concurrency contract). It also requires a fully loaded
    /// index.
    ///
    /// # Persistence
    ///
    /// The repacked layout becomes durable atomically with the next flush's
    /// manifest commit; every pre-compaction bucket object is reported in
    /// that flush's [`FlushOutcome::obsolete`] for best-effort deletion. No
    /// special write ordering is required. See `anda_db`'s `BTree::compact`
    /// for a production wrapper.
    ///
    /// # Returns
    ///
    /// `(old_bucket_count, new_bucket_count)`
    pub fn compact_buckets(&self) -> (usize, usize) {
        let result = self.compact_buckets_with_outcome();
        (result.old_bucket_count, result.new_bucket_count)
    }

    /// Compacts the index and explicitly reports whether the layout changed.
    /// Read-only indexes and already canonical layouts are left untouched.
    pub fn compact_buckets_with_outcome(&self) -> CompactionOutcome {
        // Mutations wait for this lock; queries do not take it.
        let mut writer = self.writer.lock();
        let writer = &mut *writer;

        let old_count = writer.buckets.len();
        let unchanged = CompactionOutcome {
            old_bucket_count: old_count,
            new_bucket_count: old_count,
            changed: false,
        };
        if self.load_state != LoadState::Ready {
            // The postings are still on disk; there is nothing to repack.
            return unchanged;
        }

        let limit = self.config.bucket_overload_size;
        // Nothing to merge. Rebuild only when the sole bucket is full while
        // holding several postings (a posting appended into its own bucket
        // grows in place by design), so that it can be split.
        if old_count <= 1 && writer.buckets.values().all(|bucket| bucket.holds(limit)) {
            return unchanged;
        }

        // Step 1: Estimate each posting's serialized contribution, and sort by
        // size descending for better packing.
        let mut entries: SizedEntries<PK, FV> = self
            .btree
            .read()
            .iter()
            .map(|entry| (entry.clone(), entry_size(entry)))
            .collect();
        entries.sort_unstable_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));

        // Step 2: Best-fit-decreasing bin packing. Bins are indexed by their
        // remaining capacity, so each placement costs O(log bins) instead of
        // the linear scan of first-fit, which made compaction
        // O(keys × buckets).
        let mut bins: Vec<(usize, SizedEntries<PK, FV>)> = Vec::new();
        // remaining capacity -> bins (indices into `bins`) with that capacity;
        // a bin is listed only while it can still take another posting.
        let mut open_bins: BTreeMap<usize, Vec<usize>> = BTreeMap::new();

        for (entry, size) in entries {
            // A bin fits when `bin_size + size < limit`, i.e. its remaining
            // capacity exceeds `size`; take the tightest such bin.
            let candidate = open_bins
                .range(size.saturating_add(1)..)
                .next()
                .map(|(remaining, _)| *remaining);
            let index = candidate.and_then(|remaining| {
                let indices = open_bins.get_mut(&remaining)?;
                let index = indices.pop();
                if indices.is_empty() {
                    open_bins.remove(&remaining);
                }
                index
            });
            let index = index.unwrap_or_else(|| {
                bins.push((0, Vec::new()));
                bins.len() - 1
            });
            let bin = &mut bins[index];
            bin.0 = bin.0.saturating_add(size);
            bin.1.push((entry, size));
            if bin.0 < limit {
                open_bins.entry(limit - bin.0).or_default().push(index);
            }
        }

        // Do not manufacture dirty state for an already canonical layout.
        // Ordering within a bucket is irrelevant; it is serialized as a map.
        if old_count == bins.len()
            && bins.iter().enumerate().all(|(id, (_, entries))| {
                entries
                    .iter()
                    .all(|(entry, _)| entry.bucket_id() == id as u32)
            })
        {
            return unchanged;
        }

        // Step 3: Rebuild buckets.
        let new_count = bins.len().max(1);
        writer.buckets.clear();
        writer.current = (new_count - 1) as u32;
        writer.bucket(0).mark_dirty();
        for (id, (_, entries)) in bins.into_iter().enumerate() {
            for (entry, size) in entries {
                writer.attach(id as u32, entry, size);
            }
        }
        self.update_metadata(|m| {
            m.stats.version += 1;
            m.stats.max_bucket_id = writer.current;
        });

        CompactionOutcome {
            old_bucket_count: old_count,
            new_bucket_count: new_count,
            changed: true,
        }
    }
}
