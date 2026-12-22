use super::*;

impl<T: Tokenizer> BM25Index<T> {
    /// Adds a document to the newest bucket, or to a fresh one when that is
    /// full.
    ///
    /// # Arguments
    ///
    /// * `id` — unique, caller-assigned document identifier.
    /// * `text` — document text to index.
    /// * `now_ms` — wall-clock time in milliseconds, stored in
    ///   `stats.last_inserted`.
    ///
    /// # Errors
    ///
    /// * [`BM25Error::TokenizeFailed`] if the tokenizer produces no tokens.
    /// * [`BM25Error::AlreadyExists`] if `id` is already present.
    pub fn insert(&self, id: u64, text: &str, now_ms: u64) -> Result<(), BM25Error> {
        // Tokenizing takes most of the time and needs no lock.
        let tokens = collect_tokens(&mut self.tokenizer.clone(), text, None);
        if tokens.is_empty() {
            return Err(BM25Error::TokenizeFailed {
                name: self.name.clone(),
                id,
                text: truncate_error_text(text),
            });
        }

        let state = &mut *self.state.write();
        if state.docs.contains_key(&id) {
            return Err(BM25Error::AlreadyExists {
                name: self.name.clone(),
                id,
            });
        }
        let bucket_id = match state.buckets.last_key_value() {
            Some((id, bucket)) if bucket.size < self.config.bucket_overload_size => *id,
            Some((id, _)) => id + 1,
            None => 0,
        };
        let (slot, length) = state
            .buckets
            .entry(bucket_id)
            .or_default()
            .insert(id, tokens);
        state.docs.insert(id, (bucket_id, slot));
        state.total_tokens += length as u64;
        state.stats.version += 1;
        state.stats.last_inserted = now_ms;
        state.stats.insert_count += 1;
        state.stats.max_document_id = state.stats.max_document_id.max(id);
        Ok(())
    }

    /// Removes a document from the index.
    ///
    /// `text` should be the *original text* that was given to
    /// [`insert`](Self::insert); it says which postings mention the document.
    /// If it does not account for all of them, the rest are found by reading
    /// the whole bucket that holds the document.
    ///
    /// Returns whether the document was found and removed. `now_ms` is stored
    /// in `stats.last_deleted`.
    pub fn remove(&self, id: u64, text: &str, now_ms: u64) -> bool {
        let tokens = collect_tokens(&mut self.tokenizer.clone(), text, None);
        let state = &mut *self.state.write();
        let Some((bucket_id, slot)) = state.docs.remove(&id) else {
            return false;
        };
        if let Some(bucket) = state.buckets.get_mut(&bucket_id) {
            state.total_tokens -= bucket.remove(slot, &tokens) as u64;
        }
        state.count_removals(1, now_ms);
        true
    }

    /// Removes documents **without their text**, for a caller that lost it,
    /// such as `anda_db`'s `Collection::reconcile_storage`.
    ///
    /// This reads all postings of every bucket that holds one of `ids`, once
    /// for the whole set, which makes it slower than [`remove`](Self::remove)
    /// for a single document. The result is the same.
    ///
    /// Returns the number of ids that were present in the index. `now_ms` is
    /// stored in `stats.last_deleted`.
    pub fn purge_ids(&self, ids: &BTreeSet<u64>, now_ms: u64) -> usize {
        let state = &mut *self.state.write();
        let mut removed = 0;
        let mut touched = BTreeSet::new();
        for id in ids {
            if let Some((bucket_id, slot)) = state.docs.remove(id)
                && let Some(bucket) = state.buckets.get_mut(&bucket_id)
            {
                state.total_tokens -= bucket.mark_removed(slot) as u64;
                touched.insert(bucket_id);
                removed += 1;
            }
        }
        for bucket_id in touched {
            if let Some(bucket) = state.buckets.get_mut(&bucket_id) {
                bucket.sweep();
            }
        }
        if removed > 0 {
            state.count_removals(removed, now_ms);
        }
        removed
    }

    /// Joins neighbouring buckets that fit into
    /// [`BM25Config::bucket_overload_size`] together, and reclaims the memory
    /// of removed documents.
    ///
    /// Flushes already do this for the buckets they write, so it is only
    /// needed after many documents were removed or the limit was raised.
    /// Repeating it changes nothing. The new layout becomes durable with the
    /// next flush, which also reports the replaced objects as obsolete.
    ///
    /// Returns `(old_bucket_count, new_bucket_count)`.
    pub fn compact_buckets(&self) -> (usize, usize) {
        let mut state = self.state.write();
        let old_count = state.buckets.len();
        state.repack(self.config.bucket_overload_size, false);
        (old_count, state.buckets.len())
    }
}

impl State {
    fn count_removals(&mut self, count: usize, now_ms: u64) {
        self.invalidate_slots();
        self.stats.version += 1;
        self.stats.last_deleted = now_ms;
        self.stats.delete_count += count as u64;
    }
}
