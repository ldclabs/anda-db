use super::*;

impl<T: Tokenizer> BM25Index<T> {
    /// Inserts a document into the index.
    ///
    /// The text is tokenized with a clone of the index's tokenizer; token
    /// frequencies and the document length (total token count) are then used
    /// to update the posting lists and the `total_tokens` counter that the
    /// average document length is derived from.
    ///
    /// Bucket bookkeeping happens in two steps. A token that already has a
    /// posting stays in the bucket that owns it: the bucket is only charged
    /// for the new entry. Brand-new tokens are placed in the tail bucket
    /// (`max_bucket_id`); those that do not fit under
    /// [`BM25Config::bucket_overload_size`] open a fresh tail bucket.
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
    ///
    /// # Concurrency
    ///
    /// Safe to call concurrently with other `insert`/`remove`/`search` calls.
    pub fn insert(&self, id: u64, text: &str, now_ms: u64) -> Result<(), BM25Error> {
        self.require_loaded()?;
        // Tokenization does not inspect mutable index state.
        let token_freqs = collect_tokens(&mut self.tokenizer.clone(), text, None);
        if token_freqs.is_empty() {
            return Err(BM25Error::TokenizeFailed {
                name: self.name.clone(),
                id,
                text: truncate_error_text(text),
            });
        }
        let _mutation_guard = self.mutation_gate.read();
        let _doc_guard = self.doc_locks[Self::doc_stripe(id)].lock();
        let tokens: usize = token_freqs.values().sum();
        match self.doc_tokens.entry(id) {
            dashmap::Entry::Occupied(_) => {
                return Err(BM25Error::AlreadyExists {
                    name: self.name.clone(),
                    id,
                });
            }
            dashmap::Entry::Vacant(entry) => {
                entry.insert(tokens);
            }
        }
        self.max_document_id.fetch_max(id, Ordering::Relaxed);
        self.total_tokens
            .fetch_add(tokens as u64, Ordering::Relaxed);

        let doc_entry = doc_entry_size(id, tokens);
        let mut charges: FxHashMap<u32, usize> = FxHashMap::default();
        for (token, freq) in token_freqs {
            if let Some(owner) = self.append_posting(token, id, freq, doc_entry) {
                *charges.entry(owner).or_default() += cbor_serialized_size(&(id, freq)) + 2;
            }
        }
        for (owner, size) in charges {
            let mut bucket = self.buckets.entry(owner).or_default();
            bucket.size = bucket.size.saturating_add(size);
            if bucket.doc_ids.insert(id) {
                bucket.size = bucket.size.saturating_add(doc_entry);
            }
            bucket.mark_dirty();
        }
        self.update_metadata(|m| {
            m.stats.version += 1;
            m.stats.last_inserted = now_ms;
            m.stats.insert_count += 1;
        });
        Ok(())
    }

    /// Appends to an existing list (returning its owner for batched accounting),
    /// or publishes a new list and its final bucket registration together.
    /// No posting is ever exposed with a temporary owner. Each new token visits
    /// only the current tail and, if full, the next tail: no pending-list rescan.
    fn append_posting(&self, token: String, id: u64, freq: usize, doc_entry: usize) -> Option<u32> {
        if let Some(mut posting) = self.postings.get_mut(token.as_str()) {
            posting.1.push((id, freq));
            return Some(posting.0);
        }
        let token = SharedToken::new(token);
        loop {
            let owner = self.max_bucket_id.load(Ordering::Acquire);
            // The same bucket -> posting order as unlist_if_unowned.
            let mut bucket = self.buckets.entry(owner).or_default();
            match self.postings.entry(token.clone()) {
                dashmap::Entry::Occupied(mut entry) => {
                    let posting = entry.get_mut();
                    posting.1.push((id, freq));
                    return Some(posting.0);
                }
                dashmap::Entry::Vacant(entry) => {
                    let size = cbor_serialized_size(&(entry.key(), (owner, &[(id, freq)]))) + 2;
                    let extra_doc = if bucket.doc_ids.contains(&id) {
                        0
                    } else {
                        doc_entry
                    };
                    let next_owner = owner.checked_add(1);
                    if bucket.tokens.is_empty()
                        || next_owner.is_none()
                        || bucket.size.saturating_add(size).saturating_add(extra_doc)
                            < self.config.bucket_overload_size
                    {
                        bucket.size = bucket.size.saturating_add(size).saturating_add(extra_doc);
                        bucket.tokens.insert(token);
                        bucket.doc_ids.insert(id);
                        bucket.mark_dirty();
                        entry.insert((owner, vec![(id, freq)]));
                        return None;
                    }
                    drop(entry);
                }
            }
            drop(bucket);
            // A competing writer may already have opened a tail. Reuse it.
            if let Some(next) = owner.checked_add(1) {
                self.max_bucket_id
                    .compare_exchange(owner, next, Ordering::AcqRel, Ordering::Acquire)
                    .ok();
            }
        }
    }

    /// Only the current owner may keep a token registered. The predicate and
    /// unlisting share the bucket lock, so a concurrent insertion cannot finish
    /// re-registering the token between the two operations.
    pub(super) fn unlist_if_unowned(&self, owner: u32, token: &str) {
        if let Some(mut bucket) = self.buckets.get_mut(&owner) {
            let unowned = self
                .postings
                .get(token)
                .is_none_or(|posting| posting.0 != owner);
            if unowned && bucket.tokens.remove(token) {
                bucket.mark_dirty();
            }
        }
    }

    /// Rechecks emptiness under the posting lock, releases it, then rechecks
    /// ownership under the bucket lock. A concurrent insert may append to or
    /// recreate a list between either check and must keep its registration.
    fn remove_empty_postings(&self, tokens: Vec<(u32, SharedToken)>) {
        for (owner, token) in tokens {
            if self
                .postings
                .remove_if(&token, |_, posting| posting.1.is_empty())
                .is_some()
            {
                self.unlist_if_unowned(owner, &token);
            }
        }
    }

    /// Unlists the emptied postings, then shrinks and dirties every bucket
    /// that lost entries. `doc` also refunds that document's token-count
    /// entry, `(id, estimated size)`, from each of those buckets.
    pub(super) fn settle_removals(&self, removals: Removals, doc: Option<(u64, usize)>) {
        self.remove_empty_postings(removals.emptied_tokens);
        for (bucket_id, size) in removals.bucket_size_decrease {
            if let Some(mut bucket) = self.buckets.get_mut(&bucket_id) {
                bucket.size = bucket.size.saturating_sub(size);
                if let Some((id, doc_entry)) = doc
                    && bucket.doc_ids.remove(&id)
                {
                    bucket.size = bucket.size.saturating_sub(doc_entry);
                }
                bucket.mark_dirty();
            }
        }
    }

    /// Removes a document from the index.
    ///
    /// The caller should provide the *original text* that was used on
    /// [`insert`](Self::insert); it is re-tokenized to identify which posting
    /// lists should drop this document. If the text does not account for all
    /// of the document's entries, the rest are found by sweeping every
    /// posting list — correct, but linear in the index size, like
    /// [`purge_ids`](Self::purge_ids). For idempotent recovery, cleanup by
    /// `text` still runs when `id` is already absent from `doc_tokens`; in
    /// that case the method returns `false` and deletion statistics are not
    /// incremented again.
    ///
    /// # Arguments
    ///
    /// * `id` — identifier of the document to remove.
    /// * `text` — original text of the document.
    /// * `now_ms` — wall-clock time, stored in `stats.last_deleted`.
    ///
    /// # Returns
    ///
    /// * `true` if a document with the given id was found and removed.
    /// * `false` if absent or not fully loaded (no mutation in the latter case).
    pub fn remove(&self, id: u64, text: &str, now_ms: u64) -> bool {
        if !self.is_fully_loaded() {
            return false;
        }
        // Like insert, tokenize before entering the mutation critical section.
        let token_freqs = collect_tokens(&mut self.tokenizer.clone(), text, None);
        let _mutation_guard = self.mutation_gate.read();
        let _doc_guard = self.doc_locks[Self::doc_stripe(id)].lock();

        // Even when `doc_tokens` was already removed, continue through the
        // supplied text and bucket bookkeeping. Crash-replay may encounter a
        // prefix of an earlier remove, and the retry must still purge stale
        // postings without double-counting the logical deletion.
        let removed_tokens = self.doc_tokens.remove(&id).map(|(_k, v)| v);
        let was_present = removed_tokens.is_some();

        if let Some(removed_tokens) = removed_tokens {
            // Mirror of `insert`: the token counter follows the `doc_tokens`
            // entry it belongs to, and the average document length is derived
            // from the pair at read time.
            self.total_tokens
                .fetch_sub(removed_tokens as u64, Ordering::Relaxed);
        }

        let mut removals = Removals::default();
        let mut removed_freqs = 0usize;
        for token in token_freqs.keys() {
            if let Some(mut entry) = self.postings.get_mut(token.as_str()) {
                let (key, posting) = entry.pair_mut();
                removed_freqs =
                    removed_freqs
                        .saturating_add(removals.retain(key, posting, |(doc_id, _)| *doc_id != id));
            }
        }
        // A document's entries add up to its token count. Any other total
        // means `text` is not what was indexed (or the tokenizer changed):
        // sweep the remaining entries by id instead of leaving them behind.
        if removed_tokens.is_some_and(|tokens| tokens != removed_freqs) {
            for mut entry in self.postings.iter_mut() {
                let (token, posting) = entry.pair_mut();
                removals.retain(token, posting, |(doc_id, _)| *doc_id != id);
            }
        }
        // Every bucket holding one of the document's entries also carries its
        // token count. On a replay the count is unknown; the few bytes of
        // difference are within the estimate's tolerance.
        let doc_entry = doc_entry_size(id, removed_tokens.unwrap_or(0));
        self.settle_removals(removals, Some((id, doc_entry)));

        if was_present {
            self.update_metadata(|m| {
                m.stats.version += 1;
                m.stats.last_deleted = now_ms;
                m.stats.delete_count += 1;
            });
        }

        was_present
    }

    /// Erases a set of document ids from the index **without their text**.
    ///
    /// [`remove`](Self::remove) needs the document's original text to know
    /// which posting lists mention the document. A repair path that lost the
    /// document body — `anda_db`'s `Collection::reconcile_storage`, which
    /// drops ids whose stored object vanished in a crash — has no text to
    /// give, so this method sweeps the inverted index instead and drops every
    /// posting entry whose document id is in `ids`.
    ///
    /// # Cost, and why there is no cheaper route
    ///
    /// One pass over every posting list: `O(distinct tokens + posting
    /// entries)`. The per-bucket `doc_ids` sets look like a document → bucket
    /// index that could narrow the sweep, but they are dirty-tracking
    /// bookkeeping, and a repair path must not trust the bookkeeping it
    /// exists to repair, hence the full sweep. That is acceptable here
    /// because this is a maintenance operation whose caller already enumerates the
    /// collection's entire document prefix — and because it takes a *set*, so
    /// N dead ids cost one pass rather than N.
    ///
    /// # Consistency
    ///
    /// Every counter is left exactly consistent with the surviving postings:
    ///
    /// * each purged id's `doc_tokens` entry is dropped and its token count
    ///   subtracted from `total_tokens`, so the average document length
    ///   derived from the two stays correct (a wrong average silently skews
    ///   every subsequent BM25 score);
    /// * bucket sizes are decremented by the same estimates
    ///   [`insert`](Self::insert) accumulated, and a token whose posting list
    ///   became empty is unlisted from its bucket;
    /// * every bucket whose serialized content mentioned a purged id is marked
    ///   dirty, so the purge survives a flush + reload instead of being
    ///   resurrected from a stale bucket object's `doc_tokens`.
    ///
    /// # Arguments
    ///
    /// * `ids` — document ids to erase.
    /// * `now_ms` — wall-clock time, stored in `stats.last_deleted`.
    ///
    /// # Returns
    ///
    /// The number of ids that were actually present in the index, or zero
    /// without mutation if the index is not fully loaded.
    ///
    /// # Concurrency
    ///
    /// Takes the mutation gate *shared*, exactly like `insert`/`remove`: safe
    /// alongside them and alongside searches, exclusive against
    /// [`compact_buckets`](Self::compact_buckets). Like every other mutation
    /// it must not run concurrently with a flush (see the [`BM25Index`]
    /// concurrency contract).
    pub fn purge_ids(&self, ids: &BTreeSet<u64>, now_ms: u64) -> usize {
        if ids.is_empty() || !self.is_fully_loaded() {
            return 0;
        }
        let _mutation_guard = self.mutation_gate.read();
        let stripes: BTreeSet<usize> = ids.iter().map(|id| Self::doc_stripe(*id)).collect();
        let _doc_guards: Vec<_> = stripes
            .iter()
            .map(|stripe| self.doc_locks[*stripe].lock())
            .collect();
        let dead: FxHashSet<u64> = ids.iter().copied().collect();

        // Phase 1: drop the document lengths. As in `insert`/`remove`, the
        // token counter follows the `doc_tokens` entries it accounts for.
        let mut removed_docs = 0usize;
        let mut removed_tokens = 0u64;
        let mut token_counts: FxHashMap<u64, usize> = FxHashMap::default();
        for id in ids {
            if let Some((_, tokens)) = self.doc_tokens.remove(id) {
                removed_docs += 1;
                removed_tokens = removed_tokens.saturating_add(tokens as u64);
                token_counts.insert(*id, tokens);
            }
        }
        if removed_tokens > 0 {
            self.total_tokens
                .fetch_sub(removed_tokens, Ordering::Relaxed);
        }

        // Phase 2: sweep every posting list once, collecting bucket updates
        // instead of applying them, so no `postings` shard guard is held while
        // the `buckets` map is touched.
        let mut removals = Removals::default();
        for mut entry in self.postings.iter_mut() {
            let (token, posting) = entry.pair_mut();
            removals.retain(token, posting, |(id, _)| !dead.contains(id));
        }

        // Phase 3: unlist emptied postings; resize and dirty every bucket
        // that owned an affected token.
        let mut purged_postings = !removals.bucket_size_decrease.is_empty();
        self.settle_removals(removals, None);

        // Phase 4: drop the purged ids from every bucket's doc-id set. This
        // repair path does not assume that only the buckets swept above list
        // them: a serialized `doc_tokens` entry would resurrect the id on
        // reload. Read-scan first so a purge that touches nothing does not
        // write-lock every shard.
        let stale_buckets: Vec<u32> = self
            .buckets
            .iter()
            .filter(|bucket| ids.iter().any(|id| bucket.doc_ids.contains(id)))
            .map(|bucket| *bucket.key())
            .collect();
        purged_postings |= !stale_buckets.is_empty();
        for bucket_id in stale_buckets {
            if let Some(mut bucket) = self.buckets.get_mut(&bucket_id) {
                for id in ids {
                    if bucket.doc_ids.remove(id) {
                        let count = token_counts.get(id).copied().unwrap_or(0);
                        bucket.size = bucket.size.saturating_sub(doc_entry_size(*id, count));
                    }
                }
                bucket.mark_dirty();
            }
        }

        if removed_docs > 0 || purged_postings {
            self.update_metadata(|m| {
                m.stats.version += 1;
                m.stats.last_deleted = now_ms;
                m.stats.delete_count += removed_docs as u64;
            });
        }

        removed_docs
    }
}
