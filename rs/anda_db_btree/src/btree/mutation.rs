use super::*;

impl<PK: BTreeKey, FV: BTreeKey> BTreeIndex<PK, FV> {
    fn entry(&self, field_value: &FV) -> Option<EntryRef<PK, FV>> {
        self.postings
            .get(field_value)
            .map(|entry| entry.key().clone())
    }

    /// Makes new entries visible to queries.
    fn publish(&self, entries: impl IntoIterator<Item = EntryRef<PK, FV>>) {
        let mut btree = self.btree.write();
        for entry in entries {
            self.postings.insert(entry.clone());
            btree.insert(entry);
        }
    }

    /// Takes entries whose last id was removed out of the index. Their postings
    /// stay as they were, because a query may still be reading them.
    fn unpublish(&self, entries: &[EntryRef<PK, FV>]) {
        if entries.is_empty() {
            return;
        }
        {
            let mut btree = self.btree.write();
            for entry in entries {
                btree.remove(entry);
            }
        }
        for entry in entries {
            self.postings.remove(entry);
        }
    }

    fn already_exists(&self, doc_id: &PK, field_value: &FV) -> BTreeError {
        BTreeError::AlreadyExists {
            name: self.name.clone(),
            id: json_value(doc_id),
            value: json_value(field_value),
        }
    }

    /// Removes `doc_id` from the posting of `field_value`. Returns the entry,
    /// the bytes it gives back to its bucket, and whether the key is gone.
    fn take_id(&self, doc_id: &PK, field_value: &FV) -> Option<(EntryRef<PK, FV>, usize, bool)> {
        let entry = self.entry(field_value)?;
        let last = {
            let mut docs = entry.docs.write();
            let last = docs.as_slice() == std::slice::from_ref(doc_id);
            if !last && !docs.remove(doc_id) {
                return None;
            }
            last
        };
        let size = if last {
            self.unpublish(std::slice::from_ref(&entry));
            entry_size(&entry)
        } else {
            cbor_serialized_size(doc_id)
        };
        Some((entry, size, last))
    }

    fn record_inserts(&self, writer: &Writer<PK, FV>, count: usize, now_ms: u64) {
        self.update_metadata(|m| {
            m.stats.version += 1;
            m.stats.last_inserted = now_ms;
            m.stats.insert_count += count as u64;
            m.stats.max_bucket_id = writer.current;
        });
    }

    fn record_removals(&self, count: usize, now_ms: u64) {
        self.update_metadata(|m| {
            m.stats.version += 1;
            m.stats.last_deleted = now_ms;
            m.stats.delete_count += count as u64;
        });
    }

    /// Inserts a document_id-field_value pair to the index
    ///
    /// # Arguments
    ///
    /// * `doc_id` - Document identifier
    /// * `field_value` - Key to index
    /// * `now_ms` - Current timestamp in milliseconds
    ///
    /// # Returns
    ///
    /// * `Ok(bool)` if the document_id-field_value pair was successfully added
    /// * `Err(BTreeError)` if failed
    pub fn insert(&self, doc_id: PK, field_value: FV, now_ms: u64) -> Result<bool, BTreeError> {
        self.ensure_ready()?;
        let limit = self.config.bucket_overload_size;
        let mut writer = self.writer.lock();
        // Values that cannot be serialized are rejected before anything changes.
        let id_size =
            try_cbor_serialized_size(&doc_id).map_err(|err| self.serialization_error(err))?;

        if let Some(entry) = self.entry(&field_value) {
            {
                let mut docs = entry.docs.write();
                if !self.config.allow_duplicates && !docs.contains(&doc_id) {
                    return Err(self.already_exists(&doc_id, &field_value));
                }
                if !docs.push(doc_id) {
                    return Ok(false);
                }
            }
            let source = entry.bucket_id();
            let bucket = writer.bucket(source);
            bucket.grow(id_size);
            if !bucket.holds(limit) {
                let size = entry_size(&entry);
                writer.detach(&entry, size);
                let destination = writer.place(size, Some(source), limit);
                writer.attach(destination, entry, size);
            }
        } else {
            let docs = PostingList::from(vec![doc_id]);
            let size =
                try_entry_size(&field_value, &docs).map_err(|err| self.serialization_error(err))?;
            let bucket_id = writer.place(size, None, limit);
            let entry = EntryRef::new(field_value, bucket_id, docs);
            writer.attach(bucket_id, entry.clone(), size);
            self.publish([entry]);
        }

        self.record_inserts(&writer, 1, now_ms);
        Ok(true)
    }

    /// Removes a document_id-field_value pair from the index
    ///
    /// # Arguments
    ///
    /// * `doc_id` - Document identifier
    /// * `field_value` - field to remove
    /// * `now_ms` - Current timestamp in milliseconds
    ///
    /// # Returns
    ///
    /// * `bool` - `true` if the document_id-field_value pair was successfully removed, `false` otherwise
    pub fn remove(&self, doc_id: PK, field_value: FV, now_ms: u64) -> bool {
        if self.load_state != LoadState::Ready {
            return false;
        }
        let mut writer = self.writer.lock();
        let Some((entry, size, gone)) = self.take_id(&doc_id, &field_value) else {
            return false;
        };
        if gone {
            writer.detach(&entry, size);
        } else {
            writer.bucket(entry.bucket_id()).shrink(size);
        }
        self.record_removals(1, now_ms);
        true
    }

    /// Batch-inserts `(doc_id, field_value)` pairs sharing the same `doc_id`.
    ///
    /// This is more efficient than calling [`Self::insert`] in a loop: new
    /// keys are published together, and each bucket accounts for the growth
    /// of all its postings before deciding which of them move out.
    ///
    /// # Arguments
    ///
    /// * `doc_id` - Document identifier
    /// * `field_values` - Field values to index for this document. Duplicates
    ///   are coalesced.
    /// * `now_ms` - Current timestamp in milliseconds
    ///
    /// # Returns
    ///
    /// Number of new `(doc_id, field_value)` associations actually created.
    /// Idempotent calls return `0`.
    ///
    /// # Errors
    ///
    /// Returns [`BTreeError::AlreadyExists`] when `allow_duplicates` is `false`
    /// and one of the field values already maps to a different `doc_id`, and
    /// [`BTreeError::Serialization`] when a value cannot be encoded. Either way
    /// the call inserts nothing.
    pub fn insert_array(
        &self,
        doc_id: PK,
        field_values: Vec<FV>,
        now_ms: u64,
    ) -> Result<usize, BTreeError> {
        self.ensure_ready()?;
        self.insert_array_locked(&mut self.writer.lock(), &doc_id, field_values, now_ms)
    }

    fn insert_array_locked(
        &self,
        writer: &mut Writer<PK, FV>,
        doc_id: &PK,
        field_values: Vec<FV>,
        now_ms: u64,
    ) -> Result<usize, BTreeError> {
        if field_values.is_empty() {
            return Ok(0);
        }
        let limit = self.config.bucket_overload_size;

        // Phase 1: validate everything before changing anything.
        let id_size =
            try_cbor_serialized_size(doc_id).map_err(|err| self.serialization_error(err))?;
        let mut existing = Vec::new();
        let mut new = Vec::new();
        for field_value in field_values {
            let Some(entry) = self.entry(&field_value) else {
                new.push(field_value);
                continue;
            };
            if !self.config.allow_duplicates && !entry.docs.read().contains(doc_id) {
                return Err(self.already_exists(doc_id, &field_value));
            }
            existing.push(entry);
        }
        new.sort_unstable();
        new.dedup();
        let new = new
            .into_iter()
            .map(|field_value| {
                let docs = PostingList::from(vec![doc_id.clone()]);
                let size = try_entry_size(&field_value, &docs)?;
                Ok((field_value, docs, size))
            })
            .collect::<Result<Vec<_>, BoxError>>()
            .map_err(|err| self.serialization_error(err))?;

        // Phase 2: append to existing postings, then let each bucket decide
        // which of the grown postings leave it.
        let mut inserted = new.len();
        let mut grown: BTreeMap<u32, Vec<EntryRef<PK, FV>>> = BTreeMap::new();
        for entry in existing {
            if entry.docs.write().push(doc_id.clone()) {
                inserted += 1;
                grown.entry(entry.bucket_id()).or_default().push(entry);
            }
        }
        for (source, entries) in grown {
            writer
                .bucket(source)
                .grow(id_size.saturating_mul(entries.len()));
            for entry in entries {
                if writer.bucket(source).holds(limit) {
                    break;
                }
                let size = entry_size(&entry);
                writer.detach(&entry, size);
                let destination = writer.place(size, Some(source), limit);
                writer.attach(destination, entry, size);
            }
        }

        // Phase 3: create the new postings.
        if !new.is_empty() {
            let entries: Vec<_> = new
                .into_iter()
                .map(|(field_value, docs, size)| {
                    let bucket_id = writer.place(size, None, limit);
                    let entry = EntryRef::new(field_value, bucket_id, docs);
                    writer.attach(bucket_id, entry.clone(), size);
                    entry
                })
                .collect();
            self.publish(entries);
        }

        if inserted > 0 {
            self.record_inserts(writer, inserted, now_ms);
        }
        Ok(inserted)
    }

    /// Batch removes multiple document_id-field_value pairs from the index
    ///
    /// This method is more efficient than calling remove() multiple times
    /// as it can optimize bucket updates and reduce lock contention.
    ///
    /// # Arguments
    ///
    /// * `doc_id` - Document identifier
    /// * `field_values` - Array of field values to remove for this document
    /// * `now_ms` - Current timestamp in milliseconds
    ///
    /// # Returns
    ///
    /// * `usize` - Number of items successfully removed
    pub fn remove_array(&self, doc_id: PK, field_values: Vec<FV>, now_ms: u64) -> usize {
        if self.load_state != LoadState::Ready || field_values.is_empty() {
            return 0;
        }
        self.remove_array_locked(&mut self.writer.lock(), &doc_id, &field_values, now_ms)
    }

    fn remove_array_locked(
        &self,
        writer: &mut Writer<PK, FV>,
        doc_id: &PK,
        field_values: &[FV],
        now_ms: u64,
    ) -> usize {
        let mut removed = 0;
        for field_value in field_values {
            let Some((entry, size, gone)) = self.take_id(doc_id, field_value) else {
                continue;
            };
            removed += 1;
            if gone {
                writer.detach(&entry, size);
            } else {
                writer.bucket(entry.bucket_id()).shrink(size);
            }
        }
        if removed > 0 {
            self.record_removals(removed, now_ms);
        }
        removed
    }

    /// Removes `doc_ids` from every posting in one pass over the index, for
    /// documents whose field values are unknown. Returns the number of
    /// removed `(doc_id, field_value)` associations.
    pub fn purge_ids(&self, doc_ids: &BTreeSet<PK>, now_ms: u64) -> usize {
        if self.load_state != LoadState::Ready || doc_ids.is_empty() {
            return 0;
        }
        let mut writer = self.writer.lock();
        let mut removed = 0;
        let mut gone = Vec::new();
        for entry in self.btree.read().iter() {
            let (hit_count, hit_bytes, len) = {
                let docs = entry.docs.read();
                let mut hit_count = 0usize;
                let mut hit_bytes = 0usize;
                if doc_ids.len() < docs.len() {
                    for id in doc_ids {
                        if docs.contains(id) {
                            hit_count += 1;
                            hit_bytes = hit_bytes.saturating_add(cbor_serialized_size(id));
                        }
                    }
                } else {
                    for id in docs.iter() {
                        if doc_ids.contains(id) {
                            hit_count += 1;
                            hit_bytes = hit_bytes.saturating_add(cbor_serialized_size(id));
                        }
                    }
                }
                (hit_count, hit_bytes, docs.len())
            };
            if hit_count == 0 {
                continue;
            }
            removed += hit_count;
            if hit_count == len {
                gone.push(entry.clone());
            } else {
                entry.docs.write().retain(|id| !doc_ids.contains(id));
                writer.bucket(entry.bucket_id()).shrink(hit_bytes);
            }
        }
        self.unpublish(&gone);
        for entry in &gone {
            writer.detach(entry, entry_size(entry));
        }
        if removed > 0 {
            self.record_removals(removed, now_ms);
        }
        removed
    }

    /// Batch updates the index for a document
    ///
    /// # Arguments
    ///
    /// * `doc_id` - doc ID
    /// * `old_field_values` - old field values (without duplicates)
    /// * `new_field_values` - new field values (without duplicates)
    /// * `now_ms` - current timestamp (milliseconds)
    ///
    /// # Returns
    /// * `Result<(usize, usize), BTreeError>` - (removed count, inserted count)
    pub fn batch_update(
        &self,
        doc_id: PK,
        old_field_values: Vec<FV>,
        new_field_values: Vec<FV>,
        now_ms: u64,
    ) -> Result<(usize, usize), BTreeError> {
        self.ensure_ready()?;
        // 去重
        let old_set: FxHashSet<_> = old_field_values.into_iter().collect();
        let new_set: FxHashSet<_> = new_field_values.into_iter().collect();

        // 需要插入的值 = 新集合 - 旧集合
        let to_insert: Vec<_> = new_set.difference(&old_set).cloned().collect();
        // 需要删除的值 = 旧集合 - 新集合
        let to_remove: Vec<_> = old_set.difference(&new_set).cloned().collect();

        // Insert first so validation errors preserve the old keys. Keep other
        // writers, including purge_ids, out until the old keys are gone.
        let mut writer = self.writer.lock();
        let inserted = self.insert_array_locked(&mut writer, &doc_id, to_insert, now_ms)?;
        let removed = self.remove_array_locked(&mut writer, &doc_id, &to_remove, now_ms);

        Ok((removed, inserted))
    }
}
