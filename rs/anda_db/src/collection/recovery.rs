//! Collection recovery implementation.
use super::*;

/// Only legacy schema upgrades need the document images. Ordinary replay
/// decodes them as `IgnoredAny` and repairs the current document by id.
#[derive(Deserialize)]
struct LegacyIntent<T> {
    sequence: u64,
    document_id: DocumentId,
    previous: Option<T>,
    proposed: Option<T>,
}

impl MutationLog {
    fn recorded_id(path: &str) -> Option<DocumentId> {
        path.strip_prefix(Collection::MUTATION_LOG_PREFIX)?
            .strip_prefix("doc_")?
            .strip_suffix(".cbor")?
            .parse()
            .ok()
    }

    /// Lists the records a crash or failed checkpoint left behind.
    pub(super) async fn load(storage: &Storage, collection: &str) -> Result<Self, DBError> {
        let mut records = storage
            .list_meta(Some(Collection::MUTATION_LOG_PREFIX), None)
            .map(|meta| async move {
                let meta = meta?;
                let relative =
                    meta.location
                        .prefix_match(storage.base_path())
                        .ok_or_else(|| DBError::Storage {
                            name: collection.to_string(),
                            source: "mutation record outside the collection prefix".into(),
                        })?;
                let path = relative.collect::<Path>().to_string();
                let id = match Self::recorded_id(&path) {
                    Some(id) => Some(id),
                    None => {
                        Self::legacy_intent::<serde::de::IgnoredAny>(storage, collection, &path)
                            .await?
                            .map(|intent| intent.document_id)
                    }
                };
                Ok::<_, DBError>((path, id))
            })
            .buffer_unordered(8);
        let mut log = Self::default();
        while let Some(record) = records.next().await {
            let (path, id) = record?;
            log.paths.insert(path);
            log.ids.extend(id);
        }
        Ok(log)
    }

    /// Reads a record written before 0.15, which was named by a
    /// sequence number and also held copies of the document. An unreadable
    /// record must not make the collection unopenable (nothing would ever
    /// clear it): it is skipped and deleted by the next checkpoint. Storage
    /// failures propagate, retrying the open is the right answer to those.
    async fn legacy_intent<T: DeserializeOwned>(
        storage: &Storage,
        collection: &str,
        path: &str,
    ) -> Result<Option<LegacyIntent<T>>, DBError> {
        let reason = match storage.fetch::<LegacyIntent<T>>(path).await {
            Ok((intent, _)) if intent.document_id == 0 => {
                "it names the reserved document id 0".to_string()
            }
            Ok((intent, _)) => {
                let expected = format!(
                    "{}{:020}.cbor",
                    Collection::MUTATION_LOG_PREFIX,
                    intent.sequence
                );
                if path == expected {
                    return Ok(Some(intent));
                }
                "its sequence does not match its path".to_string()
            }
            Err(err @ DBError::Serialization { .. }) => format!("{err:?}"),
            Err(err) => return Err(err),
        };
        log::warn!(
            action = "MutationLog::load",
            collection,
            path;
            "Skipping unusable mutation record: {reason}",
        );
        Ok(None)
    }
}

impl Collection {
    /// Fetches the stored documents of `ids` in order, `io_concurrency` at a
    /// time, bypassing the read cache: recovery and backfill scans must not
    /// evict the hot working set.
    pub(super) fn fetch_documents<I>(
        &self,
        ids: I,
    ) -> impl futures::Stream<Item = (DocumentId, Result<DocumentOwned, DBError>)> + '_
    where
        I: IntoIterator<Item = DocumentId>,
        I::IntoIter: 'static,
    {
        futures::stream::iter(ids)
            .map(move |id| async move {
                let decode = |bytes: &[u8]| DocumentOwned::from_stored(&self.schema, bytes);
                let result = self.storage.fetch_with(&Self::doc_path(id), decode).await;
                (id, result.map(|(doc, _)| doc))
            })
            .buffered(self.io_concurrency())
    }

    /// Makes every index describe `doc` exactly as it is stored now.
    ///
    /// The value-keyed postings derived from `doc` are removed first and then
    /// re-inserted, so the call is idempotent for a document that already
    /// reached some or all index objects (a crash between an index flush and
    /// the checkpoint) and never reports its own surviving posting as a
    /// duplicate. Index failures stop recovery and are reported rather than
    /// hiding the conflict. A genuine conflict must be surfaced to the caller
    /// instead of silently certifying an incompletely indexed document.
    ///
    /// Each index's value is derived from `doc` **once** and drives both the
    /// removal and the insert.
    pub(super) fn reindex_document(
        &self,
        id: DocumentId,
        doc: &Document,
        now_ms: u64,
    ) -> Result<(), DBError> {
        for index in &self.btree_indexes {
            if let Some(value) = self.index_hooks.btree_index_value(index, doc)
                && value.as_ref() != &FieldValue::Null
            {
                index.remove(id, &value, now_ms);
                index.insert(id, &value, now_ms)?;
            }
        }
        for index in &self.bm25_indexes {
            if let Some(text) = self.index_hooks.bm25_index_value(index, doc) {
                index.remove(id, &text, now_ms);
                index.insert(id, &text, now_ms)?;
            }
        }
        for index in &self.hnsw_indexes {
            index.remove(id, now_ms);
            if let Some(vector) = self.index_hooks.hnsw_index_value(index, doc) {
                index.insert(id, vector.into_owned(), now_ms)?;
            }
        }
        Ok(())
    }

    /// Records durably that document `id` is about to change, unless a record
    /// since the last checkpoint already covers it. The caller holds the
    /// document's lock and changes neither the indexes nor the document
    /// object before this returns.
    pub(super) async fn record_mutation(&self, id: DocumentId) -> Result<(), DBError> {
        if self.mutations.lock().ids.contains(&id) {
            return Ok(());
        }
        let path = Self::mutation_record_path(id);
        // A failed write may still have stored the record: have the next
        // checkpoint delete it either way.
        self.mutations.lock().paths.insert(path.clone());
        self.storage.put(&path, &id, None).await?;
        self.mutations.lock().ids.insert(id);
        Ok(())
    }

    /// Deletes the records covered by the checkpoint that just completed. The
    /// caller holds the exclusive operation gate.
    ///
    /// A record that cannot be deleted is harmless: replaying it re-reads the
    /// stored document. It is retried by the next checkpoint, and because the
    /// failed request may have succeeded after all, its document counts as
    /// unrecorded from here on.
    pub(super) async fn retire_mutation_log(&self) {
        let paths = {
            let mut log = self.mutations.lock();
            log.ids.clear();
            std::mem::take(&mut log.paths)
        };
        let mut deletes = futures::stream::iter(paths)
            .map(|path| async move {
                match self.storage.delete(&path).await {
                    Ok(()) | Err(DBError::NotFound { .. }) => {}
                    Err(err) => {
                        log::warn!(
                            action = "Collection::retire_mutation_log",
                            collection = self.name,
                            path;
                            "Failed to delete a mutation record, retrying later: {err:?}",
                        );
                        self.mutations.lock().paths.insert(path);
                    }
                }
            })
            .buffer_unordered(self.io_concurrency());
        while deletes.next().await.is_some() {}
    }

    /// Reconciles the in-memory state with the document objects actually
    /// present in storage, in both directions:
    ///
    /// - documents on disk that are missing from the id bitmap are recovered
    ///   (added to the bitmap and re-indexed), and
    /// - bitmap ids without a backing object are dropped.
    ///
    /// This is an explicit **maintenance API**: unlike the bounded
    /// crash recovery that runs on open ([`Self::recover`], which probes only
    /// the checkpoint-to-allocation-watermark window), it
    /// lists the entire `data/` prefix — O(number of documents) in listing
    /// cost. An exclusive operation lease drains writers before the scan.
    /// Use it from an admin task when document counts look inconsistent.
    ///
    /// Returns `(recovered, dropped)`: documents recovered into the bitmap
    /// and dead ids removed from it. Changes are persisted by the next
    /// `flush()`.
    pub async fn reconcile_storage(&self) -> Result<(usize, usize), DBError> {
        self.ensure_recovered().await?;
        let _operation_lease = self.operation_gate.clone().write_owned().await;
        self.ensure_mutable()?;
        self.guarded(
            "Collection::reconcile_storage",
            self.reconcile_storage_impl(),
        )
        .await
    }

    pub(super) async fn reconcile_storage_impl(&self) -> Result<(usize, usize), DBError> {
        let now_ms = unix_ms();
        // Enumerate the ids of every document object under `data/`.
        let mut stored_ids: BTreeSet<DocumentId> = BTreeSet::new();
        {
            let mut stream = self.storage.list_meta(Some("data/"), None);
            while let Some(meta) = stream.next().await {
                let meta = meta?;
                if let Some(id) = meta
                    .location
                    .filename()
                    .and_then(|name| name.strip_suffix(".cbor"))
                    .and_then(|raw| raw.parse::<DocumentId>().ok())
                {
                    stored_ids.insert(id);
                }
            }
        }

        // Direction 1: recover documents that exist on disk but are missing
        // from the bitmap.
        let missing_in_bitmap: Vec<DocumentId> = {
            let doc_ids = self.doc_ids.read();
            stored_ids
                .iter()
                .copied()
                .filter(|id| !doc_ids.contains(id))
                .collect()
        };
        let mut recovered = 0usize;
        let mut documents = self.fetch_documents(missing_in_bitmap);
        while let Some((id, result)) = documents.next().await {
            match result {
                Ok(doc) => {
                    if self.repair_document(id, doc, now_ms)? {
                        // A later fetch may fail. The next flush must still
                        // save the ids already repaired by this scan.
                        if recovered == 0 {
                            self.update_metadata(|meta| meta.stats.version += 1);
                        }
                        recovered += 1;
                    }
                }
                // Deleted between listing and fetch; nothing to recover.
                Err(DBError::NotFound { .. }) => {}
                Err(err) => return Err(err),
            }
        }

        // No mutation can race this exclusive scan.
        let dead_ids: BTreeSet<DocumentId> = {
            let doc_ids = self.doc_ids.read();
            doc_ids
                .iter()
                .filter(|id| !stored_ids.contains(id))
                .collect()
        };
        let dropped = dead_ids.len();
        self.heal_missing_docs(&dead_ids, now_ms);

        if recovered > 0 || dropped > 0 {
            log::warn!(
                action = "Collection::reconcile_storage",
                collection = self.name,
                recovered = recovered,
                dropped = dropped;
                "Reconciled collection with storage: recovered={recovered}, dropped={dropped}",
            );
        }

        Ok((recovered, dropped))
    }

    /// Crash recovery, run once before a reopened handle serves its first
    /// operation. The document objects in storage are authoritative; two sets
    /// of them may disagree with the persisted indexes and id bitmap:
    ///
    /// - documents recorded in the [`MutationLog`]. Their ids are purged from
    ///   every index first, because nothing tells which values they were
    ///   indexed under.
    /// - documents added after the last checkpoint. Every id that may have an
    ///   object lies in `checkpoint+1 ..= max(max_document_id, allocation
    ///   watermark)`: an add publishes the durable watermark before its
    ///   document object can exist (see
    ///   [`Self::ensure_allocation_watermark`]). Holes in that window (failed
    ///   or cancelled adds, removed documents) read as one cheap NotFound
    ///   each.
    pub(super) async fn recover(&self) -> Result<(), DBError> {
        let recorded: BTreeSet<DocumentId> = self.mutations.lock().ids.iter().copied().collect();
        let now_ms = unix_ms();
        let mut changed = !recorded.is_empty();
        if changed {
            self.purge_dead_ids_from_indexes(&recorded, now_ms);
        }

        let check_point = self.metadata.read().stats.check_point;
        let scan_max = self
            .max_document_id
            .load(Ordering::Acquire)
            .max(self.durable_alloc_watermark.load(Ordering::Acquire));
        let window = check_point
            .checked_add(1)
            .into_iter()
            .flat_map(move |start| start..=scan_max);
        let in_window = move |id: &DocumentId| *id > check_point && *id <= scan_max;
        let recorded = recorded.into_iter().filter(move |id| !in_window(id));
        let mut documents = self.fetch_documents(recorded.chain(window));
        while let Some((id, result)) = documents.next().await {
            match result {
                Ok(doc) => {
                    self.repair_document(id, doc, now_ms)?;
                    changed = true;
                }
                // Completes a removal the crash interrupted.
                Err(DBError::NotFound { .. }) => changed |= self.unregister_doc_id(id),
                Err(err @ DBError::Serialization { .. }) => {
                    self.max_document_id.fetch_max(id, Ordering::AcqRel);
                    self.recovery_issues.write().insert(id, err.to_string());
                    log::warn!(
                        "Collection {:?}: skipped corrupt document {id}: {err}",
                        self.name
                    );
                }
                // A transient failure cannot be certified as recovered by a
                // later checkpoint. Abort, leaving all durable recovery data.
                Err(err) => return Err(err),
            }
        }

        if changed {
            // Make the recovery observable to the version watermark so the
            // flush that follows in the open path persists it and advances
            // the checkpoint.
            self.update_metadata(|meta| meta.stats.version += 1);
        }
        Ok(())
    }

    /// Registers a document found in storage into the in-memory id set and
    /// re-indexes it. Index failures propagate so recovery cannot certify a
    /// document whose unique keys or other index entries were not restored.
    ///
    /// Returns `true` when the id was missing from the id set (i.e. an
    /// orphan was recovered).
    pub(super) fn repair_document(
        &self,
        id: DocumentId,
        doc: DocumentOwned,
        now_ms: u64,
    ) -> Result<bool, DBError> {
        // Keep the id allocator above every observed object even when the
        // document is skipped below, so future adds cannot collide with it.
        self.max_document_id.fetch_max(id, Ordering::AcqRel);

        // A document that no longer matches the schema must not brick the
        // whole collection open (index insert failures below are likewise
        // only logged). Skip it without registering; it stays recoverable
        // via `reconcile_storage` after the schema or the object is fixed.
        let doc = match Document::try_from_doc(self.schema(), doc) {
            Ok(doc) => doc,
            Err(err) => {
                self.recovery_issues.write().insert(id, err.to_string());
                log::warn!(
                    action = "Collection::repair_document",
                    collection = self.name,
                    doc_id = id;
                    "Skipping document that does not match the schema: {err:?}",
                );
                return Ok(false);
            }
        };

        self.reindex_document(id, &doc, now_ms)?;
        Ok(self.register_doc_id(id))
    }

    pub(super) async fn try_upgrade_schema(
        &mut self,
        mut new_schema: Schema,
    ) -> Result<bool, DBError> {
        if !new_schema.needs_upgrade(&self.schema) {
            return Ok(false);
        }

        // Once a retired value is pruned while materializing a document, it
        // cannot drive value-keyed index removal. Reject before persisting the
        // new schema; callers can reopen under the old schema to drop indexes.
        for (index, fields) in self
            .btree_indexes
            .iter()
            .map(|i| (i.name(), i.virtual_field()))
            .chain(
                self.bm25_indexes
                    .iter()
                    .map(|i| (i.name(), i.virtual_field())),
            )
        {
            for field in fields {
                if new_schema.get_field(field).is_none() {
                    return Err(self.retired_index_field_error(index, field));
                }
            }
        }
        for index in &self.hnsw_indexes {
            if new_schema.get_field(index.field_name()).is_none() {
                return Err(self.retired_index_field_error(index.name(), index.field_name()));
            }
        }

        let mut old_schema = self.schema.clone();
        if !old_schema.has_upgrade_history() {
            // Recover before changing the schema, and before pruning can
            // erase retired indexes or nested keys. Include unregistered
            // documents. A failed scan leaves the collection metadata
            // untouched.
            let mut recovery = old_schema.history_recovery();
            let mut documents = self.storage.list::<DocumentOwned>(Some("data/"), None);
            while let Some(document) = documents.next().await {
                recovery.observe(&document?.0)?;
            }
            // A legacy image may be the only evidence of a retired field.
            // New id-only records need no reads here.
            for path in &self.mutations.get_mut().paths {
                if MutationLog::recorded_id(path).is_none()
                    && let Some(intent) =
                        MutationLog::legacy_intent::<DocumentOwned>(&self.storage, &self.name, path)
                            .await?
                {
                    for image in [intent.previous, intent.proposed].into_iter().flatten() {
                        recovery.observe(&image)?;
                    }
                }
            }
            old_schema = Arc::new(recovery.finish());
        }
        new_schema.upgrade_with(&old_schema)?;
        self.schema = Arc::new(new_schema.clone());
        self.update_metadata(|m| {
            m.schema = new_schema;
            m.stats.version += 1;
        });

        log::warn!(
            action = "Collection::upgrade_schema",
            collection = self.name,
            version = self.schema.version();
            "Schema upgraded to version {}",
            self.schema.version()
        );
        Ok(true)
    }

    fn retired_index_field_error(&self, index: &str, field: &str) -> DBError {
        DBError::Schema {
            name: self.name.clone(),
            source: format!("cannot retire field {field:?} while index {index:?} references it; remove the index under the current schema before upgrading").into(),
        }
    }
}
