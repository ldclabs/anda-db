//! Collection persistence implementation.
use super::*;

impl Collection {
    /// Stores collection metadata to storage if it has changed. This is the
    /// commit point of a checkpoint: it certifies that the stored indexes and
    /// id bitmap cover every document allocated so far, so both must be
    /// durable by now.
    ///
    /// A single conditional PUT against the last observed object version is
    /// the remaining defense against a second writer, which the deployment
    /// contract forbids. A `Precondition` conflict is not reconciled in
    /// place: it propagates, the caller poisons the handle and recovery
    /// happens on reopen (which re-reads the durable object version).
    ///
    /// # Arguments
    /// * `now_ms` - Current timestamp in milliseconds
    ///
    /// # Returns
    /// `true` if metadata was stored, `false` if no changes needed to be stored
    pub(super) async fn store_metadata(&self, now_ms: u64) -> Result<bool, DBError> {
        // Fast path: if version is already saved, avoid cloning metadata.
        let current_version = { self.metadata.read().stats.version };
        if self.last_saved_version.load(Ordering::Acquire) >= current_version {
            return Ok(false);
        }

        // Re-acquire metadata with lock to get a consistent snapshot for
        // saving. Complete flushes are serialized by `operation_gate`, so the
        // snapshot cannot change while the PUT is in flight.
        let mut metadata = self.metadata();
        // No add runs during a flush, so every id is settled but a reserved
        // one, whose document may still come and has to be looked for then.
        // Reservations can be made and dropped even during this flush.
        // Never certify an id beyond the allocator snapshot saved with it.
        metadata.stats.check_point = metadata
            .stats
            .max_document_id
            .min(self.settled_below().saturating_sub(1));
        metadata.stats.last_saved = now_ms.max(metadata.stats.last_saved);
        // `read_only` describes this handle, not the collection: `close`
        // flips it to `true` before its final flush, so persisting the live
        // value made every clean shutdown record `read_only: true` for a
        // field both constructors then ignore on load. Persist the neutral
        // value instead of a snapshot nothing honors.
        metadata.stats.read_only = false;
        self.persist_metadata_snapshot(&metadata).await?;
        self.last_saved_version
            .fetch_max(metadata.stats.version, Ordering::Release);
        self.update_metadata(|m| {
            m.stats.check_point = metadata.stats.check_point;
            m.stats.last_saved = metadata.stats.last_saved.max(m.stats.last_saved);
        });
        Ok(true)
    }

    /// Persists the current collection metadata object once, **without**
    /// claiming the flush version watermark: `last_saved_version` is
    /// deliberately not advanced, so the next periodic flush still observes
    /// `version > last_saved_version` and runs the full path
    /// (`store_metadata` + `store_ids`) — a metadata-only write must never
    /// make a later flush skip persisting the ids bitmap. Neither does it
    /// advance the checkpoint.
    ///
    /// `Ok(())` means the snapshot containing this call's change was durably
    /// written. Extension writers are serialized against flush and each other
    /// by `operation_gate` leases plus the caller-held admission checks, so a
    /// `Precondition` here means a second writer and is not retried.
    pub(super) async fn store_metadata_unclaimed(&self) -> Result<(), DBError> {
        let _gate = self.extension_write_gate.lock().await;
        let mut metadata = self.metadata();
        self.committed_indexes
            .read()
            .retain_committed(&mut metadata);
        // See `store_metadata`: the read-only flag is live handle state and is
        // never persisted.
        metadata.stats.read_only = false;
        self.persist_metadata_snapshot(&metadata).await
    }

    pub(super) async fn persist_metadata_snapshot(
        &self,
        metadata: &CollectionMetadata,
    ) -> Result<(), DBError> {
        let mut payload = Vec::new();
        cbor2::to_vec_into(metadata, &mut payload).map_err(|source| DBError::Serialization {
            name: self.name.clone(),
            source: source.into(),
        })?;
        let expected = self.metadata_version.read().clone();
        let result = self
            .storage
            .put_bytes(
                Self::METADATA_PATH,
                payload.into(),
                crate::storage::PutMode::Update(expected.into()),
            )
            .await;
        match result {
            Ok(version) => {
                *self.metadata_version.write() = version;
                *self.committed_indexes.write() = IndexRegistry::from_metadata(metadata);
                Ok(())
            }
            Err(err) => {
                if !matches!(
                    err,
                    DBError::PayloadTooLarge { .. } | DBError::Serialization { .. }
                ) {
                    self.poison("Collection::persist_metadata_snapshot");
                }
                Err(err)
            }
        }
    }

    /// Stores document IDs bitmap to storage.
    ///
    /// # Returns
    /// Ok(()) if successful, or an error if storing fails
    pub(super) async fn store_ids(&self) -> Result<(), DBError> {
        let Some(data) = self.doc_ids.read().snapshot_if_dirty() else {
            return Ok(());
        };
        // Preserve the historical CBOR Vec<u8> representation of ids.cbor.
        let mut payload = Vec::new();
        cbor2::to_vec_into(&data, &mut payload).map_err(|source| DBError::Serialization {
            name: self.name.clone(),
            source: source.into(),
        })?;
        let ver = { self.ids_version.read().clone() };
        let ver = self
            .storage
            .put_internal_bytes(
                Self::IDS_PATH,
                payload.into(),
                crate::storage::PutMode::Update(ver.into()),
            )
            .await?;
        *self.ids_version.write() = ver;
        self.doc_ids.write().mark_saved();
        Ok(())
    }

    /// Stores all indexes to storage.
    ///
    /// # Arguments
    /// * `now_ms` - Current timestamp in milliseconds
    ///
    /// # Returns
    /// Whether anything was stored and the objects that are now obsolete, or
    /// an error if storing fails
    pub(super) async fn store_indexes(&self, now_ms: u64) -> Result<IndexFlush, DBError> {
        let btree = self.btree_indexes.iter();
        let bm25 = self.bm25_indexes.iter();
        let hnsw = self.hnsw_indexes.iter();
        let (btree, bm25, hnsw) = try_join_await!(
            try_join_all(btree.map(|index| index.flush_objects(now_ms))),
            try_join_all(bm25.map(|index| index.flush_objects(now_ms))),
            try_join_all(hnsw.map(|index| index.flush_objects(now_ms))),
        )?;

        let mut all = IndexFlush::default();
        for flush in btree.into_iter().chain(bm25).chain(hnsw) {
            all.saved |= flush.saved;
            all.obsolete.extend(flush.obsolete);
        }
        Ok(all)
    }

    pub(super) fn has_pending_index_flush(&self) -> bool {
        self.btree_indexes.iter().any(BTree::has_pending_flush)
            || self.bm25_indexes.iter().any(BM25::has_pending_flush)
            || self.hnsw_indexes.iter().any(Hnsw::has_pending_flush)
    }
}
