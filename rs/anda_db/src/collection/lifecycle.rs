//! Collection lifecycle implementation.
use super::*;

impl Collection {
    /// Creates a new collection with the given schema and configuration.
    ///
    /// # Arguments
    /// * `db` - Reference to the database this collection belongs to
    /// * `schema` - Schema defining the structure of documents in this collection
    /// * `config` - Configuration parameters for the collection
    ///
    /// # Returns
    /// A new Collection instance or an error if creation fails
    pub(crate) fn create(
        db: AndaDB,
        schema: Schema,
        config: CollectionConfig,
    ) -> impl Future<Output = Result<Self, DBError>> + Send {
        Box::pin(async move {
            validate_field_name(config.name.as_str())?;

            let base_path = Path::from(db.name()).join(config.name.as_str());
            let db_metadata = db.metadata();
            if db_metadata.collections.contains(&config.name) {
                return Err(DBError::AlreadyExists {
                    name: config.name,
                    path: base_path.to_string(),
                    source: "".into(),
                    _id: 0,
                });
            }

            let storage = Storage::connect_with_shared_cache(
                base_path.to_string(),
                db.object_store(),
                db_metadata.config.storage.clone(),
                db.shared_cache(),
            )
            .await?;
            let stats = CollectionStats {
                version: 1,
                ..Default::default()
            };
            let metadata = CollectionMetadata {
                config: config.clone(),
                schema: schema.clone(),
                btree_indexes: BTreeMap::new(),
                bm25_indexes: BTreeMap::new(),
                hnsw_indexes: BTreeMap::new(),
                stats,
                extensions: BTreeMap::new(),
            };

            // An interrupted creation is cleared by the next one: the database
            // recorded this name as pending before calling this.
            let metadata_version = storage.create(Self::METADATA_PATH, &metadata).await?;
            let ids_data = Treemap::new().serialize::<Portable>();
            // Drain both PUTs before a retry can start clearing this prefix.
            let (ids_version, stored) = futures::join!(
                storage.create(Self::IDS_PATH, &ids_data),
                storage.store_metadata(0, unix_ms()),
            );
            let ids_version = ids_version?;
            stored?;

            Ok(Self::from_snapshot(
                &db,
                config.name,
                storage,
                CollectionSnapshot {
                    metadata,
                    metadata_version,
                    ids: Treemap::new(),
                    ids_version,
                    alloc_watermark: 0,
                    mutations: MutationLog::default(),
                },
                false,
            ))
        })
    }

    /// Opens an existing collection.
    ///
    /// # Arguments
    /// * `db` - Reference to the database this collection belongs to
    /// * `name` - Name of the collection to open
    /// * `f` - Function to execute on the collection before it's fully loaded
    ///
    /// # Returns
    /// The opened Collection instance or an error if opening fails
    pub(crate) fn open<F>(
        db: AndaDB,
        name: String,
        schema: Option<Schema>,
        f: F,
    ) -> impl Future<Output = Result<Self, DBError>>
    where
        F: AsyncFnOnce(&mut Collection) -> Result<(), DBError>,
    {
        Box::pin(async move {
            validate_field_name(name.as_str())?;
            let base_path = Path::from(db.name()).join(name.as_str());
            let db_metadata = db.metadata();
            let storage = Storage::connect_with_shared_cache(
                base_path.to_string(),
                db.object_store(),
                db_metadata.config.storage.clone(),
                db.shared_cache(),
            )
            .await?;

            let watermark = async {
                // Collections created before the watermark existed load as 0;
                // the metadata max keeps their repair window bounded.
                match storage.fetch::<u64>(Self::ALLOCATION_WATERMARK_PATH).await {
                    Ok((watermark, _)) => Ok(watermark),
                    Err(DBError::NotFound { .. }) => Ok(0),
                    Err(err) => Err(err),
                }
            };
            let ((mut metadata, metadata_version), (ids, ids_version), alloc_watermark, mutations) =
                try_join_await!(
                    storage.fetch::<CollectionMetadata>(Self::METADATA_PATH),
                    storage.fetch_internal::<Vec<u8>>(Self::IDS_PATH),
                    watermark,
                    MutationLog::load(&storage, &name),
                )?;
            // Before 0.15 only the storage metadata recorded the checkpoint.
            metadata.stats.check_point =
                metadata.stats.check_point.max(storage.stats().check_point);
            // The stored bitmap is kept as the collection's own.
            let ids =
                Treemap::try_deserialize::<Portable>(&ids).ok_or_else(|| DBError::Generic {
                    name: name.clone(),
                    source: "Failed to deserialize ids".into(),
                })?;
            let mut collection = Self::from_snapshot(
                &db,
                name,
                storage,
                CollectionSnapshot {
                    metadata,
                    metadata_version,
                    ids,
                    ids_version,
                    alloc_watermark,
                    mutations,
                },
                true,
            );
            collection.load_indexes().await?;

            if let Some(schema) = schema
                && collection.try_upgrade_schema(schema).await?
            {
                // The callback may write documents with newly assigned field
                // indexes. Persist that assignment first, so cancellation or a
                // callback error cannot leave a new-schema document behind
                // metadata that still describes the old schema.
                collection.store_metadata_unclaimed().await?;
            }

            // The callback installs custom index hooks and may add indexes. Run it
            // before replay/repair so recovery derives values with the same
            // application semantics as normal CRUD. Replaying once with default
            // hooks would leave B-tree/BM25 phantom entries that a later replay
            // with custom hooks cannot identify and remove.
            f(&mut collection).await?;

            collection.ensure_recovered().await?;

            Ok(collection)
        })
    }

    /// Sets the collection to read-only mode.
    ///
    /// # Arguments
    /// * `read_only` - Whether to enable read-only mode
    pub fn set_read_only(&self, read_only: bool) {
        if !read_only
            && (self.lifecycle.load(Ordering::Acquire) != LIFECYCLE_ACTIVE
                || self.database_read_only.load(Ordering::Acquire))
        {
            log::warn!(
                action = "Collection::set_read_only",
                collection = self.name;
                "Ignoring attempt to re-enable a closed collection handle",
            );
            return;
        }
        self.read_only.store(read_only, Ordering::Release);
        log::info!(
            action = "Collection::set_read_only",
            collection = self.name;
            "Collection is set to read-only: {read_only}",
        );
    }

    /// Closes the collection, ensuring all data is flushed to storage.
    ///
    /// # Returns
    /// Ok(()) if successful, or an error if closing fails
    pub fn close(&self) -> impl Future<Output = Result<(), DBError>> + Send {
        Box::pin(async move {
            self.ensure_recovered().await?;
            loop {
                match self.lifecycle.load(Ordering::Acquire) {
                    LIFECYCLE_ACTIVE => {
                        if self
                            .lifecycle
                            .compare_exchange(
                                LIFECYCLE_ACTIVE,
                                LIFECYCLE_CLOSING,
                                Ordering::AcqRel,
                                Ordering::Acquire,
                            )
                            .is_ok()
                        {
                            break;
                        }
                    }
                    LIFECYCLE_CLOSING => break,
                    LIFECYCLE_CLOSED | LIFECYCLE_DELETED => return Ok(()),
                    LIFECYCLE_DELETING => return Err(self.lifecycle_error()),
                    _ => return Err(self.lifecycle_error()),
                }
            }
            // Publish the user-visible read-only state as soon as admission
            // closes. Existing operations are drained by the exclusive gate.
            self.read_only.store(true, Ordering::Release);
            let _operation_guard = self.operation_gate.clone().write_owned().await;
            match self.lifecycle.load(Ordering::Acquire) {
                LIFECYCLE_CLOSED | LIFECYCLE_DELETED => return Ok(()),
                LIFECYCLE_DELETING => return Err(self.lifecycle_error()),
                LIFECYCLE_CLOSING => {}
                _ => return Err(self.lifecycle_error()),
            }

            let start = Instant::now();
            let now_ms = unix_ms();
            let rt = self
                .guarded("Collection::close", self.flush_inner(now_ms))
                .await;
            let elapsed = start.elapsed();
            match rt {
                Ok(_) => {
                    self.finish_close(now_ms).await;
                    self.lifecycle.store(LIFECYCLE_CLOSED, Ordering::Release);
                    log::info!(
                        action = "Collection::close",
                        collection = self.name,
                        elapsed = elapsed.as_millis();
                        "Collection closed successfully in {elapsed:?}",
                    );
                    Ok(())
                }
                Err(err) => {
                    // The failed flush may have completed some of its dependent
                    // writes; the in-memory watermarks are no longer trustworthy.
                    // Poison so a reopen loads a fresh generation from storage
                    // instead of retrying with diverged state.
                    self.poison("Collection::close");
                    log::error!(
                        action = "Collection::close",
                        collection = self.name,
                        elapsed = elapsed.as_millis();
                        "Failed to close collection: {err:?}",
                    );
                    Err(err)
                }
            }
        })
    }

    /// Flushes all pending changes to storage.
    ///
    /// # Arguments
    /// * `now_ms` - Current timestamp in milliseconds
    ///
    /// # Returns
    /// `true` if changes were flushed, `false` if no changes needed to be
    /// flushed or the handle (or its database) is read-only. Read-only means
    /// "serve reads, persist nothing" — a read-only open may even replay
    /// recovery state in memory that must not reach storage — so a periodic
    /// flush is a no-op there rather than an error that would fail
    /// [`AndaDB::flush`] on every interval. `close` still flushes.
    pub fn flush(&self, now_ms: u64) -> impl Future<Output = Result<bool, DBError>> + Send {
        Box::pin(async move {
            self.ensure_recovered().await?;
            // The write guard both serializes complete flushes and freezes all
            // document/index mutations for the checkpoint transaction.
            let _operation_guard = self.operation_gate.clone().write_owned().await;
            if !self.is_active_handle() {
                return Err(self.lifecycle_error());
            }
            if self.is_read_only() {
                return Ok(false);
            }
            let rt = self
                .guarded("Collection::flush", self.flush_inner(now_ms))
                .await;
            if rt.is_err() {
                // A checkpoint is multiple dependent writes; after any failure the
                // in-memory watermarks no longer describe what is durable. Treat
                // it like a crash: reject further use and recover on reopen.
                self.poison("Collection::flush");
            }
            rt
        })
    }

    /// A checkpoint is a sequence of dependent writes (indexes and ids bitmap,
    /// collection metadata, mutation log retirement). Any error
    /// after the first write leaves memory and storage diverged in a way this
    /// handle no longer tracks — the caller ([`Collection::flush`]) poisons
    /// the handle, and reopening converges from storage. `flush` holds the
    /// exclusive `operation_gate`, so no mutation runs concurrently.
    pub(super) async fn flush_inner(&self, now_ms: u64) -> Result<bool, DBError> {
        // On a live handle every record in the log belongs to a mutation that
        // either completed (indexes and document agree) or failed
        // deterministically before its storage write (memory was rolled back
        // to the stored state). Unknown-outcome failures and cancellations
        // poison the handle before reaching this point, so no reconciliation
        // is needed here: the checkpoint below captures a consistent state
        // and simply retires the records afterwards. Reconciliation happens
        // only on reopen (`recover`).
        let has_pending_mutations = !self.mutations.lock().paths.is_empty();
        let has_pending_indexes = self.has_pending_index_flush();
        // Fast path: no collection metadata update and no index has pending
        // data. `store_metadata` re-checks the version itself; the check is
        // repeated here so the index flush below can run *before* the
        // metadata write without turning a no-op flush into a PUT.
        let has_pending_metadata = {
            let version = self.metadata.read().stats.version;
            self.last_saved_version.load(Ordering::Acquire) < version
        };
        if !has_pending_metadata && !has_pending_indexes && !has_pending_mutations {
            return Ok(false);
        }

        // Indexes and ids are persisted **before** the collection metadata,
        // which carries the checkpoint they are covered by and registers the
        // indexes. Publishing it first would make a newly created index
        // reachable while its own objects are still empty, and nothing ever
        // re-backfills it. This order can only leave indexes and ids behind
        // that are newer than the checkpoint, which `recover` repairs, or
        // unreferenced index objects, which index creation overwrites.
        let indexes = async {
            if has_pending_indexes {
                self.store_indexes(now_ms).await
            } else {
                Ok(IndexFlush::default())
            }
        };
        let ids = async {
            if has_pending_metadata {
                self.store_ids().await?;
            }
            Ok::<_, DBError>(())
        };
        // Both run to completion even if one fails: no write of this flush
        // may land after a reopen has read what it replaces.
        let (indexes, ids) = futures::join!(indexes, ids);
        let indexes = indexes?;
        ids?;

        let (metadata_saved, ()) = futures::join!(
            self.store_metadata(now_ms),
            retire_objects(&self.storage, &self.name, indexes.obsolete),
        );
        let metadata_saved = metadata_saved?;

        // The mutation log is retired last. A crash before this point repairs
        // the recorded documents again; a crash after it observes durable
        // indexes, ids and checkpoint.
        if has_pending_mutations {
            self.retire_mutation_log().await;
        }

        Ok(metadata_saved || indexes.saved || has_pending_mutations)
    }

    /// Bookkeeping of a clean shutdown, after the final flush and still under
    /// the exclusive operation gate. All of it is optional: without it the
    /// next open probes the ids that were reserved but never used, and the
    /// storage statistics restart from the previous clean shutdown.
    async fn finish_close(&self, now_ms: u64) {
        let max_id = self.max_document_id.load(Ordering::Acquire);
        let watermark = async {
            if self.durable_alloc_watermark.load(Ordering::Acquire) > max_id {
                self.storage
                    .put(Self::ALLOCATION_WATERMARK_PATH, &max_id, None)
                    .await?;
            }
            Ok::<_, DBError>(())
        };
        let check_point = self.metadata.read().stats.check_point;
        let stats = self.storage.store_changed_metadata(check_point, now_ms);
        let (watermark, stats) = futures::join!(watermark, stats);
        for err in [watermark.err(), stats.err()].into_iter().flatten() {
            log::warn!(
                action = "Collection::close",
                collection = self.name;
                "Failed to store shutdown bookkeeping: {err:?}",
            );
        }
    }

    /// Irreversibly closes mutation admission before database metadata is
    /// unregistered. The database holds the per-name lifecycle lock when
    /// calling this; a cancelled delete leaves the tombstoned handle in the
    /// registry so a retry can finish draining and deleting it.
    pub(crate) fn begin_delete(&self) -> Result<(), DBError> {
        loop {
            let state = self.lifecycle.load(Ordering::Acquire);
            match state {
                LIFECYCLE_DELETED | LIFECYCLE_DELETING => break,
                // A poisoned handle may be deleted: deletion does not depend
                // on trustworthy in-memory state, it removes storage.
                LIFECYCLE_ACTIVE | LIFECYCLE_CLOSING | LIFECYCLE_CLOSED | LIFECYCLE_POISONED => {
                    if self
                        .lifecycle
                        .compare_exchange(
                            state,
                            LIFECYCLE_DELETING,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        )
                        .is_ok()
                    {
                        break;
                    }
                }
                _ => return Err(self.lifecycle_error()),
            }
        }
        self.read_only.store(true, Ordering::Release);
        Ok(())
    }

    /// Drops the collection, deleting all associated data from storage.
    pub(crate) async fn drop_data(&self) -> Result<(), DBError> {
        self.begin_delete()?;
        let _operation_guard = self.operation_gate.clone().write_owned().await;
        if self.lifecycle.load(Ordering::Acquire) == LIFECYCLE_DELETED {
            return Ok(());
        }

        let start = Instant::now();
        let total = self.len();

        // Delete every object under the collection prefix: documents,
        // metadata, ids and indexes.
        self.storage.drop_data().await?;
        self.lifecycle.store(LIFECYCLE_DELETED, Ordering::Release);
        let elapsed = start.elapsed();
        log::info!(
            action = "Collection::drop_data",
            collection = self.name,
            deleted = total,
            elapsed = elapsed.as_millis();
            "Collection dropped. deleted={total}, elapsed={elapsed:?}"
        );

        Ok(())
    }
}

/// Durable inputs shared by creation and reopen. No runtime lock/state is
/// duplicated across the two lifecycle paths.
struct CollectionSnapshot {
    metadata: CollectionMetadata,
    metadata_version: ObjectVersion,
    ids: Treemap,
    ids_version: ObjectVersion,
    alloc_watermark: u64,
    mutations: MutationLog,
}

impl Collection {
    fn from_snapshot(
        db: &AndaDB,
        name: String,
        storage: Storage,
        snapshot: CollectionSnapshot,
        recovery_pending: bool,
    ) -> Self {
        let CollectionSnapshot {
            metadata,
            metadata_version,
            ids,
            ids_version,
            alloc_watermark,
            mutations,
        } = snapshot;
        let stats = &metadata.stats;
        Self {
            name,
            schema: Arc::new(metadata.schema.clone()),
            storage,
            btree_indexes: Vec::new(),
            bm25_indexes: Vec::new(),
            hnsw_indexes: Vec::new(),
            max_document_id: AtomicU64::new(stats.max_document_id),
            adding: Default::default(),
            restore_gate: RwLock::new(()),
            search_count: AtomicU64::new(stats.search_count),
            get_count: AtomicU64::new(stats.get_count),
            last_saved_version: AtomicU64::new(if recovery_pending { stats.version } else { 0 }),
            durable_alloc_watermark: AtomicU64::new(alloc_watermark.max(stats.max_document_id)),
            tokenizer: default_tokenizer(),
            doc_ids: RwLock::new(DocumentIds::from_bitmap(ids)),
            committed_indexes: RwLock::new(IndexRegistry::from_metadata(&metadata)),
            metadata: RwLock::new(metadata),
            read_only: AtomicBool::new(false),
            database_read_only: db.read_only_flag(),
            lifecycle: AtomicU8::new(LIFECYCLE_ACTIVE),
            operation_gate: Arc::new(tokio::sync::RwLock::new(())),
            unique_commit_gate: Arc::new(tokio::sync::RwLock::new(())),
            unique_key_locks: std::sync::OnceLock::new(),
            recovery_pending: AtomicBool::new(recovery_pending),
            recovery_gate: tokio::sync::Mutex::new(()),
            io_concurrency: AtomicUsize::new(8),
            recovery_issues: RwLock::new(BTreeMap::new()),
            metadata_version: RwLock::new(metadata_version),
            ids_version: RwLock::new(ids_version),
            index_hooks: Arc::new(DefaultIndexHooks),
            doc_locks: Self::new_doc_locks(),
            mutations: parking_lot::Mutex::new(mutations),
            extension_write_gate: tokio::sync::Mutex::new(()),
            watermark_gate: tokio::sync::Mutex::new(()),
        }
    }
}
