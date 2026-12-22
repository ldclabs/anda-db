use super::*;
use futures::stream::{self, FuturesUnordered, StreamExt};

/// Applies fetched bucket objects in ascending `bucket_id` order.
///
/// Dropping it builds the ordered key set once, from the postings that were
/// loaded. That covers every exit, including an error and cancellation while
/// awaiting a bucket.
struct BucketLoad<'a, PK: BTreeKey, FV: BTreeKey> {
    index: &'a mut BTreeIndex<PK, FV>,
    allow_partial: bool,
    loaded: Vec<u32>,
    missing: Vec<BucketObject>,
}

impl<PK: BTreeKey, FV: BTreeKey> Drop for BucketLoad<'_, PK, FV> {
    fn drop(&mut self) {
        let entries = self.index.postings.iter();
        *self.index.btree.get_mut() = entries.map(|entry| entry.key().clone()).collect();
    }
}

impl<PK: BTreeKey, FV: BTreeKey> BucketLoad<'_, PK, FV> {
    fn apply(
        &mut self,
        object: BucketObject,
        data: Result<Option<Vec<u8>>, BoxError>,
    ) -> Result<(), BTreeError> {
        let index = &mut *self.index;
        let id = object.bucket_id;
        let Some(data) = data.map_err(|err| index.generic_error(err))? else {
            // The legacy layout was sparse.
            if !index.legacy_format {
                if !self.allow_partial {
                    return Err(index.generic_error(format!(
                        "bucket object ({id}, {}) referenced by the manifest is missing",
                        object.generation
                    )));
                }
                log::warn!(
                    "BTreeIndex '{}': bucket object ({id}, {}) referenced by the manifest is missing; index is read-only",
                    index.name,
                    object.generation
                );
                self.missing.push(object);
            }
            return Ok(());
        };

        self.loaded.push(id);
        let stored: BucketOwned<PK, FV> =
            cbor2::from_slice(&data).map_err(|err| index.serialization_error(err))?;
        let writer = index.writer.get_mut();
        let mut bucket = Bucket {
            size: data.len(),
            ..Default::default()
        };
        bucket.entries.reserve(stored.postings.len());
        for (field_value, (_, _, docs)) in stored.postings {
            let empty = docs.is_empty();
            let entry = EntryRef::new(field_value, id, docs);
            if empty || !index.postings.insert(entry.clone()) {
                // Legacy layouts only: this bucket has a newer copy of a key
                // that an earlier one lists too, or a tombstone for it.
                if let Some(previous) = index.postings.remove(&entry) {
                    // Recount repaired buckets once in finish().
                    writer.detach(&previous, 0);
                }
                if empty {
                    // Rewrite the bucket without the tombstone.
                    bucket.mark_dirty();
                    continue;
                }
                index.postings.insert(entry.clone());
            }
            bucket.entries.insert(entry);
        }
        writer.buckets.insert(id, bucket);
        Ok(())
    }

    /// Marks the index as complete unless objects were missing, which it returns.
    fn finish(mut self) -> Vec<BucketObject> {
        let index = &mut *self.index;
        if self.missing.is_empty() {
            // The on-disk length uses variable-width bucket ids. Subtracting
            // fixed-width packing estimates can erase the size of live keys.
            for bucket in index.writer.get_mut().buckets.values_mut() {
                if bucket.dirty || bucket.entries.is_empty() {
                    bucket.size = bucket.entries.iter().map(|entry| entry_size(entry)).sum();
                }
            }
            index.load_state = LoadState::Ready;
        }
        if index.legacy_format {
            let metadata = index.metadata.get_mut();
            metadata.buckets = self.loaded.iter().map(|id| (*id, 0)).collect();
            metadata.stats.version += 1;
            index.legacy_format = false;
        }
        std::mem::take(&mut self.missing)
    }
}

impl<PK: BTreeKey, FV: BTreeKey> BTreeIndex<PK, FV> {
    /// Loads an index from metadata reader and a closure for loading buckets.
    ///
    /// # Arguments
    ///
    /// * `metadata` - Metadata reader
    /// * `f` - Closure for loading buckets
    ///
    /// # Returns
    ///
    /// * `Result<Self, BTreeError>` - Loaded index or error.
    pub async fn load_all<R: Read, F>(metadata: R, f: F) -> Result<Self, BTreeError>
    where
        F: AsyncFnMut(BucketObject) -> Result<Option<Vec<u8>>, BoxError>,
    {
        let mut index = Self::load_metadata(metadata)?;
        index.load_buckets(f).await?;
        Ok(index)
    }

    /// Loads an index from metadata reader and a concurrency-bounded bucket
    /// loader. Buckets are fetched in parallel (up to `concurrency`) and
    /// reconciled in ascending `bucket_id` order so legacy higher-id precedence
    /// matches [`Self::load_all`].
    pub async fn load_all_concurrent<R: Read, F, Fut>(
        metadata: R,
        concurrency: usize,
        f: F,
    ) -> Result<Self, BTreeError>
    where
        F: Fn(BucketObject) -> Fut,
        Fut: Future<Output = Result<Option<Vec<u8>>, BoxError>>,
    {
        let mut index = Self::load_metadata(metadata)?;
        index.load_buckets_concurrent(concurrency, f).await?;
        Ok(index)
    }

    /// Loads an index from a reader
    /// This only loads metadata, you need to call [`Self::load_buckets`] to load the actual posting data
    ///
    /// # Arguments
    ///
    /// * `r` - Any type implementing the [`Read`] trait
    ///
    /// # Returns
    ///
    /// * `Result<Self, Error>` - Loaded index or error
    pub fn load_metadata<R: Read>(r: R) -> Result<Self, BTreeError> {
        // Deserialize the index metadata
        let decoded: IndexForLoad =
            cbor2::from_reader(r).map_err(|err| BTreeError::Serialization {
                name: "unknown".to_string(),
                source: err.into(),
            })?;
        let legacy_format = decoded.metadata.buckets.is_none();
        let mut metadata = BTreeMetadata {
            name: decoded.metadata.name,
            config: decoded.metadata.config,
            stats: decoded.metadata.stats,
            buckets: decoded.metadata.buckets.unwrap_or_default(),
        };
        // Same floor as `new()`: persisted metadata may carry a degenerate
        // (e.g. zero) bucket_overload_size from an older or corrupted file.
        metadata.config.clamp();

        let last_saved_version = AtomicU64::new(metadata.stats.version);
        let writer = Writer::new(metadata.stats.max_bucket_id);

        // `num_elements` comes from untrusted storage; cap the pre-allocation
        // so a corrupted value cannot trigger a huge allocation (or a capacity
        // overflow panic). The map grows on demand past this hint anyway.
        const MAX_PREALLOCATED_CAPACITY: u64 = 1 << 16;
        let capacity = metadata.stats.num_elements.min(MAX_PREALLOCATED_CAPACITY) as usize;

        // Buckets are registered by `load_buckets`; until then the index
        // refuses mutations, flushes and compaction.
        Ok(BTreeIndex {
            name: metadata.name.clone(),
            config: metadata.config.clone(),
            postings: DashSet::with_capacity_and_hasher(capacity, Default::default()),
            btree: RwLock::new(BTreeSet::new()),
            metadata: RwLock::new(metadata),
            writer: Mutex::new(writer),
            last_saved_version,
            load_state: LoadState::MetadataOnly,
            legacy_format,
        })
    }

    /// Loads every referenced bucket. A missing manifest object is an error;
    /// missing legacy bucket ids are allowed because that format was sparse.
    ///
    /// Loading is a bootstrap operation: mutations are refused until it succeeds.
    /// An error or cancellation leaves the index read-only. Retrying starts from
    /// the original metadata and discards the previous incomplete attempt.
    pub async fn load_buckets<F>(&mut self, f: F) -> Result<(), BTreeError>
    where
        F: AsyncFnMut(BucketObject) -> Result<Option<Vec<u8>>, BoxError>,
    {
        self.load_buckets_inner(f, false).await.map(|_| ())
    }

    /// Explicitly allows missing manifest objects for diagnostic, read-only
    /// queries. Returns the missing objects; inspect `load_state()` before use.
    /// A partial index cannot be mutated, compacted or committed. Restore the
    /// objects and call `load_buckets` to obtain a complete index.
    pub async fn load_buckets_partial<F>(&mut self, f: F) -> Result<Vec<BucketObject>, BTreeError>
    where
        F: AsyncFnMut(BucketObject) -> Result<Option<Vec<u8>>, BoxError>,
    {
        self.load_buckets_inner(f, true).await
    }

    /// Like [`Self::load_buckets`], fetching up to `concurrency` (clamped to
    /// `1..=64`) bucket objects in parallel while applying them in ascending
    /// `bucket_id` order.
    pub async fn load_buckets_concurrent<F, Fut>(
        &mut self,
        concurrency: usize,
        f: F,
    ) -> Result<(), BTreeError>
    where
        F: Fn(BucketObject) -> Fut,
        Fut: Future<Output = Result<Option<Vec<u8>>, BoxError>>,
    {
        let objects = self.prepare_bucket_load()?;
        let mut load = self.bucket_load(false);
        let f = &f;
        let mut fetches = stream::iter(objects)
            .map(|object| async move { (object, f(object).await) })
            .buffered(concurrency.clamp(1, 64));
        while let Some((object, data)) = fetches.next().await {
            load.apply(object, data)?;
        }
        load.finish();
        Ok(())
    }

    async fn load_buckets_inner<F>(
        &mut self,
        mut f: F,
        allow_partial: bool,
    ) -> Result<Vec<BucketObject>, BTreeError>
    where
        F: AsyncFnMut(BucketObject) -> Result<Option<Vec<u8>>, BoxError>,
    {
        let objects = self.prepare_bucket_load()?;
        let mut load = self.bucket_load(allow_partial);
        for object in objects {
            let data = f(object).await;
            load.apply(object, data)?;
        }
        Ok(load.finish())
    }

    fn bucket_load(&mut self, allow_partial: bool) -> BucketLoad<'_, PK, FV> {
        BucketLoad {
            index: self,
            allow_partial,
            loaded: Vec::new(),
            missing: Vec::new(),
        }
    }

    /// Discards a previous incomplete attempt and lists the objects to fetch.
    fn prepare_bucket_load(&mut self) -> Result<Vec<BucketObject>, BTreeError> {
        if self.load_state == LoadState::Ready {
            return Err(
                self.generic_error("buckets are already loaded; reopen to discard live state")
            );
        }
        self.load_state = LoadState::Partial;
        self.postings.clear();
        self.btree.get_mut().clear();
        let metadata = self.metadata.get_mut();
        let max_bucket_id = metadata.stats.max_bucket_id;
        *self.writer.get_mut() = Writer::new(max_bucket_id);
        if !self.legacy_format {
            return Ok(metadata
                .buckets
                .iter()
                .map(|(&bucket_id, &generation)| BucketObject {
                    bucket_id,
                    generation,
                })
                .collect());
        }
        if max_bucket_id > MAX_LEGACY_BUCKET_ID {
            return Err(self.generic_error(format!(
                "legacy metadata max_bucket_id {max_bucket_id} exceeds the supported \
                 scan range {MAX_LEGACY_BUCKET_ID}; the metadata is corrupted"
            )));
        }
        Ok((0..=max_bucket_id)
            .map(|bucket_id| BucketObject {
                bucket_id,
                generation: 0,
            })
            .collect())
    }

    /// Persists metadata and every currently-dirty bucket.
    ///
    /// This is a convenience wrapper around
    /// [`flush_owned_with`](Self::flush_owned_with) that writes the metadata
    /// blob to `metadata`; see `flush_owned_with` for the manifest commit
    /// protocol.
    ///
    /// # Arguments
    ///
    /// * `metadata` - writer that receives the CBOR-encoded metadata blob.
    /// * `now_ms`   - current unix-ms timestamp, recorded into `stats.last_saved`.
    /// * `f`        - async function used to persist each dirty bucket.
    ///
    /// # Durability
    ///
    /// `W` must be a "written means durable" target: this method treats the
    /// `write_all` into `metadata` (followed by [`Write::flush`], so a
    /// buffered writer does not hold the commit back) as the manifest commit
    /// point. Once it
    /// returns, the index advances `last_saved_version`, publishes the new
    /// manifest, clears every dirty mark, and reports the objects the previous
    /// manifest referenced in [`FlushOutcome::obsolete`] — which the caller is
    /// expected to delete. If `W` merely stages bytes for a later fallible
    /// upload and that upload fails, the durable metadata still points at
    /// generations the caller was just told to delete: unrecoverable bucket
    /// loss. Use [`flush_owned_with`](Self::flush_owned_with) and perform the
    /// upload inside its metadata callback, so a failure leaves the generation
    /// uncommitted and fully retryable.
    ///
    /// # Returns
    ///
    /// See [`flush_owned_with`](Self::flush_owned_with).
    pub async fn flush<W: Write, F, Fut>(
        &self,
        metadata: W,
        now_ms: u64,
        f: F,
    ) -> Result<FlushOutcome, BTreeError>
    where
        F: FnMut(BucketObject, Vec<u8>) -> Fut,
        Fut: Future<Output = Result<(), BoxError>>,
    {
        self.flush_owned_with(
            now_ms,
            move |data: Vec<u8>| {
                let mut metadata = metadata;
                async move {
                    metadata.write_all(&data).map_err(BoxError::from)?;
                    metadata.flush().map_err(BoxError::from)?;
                    Ok(())
                }
            },
            f,
        )
        .await
    }

    /// Persists every dirty bucket to a new immutable object, then commits
    /// the metadata whose manifest references them.
    ///
    /// # Manifest commit protocol
    ///
    /// Every dirty bucket is serialized and written to a **fresh** object
    /// keyed by `(bucket_id, generation)` — the generation is this flush's
    /// metadata version, so a bucket object is never mutated in place once a
    /// committed manifest references it. Buckets without postings are not
    /// written and drop out of the manifest. The metadata (carrying the
    /// manifest `bucket_id -> generation`) is written last; that single
    /// write is the atomic commit point:
    ///
    /// * A crash or error **before** the metadata commit leaves the new
    ///   bucket objects as unreferenced garbage. A loader still sees the
    ///   previous manifest — a complete snapshot. A retry without another
    ///   mutation can reuse the same generation and bucket content.
    /// * **After** the commit, the objects replaced by this flush are
    ///   garbage, and so are the objects of buckets that became empty. They
    ///   are returned as [`FlushOutcome::obsolete`] for the caller to delete
    ///   best-effort; a failed deletion only leaks space.
    ///
    /// [`compact_buckets`](Self::compact_buckets) needs no special write
    /// ordering under this protocol: the repacked layout becomes visible
    /// atomically with the manifest commit, and every pre-compaction object
    /// is reported as obsolete.
    ///
    /// # Durability
    ///
    /// `metadata_writer` returning `Ok(())` *is* the commit: this method then
    /// advances `last_saved_version`, publishes the manifest in memory, clears
    /// every dirty mark and reports the replaced objects as
    /// [`FlushOutcome::obsolete`] for the caller to delete. It must therefore
    /// return `Ok(())` only once the metadata blob is durably stored — never
    /// after merely staging it for a later fallible upload. A failure after a
    /// premature `Ok(())` leaves the durable metadata referencing generations
    /// the caller was just told to delete, and those buckets cannot be
    /// recovered. Perform the upload *inside* the callback and propagate its
    /// error instead. If storage may have committed despite returning an
    /// error, reopen/recover at the caller rather than assuming no commit.
    ///
    /// # Concurrency
    ///
    /// The caller must not run a flush concurrently with mutations,
    /// compaction, or another flush (see the crate-level concurrency
    /// contract). Each bucket is encoded just before its write. No internal
    /// guard crosses an await.
    ///
    /// # Arguments
    ///
    /// * `now_ms` - current unix-ms timestamp, recorded into `stats.last_saved`.
    /// * `metadata_writer` - async callback receiving the CBOR-encoded
    ///   metadata blob; it must return `Ok(())` only once the write is
    ///   durable, because it is the commit point.
    /// * `bucket_writer` - async callback invoked once per dirty bucket with
    ///   the target [`BucketObject`] and the CBOR payload. It must
    ///   create/overwrite the object addressed by `(bucket_id, generation)`.
    ///
    /// # Returns
    ///
    /// * `Ok(outcome)` with [`FlushOutcome::saved`] `== false` when the index
    ///   was already fully persisted (no callback was invoked).
    /// * `Ok(outcome)` with `saved == true` after a successful commit;
    ///   [`FlushOutcome::obsolete`] lists the replaced bucket objects.
    /// * `Err` on serialization or callback failure. In-memory dirty state
    ///   remains retryable; an uncertain metadata outcome requires recovery.
    ///
    /// # Note on callback bounds
    ///
    /// The callbacks are plain `FnMut`/`FnOnce` closures returning a named
    /// future type and take owned `Vec<u8>` blobs: `AsyncFn*` bounds here
    /// make the resulting future's `Send`-ness non-generalizable over
    /// lifetimes (rustc: "implementation of `Send` is not general enough"),
    /// which would break every downstream `tokio::spawn` of a flush.
    pub async fn flush_owned_with<M, MFut, F, FFut>(
        &self,
        now_ms: u64,
        metadata_writer: M,
        bucket_writer: F,
    ) -> Result<FlushOutcome, BTreeError>
    where
        M: FnOnce(Vec<u8>) -> MFut,
        MFut: Future<Output = Result<(), BoxError>>,
        F: FnMut(BucketObject, Vec<u8>) -> FFut,
        FFut: Future<Output = Result<(), BoxError>>,
    {
        self.flush_concurrent_with(now_ms, 1, usize::MAX, metadata_writer, bucket_writer)
            .await
    }

    /// Like [`Self::flush_owned_with`], uploading up to `concurrency` (clamped
    /// to `1..=64`) dirty buckets at once while bounding aggregate in-flight
    /// serialized payload bytes to `max_in_flight_bytes` (a single bucket
    /// larger than the budget still uploads alone once nothing else is in
    /// flight).
    pub async fn flush_concurrent_with<M, MFut, F, FFut>(
        &self,
        now_ms: u64,
        concurrency: usize,
        max_in_flight_bytes: usize,
        metadata_writer: M,
        mut bucket_writer: F,
    ) -> Result<FlushOutcome, BTreeError>
    where
        M: FnOnce(Vec<u8>) -> MFut,
        MFut: Future<Output = Result<(), BoxError>>,
        F: FnMut(BucketObject, Vec<u8>) -> FFut,
        FFut: Future<Output = Result<(), BoxError>>,
    {
        let concurrency = concurrency.clamp(1, 64);
        self.ensure_ready()?;

        // Prepare the manifest. The caller keeps the index quiescent until all
        // streaming writes and the commit finish.
        let mut meta;
        let committed;
        // Dirty buckets to write, and the versions this flush will have saved.
        let mut uploads = Vec::new();
        let mut saved = Vec::new();
        {
            let writer = self.writer.lock();
            let has_dirty = writer.has_dirty_buckets();
            if !self.has_pending_metadata_flush() {
                if !has_dirty {
                    return Ok(FlushOutcome::default());
                }
                // A bucket object only becomes reachable through the manifest,
                // so dirty buckets always require a metadata commit. Loading
                // can mark buckets dirty (stale-entry repair) without bumping
                // the stats version; force a fresh version in that case.
                self.update_metadata(|m| m.stats.version += 1);
            }
            meta = self.metadata();
            committed = std::mem::take(&mut meta.buckets);
            for (&id, bucket) in &writer.buckets {
                let generation = if bucket.dirty {
                    Some(meta.stats.version)
                } else {
                    committed.get(&id).copied()
                };
                if bucket.entries.is_empty() {
                    saved.push((id, bucket.dirty_version));
                } else if let Some(generation) = generation {
                    meta.buckets.insert(id, generation);
                    if bucket.dirty {
                        uploads.push(id);
                    }
                }
            }
        }
        meta.stats.last_saved = now_ms.max(meta.stats.last_saved);
        // This flush's generation: unique per committed manifest because the
        // stats version increases monotonically and is claimed exactly once.
        let generation = meta.stats.version;

        let mut meta_buf = Vec::with_capacity(256);
        cbor2::to_vec_into(&BTreeIndexRef { metadata: &meta }, &mut meta_buf)
            .map_err(|err| self.serialization_error(err))?;

        let obsolete: Vec<BucketObject> = committed
            .iter()
            .filter(|(id, generation)| meta.buckets.get(id) != Some(generation))
            .map(|(id, generation)| BucketObject {
                bucket_id: *id,
                generation: *generation,
            })
            .collect();

        // Phase 1: write every dirty bucket to its new immutable object. A
        // failure starts no further writes, but waits for those in flight.
        let mut uploads = uploads.into_iter();
        let mut pending = FuturesUnordered::new();
        let mut in_flight_bytes = 0usize;
        let mut staged: Option<BucketPersistenceSnapshot> = None;
        let mut first_error: Option<BTreeError> = None;
        loop {
            while first_error.is_none() && pending.len() < concurrency {
                let next = match staged.take() {
                    Some(snapshot) => Ok(snapshot),
                    None => match uploads.next() {
                        Some(bucket_id) => self.serialize_bucket_snapshot(bucket_id),
                        None => break,
                    },
                };
                let snapshot = match next {
                    Ok(snapshot) => snapshot,
                    Err(err) => {
                        first_error = Some(err);
                        break;
                    }
                };
                let size = snapshot.data.len();
                if !pending.is_empty() && in_flight_bytes.saturating_add(size) > max_in_flight_bytes
                {
                    staged = Some(snapshot);
                    break;
                }
                in_flight_bytes += size;
                saved.push((snapshot.bucket_id, snapshot.dirty_version));
                let object = BucketObject {
                    bucket_id: snapshot.bucket_id,
                    generation,
                };
                let write = bucket_writer(object, snapshot.data);
                pending.push(async move { (size, write.await) });
            }
            let Some((size, result)) = pending.next().await else {
                break;
            };
            in_flight_bytes -= size;
            if let Err(source) = result {
                first_error.get_or_insert_with(|| self.generic_error(source));
            }
        }
        if let Some(err) = first_error {
            return Err(err);
        }

        // Phase 2: the manifest commit — the single atomic point.
        metadata_writer(meta_buf)
            .await
            .map_err(|source| self.generic_error(source))?;

        // Publish the committed state in memory.
        let mut writer = self.writer.lock();
        self.last_saved_version
            .fetch_max(generation, Ordering::Release);
        self.update_metadata(|m| {
            m.stats.last_saved = meta.stats.last_saved.max(m.stats.last_saved);
            m.buckets = meta.buckets;
        });
        for (bucket_id, dirty_version) in saved {
            let bucket = writer.bucket(bucket_id);
            if bucket.dirty_version == dirty_version {
                bucket.dirty = false;
            }
        }

        Ok(FlushOutcome {
            saved: true,
            obsolete,
        })
    }

    /// Returns whether there are dirty buckets pending persistence.
    pub fn has_dirty_buckets(&self) -> bool {
        self.writer.lock().has_dirty_buckets()
    }

    fn serialize_bucket_snapshot(
        &self,
        bucket_id: u32,
    ) -> Result<BucketPersistenceSnapshot, BTreeError> {
        let writer = self.writer.lock();
        let bucket = writer
            .buckets
            .get(&bucket_id)
            .filter(|bucket| bucket.dirty)
            .ok_or_else(|| {
                self.generic_error("bucket changed during flush; exclude concurrent mutations")
            })?;
        let mut data = Vec::with_capacity(bucket.size.clamp(256, 1024 * 1024));
        cbor2::to_vec_into(&BucketView(&bucket.entries), &mut data)
            .map_err(|err| self.serialization_error(err))?;
        Ok(BucketPersistenceSnapshot {
            bucket_id,
            dirty_version: bucket.dirty_version,
            data,
        })
    }

    /// Returns whether metadata has a newer logical version than the last
    /// serialized metadata snapshot.
    pub fn has_pending_metadata_flush(&self) -> bool {
        self.last_saved_version.load(Ordering::Acquire) < self.metadata.read().stats.version
    }
}
