use super::*;
use futures::stream::{self, FuturesUnordered, StreamExt};

impl<T: Tokenizer> BM25Index<T> {
    /// Loads a complete index (metadata and all buckets) in one call.
    ///
    /// This is a convenience wrapper around [`load_metadata`](Self::load_metadata)
    /// followed by [`load_buckets`](Self::load_buckets).
    ///
    /// # Arguments
    ///
    /// * `tokenizer` — tokenizer to attach to the loaded index. It does not
    ///   need to be identical to the one originally used, but queries will
    ///   only be meaningful if the tokenization is compatible.
    /// * `metadata` — reader positioned at the start of the CBOR metadata blob.
    /// * `f` — async function invoked once per referenced [`BucketObject`];
    ///   return `Ok(Some(bytes))` for present buckets or `Ok(None)` to skip.
    ///
    /// # Returns
    ///
    /// The fully-loaded index, or a [`BM25Error`] if metadata could not be
    /// parsed or a bucket failed to load.
    pub async fn load_all<R: Read, F>(tokenizer: T, metadata: R, f: F) -> Result<Self, BM25Error>
    where
        F: AsyncFnMut(BucketObject) -> Result<Option<Vec<u8>>, BoxError>,
    {
        let mut index = Self::load_metadata(tokenizer, metadata)?;
        index.load_buckets(f).await?;
        Ok(index)
    }

    /// Loads all manifest-referenced objects, failing if any is missing.
    /// Legacy layouts still permit holes in their bucket-id range.
    pub async fn load_all_strict<R: Read, F>(
        tokenizer: T,
        metadata: R,
        f: F,
    ) -> Result<Self, BM25Error>
    where
        F: AsyncFnMut(BucketObject) -> Result<Option<Vec<u8>>, BoxError>,
    {
        let mut index = Self::load_metadata(tokenizer, metadata)?;
        index.load_buckets_strict(f).await?;
        Ok(index)
    }

    /// Like [`Self::load_all_strict`], fetching up to `concurrency` (clamped to
    /// `1..=64`) bucket objects in parallel while applying them in ascending
    /// `bucket_id` order.
    pub async fn load_all_strict_concurrent<R: Read, F, Fut>(
        tokenizer: T,
        metadata: R,
        concurrency: usize,
        f: F,
    ) -> Result<Self, BM25Error>
    where
        F: Fn(BucketObject) -> Fut,
        Fut: Future<Output = Result<Option<Vec<u8>>, BoxError>>,
    {
        let mut index = Self::load_metadata(tokenizer, metadata)?;
        index.load_buckets_strict_concurrent(concurrency, f).await?;
        Ok(index)
    }

    /// Loads only the index metadata, returning an empty shell.
    ///
    /// The returned index contains the correct configuration, statistics and
    /// id watermarks, but no postings or `doc_tokens`. Call
    /// [`load_buckets`](Self::load_buckets) afterwards to populate the inverted
    /// index (possibly on demand, or only for a subset of buckets).
    ///
    /// Manifest entries get clean placeholders. The shell preserves persisted
    /// statistics in `metadata()` / `stats()`, while `len()` is zero. Mutations
    /// are refused until every referenced bucket has been loaded; compaction
    /// is a no-op. A clean shell's metadata can still be persisted safely.
    pub fn load_metadata<R: Read>(tokenizer: T, r: R) -> Result<Self, BM25Error> {
        let decoded: BM25IndexForLoad =
            cbor2::from_reader(r).map_err(|err| BM25Error::Serialization {
                name: "unknown".to_string(),
                source: err.into(),
            })?;
        let legacy_format = decoded.metadata.buckets.is_none();
        let mut metadata = BM25Metadata {
            name: decoded.metadata.name,
            config: decoded.metadata.config,
            stats: decoded.metadata.stats,
            buckets: decoded.metadata.buckets.unwrap_or_default(),
        };
        metadata.config.clamp();
        let max_bucket_id = AtomicU32::new(metadata.stats.max_bucket_id);
        let max_document_id = AtomicU64::new(metadata.stats.max_document_id);
        let search_count = AtomicU64::new(metadata.stats.search_count);
        let last_saved_version = AtomicU64::new(metadata.stats.version);

        // A flush rebuilds the manifest from the in-memory bucket map, so
        // every referenced bucket needs a placeholder that keeps its
        // committed generation until `load_buckets` replaces it.
        let buckets: DashMap<u32, Bucket> = metadata
            .buckets
            .keys()
            .map(|bucket_id| (*bucket_id, Bucket::default()))
            .chain([(0, Bucket::default())])
            .collect();

        let unloaded_buckets = metadata.buckets.keys().copied().collect();
        Ok(BM25Index {
            name: metadata.name.clone(),
            tokenizer,
            config: metadata.config.clone(),
            doc_tokens: DashMap::default(),
            postings: DashMap::new(),
            buckets,
            metadata: RwLock::new(metadata),
            max_bucket_id,
            max_document_id,
            search_count,
            last_saved_version,
            // No document is loaded yet; `load_buckets` seeds this from the
            // documents it actually loads. The persisted
            // `stats.avg_doc_tokens` is not carried over — it would disagree
            // with an empty `doc_tokens` until then.
            total_tokens: AtomicU64::new(0),
            mutation_gate: RwLock::new(()),
            doc_locks: std::array::from_fn(|_| Mutex::new(())),
            load_state: LoadState::MetadataOnly,
            legacy_format,
            unloaded_buckets,
        })
    }

    /// Populates the inverted index from previously persisted buckets.
    ///
    /// Intended to be called right after [`load_metadata`](Self::load_metadata).
    /// When the loaded metadata carries a bucket manifest, `f` is invoked once
    /// per referenced [`BucketObject`]; without a manifest (data persisted by
    /// a pre-manifest release) every bucket id in `0..=max_bucket_id` is
    /// probed at generation `0` (the legacy object). Returning `Ok(None)`
    /// leaves that bucket unloaded. Partial indexes are read-only: insert and
    /// flush return errors, remove/purge do nothing, and compaction is a no-op.
    /// A later call may load the remaining buckets; `is_fully_loaded()` reports
    /// when mutation is allowed. Use `load_buckets_strict` when missing objects
    /// must fail the load instead of producing a partial index.
    ///
    /// After this call, `total_tokens` — and therefore the average document
    /// length derived from it — reflects exactly the documents that were
    /// loaded.
    ///
    /// Posting entries that reference a document with no token count in any
    /// loaded bucket are pruned and the affected buckets are marked dirty, so
    /// the next [`flush`](Self::flush) persists the cleanup. The same applies
    /// to a token present in more than one legacy bucket object (a leftover
    /// of the pre-manifest flush protocol): the copy in the highest-numbered
    /// bucket wins and the stale copy is dropped.
    pub async fn load_buckets<F>(&mut self, f: F) -> Result<(), BM25Error>
    where
        F: AsyncFnMut(BucketObject) -> Result<Option<Vec<u8>>, BoxError>,
    {
        self.load_buckets_impl(f, false).await
    }

    /// Like `load_buckets`, but a missing manifest object is an error.
    pub async fn load_buckets_strict<F>(&mut self, f: F) -> Result<(), BM25Error>
    where
        F: AsyncFnMut(BucketObject) -> Result<Option<Vec<u8>>, BoxError>,
    {
        self.load_buckets_impl(f, true).await
    }

    /// Like [`Self::load_buckets_strict`], fetching up to `concurrency`
    /// (clamped to `1..=64`) bucket objects in parallel while applying them in
    /// ascending `bucket_id` order.
    pub async fn load_buckets_strict_concurrent<F, Fut>(
        &mut self,
        concurrency: usize,
        f: F,
    ) -> Result<(), BM25Error>
    where
        F: Fn(BucketObject) -> Fut,
        Fut: Future<Output = Result<Option<Vec<u8>>, BoxError>>,
    {
        let concurrency = concurrency.clamp(1, 64);
        let (legacy, objects) = self.prepare_bucket_load()?;
        let mut loaded_bucket_ids: Vec<u32> = Vec::new();
        let f = &f;
        let mut fetches = stream::iter(objects)
            .map(|object| async move { (object, f(object).await) })
            .buffered(concurrency);
        while let Some((object, result)) = fetches.next().await {
            let data = result.map_err(|err| BM25Error::Generic {
                name: self.name.clone(),
                source: err,
            })?;
            self.apply_loaded_bucket(object, data, legacy, true, &mut loaded_bucket_ids)?;
        }
        self.finish_bucket_load(legacy, &loaded_bucket_ids);
        Ok(())
    }

    fn prepare_bucket_load(&mut self) -> Result<(bool, Vec<BucketObject>), BM25Error> {
        // A failed/cancelled load cannot leave a writable half-populated index.
        self.load_state = LoadState::Partial;

        let manifest = { self.metadata.read().buckets.clone() };
        let legacy = self.legacy_format;
        let objects: Vec<BucketObject> = if legacy {
            let max_bucket_id = self.max_bucket_id.load(Ordering::Relaxed);
            if max_bucket_id > MAX_LEGACY_BUCKET_ID {
                return Err(BM25Error::Generic {
                    name: self.name.clone(),
                    source: format!(
                        "legacy metadata max_bucket_id {max_bucket_id} exceeds the supported \
                         scan range {MAX_LEGACY_BUCKET_ID}; the metadata is corrupted"
                    )
                    .into(),
                });
            }
            (0..=max_bucket_id)
                .map(|bucket_id| BucketObject {
                    bucket_id,
                    generation: 0,
                })
                .collect()
        } else {
            manifest
                .iter()
                .map(|(bucket_id, generation)| BucketObject {
                    bucket_id: *bucket_id,
                    generation: *generation,
                })
                .collect()
        };
        Ok((legacy, objects))
    }

    fn apply_loaded_bucket(
        &mut self,
        object: BucketObject,
        data: Option<Vec<u8>>,
        legacy: bool,
        strict: bool,
        loaded_bucket_ids: &mut Vec<u32>,
    ) -> Result<(), BM25Error> {
        let i = object.bucket_id;
        if data.is_none() && !legacy {
            if strict {
                return Err(BM25Error::Generic {
                    name: self.name.clone(),
                    source: format!(
                        "missing referenced bucket {} generation {}",
                        object.bucket_id, object.generation
                    )
                    .into(),
                });
            }
            self.buckets.entry(i).or_default();
            return Ok(());
        }
        if let Some(data) = data {
            loaded_bucket_ids.push(i);
            let bucket: BucketOwned =
                cbor2::from_reader(&data[..]).map_err(|err| BM25Error::Serialization {
                    name: self.name.clone(),
                    source: err.into(),
                })?;

            let mut b = Bucket {
                size: data.len(),
                ..Default::default()
            };
            if !bucket.doc_tokens.is_empty() {
                b.doc_ids = bucket.doc_tokens.keys().copied().collect();
                for (doc_id, token_count) in bucket.doc_tokens {
                    let previous = self.doc_tokens.insert(doc_id, token_count).unwrap_or(0);
                    let total = self.total_tokens.get_mut();
                    *total = total
                        .saturating_sub(previous as u64)
                        .saturating_add(token_count as u64);
                }
            }

            if !bucket.postings.is_empty() {
                b.tokens.reserve(bucket.postings.len());
                for (token, mut posting) in bucket.postings {
                    let token = SharedToken::new(token);
                    posting.0 = i;
                    if let Some(previous) = self.postings.insert(token.clone(), posting) {
                        let previous_bucket_id = previous.0;
                        if previous_bucket_id != i
                            && let Some(mut previous_bucket) =
                                self.buckets.get_mut(&previous_bucket_id)
                            && previous_bucket.tokens.remove(&token)
                        {
                            let previous_size = cbor_serialized_size(&(&token, &previous)) + 2;
                            previous_bucket.size =
                                previous_bucket.size.saturating_sub(previous_size);
                            previous_bucket.mark_dirty();
                        }
                    }

                    b.tokens.insert(token);
                }
            }

            self.buckets.insert(i, b);
            self.unloaded_buckets.remove(&i);
        }
        Ok(())
    }

    fn finish_bucket_load(&mut self, legacy: bool, loaded_bucket_ids: &[u32]) {
        let mut doc_ids_by_bucket: FxHashMap<u32, FxHashSet<u64>> = FxHashMap::default();
        let mut referenced: FxHashSet<u64> = FxHashSet::default();
        let mut removals = Removals::default();
        for mut entry in self.postings.iter_mut() {
            let (token, posting) = entry.pair_mut();
            let doc_ids = doc_ids_by_bucket.entry(posting.0).or_default();
            removals.retain(token, posting, |(id, _)| {
                let live = self.doc_tokens.contains_key(id);
                if live {
                    referenced.insert(*id);
                    doc_ids.insert(*id);
                }
                live
            });
        }
        self.settle_removals(removals, None);
        self.doc_tokens.retain(|id, _| referenced.contains(id));

        let bucket_ids: Vec<u32> = self.buckets.iter().map(|b| *b.key()).collect();
        for bucket_id in bucket_ids {
            if let Some(mut bucket) = self.buckets.get_mut(&bucket_id) {
                let doc_ids = doc_ids_by_bucket.remove(&bucket_id).unwrap_or_default();
                if bucket.doc_ids != doc_ids {
                    bucket.doc_ids = doc_ids;
                    bucket.mark_dirty();
                }
            }
        }

        let total_tokens: u64 = self
            .doc_tokens
            .iter()
            .fold(0u64, |acc, r| acc.saturating_add(*r.value() as u64));
        self.total_tokens.store(total_tokens, Ordering::Relaxed);

        self.load_state = if self.unloaded_buckets.is_empty() {
            LoadState::Complete
        } else {
            LoadState::Partial
        };

        if legacy && !loaded_bucket_ids.is_empty() {
            self.update_metadata(|m| {
                m.buckets = loaded_bucket_ids.iter().map(|id| (*id, 0)).collect();
            });
        }
        self.legacy_format = false;
    }

    async fn load_buckets_impl<F>(&mut self, mut f: F, strict: bool) -> Result<(), BM25Error>
    where
        F: AsyncFnMut(BucketObject) -> Result<Option<Vec<u8>>, BoxError>,
    {
        let (legacy, objects) = self.prepare_bucket_load()?;
        let mut loaded_bucket_ids: Vec<u32> = Vec::new();
        for object in objects {
            let data = f(object).await.map_err(|err| BM25Error::Generic {
                name: self.name.clone(),
                source: err,
            })?;
            self.apply_loaded_bucket(object, data, legacy, strict, &mut loaded_bucket_ids)?;
        }
        self.finish_bucket_load(legacy, &loaded_bucket_ids);
        Ok(())
    }

    /// Persists metadata and every currently-dirty bucket.
    ///
    /// This is a convenience wrapper around [`flush_with`](Self::flush_with)
    /// that writes and flushes the metadata writer. A generic `Write` cannot
    /// guarantee atomic replacement or fsync: use `flush_with` with a durable
    /// commit callback for files/object stores. Never truncate a committed
    /// metadata file before calling this method; a clean flush invokes no writes.
    ///
    /// # Arguments
    ///
    /// * `metadata` — writer that receives the CBOR-encoded metadata blob.
    /// * `now_ms` — wall-clock time stored in `stats.last_saved`.
    /// * `f` — async function used to persist each dirty bucket.
    ///
    /// # Returns
    ///
    /// See [`flush_with`](Self::flush_with).
    pub async fn flush<W: Write, F, Fut>(
        &self,
        metadata: W,
        now_ms: u64,
        f: F,
    ) -> Result<FlushOutcome, BM25Error>
    where
        F: FnMut(BucketObject, Vec<u8>) -> Fut,
        Fut: Future<Output = Result<(), BoxError>>,
    {
        self.flush_with(
            now_ms,
            move |data: Vec<u8>| {
                let mut metadata = metadata;
                async move {
                    metadata.write_all(&data)?;
                    metadata.flush()?;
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
    /// committed manifest references it. The metadata (carrying the manifest
    /// `bucket_id -> generation`) is written last; that single write is the
    /// atomic commit point:
    ///
    /// * A crash or error **before** the metadata commit leaves the new
    ///   bucket objects as unreferenced garbage. A loader still sees the
    ///   previous manifest — a complete, consistent snapshot. Nothing is
    ///   lost; a retry can reuse the uncommitted generation.
    /// * **After** the commit, the objects replaced by this flush are
    ///   garbage. They are returned as [`FlushOutcome::obsolete`] for the
    ///   caller to delete best-effort; a failed deletion only leaks space.
    ///
    /// [`compact_buckets`](Self::compact_buckets) needs no special write
    /// ordering under this protocol: the repacked layout becomes visible
    /// atomically with the manifest commit, and every pre-compaction object
    /// is reported as obsolete.
    ///
    /// # Concurrency
    ///
    /// The caller must not run a flush concurrently with mutations,
    /// compaction, or another flush (see the [`BM25Index`] concurrency
    /// contract). Dirty versions and metadata are captured first, then each
    /// bucket is serialized and uploaded in turn. Only one payload is buffered
    /// at a time; all map guards are released before each callback is awaited.
    ///
    /// # Arguments
    ///
    /// * `now_ms` — wall-clock time stored in `stats.last_saved`.
    /// * `metadata_f` — async function that durably persists the CBOR
    ///   metadata blob; it must return `Ok(())` only after the write is
    ///   durable, because it is the commit point.
    /// * `f` — async function invoked once per dirty bucket with the target
    ///   [`BucketObject`] and the CBOR payload. It must create/overwrite the
    ///   object addressed by `(bucket_id, generation)`.
    ///
    /// # Returns
    ///
    /// * `Ok(outcome)` with [`FlushOutcome::saved`] `== false` when the index
    ///   was already fully persisted (no callback was invoked).
    /// * `Ok(outcome)` with `saved == true` after a successful commit;
    ///   [`FlushOutcome::obsolete`] lists the replaced bucket objects.
    /// * `Err` on serialization failure or a failed callback. If the metadata
    ///   callback reports an uncertain outcome after writing, reopen from the
    ///   durable metadata rather than assuming the commit did not happen.
    pub async fn flush_with<M, MFut, F, FFut>(
        &self,
        now_ms: u64,
        metadata_f: M,
        f: F,
    ) -> Result<FlushOutcome, BM25Error>
    where
        M: FnOnce(Vec<u8>) -> MFut,
        MFut: Future<Output = Result<(), BoxError>>,
        F: FnMut(BucketObject, Vec<u8>) -> FFut,
        FFut: Future<Output = Result<(), BoxError>>,
    {
        self.flush_concurrent_with(now_ms, 1, usize::MAX, metadata_f, f)
            .await
    }

    /// Like [`Self::flush_with`], uploading up to `concurrency` (clamped to
    /// `1..=64`) dirty buckets concurrently within `max_in_flight_bytes`.
    pub async fn flush_concurrent_with<M, MFut, F, FFut>(
        &self,
        now_ms: u64,
        concurrency: usize,
        max_in_flight_bytes: usize,
        metadata_f: M,
        mut f: F,
    ) -> Result<FlushOutcome, BM25Error>
    where
        M: FnOnce(Vec<u8>) -> MFut,
        MFut: Future<Output = Result<(), BoxError>>,
        F: FnMut(BucketObject, Vec<u8>) -> FFut,
        FFut: Future<Output = Result<(), BoxError>>,
    {
        let concurrency = concurrency.clamp(1, 64);
        let max_in_flight_bytes = max_in_flight_bytes.max(1);
        let has_dirty = self.has_dirty_buckets();
        if has_dirty || self.load_state == LoadState::Partial {
            self.require_loaded()?;
        }
        if !has_dirty && !self.has_pending_metadata_flush() {
            return Ok(FlushOutcome::default());
        }

        if has_dirty && !self.has_pending_metadata_flush() {
            self.update_metadata(|m| m.stats.version += 1);
        }

        let mut meta = self.metadata();
        meta.stats.last_saved = now_ms.max(meta.stats.last_saved);
        let generation = meta.stats.version;

        let tail = self.max_bucket_id.load(Ordering::Relaxed);
        let committed = meta.buckets.clone();
        let mut dirty = Vec::new();
        let mut emptied = Vec::new();
        let mut manifest = BTreeMap::new();
        for bucket in self.buckets.iter() {
            let id = *bucket.key();
            if bucket.tokens.is_empty()
                && id != tail
                && (bucket.is_dirty() || self.load_state == LoadState::Complete)
            {
                emptied.push(id);
            } else if !bucket.is_dirty() {
                if let Some(committed_generation) = committed.get(&id) {
                    manifest.insert(id, *committed_generation);
                }
            } else {
                dirty.push((id, bucket.dirty_version));
                manifest.insert(id, generation);
            }
        }
        dirty.sort_unstable_by_key(|(id, _)| *id);
        meta.buckets = manifest.clone();

        let mut meta_buf = Vec::with_capacity(256);
        cbor2::to_writer(&BM25IndexRef { metadata: &meta }, &mut meta_buf).map_err(|err| {
            BM25Error::Serialization {
                name: self.name.clone(),
                source: err.into(),
            }
        })?;

        let obsolete: Vec<BucketObject> = committed
            .iter()
            .filter(|(id, generation)| manifest.get(id) != Some(generation))
            .map(|(id, generation)| BucketObject {
                bucket_id: *id,
                generation: *generation,
            })
            .collect();

        // Phase 1: write every dirty bucket to its new immutable object.
        if concurrency == 1 {
            for &(bucket_id, _) in &dirty {
                let buf = self
                    .serialize_bucket(bucket_id)?
                    .ok_or_else(|| BM25Error::Generic {
                        name: self.name.clone(),
                        source:
                            "bucket changed during flush; caller must exclude concurrent mutations"
                                .into(),
                    })?;
                f(
                    BucketObject {
                        bucket_id,
                        generation,
                    },
                    buf,
                )
                .await
                .map_err(|source| BM25Error::Generic {
                    name: self.name.clone(),
                    source,
                })?;
            }
        } else {
            let mut pending = FuturesUnordered::new();
            let mut offset = 0usize;
            let mut in_flight_bytes = 0usize;
            let mut staged: Option<(u32, Vec<u8>)> = None;
            let mut first_error: Option<BM25Error> = None;

            while offset < dirty.len() || staged.is_some() || !pending.is_empty() {
                while first_error.is_none()
                    && pending.len() < concurrency
                    && (staged.is_some() || offset < dirty.len())
                {
                    let (bucket_id, buf) = match staged.take() {
                        Some(pair) => pair,
                        None => {
                            let bucket_id = dirty[offset].0;
                            offset += 1;
                            match self.serialize_bucket(bucket_id) {
                                Ok(Some(buf)) => (bucket_id, buf),
                                Ok(None) => {
                                    first_error = Some(BM25Error::Generic {
                                        name: self.name.clone(),
                                        source: "bucket changed during flush; caller must exclude concurrent mutations"
                                            .into(),
                                    });
                                    break;
                                }
                                Err(err) => {
                                    first_error = Some(err);
                                    break;
                                }
                            }
                        }
                    };
                    let size = buf.len();
                    if !pending.is_empty()
                        && in_flight_bytes.saturating_add(size) > max_in_flight_bytes
                    {
                        staged = Some((bucket_id, buf));
                        break;
                    }
                    let fut = f(
                        BucketObject {
                            bucket_id,
                            generation,
                        },
                        buf,
                    );
                    pending.push(async move { (size, fut.await) });
                    in_flight_bytes = in_flight_bytes.saturating_add(size);
                }
                if let Some((size, result)) = pending.next().await {
                    in_flight_bytes = in_flight_bytes.saturating_sub(size);
                    if let Err(source) = result
                        && first_error.is_none()
                    {
                        first_error = Some(BM25Error::Generic {
                            name: self.name.clone(),
                            source,
                        });
                    }
                } else if first_error.is_some() {
                    break;
                }
            }
            if let Some(err) = first_error {
                return Err(err);
            }
        }

        // Phase 2: the manifest commit — the single atomic point.
        metadata_f(meta_buf)
            .await
            .map_err(|err| BM25Error::Generic {
                name: self.name.clone(),
                source: err,
            })?;

        // Publish the committed state in memory.
        self.last_saved_version
            .fetch_max(generation, Ordering::Release);
        self.update_metadata(|m| {
            m.stats.last_saved = meta.stats.last_saved.max(m.stats.last_saved);
            m.buckets = manifest;
        });
        for (bucket_id, version) in dirty {
            self.mark_bucket_saved(bucket_id, version);
        }
        for bucket_id in emptied {
            self.buckets
                .remove_if(&bucket_id, |_, bucket| bucket.tokens.is_empty());
        }

        Ok(FlushOutcome {
            saved: true,
            obsolete,
        })
    }

    /// Returns whether there are dirty buckets pending persistence.
    pub fn has_dirty_buckets(&self) -> bool {
        self.buckets.iter().any(|b| b.is_dirty())
    }

    /// Returns whether metadata has a newer logical version than the last
    /// serialized metadata snapshot.
    pub fn has_pending_metadata_flush(&self) -> bool {
        let current_version = { self.metadata.read().stats.version };
        self.last_saved_version.load(Ordering::Acquire) < current_version
    }

    /// Serializes one bucket, dropping every DashMap guard before returning
    /// so no lock is held across the caller's async persistence call.
    /// Returns `Ok(None)` when the bucket no longer exists or is no longer
    /// dirty and should be skipped.
    ///
    /// The serialized content is also the truth for two pieces of bucket
    /// bookkeeping that are only estimated between flushes: `size` becomes
    /// the payload's exact length (what a reload sets it to as well) and
    /// `doc_ids` becomes exactly the set of documents whose token count the
    /// payload carries.
    fn serialize_bucket(&self, bucket_id: u32) -> Result<Option<Vec<u8>>, BM25Error> {
        let mut bucket = match self.buckets.get_mut(&bucket_id) {
            Some(b) if b.is_dirty() => b,
            _ => return Ok(None),
        };

        let mut referenced_doc_ids = FxHashSet::default();
        let postings: FxHashMap<_, _> = bucket
            .tokens
            .iter()
            .filter_map(|k| {
                let posting = self.postings.get(k)?;
                if posting.0 != bucket_id {
                    return None;
                }
                for (doc_id, _) in posting.1.iter() {
                    referenced_doc_ids.insert(*doc_id);
                }
                Some((k, posting))
            })
            .collect();

        let doc_tokens: FxHashMap<_, _> = referenced_doc_ids
            .iter()
            .filter_map(|id| self.doc_tokens.get(id).map(|v| (*id, *v)))
            .collect();

        let mut buf = Vec::with_capacity(4096);
        cbor2::to_writer(
            &BucketRef {
                postings: &postings,
                doc_tokens: &doc_tokens,
            },
            &mut buf,
        )
        .map_err(|err| BM25Error::Serialization {
            name: self.name.clone(),
            source: err.into(),
        })?;
        drop(postings);

        bucket.doc_ids = doc_tokens.into_keys().collect();
        bucket.size = buf.len();
        Ok(Some(buf))
    }

    /// Records that `bucket_id` was persisted at `snapshot_version`.
    ///
    /// Marks a captured version clean only after the manifest commit. Failed
    /// or cancelled writes leave every captured version retryable; callers
    /// must still exclude concurrent mutations for the whole flush.
    fn mark_bucket_saved(&self, bucket_id: u32, snapshot_version: u64) {
        if let Some(mut b) = self.buckets.get_mut(&bucket_id) {
            b.saved_version = b.saved_version.max(snapshot_version);
        }
    }
}
