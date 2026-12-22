use super::{
    bucket::{Bucket, FORMAT},
    legacy::{Legacy, LegacyBucket, MAX_BUCKET_ID},
    *,
};
use futures::stream::{self, FuturesUnordered, StreamExt};
use std::{
    future::Future,
    io::{Read, Write},
};

#[derive(Serialize)]
struct Root<'a> {
    metadata: &'a BM25Metadata,
}

/// Tells metadata without a manifest, written by the oldest releases, from
/// metadata with an empty one.
#[derive(Deserialize)]
struct RootForLoad {
    metadata: MetadataForLoad,
}

#[derive(Deserialize)]
struct MetadataForLoad {
    name: String,
    config: BM25Config,
    stats: BM25Stats,
    #[serde(default, deserialize_with = "manifest_for_load")]
    buckets: Option<BTreeMap<u32, u64>>,
}

// Only a missing field selects legacy probing. A present field must be a map.
fn manifest_for_load<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<BTreeMap<u32, u64>>, D::Error> {
    BTreeMap::deserialize(deserializer).map(Some)
}

impl<T: Tokenizer> BM25Index<T> {
    /// Loads a complete index.
    ///
    /// Buckets written before 0.15, which were split by token instead of by
    /// document, are converted in memory; the next [`flush_with`] replaces
    /// them. Releases before 0.15 cannot read an index written by this one.
    ///
    /// # Arguments
    ///
    /// * `tokenizer` — must split text the way the index was built with.
    /// * `metadata` — reader positioned at the start of the metadata blob.
    /// * `concurrency` — how many buckets to fetch at a time (`1..=64`).
    /// * `f` — fetches one [`BucketObject`], `None` if it does not exist.
    ///
    /// # Errors
    ///
    /// Fails if the metadata or a bucket cannot be read, or if an object that
    /// the manifest references is missing.
    ///
    /// [`flush_with`]: Self::flush_with
    pub async fn load_all<R: Read, F, Fut>(
        tokenizer: T,
        metadata: R,
        concurrency: usize,
        f: F,
    ) -> Result<Self, BM25Error>
    where
        F: Fn(BucketObject) -> Fut,
        Fut: Future<Output = Result<Option<Vec<u8>>, BoxError>>,
    {
        let RootForLoad { metadata } =
            cbor2::from_reader(metadata).map_err(|err| BM25Error::Serialization {
                name: "unknown".to_string(),
                source: err.into(),
            })?;
        let mut index = Self::new(metadata.name, tokenizer, Some(metadata.config));
        index.search_count = AtomicU64::new(metadata.stats.search_count);
        let mut state = State {
            saved_version: metadata.stats.version,
            ..Default::default()
        };

        let has_manifest = metadata.buckets.is_some();
        let manifest = match metadata.buckets {
            Some(manifest) => manifest,
            None if metadata.stats.max_bucket_id > MAX_BUCKET_ID => {
                return Err(index.error(format!(
                    "legacy metadata max_bucket_id {} exceeds the supported scan range \
                     {MAX_BUCKET_ID}; the metadata is corrupted",
                    metadata.stats.max_bucket_id
                )));
            }
            None => (0..=metadata.stats.max_bucket_id)
                .map(|bucket_id| (bucket_id, 0))
                .collect(),
        };
        state.stats = metadata.stats;

        let mut legacy = Legacy::default();
        let f = &f;
        let mut fetches = stream::iter(manifest)
            .map(|(bucket_id, generation)| {
                let object = BucketObject {
                    bucket_id,
                    generation,
                };
                async move { (object, f(object).await) }
            })
            .buffered(concurrency.clamp(1, 64));
        while let Some((object, data)) = fetches.next().await {
            let BucketObject {
                bucket_id,
                generation,
            } = object;
            let Some(data) = data.map_err(|err| index.error(err))? else {
                if has_manifest {
                    return Err(index.error(format!(
                        "missing referenced bucket {bucket_id} generation {generation}"
                    )));
                }
                continue;
            };
            state.manifest.insert(bucket_id, generation);
            if data.first() == Some(&FORMAT) {
                let bucket =
                    Bucket::decode(&data).map_err(|err| index.corrupt(bucket_id, err.into()))?;
                state.add_loaded(bucket_id, bucket);
            } else {
                let bucket: LegacyBucket =
                    cbor2::from_slice(&data).map_err(|err| index.corrupt(bucket_id, err.into()))?;
                legacy.add(bucket);
            }
        }
        drop(fetches);

        for bucket in legacy.into_buckets(index.config.bucket_overload_size) {
            let bucket_id = state.buckets.last_key_value().map_or(0, |(id, _)| id + 1);
            state.add_loaded(bucket_id, bucket);
        }
        let stored: usize = state.buckets.values().map(|bucket| bucket.live).sum();
        if state.docs.len() != stored {
            return Err(index.error("a document is stored twice"));
        }
        index.state = RwLock::new(state);
        Ok(index)
    }

    fn corrupt(&self, bucket_id: u32, source: BoxError) -> BM25Error {
        BM25Error::Serialization {
            name: self.name.clone(),
            source: format!("bucket {bucket_id}: {source}").into(),
        }
    }

    /// Writes the changes since the last flush, buckets one at a time, and
    /// then the metadata to `metadata`.
    ///
    /// A generic `Write` cannot guarantee atomic replacement or fsync: use
    /// [`flush_with`](Self::flush_with) with a durable commit callback for
    /// files and object stores. Never truncate a committed metadata file
    /// before calling this method; without changes nothing is written.
    pub async fn flush<W: Write, F, Fut>(
        &self,
        mut metadata: W,
        now_ms: u64,
        f: F,
    ) -> Result<FlushOutcome, BM25Error>
    where
        F: FnMut(BucketObject, Vec<u8>) -> Fut,
        Fut: Future<Output = Result<(), BoxError>>,
    {
        self.flush_with(
            now_ms,
            1,
            async |data: Vec<u8>| {
                metadata.write_all(&data)?;
                metadata.flush()?;
                Ok(())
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
    /// Every dirty bucket is written to a **fresh** object keyed by
    /// `(bucket_id, generation)` — the generation is this flush's metadata
    /// version, so an object is never mutated once a committed manifest
    /// references it. The metadata is written last; that single write is the
    /// atomic commit point:
    ///
    /// * A crash or error **before** it leaves the new objects as
    ///   unreferenced garbage. A loader still sees the previous manifest — a
    ///   complete, consistent snapshot. Nothing is lost; a retry can reuse the
    ///   uncommitted generation.
    /// * **After** it, the objects replaced by this flush are garbage. They
    ///   are returned as [`FlushOutcome::obsolete`] for the caller to delete
    ///   best-effort; a failed deletion only leaks space.
    ///
    /// The caller must not run a flush concurrently with mutations,
    /// compaction, or another flush (see the [`BM25Index`] concurrency
    /// contract). No lock is held while a callback runs.
    ///
    /// # Arguments
    ///
    /// * `now_ms` — wall-clock time stored in `stats.last_saved`.
    /// * `concurrency` — how many buckets to write at a time (`1..=64`), which
    ///   is also how many encoded buckets are in memory.
    /// * `metadata_f` — durably persists the metadata blob; it must return
    ///   `Ok(())` only after the write is durable, because it is the commit
    ///   point.
    /// * `f` — creates or overwrites the object addressed by the
    ///   [`BucketObject`] with the payload.
    ///
    /// # Errors
    ///
    /// Fails if a callback does. If the metadata callback reports an uncertain
    /// outcome after writing, reopen from the durable metadata rather than
    /// assuming the commit did not happen.
    pub async fn flush_with<M, MFut, F, FFut>(
        &self,
        now_ms: u64,
        concurrency: usize,
        metadata_f: M,
        mut f: F,
    ) -> Result<FlushOutcome, BM25Error>
    where
        M: FnOnce(Vec<u8>) -> MFut,
        MFut: Future<Output = Result<(), BoxError>>,
        F: FnMut(BucketObject, Vec<u8>) -> FFut,
        FFut: Future<Output = Result<(), BoxError>>,
    {
        let Some((metadata, dirty, obsolete)) = self.begin_flush(now_ms) else {
            return Ok(FlushOutcome::default());
        };
        let generation = metadata.stats.version;
        let mut data = Vec::with_capacity(256);
        cbor2::to_vec_into(
            &Root {
                metadata: &metadata,
            },
            &mut data,
        )
        .map_err(|err| BM25Error::Serialization {
            name: self.name.clone(),
            source: err.into(),
        })?;

        let mut queue = dirty.iter();
        let mut writes = FuturesUnordered::new();
        let mut failure = None;
        loop {
            while failure.is_none()
                && writes.len() < concurrency.clamp(1, 64)
                && let Some((bucket_id, version)) = queue.next()
            {
                match self.encode_bucket(*bucket_id, *version) {
                    Some(data) => writes.push(f(
                        BucketObject {
                            bucket_id: *bucket_id,
                            generation,
                        },
                        data,
                    )),
                    None => {
                        failure = Some(
                            "bucket changed during flush; caller must exclude concurrent mutations"
                                .into(),
                        );
                    }
                }
            }
            // After a failure, writes in progress still run to their end: an
            // abandoned one could land on top of a retry.
            match writes.next().await {
                Some(Ok(())) => {}
                Some(Err(err)) => failure = failure.or(Some(err)),
                None => break,
            }
        }
        if let Some(err) = failure {
            return Err(self.error(err));
        }

        // The single atomic point.
        metadata_f(data).await.map_err(|err| self.error(err))?;

        let mut state = self.state.write();
        state.saved_version = generation;
        state.stats.last_saved = metadata.stats.last_saved;
        state.manifest = metadata.buckets;
        for (bucket_id, version) in dirty {
            if let Some(bucket) = state.buckets.get_mut(&bucket_id) {
                bucket.saved = version;
            }
        }
        Ok(FlushOutcome {
            saved: true,
            obsolete,
        })
    }

    /// Decides what a flush writes: the metadata to commit, the ids and
    /// versions of the dirty buckets, and the objects the commit replaces.
    #[allow(clippy::type_complexity)]
    fn begin_flush(
        &self,
        now_ms: u64,
    ) -> Option<(BM25Metadata, Vec<(u32, u64)>, Vec<BucketObject>)> {
        let state = &mut *self.state.write();
        state.repack(self.config.bucket_overload_size, true);
        let dirty: Vec<(u32, u64)> = state
            .buckets
            .iter()
            .filter(|(_, bucket)| bucket.is_dirty())
            .map(|(id, bucket)| (*id, bucket.version))
            .collect();
        if state.stats.version <= state.saved_version {
            if dirty.is_empty() && !state.has_retired_buckets() {
                return None;
            }
            // A new layout without a logical change still needs a generation
            // of its own.
            state.stats.version = state.saved_version + 1;
        }

        let mut metadata = self.metadata_of(state);
        metadata.stats.last_saved = now_ms.max(metadata.stats.last_saved);
        metadata.buckets = state
            .buckets
            .iter()
            .map(|(id, bucket)| match state.manifest.get(id) {
                Some(generation) if !bucket.is_dirty() => (*id, *generation),
                _ => (*id, metadata.stats.version),
            })
            .collect();
        let obsolete = state
            .manifest
            .iter()
            .filter(|(id, generation)| metadata.buckets.get(id) != Some(generation))
            .map(|(id, generation)| BucketObject {
                bucket_id: *id,
                generation: *generation,
            })
            .collect();
        Some((metadata, dirty, obsolete))
    }

    fn encode_bucket(&self, bucket_id: u32, version: u64) -> Option<Vec<u8>> {
        let state = self.state.read();
        let bucket = state.buckets.get(&bucket_id)?;
        (bucket.version == version).then(|| bucket.encode())
    }

    /// Returns whether there are changes to flush.
    pub fn has_pending_flush(&self) -> bool {
        let state = self.state.read();
        state.stats.version > state.saved_version
            || state.has_dirty_buckets()
            || state.has_retired_buckets()
    }
}

impl State {
    fn add_loaded(&mut self, bucket_id: u32, bucket: Bucket) {
        self.total_tokens += bucket
            .lengths
            .iter()
            .map(|length| *length as u64)
            .sum::<u64>();
        self.buckets.insert(bucket_id, bucket);
        self.locate_from(bucket_id, 0);
    }
}
