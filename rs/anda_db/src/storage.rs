use async_compression::tokio::{bufread::ZstdDecoder, write::ZstdEncoder};
use bytes::Bytes;
use cbor2::{from_slice, to_writer};
use futures::{
    StreamExt, TryStreamExt,
    future::{BoxFuture, FutureExt},
    stream::BoxStream,
};
use moka::future::Cache;
use object_store::{
    GetOptions, ObjectMeta, ObjectStore, ObjectStoreExt, PutOptions, PutResult, UpdateVersion,
    buffered::{BufReader, BufWriter},
    path::Path,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    collections::hash_map::DefaultHasher,
    hash::{Hash, Hasher},
    io,
    pin::Pin,
    sync::{
        Arc, Weak,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
};

pub use object_store::PutMode;

use crate::error::DBError;

/// Number of write-generation stripes used to validate cache entries.
///
/// A fixed-size table avoids an unbounded per-path generation map. Hash
/// collisions only cause an extra cache miss; they cannot serve stale data.
const CACHE_WRITE_SEQ_STRIPES: usize = 4096;

/// Default plaintext budget shared by the streaming reader and writer.
/// Call the `*_with_limit` variants to use a different explicit budget.
pub const DEFAULT_STREAM_LIMIT: u64 = 256 * 1024 * 1024;

/// Index buckets/manifests and the collection id bitmap grow with the corpus,
/// independently of the admission limit for one document. Keep their encoded
/// bytes and decoded reads under the same budget without changing the format.
const INTERNAL_OBJECT_LIMIT: usize = 256 * 1024 * 1024;

/// Objects fetched concurrently by [`Storage::list`].
const LIST_FETCH_CONCURRENCY: usize = 8;

/// Cached object bytes bound to the write generation observed by their fetch.
struct CachedObject {
    bytes: Bytes,
    version: ObjectVersion,
    write_seq: u64,
    // A fresh open must fetch its own bytes and version after an unacknowledged PUT.
    owner: Weak<InnerStorage>,
}

/// Anda DB storage layer implementation based on `object_store`.
#[derive(Clone)]
pub struct Storage {
    inner: Arc<InnerStorage>,
}

/// Cache policy used to determine whether a collection storage instance can
/// safely share the owning database's `moka` cache without changing persisted
/// cache semantics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CachePolicy {
    cache_max_capacity: u64,
    cache_max_bytes: Option<u64>,
}

impl From<&StorageConfig> for CachePolicy {
    fn from(config: &StorageConfig) -> Self {
        Self {
            cache_max_capacity: config.cache_max_capacity,
            cache_max_bytes: config.cache_max_bytes,
        }
    }
}

/// Shareable database-level read cache and matching write-generation stripes.
///
/// Full object-store [`Path`] keys already include `<db>/<collection>/...`, so
/// sharing one `moka` cache across `AndaDB` and all its collections avoids
/// multiplying `cache_max_bytes` by the number of collections while preserving
/// per-path coherence.
#[derive(Clone)]
pub(crate) struct SharedCache {
    policy: CachePolicy,
    cache: Option<Cache<Path, Arc<CachedObject>>>,
    write_seqs: Arc<[AtomicU64]>,
}

/// Inner representation of the storage layer.
struct InnerStorage {
    /// Object store reference.
    object_store: Arc<dyn ObjectStore>,
    /// Base path for all documents within the object store.
    base_path: Path,
    /// Atomic storage statistics.
    stats: StorageStatsAtomic,
    /// Serializes metadata snapshots and their durable publication.
    metadata_save_lock: tokio::sync::Mutex<()>,
    /// Storage metadata (configuration and non-atomic stats).
    metadata: StorageMetadata,
    /// Optional cache for frequently accessed small objects.
    cache: Option<Cache<Path, Arc<CachedObject>>>,
    /// Per-path-hash generations stored alongside cache values. Heap-allocated:
    /// 32 KiB built inline would sit on the stack of every caller of `new`.
    cache_write_seqs: Arc<[AtomicU64]>,
}

/// Only large owned codec buffers cross a blocking-task boundary. No storage
/// mutation or borrowed collection state can outlive a cancelled caller here.
const CODEC_OFFLOAD_THRESHOLD: usize = 256 * 1024;
static CODEC_SLOTS: std::sync::LazyLock<Arc<tokio::sync::Semaphore>> =
    std::sync::LazyLock::new(|| {
        Arc::new(tokio::sync::Semaphore::new(
            std::thread::available_parallelism().map_or(1, |n| n.get().min(4)),
        ))
    });

async fn run_codec<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, DBError> {
    if tokio::runtime::Handle::try_current().is_err() {
        return Ok(work());
    }
    let permit = CODEC_SLOTS
        .clone()
        .acquire_owned()
        .await
        .map_err(|source| DBError::Storage {
            name: "codec".into(),
            source: source.into(),
        })?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        work()
    })
    .await
    .map_err(|source| DBError::Storage {
        name: "codec".into(),
        source: source.into(),
    })
}

/// Configuration for the object store storage layer.
///
/// **All fields are fixed at first initialization**: once a storage instance
/// has persisted its metadata (`storage_meta.cbor`), reconnecting reuses the
/// persisted configuration and the caller-supplied values are ignored (a
/// mismatch is logged as a warning).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct StorageConfig {
    /// Maximum cache capacity as an **entry count**. 0 disables the cache.
    ///
    /// This is the historical semantics of the field and what existing
    /// persisted configurations rely on. It is ignored when
    /// [`StorageConfig::cache_max_bytes`] is set.
    pub cache_max_capacity: u64,
    /// Optional maximum cache capacity in **bytes** of cached object data.
    ///
    /// When set to `Some(n > 0)`, cache entries are weighed by their object
    /// size and the total is bounded to roughly `n` bytes;
    /// `cache_max_capacity` is ignored. `Some(0)` disables the cache.
    /// When `None` (the default, and the value read back from configurations
    /// persisted before this field existed), `cache_max_capacity` applies
    /// with its entry-count semantics.
    #[serde(default)]
    pub cache_max_bytes: Option<u64>,
    /// Zstd compression level. 0 disables compression, 1-22 represent compression levels.
    /// Default is 3. 22 indicates the highest compression ratio.
    pub compress_level: i32,
    /// Chunk size for buffered reading/writing, streaming operations and encryption.
    /// Cannot changed after initialization.
    pub object_chunk_size: usize,
    /// Maximum size (in bytes) for objects considered "small" enough for single `put` operations and caching.
    /// Document admission uses this pre-compression limit. Internal index objects
    /// and collection ID bitmaps have a separate budget of at least 256 MiB.
    pub max_small_object_size: usize,
    /// Maximum size of a index bucket before creating a new one
    /// When a bucket's stored data exceeds this size,
    /// a new bucket should be created for new data
    pub bucket_overload_size: usize,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            cache_max_capacity: 10000,          // Default cache capacity (entries)
            cache_max_bytes: None,              // Entry-count semantics by default
            compress_level: 3,                  // Default compression level
            object_chunk_size: 256 * 1024,      // Default chunk size (256 KiB)
            max_small_object_size: 2000 * 1024, // Default max small object size (2 MiB)
            bucket_overload_size: 1024 * 1024,  // Default bucket overload size (1 MiB)
        }
    }
}

impl StorageConfig {
    /// Explicit byte budget for a new storage namespace. Existing persisted
    /// configurations retain their original entry-count/byte semantics.
    pub fn with_cache_max_bytes(mut self, bytes: u64) -> Self {
        self.cache_max_bytes = Some(bytes);
        self
    }
}

/// Metadata associated with the storage instance.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageMetadata {
    /// The base path used for this storage instance.
    pub path: String,
    /// Storage configuration.
    pub config: StorageConfig,
    /// Storage statistics.
    pub stats: StorageStats,
}

/// Atomic version of storage statistics for concurrent updates.
struct StorageStatsAtomic {
    check_point: AtomicU64,
    /// Internal version counter, incremented on metadata save.
    version: AtomicU64,
    /// Timestamp (ms) of the last metadata save.
    last_saved: AtomicU64,
    /// Total number of `get` operations (cache hits + fetches).
    total_cache_get_count: AtomicU64,
    /// Total number of `fetch` operations (actual object store reads).
    total_fetch_count: AtomicU64,
    /// Total bytes fetched from the object store.
    total_fetch_bytes: AtomicU64,
    /// Total number of `put` operations.
    total_put_count: AtomicU64,
    /// Total bytes submitted for writing (pre-compression size).
    total_put_bytes: AtomicU64,
    /// Total number of `delete` operations.
    total_delete_count: AtomicU64,
}

/// Storage statistics.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct StorageStats {
    /// Last persisted checkpoint timestamp or sequence value.
    pub check_point: u64,
    /// Internal version counter.
    pub version: u64,
    /// Timestamp (ms) of the last metadata save.
    pub last_saved: u64,
    /// Total number of `get` from cache operations.
    pub total_cache_get_count: u64,
    /// Total number of `fetch` operations (actual object store reads).
    pub total_fetch_count: u64,
    /// Total bytes fetched from the object store.
    pub total_fetch_bytes: u64,
    /// Total number of `put` operations.
    pub total_put_count: u64,
    /// Total bytes submitted for writing (pre-compression size).
    pub total_put_bytes: u64,
    /// Total number of `delete` operations.
    pub total_delete_count: u64,
}

impl StorageStats {
    /// Accumulates counters from `other` into `self`.
    ///
    /// Summable counters (counts, bytes) are added.
    pub fn merge(&mut self, other: &StorageStats) {
        self.total_cache_get_count = self
            .total_cache_get_count
            .saturating_add(other.total_cache_get_count);
        self.total_fetch_count = self
            .total_fetch_count
            .saturating_add(other.total_fetch_count);
        self.total_fetch_bytes = self
            .total_fetch_bytes
            .saturating_add(other.total_fetch_bytes);
        self.total_put_count = self.total_put_count.saturating_add(other.total_put_count);
        self.total_put_bytes = self.total_put_bytes.saturating_add(other.total_put_bytes);
        self.total_delete_count = self
            .total_delete_count
            .saturating_add(other.total_delete_count);
    }
}

impl From<&StorageStatsAtomic> for StorageStats {
    /// Creates `StorageStats` from `StorageStatsAtomic` by loading atomic values.
    fn from(stats: &StorageStatsAtomic) -> Self {
        StorageStats {
            check_point: stats.check_point.load(Ordering::Relaxed),
            version: stats.version.load(Ordering::Relaxed),
            last_saved: stats.last_saved.load(Ordering::Relaxed),
            total_cache_get_count: stats.total_cache_get_count.load(Ordering::Relaxed),
            total_fetch_count: stats.total_fetch_count.load(Ordering::Relaxed),
            total_fetch_bytes: stats.total_fetch_bytes.load(Ordering::Relaxed),
            total_put_count: stats.total_put_count.load(Ordering::Relaxed),
            total_put_bytes: stats.total_put_bytes.load(Ordering::Relaxed),
            total_delete_count: stats.total_delete_count.load(Ordering::Relaxed),
        }
    }
}

impl From<&StorageStats> for StorageStatsAtomic {
    /// Creates `StorageStatsAtomic` from `StorageStats` by initializing atomic values.
    fn from(stats: &StorageStats) -> Self {
        StorageStatsAtomic {
            check_point: AtomicU64::new(stats.check_point),
            version: AtomicU64::new(stats.version),
            last_saved: AtomicU64::new(stats.last_saved),
            total_cache_get_count: AtomicU64::new(stats.total_cache_get_count),
            total_fetch_count: AtomicU64::new(stats.total_fetch_count),
            total_fetch_bytes: AtomicU64::new(stats.total_fetch_bytes),
            total_put_count: AtomicU64::new(stats.total_put_count),
            total_put_bytes: AtomicU64::new(stats.total_put_bytes),
            total_delete_count: AtomicU64::new(stats.total_delete_count),
        }
    }
}

/// Object-store version token captured after a successful write or fetch.
///
/// The version is later converted into `object_store::UpdateVersion` for
/// conditional updates, preventing lost writes when the backend supports ETags
/// or version IDs.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct ObjectVersion {
    /// The ETag (entity tag) of the object, used for caching and conditional requests.
    /// See <https://datatracker.ietf.org/doc/html/rfc9110#name-etag>
    pub e_tag: Option<String>,
    /// The version ID of the object, specific to the object store implementation (e.g., S3 versioning).
    /// Note: Many `ObjectStore` implementations might not populate this field.
    pub version: Option<String>,
}

impl From<ObjectVersion> for UpdateVersion {
    /// Converts `ObjectVersion` to `object_store::UpdateVersion`.
    fn from(version: ObjectVersion) -> Self {
        UpdateVersion {
            e_tag: version.e_tag,
            version: version.version,
        }
    }
}

impl From<PutResult> for ObjectVersion {
    /// Converts `object_store::PutResult` to `ObjectVersion`.
    fn from(version: PutResult) -> Self {
        ObjectVersion {
            e_tag: version.e_tag,
            version: version.version,
        }
    }
}

impl From<&ObjectMeta> for ObjectVersion {
    /// Converts `object_store::ObjectMeta` to `ObjectVersion`.
    fn from(meta: &ObjectMeta) -> Self {
        ObjectVersion {
            e_tag: meta.e_tag.clone(),
            version: meta.version.clone(),
        }
    }
}

impl Storage {
    /// The fixed path for storing storage metadata within the base path.
    const METADATA_PATH: &'static str = "storage_meta.cbor";

    /// Constructs the full object store path for a given document path.
    pub(crate) fn full_path(&self, path: &str) -> Path {
        // don't use Path::join to avoid percent encoded
        Path::from(format!("{}/{}", self.inner.base_path, path))
    }

    /// Connects to or initializes the storage at the given path.
    ///
    /// Attempts to load existing metadata. If not found, initializes with the provided config.
    ///
    /// # Arguments
    ///
    /// * `path` - The base path for this storage instance within the object store.
    /// * `object_store` - The underlying object store implementation.
    /// * `config` - The configuration for the storage layer.
    ///
    /// # Errors
    ///
    /// Returns `DBError` if metadata loading fails (other than NotFound) or initialization fails.
    pub async fn connect(
        path: String,
        object_store: Arc<dyn ObjectStore>,
        config: StorageConfig,
    ) -> Result<Storage, DBError> {
        Self::connect_inner(path, object_store, config, None).await
    }

    pub(crate) async fn connect_with_shared_cache(
        path: String,
        object_store: Arc<dyn ObjectStore>,
        config: StorageConfig,
        shared_cache: SharedCache,
    ) -> Result<Storage, DBError> {
        Self::connect_inner(path, object_store, config, Some(shared_cache)).await
    }

    pub(crate) fn shared_cache(&self) -> SharedCache {
        SharedCache {
            policy: CachePolicy::from(&self.inner.metadata.config),
            cache: self.inner.cache.clone(),
            write_seqs: Arc::clone(&self.inner.cache_write_seqs),
        }
    }

    async fn connect_inner(
        path: String,
        object_store: Arc<dyn ObjectStore>,
        config: StorageConfig,
        shared_cache: Option<SharedCache>,
    ) -> Result<Storage, DBError> {
        let stats = StorageStats::default();
        let metadata = StorageMetadata {
            path,
            config,
            stats,
        };

        // The probe instance reads one small object and is then discarded:
        // it gets no cache.
        let storage = Storage::new(object_store.clone(), metadata, false, None)?;
        match storage
            .fetch::<StorageMetadata>(Storage::METADATA_PATH)
            .await
        {
            Ok((mut metadata, _)) => {
                // The persisted configuration is authoritative; the
                // caller-supplied config is only used at first initialization.
                if metadata.config != storage.inner.metadata.config {
                    log::warn!(
                        action = "Storage::connect",
                        path = metadata.path;
                        "Ignoring caller-supplied storage config that differs from the persisted one: persisted={:?}, supplied={:?}",
                        metadata.config,
                        storage.inner.metadata.config,
                    );
                }

                if metadata.path != storage.inner.metadata.path {
                    log::warn!(
                        action = "Storage::connect",
                        path = storage.inner.metadata.path;
                        "Adopting caller-supplied storage path that differs from the persisted one: persisted={:?}, supplied={:?}",
                        metadata.path,
                        storage.inner.metadata.path,
                    );
                    metadata.path = storage.inner.metadata.path.clone();
                }

                Storage::new(object_store, metadata, true, shared_cache)
            }
            Err(DBError::NotFound { .. }) => {
                Storage::new(object_store, storage.metadata(), true, shared_cache)
            }
            Err(err) => Err(err),
        }
    }

    /// Stores the current storage metadata (config and stats) to the object store.
    ///
    /// This operation is rate-limited by `last_saved` timestamp to avoid frequent writes.
    /// It increments the internal version counter upon successful save.
    ///
    /// # Arguments
    ///
    /// * `check_point` - The current checkpoint value, used for `check_point`, usually the max document ID.
    /// * `now_ms` - The current timestamp in milliseconds, used for `last_saved`.
    ///
    /// # Errors
    ///
    /// Returns `DBError` if writing the metadata fails.
    pub async fn store_metadata(&self, check_point: u64, now_ms: u64) -> Result<(), DBError> {
        let _guard = self.inner.metadata_save_lock.lock().await;
        let current = self.stats();
        let next_check_point = if check_point > 0 {
            current.check_point.max(check_point)
        } else {
            current.check_point
        };
        let next_last_saved = current.last_saved.max(now_ms);

        if next_last_saved == current.last_saved && next_check_point == current.check_point {
            // Skip only when both timestamp and checkpoint are unchanged.
            //
            // Known limitations (accepted, low risk):
            // - `last_saved` uses wall-clock time; a backwards clock jump can
            //   keep this branch skipping writes until the clock catches up
            //   with the previously persisted timestamp (a forward-advancing
            //   checkpoint still forces a write).
            return Ok(());
        }

        let next_version = current.version.saturating_add(1);
        let metadata = StorageMetadata {
            path: self.inner.metadata.path.clone(),
            config: self.inner.metadata.config.clone(),
            stats: StorageStats {
                check_point: next_check_point,
                version: next_version,
                last_saved: next_last_saved,
                ..current
            },
        };
        self.put(Storage::METADATA_PATH, &metadata, None).await?;

        // Do not let a failed PUT advance the in-memory rate limiter or
        // checkpoint. Publishing only after the object is durable keeps an
        // identical retry eligible and binds these values to the snapshot
        // that was actually written.
        self.inner
            .stats
            .check_point
            .store(next_check_point, Ordering::Release);
        self.inner
            .stats
            .last_saved
            .store(next_last_saved, Ordering::Release);
        self.inner
            .stats
            .version
            .store(next_version, Ordering::Release);

        Ok(())
    }

    /// Creates a new `Storage` instance. Internal use only.
    /// Use `connect` for public instantiation.
    fn new(
        object_store: Arc<dyn ObjectStore>,
        metadata: StorageMetadata,
        with_cache: bool,
        shared_cache: Option<SharedCache>,
    ) -> Result<Storage, DBError> {
        if metadata.config.object_chunk_size == 0 {
            return Err(DBError::Storage {
                name: metadata.path.clone(),
                source: "object_chunk_size must be greater than zero".into(),
            });
        }
        let (cache, cache_write_seqs) = if !with_cache {
            (
                None,
                (0..CACHE_WRITE_SEQ_STRIPES)
                    .map(|_| AtomicU64::new(0))
                    .collect::<Arc<[AtomicU64]>>(),
            )
        } else if let Some(shared) = shared_cache
            && shared.policy == CachePolicy::from(&metadata.config)
        {
            (shared.cache, shared.write_seqs)
        } else {
            let cache = match metadata.config.cache_max_bytes {
                Some(max_bytes) if max_bytes > 0 => Some(
                    Cache::builder()
                        .max_capacity(max_bytes)
                        .weigher(|_key: &Path, value: &Arc<CachedObject>| {
                            value.bytes.len().clamp(1, u32::MAX as usize) as u32
                        })
                        .build(),
                ),
                Some(_) => None,
                None if metadata.config.cache_max_capacity > 0 => Some(
                    Cache::builder()
                        .max_capacity(metadata.config.cache_max_capacity)
                        .build(),
                ),
                None => None,
            };
            (
                cache,
                (0..CACHE_WRITE_SEQ_STRIPES)
                    .map(|_| AtomicU64::new(0))
                    .collect::<Arc<[AtomicU64]>>(),
            )
        };

        Ok(Storage {
            inner: Arc::new(InnerStorage {
                object_store,
                base_path: Path::from(metadata.path.as_str()),
                stats: (&metadata.stats).into(),
                metadata_save_lock: tokio::sync::Mutex::new(()),
                metadata,
                cache,
                cache_write_seqs,
            }),
        })
    }

    /// Returns a copy of the current storage metadata.
    pub fn metadata(&self) -> StorageMetadata {
        StorageMetadata {
            path: self.inner.metadata.path.clone(),
            config: self.inner.metadata.config.clone(),
            stats: self.stats(),
        }
    }

    /// Returns the base path of this storage instance.
    pub fn base_path(&self) -> &Path {
        &self.inner.base_path
    }

    /// Returns the configured bucket overload size.
    pub fn bucket_overload_size(&self) -> usize {
        self.inner.metadata.config.bucket_overload_size
    }

    /// Returns the pre-compression byte budget of one document or metadata
    /// object written through [`Storage::put`] / [`Storage::put_bytes`].
    pub fn max_small_object_size(&self) -> usize {
        self.inner.metadata.config.max_small_object_size
    }

    /// Returns a copy of the current storage statistics.
    pub fn stats(&self) -> StorageStats {
        (&self.inner.stats).into()
    }

    /// Fetches and deserializes a document directly from the object store, bypassing the cache.
    ///
    /// # Arguments
    ///
    /// * `doc_path` - The relative path of the document within the storage base path.
    ///
    /// # Errors
    ///
    /// Returns `DBError` if the object is not found, fetching fails, or deserialization fails.
    pub async fn fetch<T>(&self, doc_path: &str) -> Result<(T, ObjectVersion), DBError>
    where
        T: DeserializeOwned,
    {
        self.fetch_with(doc_path, |bytes| from_slice(bytes)).await
    }

    /// Like [`Storage::fetch`], decoding the plaintext with `decode`.
    pub(crate) async fn fetch_with<T>(
        &self,
        doc_path: &str,
        decode: impl FnOnce(&[u8]) -> Result<T, cbor2::de::Error>,
    ) -> Result<(T, ObjectVersion), DBError> {
        let path = self.full_path(doc_path);
        let (bytes, version) = self.inner_fetch(&path).await?;
        Ok((self.decoded(decode(&bytes))?, version))
    }

    fn decoded<T>(&self, result: Result<T, cbor2::de::Error>) -> Result<T, DBError> {
        result.map_err(|err| DBError::Serialization {
            name: self.inner.base_path.to_string(),
            source: err.into(),
        })
    }

    /// Fetches the raw bytes of a document directly from the object store, bypassing the cache.
    ///
    /// Objects that start with the zstd magic bytes are transparently
    /// decompressed; see the round-trip caveat on [`Storage::put_bytes`].
    ///
    /// # Arguments
    ///
    /// * `doc_path` - The relative path of the document within the storage base path.
    ///
    /// # Errors
    ///
    /// Returns `DBError` if the object is not found or fetching fails.
    pub async fn fetch_bytes(&self, doc_path: &str) -> Result<(Bytes, ObjectVersion), DBError> {
        let path = self.full_path(doc_path);
        // Try to get the document
        self.inner_fetch(&path).await
    }

    fn internal_object_limit(&self) -> usize {
        INTERNAL_OBJECT_LIMIT.max(self.inner.metadata.config.max_small_object_size)
    }

    pub(crate) async fn fetch_internal_bytes(
        &self,
        doc_path: &str,
    ) -> Result<(Bytes, ObjectVersion), DBError> {
        self.inner_fetch_with_budget(
            &self.full_path(doc_path),
            Some(self.internal_object_limit()),
        )
        .await
    }

    pub(crate) async fn fetch_internal<T: DeserializeOwned>(
        &self,
        doc_path: &str,
    ) -> Result<(T, ObjectVersion), DBError> {
        let (bytes, version) = self.fetch_internal_bytes(doc_path).await?;
        let value = from_slice(&bytes).map_err(|source| DBError::Serialization {
            name: self.full_path(doc_path).to_string(),
            source: source.into(),
        })?;
        Ok((value, version))
    }

    /// Internal helper to fetch raw bytes and handle decompression and stats updates.
    async fn inner_fetch(&self, path: &Path) -> Result<(Bytes, ObjectVersion), DBError> {
        self.inner_fetch_with_budget(path, None).await
    }

    async fn inner_fetch_with_budget(
        &self,
        path: &Path,
        internal_budget: Option<usize>,
    ) -> Result<(Bytes, ObjectVersion), DBError> {
        // Try to get the document
        let result = self
            .inner
            .object_store
            .get_opts(path, GetOptions::default())
            .await
            .map_err(DBError::from)?;

        let size = result.meta.size;
        // Enforce a hard byte limit on both reported metadata size and the
        // actual streamed payload so a lying/corrupt backend cannot OOM the
        // process by streaming unbounded bytes after reporting a tiny `meta.size`.
        let max_decompress_size = internal_budget.map_or_else(
            || (self.inner.metadata.config.max_small_object_size as u64).saturating_mul(16),
            |limit| limit as u64,
        );
        let raw_limit: usize = internal_budget.unwrap_or_else(|| {
            usize::try_from(max_decompress_size)
                .unwrap_or(usize::MAX)
                .max(self.internal_object_limit())
        });
        if size > raw_limit as u64 {
            return Err(DBError::PayloadTooLarge {
                path: path.to_string(),
                size: usize::try_from(size).unwrap_or(usize::MAX),
                limit: raw_limit,
            });
        }
        let version: ObjectVersion = (&result.meta).into();
        let bytes = read_bounded_payload(result, path, raw_limit).await?;
        let fetched_len = bytes.len() as u64;
        let large = zstd_compressed(&bytes)
            && (bytes.len() >= CODEC_OFFLOAD_THRESHOLD
                || zstd_safe::find_decompressed_size(&bytes)
                    .ok()
                    .flatten()
                    .is_some_and(|n| n >= CODEC_OFFLOAD_THRESHOLD as u64));
        let decoded = if large {
            run_codec(move || try_decompress(bytes, max_decompress_size)).await?
        } else {
            try_decompress(bytes, max_decompress_size)
        };
        // A zstd frame was fetched successfully; failure from this point is
        // deterministic corruption (or a decompression-budget violation),
        // not a transient object-store failure. Keep that distinction so
        // recovery can quarantine this object without checkpointing past a
        // temporary GET/read error.
        let bytes = decoded.map_err(|err| DBError::Serialization {
            name: path.to_string(),
            source: err.into(),
        })?;
        self.inner
            .stats
            .total_fetch_count
            .fetch_add(1, Ordering::Relaxed);
        self.inner
            .stats
            .total_fetch_bytes
            .fetch_add(fetched_len, Ordering::Relaxed);

        Ok((bytes, version))
    }

    /// Gets and deserializes a document, potentially using the cache.
    ///
    /// If the cache is enabled and the object is found and considered "small",
    /// it will be served from the cache. Otherwise, it fetches from the object store
    /// and potentially caches it if small enough.
    ///
    /// # Arguments
    ///
    /// * `doc_path` - The relative path of the document within the storage base path.
    ///
    /// # Errors
    ///
    /// Returns `DBError` if the object is not found, fetching fails, or deserialization fails.
    pub async fn get<T>(&self, doc_path: &str) -> Result<(T, ObjectVersion), DBError>
    where
        T: DeserializeOwned,
    {
        self.get_with(doc_path, |bytes| from_slice(bytes)).await
    }

    /// Like [`Storage::get`], decoding the plaintext with `decode`.
    pub(crate) async fn get_with<T>(
        &self,
        doc_path: &str,
        decode: impl FnOnce(&[u8]) -> Result<T, cbor2::de::Error>,
    ) -> Result<(T, ObjectVersion), DBError> {
        let path = &self.full_path(doc_path);
        if let Some(cache) = &self.inner.cache
            && let Some(arc) = cache.get(path).await
            && std::ptr::eq(arc.owner.as_ptr(), Arc::as_ptr(&self.inner))
            && arc.write_seq == self.inner.cache_write_seq(path)
        {
            let doc = self.decoded(decode(&arc.bytes))?;
            self.inner
                .stats
                .total_cache_get_count
                .fetch_add(1, Ordering::Relaxed);
            return Ok((doc, arc.version.clone()));
        }

        let cache_write_seq = self.inner.cache_write_seq(path);
        let (bytes, version) = self.inner_fetch(path).await?;
        let doc = self.decoded(decode(&bytes))?;

        if let Some(cache) = &self.inner.cache
            && bytes.len() <= self.inner.metadata.config.max_small_object_size
            // Skip caching when a write to this path (or its hash stripe)
            // raced with this fetch.
            && self.inner.cache_write_seq(path) == cache_write_seq
        {
            // Cache the document if it is small enough
            cache
                .insert(
                    path.clone(),
                    Arc::new(CachedObject {
                        bytes,
                        version: version.clone(),
                        write_seq: cache_write_seq,
                        owner: Arc::downgrade(&self.inner),
                    }),
                )
                .await;
        }

        Ok((doc, version))
    }

    /// Creates an asynchronous reader (`AsyncRead`) for streaming a document's content.
    ///
    /// Decompression is decided by the object's **content**, exactly like the
    /// buffered path ([`Storage::fetch_bytes`] / `try_decompress`): objects
    /// that start with the zstd magic are decompressed, everything else is
    /// streamed through untouched. Keying it off `compress_level` instead was
    /// wrong in both directions — `try_compress` stores the *original* bytes
    /// whenever compression did not shrink them, so a compressing storage
    /// legitimately holds uncompressed objects.
    ///
    /// # Arguments
    ///
    /// * `doc_path` - The relative path of the document.
    ///
    /// # Errors
    ///
    /// Returns `DBError` if fetching the object metadata fails. The returned
    /// reader fails if the plaintext exceeds [`DEFAULT_STREAM_LIMIT`]. Use
    /// [`Self::stream_reader_with_limit`] for another explicit budget.
    pub async fn stream_reader(
        &self,
        doc_path: &str,
    ) -> Result<Pin<Box<dyn tokio::io::AsyncRead + Send>>, DBError> {
        self.stream_reader_with_limit(doc_path, DEFAULT_STREAM_LIMIT)
            .await
    }

    /// Streams an object subject to an explicit plaintext byte budget. The
    /// budget applies equally to compressed and uncompressed objects.
    pub async fn stream_reader_with_limit(
        &self,
        doc_path: &str,
        max_bytes: u64,
    ) -> Result<Pin<Box<dyn tokio::io::AsyncRead + Send>>, DBError> {
        let path = self.full_path(doc_path);
        let meta = self
            .inner
            .object_store
            .head(&path)
            .await
            .map_err(DBError::from)?;
        let mut reader = BufReader::with_capacity(
            self.inner.object_store.clone(),
            &meta,
            self.inner.metadata.config.object_chunk_size.max(4),
        );

        // Reliably peek up to 4 bytes for the zstd magic: a single `fill_buf`
        // call may legitimately return 1..=3 bytes before EOF on fragmented
        // backends. In the common case (`>= 4` bytes or EOF) no extra wrapper
        // is allocated.
        let head = tokio::io::AsyncBufReadExt::fill_buf(&mut reader)
            .await
            .map_err(|err| DBError::Storage {
                name: path.to_string(),
                source: err.into(),
            })?;
        if head.len() >= 4 || head.is_empty() {
            let compressed = zstd_compressed(head);
            if compressed {
                let mut decoder = ZstdDecoder::new(reader);
                decoder.multiple_members(true);
                let r: Pin<Box<dyn tokio::io::AsyncRead + Send>> = Box::pin(BoundedReader::new(
                    Box::pin(decoder),
                    max_bytes,
                    path.to_string(),
                ));
                Ok(r)
            } else {
                let r: Pin<Box<dyn tokio::io::AsyncRead + Send>> = Box::pin(BoundedReader::new(
                    Box::pin(reader),
                    max_bytes,
                    path.to_string(),
                ));
                Ok(r)
            }
        } else {
            let mut prefix = [0u8; 4];
            let mut filled = head.len();
            prefix[..filled].copy_from_slice(head);
            tokio::io::AsyncBufReadExt::consume(&mut reader, filled);
            while filled < 4 {
                let n = tokio::io::AsyncReadExt::read(&mut reader, &mut prefix[filled..])
                    .await
                    .map_err(|err| DBError::Storage {
                        name: path.to_string(),
                        source: err.into(),
                    })?;
                if n == 0 {
                    break;
                }
                filled += n;
            }
            let compressed = zstd_compressed(&prefix[..filled]);
            let chained =
                tokio::io::AsyncReadExt::chain(io::Cursor::new(prefix[..filled].to_vec()), reader);
            if compressed {
                let buffered = tokio::io::BufReader::new(chained);
                let mut decoder = ZstdDecoder::new(buffered);
                decoder.multiple_members(true);
                let r: Pin<Box<dyn tokio::io::AsyncRead + Send>> = Box::pin(BoundedReader::new(
                    Box::pin(decoder),
                    max_bytes,
                    path.to_string(),
                ));
                Ok(r)
            } else {
                let r: Pin<Box<dyn tokio::io::AsyncRead + Send>> = Box::pin(BoundedReader::new(
                    Box::pin(chained),
                    max_bytes,
                    path.to_string(),
                ));
                Ok(r)
            }
        }
    }

    /// Creates a new document in the object store. Fails if the document already exists.
    ///
    /// Serializes the document using `cbor2` and compresses it if enabled.
    /// This method is suitable only for objects smaller than `max_small_object_size`.
    ///
    /// # Arguments
    ///
    /// * `doc_path` - The relative path for the new document.
    /// * `doc` - The document to serialize and store.
    ///
    /// # Errors
    ///
    /// Returns `DBError` if serialization fails, the object is too large, or the put operation fails (e.g., object already exists).
    pub async fn create<T>(&self, doc_path: &str, doc: &T) -> Result<ObjectVersion, DBError>
    where
        T: Serialize,
    {
        let data = self.encode_document(doc_path, doc)?;
        self.put_bytes(doc_path, data, PutMode::Create).await
    }

    /// Preflight a document before changing its indexes or writing its intent.
    /// The returned bytes are also the final PUT payload, avoiding a second
    /// serialization pass after the mutation has begun.
    pub(crate) fn encode_document<T: Serialize>(
        &self,
        doc_path: &str,
        doc: &T,
    ) -> Result<Bytes, DBError> {
        let limit = self.inner.metadata.config.max_small_object_size;
        let data = encode_cbor_bounded(
            doc,
            limit,
            || self.full_path(doc_path).to_string(),
            || self.inner.base_path.to_string(),
        )?;
        Ok(data.into())
    }

    /// An intent may contain two individually valid documents plus its
    /// envelope. Keep that internal budget separate from public document PUTs.
    pub(crate) async fn create_intent<T: Serialize>(
        &self,
        doc_path: &str,
        intent: &T,
    ) -> Result<ObjectVersion, DBError> {
        let limit = self
            .inner
            .metadata
            .config
            .max_small_object_size
            .saturating_mul(2)
            .saturating_add(1024);
        let full_path = self.full_path(doc_path);
        let buf = encode_cbor_bounded(
            intent,
            limit,
            || full_path.to_string(),
            || self.inner.base_path.to_string(),
        )?;
        self.inner
            .put_with_limit(full_path, buf.into(), PutMode::Create, limit)
            .await
    }

    /// Puts (creates or overwrites/updates) a document in the object store.
    ///
    /// Serializes the document using `cbor2` and compresses it if enabled.
    /// This method is suitable only for objects smaller than `max_small_object_size`.
    /// Use `stream_writer` for larger objects.
    ///
    /// # Arguments
    ///
    /// * `doc_path` - The relative path of the document.
    /// * `doc` - The document to serialize and store.
    /// * `version` - If `Some`, performs a conditional update based on the provided `ObjectVersion` (e.g., ETag match). If `None`, overwrites unconditionally.
    ///
    /// # Errors
    ///
    /// Returns `DBError` if serialization fails, the object is too large, or the put operation fails (e.g., conditional update fails).
    pub async fn put<T>(
        &self,
        doc_path: &str,
        doc: &T,
        version: Option<ObjectVersion>,
    ) -> Result<ObjectVersion, DBError>
    where
        T: Serialize,
    {
        let data = self.encode_document(doc_path, doc)?;
        let mode = if let Some(version) = version {
            PutMode::Update(version.into())
        } else {
            PutMode::Overwrite
        };
        self.put_bytes(doc_path, data, mode).await
    }

    /// Puts raw bytes into the object store.
    ///
    /// Compresses the data if enabled.
    /// This method is suitable only for data smaller than `max_small_object_size`.
    /// Use `stream_writer` for larger data.
    ///
    /// # Round-trip caveat
    ///
    /// The read path ([`Storage::fetch_bytes`]) decides whether to decompress
    /// solely by the zstd magic bytes at the start of the stored object.
    /// Storing a payload that itself begins with the zstd magic (e.g. user
    /// data that is already zstd-compressed) is therefore **not byte-stable**:
    /// reading it back returns the decompressed frame, not the stored bytes.
    /// All data written by this crate (CBOR documents, index objects) never
    /// starts with the magic, so this only affects external payloads.
    ///
    /// # Arguments
    ///
    /// * `doc_path` - The relative path of the object.
    /// * `data` - The raw bytes to store.
    /// * `mode` - The `PutMode` (Create, Overwrite, Update).
    ///
    /// # Errors
    ///
    /// Returns `DBError` if the data is too large or the put operation fails.
    pub async fn put_bytes(
        &self,
        doc_path: &str,
        data: Bytes,
        mode: PutMode,
    ) -> Result<ObjectVersion, DBError> {
        let path = self.full_path(doc_path);
        self.inner.put(path, data, mode).await
    }

    pub(crate) async fn put_internal_bytes(
        &self,
        doc_path: &str,
        data: Bytes,
        mode: PutMode,
    ) -> Result<ObjectVersion, DBError> {
        self.inner
            .put_with_limit(
                self.full_path(doc_path),
                data,
                mode,
                self.internal_object_limit(),
            )
            .await
    }

    /// Creates an asynchronous writer (`AsyncWrite`) for writing small objects (< `max_small_object_size`).
    ///
    /// Data is buffered in memory and written in a single `put` operation on `poll_flush` or `poll_close`.
    /// Use `stream_writer` for large objects.
    ///
    /// # Arguments
    ///
    /// * `doc_path` - The relative path of the object.
    /// * `mode` - The `PutMode` (Create, Overwrite, Update).
    pub fn to_writer(&self, doc_path: &str, mode: PutMode) -> SingleWriter {
        let path = self.full_path(doc_path);
        SingleWriter {
            inner: self.inner.clone(),
            path,
            buf: Vec::new(),
            mode,
            flushing: None,
            last_version: None,
        }
    }

    /// Creates an asynchronous writer (`AsyncWrite`) for streaming large objects.
    ///
    /// Data is written in chunks using the underlying object store's multipart upload or equivalent.
    /// Handles compression automatically if enabled. Plaintext is limited to
    /// [`DEFAULT_STREAM_LIMIT`]; use [`Self::stream_writer_with_limit`] to opt
    /// into another budget and read it with the matching reader budget.
    ///
    /// The object becomes visible when the writer is shut down; that is also
    /// when the write is accounted in [`StorageStats`] and the path is
    /// invalidated in the read cache, exactly like `InnerStorage::put`. A
    /// writer that is dropped without `shutdown` never publishes an object,
    /// so it needs no invalidation.
    ///
    /// # Arguments
    ///
    /// * `doc_path` - The relative path of the object.
    pub fn stream_writer(&self, doc_path: &str) -> Pin<Box<dyn tokio::io::AsyncWrite + Send>> {
        self.stream_writer_with_limit(doc_path, DEFAULT_STREAM_LIMIT)
    }

    /// Creates a streaming writer with the same explicit plaintext budget
    /// accepted by [`Self::stream_reader_with_limit`]. Oversized writes fail
    /// before shutdown can publish the object.
    pub fn stream_writer_with_limit(
        &self,
        doc_path: &str,
        max_bytes: u64,
    ) -> Pin<Box<dyn tokio::io::AsyncWrite + Send>> {
        let path = self.full_path(doc_path);
        let writer = BufWriter::with_capacity(
            self.inner.object_store.clone(),
            path.clone(),
            self.inner.metadata.config.object_chunk_size,
        );

        let level = async_compression::Level::Precise(self.inner.metadata.config.compress_level);
        // Coerce both branches to the same `Send` trait-object type so the writer
        // can be held across await points and moved into spawned tasks, mirroring
        // `stream_reader`.
        let inner: Pin<Box<dyn tokio::io::AsyncWrite + Send>> =
            if self.inner.metadata.config.compress_level > 0 {
                Box::pin(ZstdEncoder::with_quality(writer, level))
            } else {
                Box::pin(writer)
            };

        Box::pin(StreamWriter {
            storage: self.inner.clone(),
            path,
            inner,
            written: 0,
            limit: max_bytes,
            completing: None,
            completed: false,
            failed: false,
        })
    }

    /// Deletes a document from the object store and removes it from the cache if present.
    ///
    /// # Arguments
    ///
    /// * `doc_path` - The relative path of the document to delete.
    ///
    /// # Errors
    ///
    /// Returns `DBError` if the delete operation fails.
    pub async fn delete(&self, doc_path: &str) -> Result<(), DBError> {
        let path = self.full_path(doc_path);

        self.inner
            .object_store
            .delete(&path)
            .await
            .map_err(DBError::from)?;
        self.inner.published_delete(&path).await;
        Ok(())
    }

    /// Lists documents in the storage, optionally filtering by prefix and starting from an offset.
    ///
    /// Fetches and deserializes each listed object. This can be inefficient for large listings.
    /// Consider using `object_store.list` directly if only metadata is needed.
    ///
    /// # Arguments
    ///
    /// * `prefix` - Optional path prefix to filter the listing.
    /// * `offset` - Optional path to start the listing after.
    ///
    /// # Returns
    ///
    /// A stream of `Result<(T, ObjectVersion), DBError>`.
    pub fn list<T>(
        &self,
        prefix: Option<&str>,
        offset: Option<&str>,
    ) -> BoxStream<'static, Result<(T, ObjectVersion), DBError>>
    where
        T: DeserializeOwned + Send,
    {
        let path_prefix = if let Some(p) = prefix {
            self.full_path(p)
        } else {
            self.inner.base_path.clone()
        };

        let offset = offset.map(|o| self.full_path(o));

        let stream = if let Some(offset) = offset {
            self.inner
                .object_store
                .list_with_offset(Some(&path_prefix), &offset)
        } else {
            self.inner.object_store.list(Some(&path_prefix))
        };

        // Use inner_fetch (bypassing cache) to avoid polluting the cache
        // with every listed object during large scans. Fetches overlap but
        // results keep the listing order.
        let storage = Storage::clone(self);
        (stream
            .map(move |meta| {
                let this = storage.clone();
                async move {
                    let meta = meta.map_err(DBError::from)?;
                    let (bytes, version) = this.inner_fetch(&meta.location).await?;
                    let doc: T = from_slice(&bytes).map_err(|err| DBError::Serialization {
                        name: this.inner.base_path.to_string(),
                        source: err.into(),
                    })?;
                    Ok((doc, version))
                }
            })
            .buffered(LIST_FETCH_CONCURRENCY)
            .boxed()) as _
    }

    /// Lists object metadata in the storage, optionally filtering by prefix and starting from an offset.
    pub fn list_meta(
        &self,
        prefix: Option<&str>,
        offset: Option<&str>,
    ) -> BoxStream<'static, Result<ObjectMeta, DBError>> {
        let path_prefix = if let Some(p) = prefix {
            self.full_path(p)
        } else {
            self.inner.base_path.clone()
        };

        let offset = offset.map(|o| self.full_path(o));

        let stream = if let Some(offset) = offset {
            self.inner
                .object_store
                .list_with_offset(Some(&path_prefix), &offset)
        } else {
            self.inner.object_store.list(Some(&path_prefix))
        };

        (stream.map_err(DBError::from).boxed()) as _
    }

    /// Drops all objects under the storage's base path, effectively deleting the entire storage.
    /// Successful deletions invalidate cached entries even if another deletion
    /// fails; the first error is returned after the deletion stream finishes.
    pub async fn drop_data(&self) -> Result<(), DBError> {
        self.inner_drop_prefix(self.inner.base_path.clone()).await
    }

    /// Drops all objects under the given path prefix (relative to the base path).
    ///
    /// Used to remove derived data such as a whole index directory. Cached
    /// entries for the deleted objects are invalidated as well, even if another
    /// deletion fails. The first error is returned after the stream finishes.
    pub async fn drop_prefix(&self, prefix: &str) -> Result<(), DBError> {
        self.inner_drop_prefix(self.full_path(prefix)).await
    }

    /// Deletes every object under `prefix` through the store's bulk delete
    /// stream (batched requests on cloud backends). Drain every result before
    /// returning the first failure: later successes may already be durable
    /// and need their caches invalidated like [`Storage::delete`].
    async fn inner_drop_prefix(&self, prefix: Path) -> Result<(), DBError> {
        let locations = self
            .inner
            .object_store
            .list(Some(&prefix))
            .map_ok(|meta| meta.location)
            .boxed();
        let mut deleted = self.inner.object_store.delete_stream(locations);
        let mut first_error = None;
        while let Some(result) = deleted.next().await {
            match result {
                Ok(path) => self.inner.published_delete(&path).await,
                Err(err) => {
                    first_error.get_or_insert_with(|| DBError::from(err));
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}

impl InnerStorage {
    fn cache_write_seq_index(path: &Path) -> usize {
        let mut hasher = DefaultHasher::new();
        path.hash(&mut hasher);
        hasher.finish() as usize % CACHE_WRITE_SEQ_STRIPES
    }

    fn cache_write_seq(&self, path: &Path) -> u64 {
        self.cache_write_seqs[Self::cache_write_seq_index(path)].load(Ordering::Acquire)
    }

    fn bump_cache_write_seq(&self, path: &Path) {
        self.cache_write_seqs[Self::cache_write_seq_index(path)].fetch_add(1, Ordering::AcqRel);
    }

    /// Records a deletion that just became visible: bumps the generation
    /// before evicting, so a concurrent `get_with` that fetched the
    /// pre-delete bytes cannot re-populate the cache afterwards.
    async fn published_delete(&self, path: &Path) {
        self.bump_cache_write_seq(path);
        if let Some(cache) = &self.cache {
            cache.remove(path).await;
        }
        self.stats
            .total_delete_count
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Internal helper to put bytes, handling compression, size checks, cache invalidation, and stats updates.
    async fn put(&self, path: Path, data: Bytes, mode: PutMode) -> Result<ObjectVersion, DBError> {
        self.put_with_limit(path, data, mode, self.metadata.config.max_small_object_size)
            .await
    }

    async fn put_with_limit(
        &self,
        path: Path,
        data: Bytes,
        mode: PutMode,
        limit: usize,
    ) -> Result<ObjectVersion, DBError> {
        // Check original (pre-compression) size to ensure the decompression path
        // can always recover the data within the same limit.
        let original_len = data.len();
        if data.len() > limit {
            return Err(DBError::PayloadTooLarge {
                path: path.to_string(),
                size: original_len,
                limit,
            });
        }

        let data = if self.metadata.config.compress_level > 0 {
            let level = self.metadata.config.compress_level;
            if data.len() >= CODEC_OFFLOAD_THRESHOLD {
                run_codec(move || try_compress(data, level)).await?
            } else {
                try_compress(data, level)
            }
        } else {
            data
        };

        let result = self
            .object_store
            .put_opts(
                &path,
                data.into(),
                PutOptions {
                    mode,
                    ..Default::default()
                },
            )
            .await
            .map_err(DBError::from)?;

        self.published_write(&path, original_len as u64).await;

        Ok(result.into())
    }

    /// Records a write that just became visible in the object store: bumps the
    /// generations that invalidate cached reads of `path`, evicts the stale
    /// cache entry and accounts the write.
    ///
    /// Every write path must call this. The generation bump is what makes the
    /// cache coherent (a cached entry whose `write_seq` no longer matches is
    /// not served, and `get_with` refuses to insert an entry across a
    /// concurrent bump); the eviction only reclaims memory earlier.
    async fn published_write(&self, path: &Path, bytes: u64) {
        self.bump_cache_write_seq(path);
        if let Some(cache) = &self.cache {
            cache.remove(path).await;
        }

        self.stats.total_put_count.fetch_add(1, Ordering::Relaxed);
        self.stats
            .total_put_bytes
            .fetch_add(bytes, Ordering::Relaxed);
    }
}

/// Streaming writer returned by [`Storage::stream_writer`].
///
/// It wraps the (optionally compressing) object-store writer purely to run the
/// same post-write bookkeeping as [`InnerStorage::put`] once the object is
/// actually published. Without it a `stream_writer` overwrite left the read
/// cache holding the previous value: `get` kept returning stale data until an
/// unrelated write happened to land in the same generation stripe.
struct StreamWriter {
    storage: Arc<InnerStorage>,
    path: Path,
    inner: Pin<Box<dyn tokio::io::AsyncWrite + Send>>,
    /// Bytes handed to this writer (pre-compression), mirroring the
    /// `original_len` accounting of `InnerStorage::put`.
    written: u64,
    limit: u64,
    /// In-flight bookkeeping future, polled to completion by `poll_shutdown`.
    completing: Option<BoxFuture<'static, ()>>,
    completed: bool,
    /// Once any write/flush fails, the multipart upload must never be
    /// committed by a later `shutdown` call. The inner writer is eventually
    /// dropped without publishing its buffered or multipart state.
    failed: bool,
}

impl StreamWriter {
    fn failed_error(&self) -> io::Error {
        io::Error::other(format!(
            "stream for {} previously failed and cannot be published",
            self.path
        ))
    }
}

impl tokio::io::AsyncWrite for StreamWriter {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if this.failed {
            return Poll::Ready(Err(this.failed_error()));
        }
        if this.completed || this.completing.is_some() {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "stream is shutting down",
            )));
        }
        if buf.len() as u64 > this.limit.saturating_sub(this.written) {
            this.failed = true;
            return Poll::Ready(Err(io::Error::other(format!(
                "stream for {} exceeds plaintext byte budget of {} bytes",
                this.path, this.limit
            ))));
        }
        match this.inner.as_mut().poll_write(cx, buf) {
            Poll::Ready(Ok(n)) => {
                this.written += n as u64;
                Poll::Ready(Ok(n))
            }
            Poll::Ready(Err(err)) => {
                this.failed = true;
                Poll::Ready(Err(err))
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.failed {
            return Poll::Ready(Err(this.failed_error()));
        }
        match this.inner.as_mut().poll_flush(cx) {
            Poll::Ready(Err(err)) => {
                this.failed = true;
                Poll::Ready(Err(err))
            }
            other => other,
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.failed {
            return Poll::Ready(Err(this.failed_error()));
        }
        if this.completed {
            return Poll::Ready(Ok(()));
        }

        if this.completing.is_none() {
            // The object is published by the inner shutdown; only then may the
            // cache be invalidated, or a concurrent reader could re-cache the
            // pre-write bytes after the invalidation.
            match this.inner.as_mut().poll_shutdown(cx) {
                Poll::Ready(Ok(())) => {}
                Poll::Ready(Err(err)) => {
                    this.failed = true;
                    return Poll::Ready(Err(err));
                }
                Poll::Pending => return Poll::Pending,
            }

            let storage = this.storage.clone();
            let path = this.path.clone();
            let written = this.written;
            this.completing = Some(Box::pin(async move {
                storage.published_write(&path, written).await;
            }));
        }

        let fut = this
            .completing
            .as_mut()
            .expect("completion future is set above");
        match fut.poll_unpin(cx) {
            Poll::Ready(()) => {
                this.completing = None;
                this.completed = true;
                Poll::Ready(Ok(()))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Caps how many plaintext bytes a stream may produce, regardless of whether
/// its input is compressed. The streaming writer uses the same explicit limit.
struct BoundedReader {
    inner: Pin<Box<dyn tokio::io::AsyncRead + Send>>,
    remaining: u64,
    limit: u64,
    path: String,
}

impl BoundedReader {
    fn new(inner: Pin<Box<dyn tokio::io::AsyncRead + Send>>, limit: u64, path: String) -> Self {
        Self {
            inner,
            remaining: limit,
            limit,
            path,
        }
    }
}

impl tokio::io::AsyncRead for BoundedReader {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();

        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }

        if this.remaining == 0 {
            // The budget is spent. Probe for one more byte to tell "the stream
            // ends exactly at the bound" (EOF, a normal read) from "the stream
            // keeps expanding" (over the bound, an error). The probe byte is
            // discarded, which is safe because that case never returns data.
            let mut probe = [0u8; 1];
            let mut probe_buf = tokio::io::ReadBuf::new(&mut probe);
            return match this.inner.as_mut().poll_read(cx, &mut probe_buf) {
                Poll::Ready(Ok(())) if probe_buf.filled().is_empty() => Poll::Ready(Ok(())),
                Poll::Ready(Ok(())) => Poll::Ready(Err(io::Error::other(format!(
                    "decompressed stream of {} exceeds the maximum of {}",
                    this.path, this.limit
                )))),
                other => other,
            };
        }

        // Never hand the inner reader more room than the remaining budget:
        // an `AsyncRead` that errors must not have filled the caller's buffer.
        let cap = (this.remaining.min(buf.remaining() as u64)) as usize;
        let mut limited = buf.take(cap);
        let unfilled_ptr = limited.filled().as_ptr();
        match this.inner.as_mut().poll_read(cx, &mut limited) {
            Poll::Ready(Ok(())) => {
                let produced = limited.filled().len();
                assert_eq!(
                    limited.filled().as_ptr(),
                    unfilled_ptr,
                    "inner AsyncRead replaced ReadBuf backing storage"
                );
                // Safety: `unfilled_ptr` matches `buf`'s unfilled region and
                // `produced` bytes were initialized by the inner reader (same
                // contract as `tokio::io::Take`).
                unsafe { buf.assume_init(produced) };
                buf.advance(produced);
                this.remaining -= produced as u64;
                Poll::Ready(Ok(()))
            }
            other => other,
        }
    }
}

/// An `AsyncWrite` implementation for writing small objects (< `max_small_object_size`)
/// in a single `put` operation.
///
/// Buffers all written data in memory until `poll_flush` or `poll_close` is called.
/// If the total size exceeds `max_small_object_size`, the final `put` operation will fail.
/// Use `StreamWriter` for potentially large objects.
pub struct SingleWriter {
    inner: Arc<InnerStorage>,
    path: Path,
    buf: Vec<u8>,
    mode: PutMode,
    /// Holds the future for the ongoing flush operation.
    flushing: Option<BoxFuture<'static, Result<ObjectVersion, DBError>>>,
    last_version: Option<ObjectVersion>,
}

impl SingleWriter {
    /// Takes the last stored `ObjectVersion` after a successful flush.
    pub fn take_version(&mut self) -> Option<ObjectVersion> {
        self.last_version.take()
    }
}

impl futures::io::AsyncWrite for SingleWriter {
    /// Appends the buffer to the internal `Vec<u8>`.
    fn poll_write(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.buf.extend_from_slice(buf);
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let mut written = 0;
        for s in bufs {
            self.buf.extend_from_slice(s);
            written += s.len();
        }
        Poll::Ready(Ok(written))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.as_mut().get_mut();

        // Start one PUT for the buffered bytes unless one is already running.
        if this.flushing.is_none() && !this.buf.is_empty() {
            let buf = std::mem::take(&mut this.buf);
            let inner = this.inner.clone();
            let path = this.path.clone();
            let mode = this.mode.clone();

            this.flushing = Some(Box::pin(
                async move { inner.put(path, buf.into(), mode).await },
            ));
        }

        if let Some(fut) = &mut this.flushing {
            match fut.poll_unpin(cx) {
                Poll::Ready(Ok(v)) => {
                    this.last_version = Some(v);
                    this.flushing = None;
                    Poll::Ready(Ok(()))
                }
                Poll::Ready(Err(e)) => {
                    this.flushing = None;
                    Poll::Ready(Err(io::Error::other(e)))
                }
                Poll::Pending => Poll::Pending,
            }
        } else {
            // Nothing buffered.
            Poll::Ready(Ok(()))
        }
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_flush(cx)
    }
}

impl tokio::io::AsyncWrite for SingleWriter {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<Result<usize, io::Error>> {
        futures::io::AsyncWrite::poll_write(self, cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
        futures::io::AsyncWrite::poll_flush(self, cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
        futures::io::AsyncWrite::poll_close(self, cx)
    }
}

/// Streams a `GetResult` into `Bytes`, aborting immediately if the cumulative
/// bytes yielded by the backend exceed `limit`.
async fn read_bounded_payload(
    result: object_store::GetResult,
    path: &Path,
    limit: usize,
) -> Result<Bytes, DBError> {
    let hint = usize::try_from(result.meta.size)
        .unwrap_or(limit)
        .min(limit)
        .min(4 * 1024 * 1024);
    let mut stream = result.into_stream();
    let Some(first) = stream.try_next().await.map_err(DBError::from)? else {
        return Ok(Bytes::new());
    };
    if first.len() > limit {
        return Err(DBError::PayloadTooLarge {
            path: path.to_string(),
            size: first.len(),
            limit,
        });
    }
    let Some(second) = stream.try_next().await.map_err(DBError::from)? else {
        return Ok(first);
    };
    let mut total = first.len().saturating_add(second.len());
    if total > limit {
        return Err(DBError::PayloadTooLarge {
            path: path.to_string(),
            size: total,
            limit,
        });
    }
    let mut buf = Vec::with_capacity(hint.max(total));
    buf.extend_from_slice(&first);
    buf.extend_from_slice(&second);
    while let Some(chunk) = stream.try_next().await.map_err(DBError::from)? {
        total = total.saturating_add(chunk.len());
        if total > limit {
            return Err(DBError::PayloadTooLarge {
                path: path.to_string(),
                size: total,
                limit,
            });
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf.into())
}

struct BoundedVecWriter {
    buf: Vec<u8>,
    limit: usize,
    attempted: Option<usize>,
}

impl io::Write for BoundedVecWriter {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let next = self.buf.len().saturating_add(data.len());
        if next > self.limit {
            self.attempted = Some(next);
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "encoded payload exceeds size limit",
            ));
        }
        self.buf.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn encode_cbor_bounded<T: Serialize>(
    value: &T,
    limit: usize,
    path: impl FnOnce() -> String,
    base: impl FnOnce() -> String,
) -> Result<Vec<u8>, DBError> {
    let mut writer = BoundedVecWriter {
        buf: Vec::with_capacity(256.min(limit)),
        limit,
        attempted: None,
    };
    match to_writer(value, &mut writer) {
        Ok(()) => Ok(writer.buf),
        Err(_) if writer.attempted.is_some() => Err(DBError::PayloadTooLarge {
            path: path(),
            size: writer.attempted.unwrap_or(limit.saturating_add(1)),
            limit,
        }),
        Err(source) => Err(DBError::Serialization {
            name: base(),
            source: source.into(),
        }),
    }
}

thread_local! {
    static ZSTD_CCTX: std::cell::RefCell<zstd_safe::CCtx<'static>> =
        std::cell::RefCell::new(zstd_safe::CCtx::create());
    static ZSTD_DCTX: std::cell::RefCell<zstd_safe::DCtx<'static>> =
        std::cell::RefCell::new(zstd_safe::DCtx::create());
}

/// Largest decompressed size accepted for one-shot pre-allocation in
/// `try_decompress`; larger claims or suspicious expansion ratios fall back to
/// streaming decompression so a forged header cannot trigger a huge upfront
/// allocation from a tiny payload.
const MAX_ONESHOT_DECOMPRESS_ALLOC: u64 = 4 * 1024 * 1024;
const MAX_ONESHOT_EXPANSION_RATIO: u64 = 16;

/// Compresses bytes using a thread-local `zstd_safe::CCtx`.
/// Returns the original data unchanged if compression does not reduce size
/// (e.g. already-compressed or incompressible payloads).
#[inline]
fn try_compress(data: Bytes, compress_level: i32) -> Bytes {
    let size = zstd_safe::compress_bound(data.len());
    let mut buf = Vec::with_capacity(size);
    let result = ZSTD_CCTX.with(|cell| {
        if let Ok(mut cctx) = cell.try_borrow_mut() {
            cctx.compress(&mut buf, &data[..], compress_level)
        } else {
            zstd_safe::compress(&mut buf, &data[..], compress_level)
        }
    });
    match result {
        Ok(_) if buf.len() < data.len() => buf.into(),
        Ok(_) => data, // Compression did not reduce size, return original
        Err(err) => {
            log::error!("Failed to compress data: {err:?}");
            data
        }
    }
}

/// Decompresses bytes using a thread-local `zstd_safe::DCtx`.
///
/// Data without the zstd magic passes through unchanged. Data with the magic
/// that cannot be decompressed (corrupt frame, or a decompressed size beyond
/// `max_size`) returns an error.
#[inline]
fn try_decompress(data: Bytes, max_size: u64) -> Result<Bytes, String> {
    if !zstd_compressed(data.as_ref()) {
        return Ok(data);
    }

    match zstd_safe::find_decompressed_size(data.as_ref()) {
        Ok(Some(size)) => {
            if size > max_size {
                return Err(format!(
                    "decompressed size {size} exceeds the maximum of {max_size}"
                ));
            }
            let max_ratio_size = (data.len() as u64).saturating_mul(MAX_ONESHOT_EXPANSION_RATIO);
            if size > MAX_ONESHOT_DECOMPRESS_ALLOC
                || size > max_ratio_size
                || usize::try_from(size).is_err()
            {
                return streaming_decompress(&data, max_size).map(Bytes::from);
            }
            let mut buf = Vec::with_capacity(size as usize);
            let result = ZSTD_DCTX.with(|cell| {
                if let Ok(mut dctx) = cell.try_borrow_mut() {
                    dctx.decompress(&mut buf, &data[..])
                } else {
                    zstd_safe::decompress(&mut buf, &data[..])
                }
            });
            match result {
                Ok(_) => Ok(buf.into()),
                Err(err) => Err(format!("failed to decompress (known size): {err:?}")),
            }
        }
        // Unknown decompressed size: fall back to streaming decompression with a
        // growing output buffer, capped by `max_size` to mitigate decompression
        // bombs.
        Ok(None) => streaming_decompress(&data, max_size).map(Bytes::from),
        Err(err) => Err(format!("find_decompressed_size error: {err:?}")),
    }
}

/// Streaming decompression with a doubling output buffer, capped at `max_size`.
/// Also handles concatenated zstd frames within the same cumulative budget.
fn streaming_decompress(data: &[u8], max_size: u64) -> Result<Vec<u8>, String> {
    ZSTD_DCTX.with(|cell| {
        if let Ok(mut dctx) = cell.try_borrow_mut() {
            streaming_decompress_with_ctx(&mut dctx, data, max_size)
        } else {
            let mut dctx = zstd_safe::DCtx::create();
            streaming_decompress_with_ctx(&mut dctx, data, max_size)
        }
    })
}

fn streaming_decompress_with_ctx(
    dctx: &mut zstd_safe::DCtx<'_>,
    data: &[u8],
    max_size: u64,
) -> Result<Vec<u8>, String> {
    dctx.reset(zstd_safe::ResetDirective::SessionOnly)
        .map_err(|e| format!("DCtx::reset: {e:?}"))?;

    // Start with a reasonable guess; we'll grow as needed. Never pre-allocate
    // beyond `max_size`, so a tiny limit doesn't trigger a large allocation.
    let initial = (data.len().saturating_mul(4))
        .clamp(64 * 1024, 4 * 1024 * 1024)
        .min(max_size.saturating_add(1).min(usize::MAX as u64) as usize);
    let mut out: Vec<u8> = Vec::with_capacity(initial);
    let mut in_buf = zstd_safe::InBuffer::around(data);

    loop {
        // Ensure spare capacity to write into.
        if out.capacity() == out.len() {
            // Grow geometrically, but never beyond max_size.
            let new_cap = out.capacity().saturating_mul(2).max(64 * 1024);
            let cap = (new_cap as u64).min(max_size.saturating_add(1)) as usize;
            if cap <= out.len() {
                return Err(format!("decompressed output exceeds max_size {max_size}"));
            }
            out.reserve(cap - out.len());
        }

        let in_pos_before = in_buf.pos();
        let out_len_before = out.len();

        let cur_len = out.len();
        let mut out_buf = zstd_safe::OutBuffer::around_pos(&mut out, cur_len);
        let hint = dctx
            .decompress_stream(&mut out_buf, &mut in_buf)
            .map_err(|e| format!("decompress_stream: {e:?}"))?;
        let written = out_buf.pos();
        // Safety: zstd-safe's OutBuffer writes into the spare capacity and
        // exposes the new logical length via pos(); reflect it on the Vec.
        unsafe {
            out.set_len(written);
        }

        if (out.len() as u64) > max_size {
            return Err(format!("decompressed output exceeds max_size {max_size}"));
        }

        // zstd resets cleanly at each frame boundary (including skippable
        // frames). Require consuming the full input so trailing garbage or a
        // truncated follow-up frame header fails identically to
        // `stream_reader` (`multiple_members(true)`) and `find_decompressed_size`.
        if hint == 0 {
            if in_buf.pos() == data.len() {
                return Ok(out);
            }
            continue;
        }

        if in_buf.pos() == in_pos_before && out.len() == out_len_before {
            return Err("incomplete zstd frame: input exhausted before end of stream".to_string());
        }
    }
}

fn zstd_compressed(data: &[u8]) -> bool {
    // Check if the data is compressed using zstd
    if data.len() < 4 {
        return false;
    }
    let magic = &data[0..4];
    magic == b"\x28\xb5\x2f\xfd"
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn internal_objects_have_symmetric_budgets_independent_of_document_size() {
        use object_store::memory::InMemory;
        for compression in [0, 3] {
            let storage = super::Storage::connect(
                "internal_budget".into(),
                std::sync::Arc::new(InMemory::new()),
                super::StorageConfig {
                    max_small_object_size: 4096,
                    compress_level: compression,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            let data = bytes::Bytes::from(vec![b'x'; 100_000]);
            assert!(matches!(
                storage
                    .put_bytes("public", data.clone(), super::PutMode::Create)
                    .await,
                Err(crate::error::DBError::PayloadTooLarge { .. })
            ));
            storage
                .put_internal_bytes("index", data.clone(), super::PutMode::Create)
                .await
                .unwrap();
            assert_eq!(storage.fetch_internal_bytes("index").await.unwrap().0, data);
            let path = storage.full_path("index");
            assert!(
                storage
                    .inner_fetch_with_budget(&path, Some(100_000))
                    .await
                    .is_ok()
            );
            assert!(
                storage
                    .inner_fetch_with_budget(&path, Some(99_999))
                    .await
                    .is_err()
            );
        }
    }

    use super::*;
    use crate::unix_ms;
    use anda_object_store::{FaultGate, FaultKind, FaultOp, FaultRule, FaultStore};
    use object_store::memory::InMemory;
    use tokio::io::AsyncReadExt;

    // 创建一个测试用的存储实例
    async fn create_test_storage() -> Storage {
        let object_store = Arc::new(InMemory::new());
        let config = StorageConfig::default();
        Storage::connect("test".to_string(), object_store, config)
            .await
            .expect("Failed to create test storage")
    }

    #[tokio::test]
    async fn test_storage_connect() {
        let storage = create_test_storage().await;

        // 验证基本属性
        assert_eq!(storage.base_path().as_ref(), "test");
        assert_eq!(storage.bucket_overload_size(), 1024 * 1024);

        // 验证元数据
        let metadata = storage.metadata();
        assert_eq!(metadata.path, "test");
        assert_eq!(metadata.config.compress_level, 3);
        assert_eq!(metadata.config.cache_max_capacity, 10000);
    }

    #[tokio::test]
    async fn test_storage_metadata() {
        let storage = create_test_storage().await;
        let now_ms = unix_ms();

        // 存储元数据
        storage
            .store_metadata(0, now_ms)
            .await
            .expect("Failed to store metadata");

        // 验证元数据已更新
        let metadata = storage.metadata();
        assert!(metadata.stats.last_saved <= now_ms);
        assert_eq!(metadata.stats.version, 1);

        // 再次存储，但使用较小的时间戳（应该被忽略）
        storage
            .store_metadata(0, now_ms - 1000)
            .await
            .expect("Failed to store metadata");
        let metadata2 = storage.metadata();
        assert_eq!(metadata.stats.version, metadata2.stats.version);
    }

    #[tokio::test]
    async fn test_storage_metadata_failed_put_can_retry_same_checkpoint_and_timestamp() {
        let path = "metadata_retry";
        let (store, faults) = FaultStore::wrap(InMemory::new());
        let object_store = Arc::new(store);
        let config = StorageConfig {
            compress_level: 0,
            ..Default::default()
        };
        let storage = Storage::connect(path.to_string(), object_store.clone(), config.clone())
            .await
            .unwrap();

        faults.push_rule(FaultRule::fail_once(
            FaultOp::Put,
            format!("{path}/{}", Storage::METADATA_PATH),
        ));
        assert!(storage.store_metadata(42, 123_456).await.is_err());
        let failed_stats = storage.stats();
        assert_eq!(failed_stats.check_point, 0);
        assert_eq!(failed_stats.last_saved, 0);
        assert_eq!(failed_stats.version, 0);

        // An identical retry must not be suppressed by the rate limiter.
        storage.store_metadata(42, 123_456).await.unwrap();
        let saved_stats = storage.stats();
        assert_eq!(saved_stats.check_point, 42);
        assert_eq!(saved_stats.last_saved, 123_456);
        assert_eq!(saved_stats.version, 1);

        // Reopen from the same object store to verify those exact target
        // values were part of the durable metadata snapshot.
        drop(storage);
        let reopened = Storage::connect(path.to_string(), object_store, config)
            .await
            .unwrap();
        let reopened_stats = reopened.stats();
        assert_eq!(reopened_stats.check_point, 42);
        assert_eq!(reopened_stats.last_saved, 123_456);
        assert_eq!(reopened_stats.version, 1);
    }

    #[tokio::test]
    async fn test_storage_connect_adopts_caller_path_after_relocation() {
        #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
        struct TestDoc {
            value: i32,
        }

        let object_store = Arc::new(InMemory::new());
        let config = StorageConfig {
            compress_level: 0,
            ..Default::default()
        };

        let origin = Storage::connect("p1".to_string(), object_store.clone(), config.clone())
            .await
            .unwrap();
        origin.create("doc", &TestDoc { value: 1 }).await.unwrap();
        origin.store_metadata(1, unix_ms()).await.unwrap();
        drop(origin);

        // 把 p1 下的所有对象复制到 p2，模拟数据集被搬迁/恢复到新前缀
        let locations: Vec<Path> = object_store
            .list(Some(&Path::from("p1")))
            .map_ok(|meta| meta.location)
            .try_collect()
            .await
            .unwrap();
        assert!(!locations.is_empty());
        for from in &locations {
            let to = Path::from(format!("p2/{}", from.as_ref().trim_start_matches("p1/")));
            object_store.copy(from, &to).await.unwrap();
        }

        // 打开方给出的前缀才是权威：持久化的 path 必须被对齐，
        // 否则所有读写（以及 drop_data）都会打到原始位置上
        let relocated = Storage::connect("p2".to_string(), object_store.clone(), config)
            .await
            .unwrap();
        assert_eq!(relocated.base_path().as_ref(), "p2");
        assert_eq!(relocated.metadata().path, "p2");
        // 持久化的其余字段仍然生效
        assert_eq!(relocated.stats().check_point, 1);

        relocated
            .put("doc", &TestDoc { value: 2 }, None)
            .await
            .unwrap();
        relocated.store_metadata(2, unix_ms()).await.unwrap();
        relocated.drop_data().await.unwrap();

        // p2 被清空，p1 原封不动
        let remaining: Vec<Path> = object_store
            .list(Some(&Path::from("p2")))
            .map_ok(|meta| meta.location)
            .try_collect()
            .await
            .unwrap();
        assert!(remaining.is_empty());

        let origin = Storage::connect("p1".to_string(), object_store, StorageConfig::default())
            .await
            .unwrap();
        assert_eq!(origin.base_path().as_ref(), "p1");
        assert_eq!(origin.metadata().path, "p1");
        let (doc, _) = origin.get::<TestDoc>("doc").await.unwrap();
        assert_eq!(doc, TestDoc { value: 1 });
    }

    #[tokio::test]
    async fn test_create_get_put() {
        let storage = create_test_storage().await;

        // 测试数据
        #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
        struct TestDoc {
            id: String,
            value: i32,
        }

        let doc = TestDoc {
            id: "test1".to_string(),
            value: 42,
        };

        // 创建文档
        let version = storage
            .create("doc1", &doc)
            .await
            .expect("Failed to create document");

        // 获取文档
        let (fetched_doc, fetched_version) = storage
            .get::<TestDoc>("doc1")
            .await
            .expect("Failed to get document");

        // 验证文档内容和版本
        assert_eq!(doc, fetched_doc);
        assert_eq!(version, fetched_version);

        // 更新文档
        let updated_doc = TestDoc {
            id: "test1".to_string(),
            value: 100,
        };

        let new_version = storage
            .put("doc1", &updated_doc, Some(fetched_version.clone()))
            .await
            .expect("Failed to update document");
        println!("Updated version: {new_version:?}");

        // 获取更新后的文档
        let (fetched_updated_doc, _) = storage
            .get::<TestDoc>("doc1")
            .await
            .expect("Failed to get updated document");

        // 验证更新后的文档内容
        assert_eq!(updated_doc, fetched_updated_doc);

        // 验证统计信息
        let stats = storage.stats();
        println!("Stats: {stats:?}");
        assert_eq!(stats.total_fetch_count, 2);
        assert_eq!(stats.total_put_count, 2);
        assert_eq!(stats.total_cache_get_count, 0);
    }

    /// Regression (#15): `cache_max_capacity` keeps its persisted
    /// entry-count semantics. A `storage_meta.cbor` written before
    /// `cache_max_bytes` existed must deserialize with `cache_max_bytes:
    /// None`, and the byte-weighted cache only activates when the new field
    /// is set explicitly.
    #[tokio::test]
    async fn test_storage_config_cache_semantics_are_backward_compatible() {
        // A config shape as persisted before the `cache_max_bytes` field.
        #[derive(Serialize)]
        struct OldStorageConfig {
            cache_max_capacity: u64,
            compress_level: i32,
            object_chunk_size: usize,
            max_small_object_size: usize,
            bucket_overload_size: usize,
        }

        let old = OldStorageConfig {
            cache_max_capacity: 10000,
            compress_level: 3,
            object_chunk_size: 256 * 1024,
            max_small_object_size: 2000 * 1024,
            bucket_overload_size: 1024 * 1024,
        };
        let mut buf = Vec::new();
        to_writer(&old, &mut buf).unwrap();
        let decoded: StorageConfig = from_slice(&buf).unwrap();
        assert_eq!(decoded.cache_max_capacity, 10000);
        assert_eq!(decoded.cache_max_bytes, None);
        // The decoded legacy config equals the current default, so
        // `Storage::connect` does not log a spurious config mismatch.
        assert_eq!(decoded, StorageConfig::default());

        // Entry-count mode: an object far larger than 1 KiB still counts as
        // one entry, so it stays cached even with a tiny capacity.
        let store = Arc::new(InMemory::new());
        let storage = Storage::connect(
            "entry_mode".to_string(),
            store.clone(),
            StorageConfig {
                cache_max_capacity: 4,
                compress_level: 0,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let big = vec![7u8; 64 * 1024];
        storage.create("big", &big).await.unwrap();
        let _ = storage.get::<Vec<u8>>("big").await.unwrap();
        let hits_before = storage.stats().total_cache_get_count;
        let _ = storage.get::<Vec<u8>>("big").await.unwrap();
        assert_eq!(storage.stats().total_cache_get_count, hits_before + 1);

        // Byte mode: setting `cache_max_bytes` enables the size weigher; the
        // cache still serves small objects.
        let storage = Storage::connect(
            "byte_mode".to_string(),
            store.clone(),
            StorageConfig {
                cache_max_bytes: Some(1024 * 1024),
                compress_level: 0,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        storage.create("small", &vec![1u8, 2, 3]).await.unwrap();
        let _ = storage.get::<Vec<u8>>("small").await.unwrap();
        let hits_before = storage.stats().total_cache_get_count;
        let _ = storage.get::<Vec<u8>>("small").await.unwrap();
        assert_eq!(storage.stats().total_cache_get_count, hits_before + 1);

        // `Some(0)` disables the cache entirely.
        let storage = Storage::connect(
            "disabled_mode".to_string(),
            store,
            StorageConfig {
                cache_max_bytes: Some(0),
                compress_level: 0,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert!(storage.inner.cache.is_none());
    }

    #[tokio::test]
    async fn test_fetch_and_cache() {
        let storage = create_test_storage().await;

        // 测试数据
        #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
        struct TestDoc {
            id: String,
            data: Vec<u8>,
        }

        // 创建一个小文档（应该会被缓存）
        let small_doc = TestDoc {
            id: "small".to_string(),
            data: vec![1, 2, 3],
        };

        storage
            .create("small_doc", &small_doc)
            .await
            .expect("Failed to create small document");

        // 获取文档两次（第二次应该从缓存获取）
        let stats_before = storage.stats();
        let (_, _) = storage
            .get::<TestDoc>("small_doc")
            .await
            .expect("Failed to get small document");
        let (_, _) = storage
            .get::<TestDoc>("small_doc")
            .await
            .expect("Failed to get small document again");
        let stats_after = storage.stats();

        // 验证 fetch 计数只增加了一次（第二次从缓存获取）
        assert_eq!(
            stats_after.total_fetch_count,
            stats_before.total_fetch_count + 1
        );
        assert_eq!(
            stats_after.total_cache_get_count,
            stats_before.total_cache_get_count + 1
        );

        // 直接 fetch（绕过缓存）
        let stats_before = storage.stats();
        let (_, _) = storage
            .fetch::<TestDoc>("small_doc")
            .await
            .expect("Failed to fetch small document");
        let stats_after = storage.stats();

        // 验证 fetch 计数增加了一次
        assert_eq!(
            stats_after.total_fetch_count,
            stats_before.total_fetch_count + 1
        );
    }

    #[tokio::test]
    async fn test_fetch_bytes() {
        let storage = create_test_storage().await;

        // 创建原始数据
        let data = b"raw data for testing".to_vec();
        storage
            .inner
            .put(
                storage.full_path("raw_doc"),
                data.clone().into(),
                PutMode::Create,
            )
            .await
            .expect("Failed to create raw document");

        // 获取原始数据
        let (fetched_data, _) = storage
            .fetch_bytes("raw_doc")
            .await
            .expect("Failed to fetch raw document");

        // 验证数据内容
        assert_eq!(&data[..], &fetched_data[..]);
    }

    #[tokio::test]
    async fn test_stream_reader() {
        let storage = create_test_storage().await;

        // Write data using stream_writer (the paired write path for stream_reader)
        let data = b"test data for streaming".to_vec();
        let mut writer = storage.stream_writer("stream_doc");
        tokio::io::AsyncWriteExt::write_all(&mut writer, &data)
            .await
            .expect("Failed to write data");
        tokio::io::AsyncWriteExt::shutdown(&mut writer)
            .await
            .expect("Failed to shutdown writer");

        // 创建流式读取器
        let mut reader = storage
            .stream_reader("stream_doc")
            .await
            .expect("Failed to create stream reader");

        // 读取数据
        let mut buffer = Vec::new();
        reader
            .read_to_end(&mut buffer)
            .await
            .expect("Failed to read from stream");

        // 验证数据内容
        assert_eq!(data, buffer);
    }

    #[tokio::test]
    async fn buffered_and_streamed_reads_consume_all_zstd_frames() {
        let storage = create_test_storage().await;
        let first = vec![b'a'; 4096];
        let second = vec![b'b'; 4096];
        let mut frames = try_compress(first.clone().into(), 3).to_vec();
        // Empty zstd skippable frame.
        frames.extend_from_slice(&[0x50, 0x2a, 0x4d, 0x18, 0, 0, 0, 0]);
        frames.extend_from_slice(&try_compress(second.clone().into(), 3));
        storage
            .inner
            .object_store
            .put(&storage.full_path("frames"), frames.into())
            .await
            .unwrap();
        let expected = [first, second].concat();
        assert_eq!(
            storage.fetch_bytes("frames").await.unwrap().0.as_ref(),
            expected
        );
        let mut data = Vec::new();
        storage
            .stream_reader("frames")
            .await
            .unwrap()
            .read_to_end(&mut data)
            .await
            .unwrap();
        assert_eq!(data, expected);
        assert!(
            storage
                .stream_reader_with_limit("frames", 4096)
                .await
                .unwrap()
                .read_to_end(&mut Vec::new())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn buffered_and_streamed_reads_reject_trailing_bytes_after_unknown_size_zstd_frame() {
        use tokio::io::AsyncWriteExt;

        let storage = create_test_storage().await;
        let payload = vec![b'z'; 4096];
        let mut encoder = async_compression::tokio::write::ZstdEncoder::new(Vec::new());
        encoder.write_all(&payload).await.unwrap();
        encoder.shutdown().await.unwrap();
        let unknown_size_frame = encoder.into_inner();
        assert_eq!(
            zstd_safe::find_decompressed_size(&unknown_size_frame).unwrap(),
            None,
            "stream-encoded frame must exercise streaming_decompress_with_ctx"
        );

        storage
            .inner
            .object_store
            .put(
                &storage.full_path("unknown_ok"),
                unknown_size_frame.clone().into(),
            )
            .await
            .unwrap();
        assert_eq!(
            storage.fetch_bytes("unknown_ok").await.unwrap().0.as_ref(),
            payload
        );

        for (name, suffix) in [
            ("trailing_garbage", b"garbage".as_slice()),
            ("truncated_magic", &[0x28, 0xb5]),
        ] {
            let mut bad = unknown_size_frame.clone();
            bad.extend_from_slice(suffix);
            storage
                .inner
                .object_store
                .put(&storage.full_path(name), bad.into())
                .await
                .unwrap();
            assert!(
                storage.fetch_bytes(name).await.is_err(),
                "fetch_bytes must reject {name}"
            );
            let mut out = Vec::new();
            let streamed = storage
                .stream_reader(name)
                .await
                .unwrap()
                .read_to_end(&mut out)
                .await;
            assert!(streamed.is_err(), "stream_reader must reject {name}");
        }
    }

    #[tokio::test]
    async fn test_delete() {
        let storage = create_test_storage().await;

        // 创建测试数据
        #[derive(Debug, Clone, Serialize, Deserialize)]
        struct TestDoc {
            id: String,
        }

        let doc = TestDoc {
            id: "to_delete".to_string(),
        };

        storage
            .create("delete_doc", &doc)
            .await
            .expect("Failed to create document");

        // 验证文档存在
        let result = storage.get::<TestDoc>("delete_doc").await;
        assert!(result.is_ok());

        // 删除文档
        storage
            .delete("delete_doc")
            .await
            .expect("Failed to delete document");

        // 验证文档已删除
        let result = storage.get::<TestDoc>("delete_doc").await;
        assert!(matches!(result, Err(DBError::NotFound { .. })));

        // 验证删除计数
        let stats = storage.stats();
        assert!(stats.total_delete_count > 0);
    }

    #[tokio::test]
    async fn test_compression() {
        // 创建一个启用压缩的存储
        let object_store = Arc::new(InMemory::new());
        let config = StorageConfig {
            compress_level: 3,
            ..Default::default()
        };
        let storage_with_compression =
            Storage::connect("compressed".to_string(), object_store.clone(), config)
                .await
                .expect("Failed to create storage with compression");

        // 创建一个禁用压缩的存储
        let config = StorageConfig {
            compress_level: 0,
            ..Default::default()
        }; // 禁用压缩
        let storage_without_compression =
            Storage::connect("uncompressed".to_string(), object_store, config)
                .await
                .expect("Failed to create storage without compression");

        // 创建一个可压缩的大文档
        let large_data = vec![b'a'; 10000];

        // 分别存储到两个存储中
        storage_with_compression
            .put_bytes("large_doc", large_data.clone().into(), PutMode::Create)
            .await
            .expect("Failed to store compressed document");

        storage_without_compression
            .put_bytes("large_doc", large_data.clone().into(), PutMode::Create)
            .await
            .expect("Failed to store uncompressed document");

        // 获取两个文档的元数据
        let compressed_meta = storage_with_compression
            .inner
            .object_store
            .head(&storage_with_compression.full_path("large_doc"))
            .await
            .expect("Failed to get compressed document metadata");

        let uncompressed_meta = storage_without_compression
            .inner
            .object_store
            .head(&storage_without_compression.full_path("large_doc"))
            .await
            .expect("Failed to get uncompressed document metadata");

        // 验证压缩版本的大小应该小于未压缩版本
        println!(
            "Compressed size: {}, Uncompressed size: {}",
            compressed_meta.size, uncompressed_meta.size
        );
        assert!(compressed_meta.size < uncompressed_meta.size);
        let (large_doc, _) = storage_with_compression
            .fetch_bytes("large_doc")
            .await
            .expect("Failed to get compressed document");
        assert_eq!(&large_doc, &large_data);

        let (large_doc, _) = storage_without_compression
            .fetch_bytes("large_doc")
            .await
            .expect("Failed to get uncompressed document");
        assert_eq!(&large_doc, &large_data);
    }

    #[tokio::test]
    async fn test_to_writer() {
        let storage = create_test_storage().await;

        // 使用 to_writer 写入数据
        let mut writer = storage.to_writer("writer_doc", PutMode::Create);

        let test_data = b"Hello, this is test data for to_writer!";
        tokio::io::AsyncWriteExt::write_all(&mut writer, test_data)
            .await
            .expect("Failed to write data");

        // 确保数据被刷新到存储中
        tokio::io::AsyncWriteExt::flush(&mut writer)
            .await
            .expect("Failed to flush data");

        // 读取并验证数据
        let (fetched_data, _) = storage
            .fetch_bytes("writer_doc")
            .await
            .expect("Failed to fetch written document");

        assert_eq!(&fetched_data[..], &test_data[..]);
    }

    #[tokio::test]
    async fn test_single_writer_one_shot_contract() {
        let storage = create_test_storage().await;

        let mut writer = storage.to_writer("one_shot", PutMode::Create);
        tokio::io::AsyncWriteExt::write_all(&mut writer, b"first")
            .await
            .unwrap();
        tokio::io::AsyncWriteExt::flush(&mut writer).await.unwrap();
        assert!(writer.take_version().is_some());
        assert!(writer.take_version().is_none());

        // The buffer is consumed by the first flush. Writing again and
        // flushing performs a second independent put with the same mode; with
        // PutMode::Create it fails (the object already exists) and the second
        // buffer is lost — SingleWriter is effectively a one-shot writer.
        tokio::io::AsyncWriteExt::write_all(&mut writer, b"second")
            .await
            .unwrap();
        let err = tokio::io::AsyncWriteExt::flush(&mut writer)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Other);

        // The stored object still holds the first flush's contents, and a
        // subsequent empty flush is a no-op.
        let (data, _) = storage.fetch_bytes("one_shot").await.unwrap();
        assert_eq!(&data[..], b"first");
        tokio::io::AsyncWriteExt::flush(&mut writer).await.unwrap();
    }

    #[tokio::test]
    async fn test_drop_prefix_updates_cache_generation_and_delete_count() {
        let storage = create_test_storage().await;

        #[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
        struct T {
            k: u32,
        }

        storage.create("del/a", &T { k: 1 }).await.unwrap();
        storage.create("del/b", &T { k: 2 }).await.unwrap();
        let _ = storage.get::<T>("del/a").await.unwrap();

        let path = storage.full_path("del/a");
        let seq_before = storage.inner.cache_write_seq(&path);
        let deletes_before = storage.stats().total_delete_count;
        storage.drop_prefix("del/").await.unwrap();

        // Each deleted object bumps its cache generation (so a racing get
        // cannot re-populate the cache with pre-delete bytes) and the delete
        // counter.
        assert!(storage.inner.cache_write_seq(&path) > seq_before);
        assert_eq!(storage.stats().total_delete_count, deletes_before + 2);
        assert!(matches!(
            storage.get::<T>("del/a").await,
            Err(DBError::NotFound { .. })
        ));
    }

    #[tokio::test]
    async fn test_drop_prefix_invalidates_successful_deletes_after_an_error() {
        let backing = Arc::new(InMemory::new());
        let (inner, inner_faults) = FaultStore::wrap(backing.clone());
        let (store, faults) = FaultStore::wrap(inner);
        let storage = Storage::connect(
            "partial_delete".into(),
            Arc::new(store),
            StorageConfig {
                compress_level: 0,
                ..StorageConfig::default().with_cache_max_bytes(1024 * 1024)
            },
        )
        .await
        .unwrap();
        storage.create("del/a", &1_u64).await.unwrap();
        storage.create("del/b", &2_u64).await.unwrap();
        assert_eq!(storage.get::<u64>("del/b").await.unwrap().0, 2);
        let deletes_before = storage.stats().total_delete_count;

        // Hold A before its failure so B is deleted while the ordered bulk
        // stream still waits for A. B's success is yielded after A's error.
        let gate = FaultGate::new();
        faults.push_rule(FaultRule {
            kind: FaultKind::PauseBefore(gate.clone()),
            ..FaultRule::fail_once(FaultOp::Delete, "del/a")
        });
        inner_faults.push_rule(FaultRule::fail_once(FaultOp::Delete, "del/a"));
        let mut deleting = Box::pin(storage.drop_prefix("del/"));
        assert!(futures::poll!(deleting.as_mut()).is_pending());
        assert!(matches!(
            backing.head(&storage.full_path("del/b")).await,
            Err(object_store::Error::NotFound { .. })
        ));
        gate.release();
        assert!(matches!(deleting.await, Err(DBError::Storage { .. })));

        assert_eq!(storage.get::<u64>("del/a").await.unwrap().0, 1);
        assert!(matches!(
            storage.get::<u64>("del/b").await,
            Err(DBError::NotFound { .. })
        ));
        assert_eq!(storage.stats().total_delete_count, deletes_before + 1);

        // A retry cannot invalidate B by listing it: B is already gone.
        storage.drop_prefix("del/").await.unwrap();
        assert_eq!(storage.stats().total_delete_count, deletes_before + 2);
        for path in ["del/a", "del/b"] {
            assert!(matches!(
                storage.get::<u64>(path).await,
                Err(DBError::NotFound { .. })
            ));
        }
    }

    #[tokio::test]
    async fn test_cache_insert_after_write_invalidation_cannot_serve_stale() {
        let storage = create_test_storage().await;
        storage.create("cache_race", &1_u64).await.unwrap();

        // Model a reader that fetched the old object and passed the first
        // write-sequence check, but whose asynchronous cache insertion has not
        // completed yet.
        let path = storage.full_path("cache_race");
        let (stale_bytes, stale_version) = storage.inner_fetch(&path).await.unwrap();
        let reader_write_seq = storage.inner.cache_write_seq(&path);

        // The writer publishes the new object and finishes its cache removal
        // before the reader's delayed insertion completes.
        storage.put("cache_race", &2_u64, None).await.unwrap();
        let cache = storage.inner.cache.as_ref().unwrap();
        cache
            .insert(
                path.clone(),
                Arc::new(CachedObject {
                    bytes: stale_bytes,
                    version: stale_version,
                    write_seq: reader_write_seq,
                    owner: Arc::downgrade(&storage.inner),
                }),
            )
            .await;

        // The next read must fetch the writer's value, not the stale bytes
        // that completed insertion after invalidation.
        assert_eq!(storage.get::<u64>("cache_race").await.unwrap().0, 2);
    }

    #[tokio::test]
    async fn test_private_cache_list_and_compression_edges() {
        let storage = create_test_storage().await;

        let cached_path = storage.full_path("bad_cached");
        storage
            .inner
            .cache
            .as_ref()
            .unwrap()
            .insert(
                cached_path,
                Arc::new(CachedObject {
                    bytes: Bytes::from_static(b"bad cached cbor"),
                    owner: Arc::downgrade(&storage.inner),
                    version: ObjectVersion {
                        e_tag: None,
                        version: None,
                    },
                    write_seq: storage
                        .inner
                        .cache_write_seq(&storage.full_path("bad_cached")),
                }),
            )
            .await;
        assert!(matches!(
            storage.get::<u64>("bad_cached").await,
            Err(DBError::Serialization { .. })
        ));

        storage
            .put_bytes(
                "bad_list",
                Bytes::from_static(b"bad list cbor"),
                PutMode::Overwrite,
            )
            .await
            .unwrap();
        let mut listed = storage.list::<u64>(None, None);
        assert!(matches!(
            listed.next().await.transpose(),
            Err(DBError::Serialization { .. })
        ));
        let mut metas = storage.list_meta(None, None);
        assert!(metas.next().await.transpose().unwrap().is_some());

        let incompressible = Bytes::from_static(b"abc");
        assert_eq!(try_compress(incompressible.clone(), 3), incompressible);

        let original = Bytes::from(vec![b'a'; 8192]);
        let compressed = try_compress(original.clone(), 3);
        assert!(zstd_compressed(compressed.as_ref()));
        assert_eq!(
            try_decompress(compressed.clone(), u64::MAX).unwrap(),
            original
        );
        // Oversized or corrupt frames error out instead of silently returning
        // the compressed bytes (which would surface as an unrelated
        // deserialization error downstream).
        assert!(try_decompress(compressed.clone(), 1).is_err());
        assert_eq!(
            try_decompress(Bytes::from_static(b"plain"), 100).unwrap(),
            Bytes::from_static(b"plain")
        );

        let invalid_frame = Bytes::from_static(b"\x28\xb5\x2f\xfdinvalid");
        assert!(try_decompress(invalid_frame.clone(), 100).is_err());
        assert!(streaming_decompress(compressed.as_ref(), u64::MAX).is_ok());
        assert!(streaming_decompress(compressed.as_ref(), 1).is_err());
        assert!(!zstd_compressed(b"abc"));

        // A truncated frame must terminate with an error instead of spinning
        // forever: the input drains mid-frame while zstd still expects more.
        let truncated = &compressed[..compressed.len() / 2];
        assert!(streaming_decompress(truncated, u64::MAX).is_err());
    }

    #[tokio::test]
    async fn test_stream_writer() {
        let storage = create_test_storage().await;

        // 创建一个流式写入器
        let mut writer = storage.stream_writer("stream_write_doc");

        // 写入大量数据以测试分块和潜在的压缩
        let large_data = vec![b'x'; 1024 * 1024]; // 1MB 数据
        tokio::io::AsyncWriteExt::write_all(&mut writer, &large_data)
            .await
            .expect("Failed to write large data");

        // 关闭写入器以确保所有数据被写入
        tokio::io::AsyncWriteExt::shutdown(&mut writer)
            .await
            .expect("Failed to close writer");

        // 读取并验证数据
        let mut reader = storage
            .stream_reader("stream_write_doc")
            .await
            .expect("Failed to create stream reader");

        let mut read_data = Vec::new();
        tokio::io::AsyncReadExt::read_to_end(&mut reader, &mut read_data)
            .await
            .expect("Failed to read from stream");

        assert_eq!(read_data.len(), large_data.len());
        assert_eq!(read_data, large_data);
    }

    #[tokio::test]
    async fn test_stream_reader_writer_with_compression() {
        let storage = create_test_storage().await;

        // 创建可压缩的重复数据
        let compressible_data = vec![b'y'; 500 * 1024]; // 500KB 重复数据

        // 使用流式写入器写入数据
        let mut writer = storage.stream_writer("compressed_doc");
        tokio::io::AsyncWriteExt::write_all(&mut writer, &compressible_data)
            .await
            .expect("Failed to write compressible data");
        tokio::io::AsyncWriteExt::shutdown(&mut writer)
            .await
            .expect("Failed to close writer");

        // 使用流式读取器读回数据
        let mut reader = storage
            .stream_reader("compressed_doc")
            .await
            .expect("Failed to create stream reader");

        let mut read_data = Vec::new();
        tokio::io::AsyncReadExt::read_to_end(&mut reader, &mut read_data)
            .await
            .expect("Failed to read from stream");

        // 验证数据完整性
        assert_eq!(read_data.len(), compressible_data.len());
        assert_eq!(read_data, compressible_data);

        // 验证文件大小（如果启用了压缩，存储大小应小于原始大小）
        if storage.inner.metadata.config.compress_level > 0 {
            let meta = storage
                .inner
                .object_store
                .head(&storage.full_path("compressed_doc"))
                .await
                .expect("Failed to get metadata");

            println!(
                "Original size: {}, Stored size: {}",
                compressible_data.len(),
                meta.size
            );
            assert!(meta.size < compressible_data.len() as u64);
        }
    }

    #[tokio::test]
    async fn test_interleaved_read_write() {
        let storage = create_test_storage().await;

        // 写入部分数据
        let mut writer = storage.to_writer("interleaved_doc", PutMode::Create);
        tokio::io::AsyncWriteExt::write_all(&mut writer, b"First part of data.")
            .await
            .expect("Failed to write first part");
        tokio::io::AsyncWriteExt::flush(&mut writer)
            .await
            .expect("Failed to flush first part");

        // 读取已写入的数据
        let (fetched_data, _) = storage
            .fetch_bytes("interleaved_doc")
            .await
            .expect("Failed to fetch first part");
        assert_eq!(&fetched_data[..], b"First part of data.");

        // 覆盖写入新数据
        let mut writer = storage.to_writer("interleaved_doc", PutMode::Overwrite);
        tokio::io::AsyncWriteExt::write_all(&mut writer, b"Completely new data!")
            .await
            .expect("Failed to write new data");
        tokio::io::AsyncWriteExt::flush(&mut writer)
            .await
            .expect("Failed to flush new data");

        // 读取并验证新数据
        let (fetched_data, _) = storage
            .fetch_bytes("interleaved_doc")
            .await
            .expect("Failed to fetch new data");
        assert_eq!(&fetched_data[..], b"Completely new data!");
    }

    #[tokio::test]
    async fn test_storage_drop_all() {
        let storage = create_test_storage().await;

        #[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
        struct T {
            k: &'static str,
        }

        storage.create("a", &T { k: "1" }).await.unwrap();
        storage.create("b", &T { k: "2" }).await.unwrap();
        storage.create("dir/c", &T { k: "3" }).await.unwrap();

        // 确认存在对象
        let before = storage
            .list_meta(None, None)
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert!(before.len() >= 3);

        // 删除全部
        storage.drop_data().await.unwrap();

        // 应为空
        let after = storage
            .list_meta(None, None)
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert!(after.is_empty());
    }

    #[tokio::test]
    async fn test_storage_drop_prefix() {
        let storage = create_test_storage().await;

        #[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
        struct T {
            k: u32,
        }

        storage.create("keep/a", &T { k: 1 }).await.unwrap();
        storage.create("del/b", &T { k: 2 }).await.unwrap();
        storage.create("del/c", &T { k: 3 }).await.unwrap();

        // Populate the cache so we can verify invalidation below.
        let _ = storage.get::<T>("del/b").await.unwrap();

        storage.drop_prefix("del/").await.unwrap();

        // Deleted objects are gone and must not be served from the cache.
        assert!(matches!(
            storage.get::<T>("del/b").await,
            Err(DBError::NotFound { .. })
        ));
        let metas = storage
            .list_meta(None, None)
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(metas.len(), 1);
        let (kept, _) = storage.get::<T>("keep/a").await.unwrap();
        assert_eq!(kept, T { k: 1 });
    }

    #[tokio::test]
    async fn test_storage_list_and_meta() {
        let storage = create_test_storage().await;

        #[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
        struct T {
            id: i32,
        }

        // 创建测试数据
        storage.create("users/1", &T { id: 1 }).await.unwrap();
        storage.create("users/2", &T { id: 2 }).await.unwrap();
        storage.create("users/3", &T { id: 3 }).await.unwrap();
        storage.create("apps/1", &T { id: 101 }).await.unwrap();

        // 1. 测试 list_meta (无 prefix)
        let all_meta = storage
            .list_meta(None, None)
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(all_meta.len(), 4);

        // 2. 测试 list_meta (有 prefix)
        let users_meta = storage
            .list_meta(Some("users/"), None)
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(users_meta.len(), 3);

        // 3. 测试 list_meta (有 offset)
        // object_store 的 list 结果通常是按字典序排序的
        let offset = "users/1";
        let users_meta_offset = storage
            .list_meta(Some("users/"), Some(offset))
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(users_meta_offset.len(), 2);
        // 应该剩下 "users/2" 和 "users/3"

        // 4. 测试 list (有 prefix)
        let users: Vec<(T, ObjectVersion)> = storage
            .list::<T>(Some("users/"), None)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(users.len(), 3);

        // 5. 测试 list (有 offset)
        let users_offset: Vec<(T, ObjectVersion)> = storage
            .list::<T>(Some("users/"), Some("users/2"))
            .try_collect()
            .await
            .unwrap();
        assert_eq!(users_offset.len(), 1);
        assert_eq!(users_offset[0].0.id, 3);
    }

    /// Deterministic pseudo-random bytes: zstd cannot shrink them, so
    /// `try_compress` stores the original payload even with compression on.
    fn incompressible_bytes(len: usize) -> Vec<u8> {
        let mut state = 0x2545_f491_4f6c_dd1du64;
        (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (state >> 24) as u8
            })
            .collect()
    }

    #[tokio::test]
    async fn test_stream_reader_sniffs_content_instead_of_trusting_config() {
        // compress_level > 0 does not mean every stored object is compressed:
        // `try_compress` keeps the original bytes when compression does not
        // shrink them. Decompressing based on the flag failed those objects
        // with "Unknown frame descriptor" while `fetch_bytes` round-tripped.
        let storage = create_test_storage().await;
        assert!(storage.metadata().config.compress_level > 0);

        let data = incompressible_bytes(4096);
        storage
            .put_bytes("blob", Bytes::from(data.clone()), PutMode::Create)
            .await
            .unwrap();

        // The object was stored verbatim (no zstd magic).
        let raw = storage
            .inner
            .object_store
            .get(&storage.full_path("blob"))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert!(!zstd_compressed(raw.as_ref()));

        let (buffered, _) = storage.fetch_bytes("blob").await.unwrap();
        assert_eq!(buffered.as_ref(), &data[..]);

        let mut reader = storage.stream_reader("blob").await.unwrap();
        let mut streamed = Vec::new();
        tokio::io::AsyncReadExt::read_to_end(&mut reader, &mut streamed)
            .await
            .expect("stream_reader must not decompress a plain object");
        assert_eq!(streamed, data);

        // A genuinely compressed object is still decompressed transparently.
        let compressible = vec![b'z'; 8192];
        storage
            .put_bytes(
                "compressible",
                Bytes::from(compressible.clone()),
                PutMode::Create,
            )
            .await
            .unwrap();
        let raw = storage
            .inner
            .object_store
            .get(&storage.full_path("compressible"))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert!(zstd_compressed(raw.as_ref()));
        let mut reader = storage.stream_reader("compressible").await.unwrap();
        let mut streamed = Vec::new();
        tokio::io::AsyncReadExt::read_to_end(&mut reader, &mut streamed)
            .await
            .unwrap();
        assert_eq!(streamed, compressible);
    }

    #[tokio::test]
    async fn test_stream_reader_bounds_decompressed_size() {
        let object_store = Arc::new(InMemory::new());
        // A tiny small-object limit keeps the bomb bound (16x) small enough to
        // exercise without writing gigabytes.
        let config = StorageConfig {
            compress_level: 3,
            max_small_object_size: 1024,
            ..Default::default()
        };
        let storage = Storage::connect("bomb".to_string(), object_store, config)
            .await
            .unwrap();

        // 16 KiB is exactly the bound; 16 KiB + 1 must fail. Both compress far
        // below `max_small_object_size`, so they can be stored at all.
        let payload = vec![b'q'; 1024 * 16 + 1];
        let compressed = try_compress(Bytes::from(payload), 3);
        assert!(zstd_compressed(compressed.as_ref()));
        storage
            .inner
            .object_store
            .put(&storage.full_path("bomb"), compressed.into())
            .await
            .unwrap();

        let mut reader = storage
            .stream_reader_with_limit("bomb", 16 * 1024)
            .await
            .unwrap();
        let mut out = Vec::new();
        let err = tokio::io::AsyncReadExt::read_to_end(&mut reader, &mut out)
            .await
            .expect_err("a stream expanding past the bound must fail");
        assert!(err.to_string().contains("exceeds the maximum"), "{err}");
    }

    #[tokio::test]
    async fn test_stream_writer_invalidates_cache_and_accounts_the_write() {
        let storage = create_test_storage().await;

        storage.put("cached", &1u64, None).await.unwrap();
        // Populate the read cache.
        assert_eq!(storage.get::<u64>("cached").await.unwrap().0, 1u64);

        let before = storage.stats();

        let mut payload = Vec::new();
        to_writer(&2u64, &mut payload).unwrap();
        let payload_len = payload.len() as u64;
        let mut writer = storage.stream_writer("cached");
        tokio::io::AsyncWriteExt::write_all(&mut writer, &payload)
            .await
            .unwrap();
        tokio::io::AsyncWriteExt::shutdown(&mut writer)
            .await
            .unwrap();
        drop(writer);

        // Before the fix this still returned the cached `1`: `stream_writer`
        // bumped neither the write generation nor the cache entry.
        assert_eq!(storage.get::<u64>("cached").await.unwrap().0, 2u64);
        assert_eq!(storage.fetch::<u64>("cached").await.unwrap().0, 2u64);

        let after = storage.stats();
        assert_eq!(after.total_put_count, before.total_put_count + 1);
        assert_eq!(after.total_put_bytes, before.total_put_bytes + payload_len);
    }
}
