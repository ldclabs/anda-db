//! # Anda-DB B-tree Index Library
//!
//! A thread-safe, bucket-based B-tree index for Anda-DB. It maps every indexed
//! field value to the set of primary keys (document ids) that contain it, and
//! supports both exact and range lookups.
//!
//! ## Data Model
//!
//! Conceptually the index is an inverted map:
//!
//! ```text
//! field_value (FV)  →  ascending primary keys (PK)
//! ```
//!
//! To scale persistence, postings are grouped into **buckets** of a target
//! size (configurable via [`BTreeConfig::bucket_overload_size`]). Each bucket
//! is serialized/loaded as a single CBOR blob, which makes incremental flush
//! cheap: only buckets whose content changed since the last `flush` are
//! rewritten.
//!
//! ## In-memory State
//!
//! Every key has one shared entry holding its posting. [`BTreeIndex`] reaches
//! it from three sides:
//!
//! | Field      | Type                       | Purpose                                             |
//! |------------|----------------------------|-----------------------------------------------------|
//! | `postings` | `DashSet<EntryRef>`        | Point lookups by key                                |
//! | `btree`    | `RwLock<BTreeSet<EntryRef>>` | Range / prefix queries in key order               |
//! | `writer`   | `Mutex<Writer>`            | Bucket layout, used to schedule incremental flushes |
//! | `metadata` | `RwLock<BTreeMetadata>`    | Name, config and aggregate statistics               |
//!
//! ## Concurrency Model
//!
//! - Mutations and compaction run one at a time under the `writer` lock.
//!   Queries never take it: they wait only for the entry, map shard or key
//!   set that a mutation is changing at that moment.
//! - Removing the last id takes the whole entry out of the index and leaves
//!   its posting intact, so queries never observe an empty posting.
//! - Flush is lock-friendly: bucket contents are snapshotted inside the lock,
//!   then the caller's async writer runs **after** the lock is released.
//!
//! ## Persistence Model
//!
//! The library never writes to disk itself — callers supply async closures to
//! [`BTreeIndex::flush`] / [`BTreeIndex::flush_owned_with`]. Every dirty
//! bucket that still holds postings is written to a **fresh** immutable
//! object keyed by `(bucket_id, generation)`, then the metadata — whose
//! *manifest* maps every non-empty bucket id to its current generation — is
//! committed last. The metadata write is the single atomic commit point:
//!
//! - A crash or error before the commit leaves the new objects as
//!   unreferenced garbage; a loader still sees the previous complete
//!   snapshot.
//! - After the commit, the replaced objects — and those of buckets that
//!   became empty — are garbage; they are returned as
//!   [`FlushOutcome::obsolete`] for best-effort deletion.
//!
//! Metadata persisted by pre-manifest releases (no manifest, un-suffixed
//! bucket objects) is still loadable: the loader falls back to scanning
//! bucket ids `0..=max_bucket_id` at generation `0` and keeps the legacy
//! reconciliation (higher bucket id wins for duplicated postings, empty
//! postings are tombstones). The first flush upgrades the durable layout to
//! the manifest format.
//!
//! ## Concurrency contract
//!
//! Concurrent `insert*`/`remove*`/query calls are safe, and so is running
//! [`BTreeIndex::compact_buckets`] alongside them. Coordinating mutations against
//! `flush`, and flushes against each other or against compaction, is the
//! **caller's** responsibility (`anda_db`'s `Collection` holds an exclusive
//! operation gate across every flush). A single writer per durable index is a
//! deployment contract.
//!
//! ## Features
//!
//! - Point lookup ([`BTreeIndex::query_with`]) and range queries
//!   ([`BTreeIndex::range_query_with`] with [`RangeQuery::Eq`] /
//!   [`RangeQuery::Gt`] / [`RangeQuery::Ge`] / [`RangeQuery::Lt`] /
//!   [`RangeQuery::Le`] / [`RangeQuery::Between`] / [`RangeQuery::Include`] /
//!   [`RangeQuery::And`] / [`RangeQuery::Or`] / [`RangeQuery::Not`]).
//! - String prefix queries via [`BTreeIndex::prefix_query_with`].
//! - Batch variants ([`BTreeIndex::insert_array`],
//!   [`BTreeIndex::remove_array`], [`BTreeIndex::batch_update`]), and
//!   [`BTreeIndex::purge_ids`] for ids whose field values are unknown.
//! - [`BTreeIndex::compact_buckets`] re-packs fragmented buckets using
//!   best-fit-decreasing bin packing.

mod posting;
use posting::PostingList;
mod state;
use dashmap::DashSet;
use parking_lot::{Mutex, RwLock};
use rustc_hash::{FxBuildHasher, FxHashMap, FxHashSet};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use state::{Bucket, Entry, EntryRef, Writer};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Debug,
    future::Future,
    hash::Hash,
    io::{Read, Write},
    ops::Bound,
    sync::atomic::{AtomicU32, AtomicU64, Ordering},
};

use crate::{BTreeError, BoxError};

/// Bounds shared by the primary keys (`PK`) and field values (`FV`) of a
/// [`BTreeIndex`]. Implemented automatically for every qualifying type.
pub trait BTreeKey: Ord + Hash + Debug + Clone + Serialize + DeserializeOwned {}
impl<T: Ord + Hash + Debug + Clone + Serialize + DeserializeOwned> BTreeKey for T {}

/// Serializes the entries of a bucket without cloning any posting or key.
struct BucketView<'a, PK, FV>(&'a FxHashSet<EntryRef<PK, FV>>);
impl<PK: BTreeKey, FV: BTreeKey> Serialize for BucketView<'_, PK, FV> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let mut state = serializer.serialize_struct("Bucket", 1)?;
        state.serialize_field("p", &PostingsView(self.0))?;
        state.end()
    }
}
struct PostingsView<'a, PK, FV>(&'a FxHashSet<EntryRef<PK, FV>>);
impl<PK: BTreeKey, FV: BTreeKey> Serialize for PostingsView<'_, PK, FV> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut map = serializer.serialize_map(None)?;
        for entry in self.0 {
            let docs = entry.docs.read();
            map.serialize_entry(&entry.key, &stored_posting(entry.bucket_id(), &*docs))?;
        }
        map.end()
    }
}

/// Largest `max_bucket_id` accepted from pre-manifest metadata.
///
/// Legacy loading probes every bucket id in `0..=max_bucket_id`, and that
/// watermark comes from untrusted storage: a corrupted value would turn into
/// billions of callback invocations. No legitimate legacy index comes
/// anywhere near this many bucket objects.
const MAX_LEGACY_BUCKET_ID: u32 = 1 << 20;

/// Exact CBOR-serialized size of `value`, propagating serialization failures.
///
/// Use this on write paths *before* any state is mutated, so a PK/FV whose
/// `Serialize` impl fails is rejected as [`BTreeError::Serialization`] instead
/// of panicking mid-operation.
fn try_cbor_serialized_size<T: ?Sized + Serialize>(value: &T) -> Result<usize, BoxError> {
    let size = cbor2::serialized_size(value)?;
    usize::try_from(size).map_err(BoxError::from)
}

/// Infallible CBOR size estimate for bookkeeping on already-validated values.
///
/// Serialization is deterministic, and every value reaching this helper was
/// already serialized successfully on the insert path, so a failure here is
/// not expected. If it does happen, fall back to `0`: bucket sizes are
/// advisory packing estimates combined with saturating arithmetic everywhere,
/// so a degraded estimate can only worsen bucket packing, never corrupt data.
fn cbor_serialized_size<T: ?Sized + Serialize>(value: &T) -> usize {
    try_cbor_serialized_size(value).unwrap_or(0)
}

/// Converts a PK/FV into a `serde_json::Value` for error reporting without
/// panicking on values that cannot be represented as JSON (e.g. maps with
/// non-string keys); such values degrade to `Value::Null`.
fn json_value<T: ?Sized + Serialize>(value: &T) -> serde_json::Value {
    serde_json::to_value(value).unwrap_or(serde_json::Value::Null)
}

/// Estimated serialized size of one full `(field_value, posting)` bucket
/// entry, failing for a field value that cannot be serialized.
///
/// The bucket id counts at its widest encoding. Using the actual one would
/// change the packing order of a compacted index after renumbering across
/// CBOR's 23/24 or 255/256 boundaries, causing repeated compactions to rewrite
/// an otherwise stable layout.
fn try_entry_size<PK: Serialize, FV: Serialize>(
    field_value: &FV,
    docs: &PostingList<PK>,
) -> Result<usize, BoxError> {
    try_cbor_serialized_size(&(field_value, stored_posting(u32::MAX, docs)))
}

/// Infallible variant of [`try_entry_size`] for an indexed posting.
fn entry_size<PK: Serialize, FV: Serialize>(entry: &Entry<PK, FV>) -> usize {
    try_entry_size(&entry.key, &entry.docs.read()).unwrap_or(0)
}

/// Thread-safe, bucket-based B-tree index with range query support.
///
/// `PK` is the primary key type (typically the document id) and `FV` is the
/// indexed field value type. The index maintains an inverted mapping
/// `FV → Vec<PK>` that is reachable both by hash and in key order.
///
/// See the [crate-level documentation](crate) for architecture, concurrency
/// model, and persistence details.
///
/// # Type parameters
///
/// - `PK`: primary key; `FV`: field value. Both must satisfy [`BTreeKey`]
///   (`Ord + Hash + Debug + Clone + Serialize + DeserializeOwned`).
///
/// # Invariants
///
/// 1. `postings`, `btree` and the buckets list the same entries, and none of
///    their postings is empty. Queries may see a key that is being added or
///    removed in one of the first two only.
/// 2. Each entry is listed by exactly one bucket. Migrations mark both the
///    source and destination bucket dirty.
/// 3. The highest bucket id only grows between compactions, and bucket ids may
///    be sparse; [`BTreeIndex::compact_buckets`] renumbers buckets densely
///    from `0`. Durable objects are addressed by `(bucket_id, generation)`, so
///    a reused id never collides with a retired object.
pub struct BTreeIndex<PK, FV> {
    /// Index name
    name: String,

    /// Index configuration
    config: BTreeConfig,

    /// Every entry, by key.
    postings: DashSet<EntryRef<PK, FV>, FxBuildHasher>,

    /// Every entry in key order, backing all range/prefix queries.
    btree: RwLock<BTreeSet<EntryRef<PK, FV>>>,

    /// The bucket layout. Every mutation holds this lock from start to end and
    /// takes it first, so mutations and compaction never interleave.
    writer: Mutex<Writer<PK, FV>>,

    /// Index metadata (name, config, stats).
    metadata: RwLock<BTreeMetadata>,

    /// Version of the last successfully persisted metadata.
    /// Prevents re-serializing identical metadata.
    last_saved_version: AtomicU64,

    /// Bootstrap completeness. A flush rebuilds the manifest from the
    /// in-memory bucket map, so flushing an index whose buckets were never
    /// loaded would retire committed objects; read-only states refuse it.
    load_state: LoadState,
    legacy_format: bool,
}

/// Whether the index is complete enough to accept mutations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoadState {
    /// Metadata has been decoded but postings have not been loaded.
    MetadataOnly,
    /// A partial, interrupted or failed load; only queries are allowed.
    Partial,
    /// All required bucket objects are present. New indexes start here.
    Ready,
}

/// Identifies one durable bucket object.
///
/// A bucket's content is stored in immutable, generation-suffixed objects.
/// `generation == 0` refers to the legacy (pre-manifest) object that was
/// keyed by bucket id alone; generations `>= 1` are produced by the manifest
/// protocol and each flush writes replaced buckets to a **new** generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BucketObject {
    /// Stable bucket id.
    pub bucket_id: u32,
    /// Object generation; `0` denotes the legacy un-suffixed object.
    pub generation: u64,
}

/// Whether compaction actually rebuilt the bucket layout. Counts alone cannot
/// distinguish a changed layout from a no-op.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompactionOutcome {
    /// Number of buckets before compaction.
    pub old_bucket_count: usize,
    /// Number of buckets after compaction.
    pub new_bucket_count: usize,
    /// True when bucket ownership/contents were rebuilt and need persistence.
    pub changed: bool,
}

/// Result of a [`BTreeIndex::flush`] / [`BTreeIndex::flush_owned_with`] call.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FlushOutcome {
    /// Whether anything (metadata and possibly buckets) was persisted.
    pub saved: bool,
    /// Bucket objects that the newly committed manifest no longer references.
    /// The caller should delete them best-effort; a failed deletion only
    /// leaks storage space and never affects future loads.
    pub obsolete: Vec<BucketObject>,
}

/// Persisted posting for a single field value: `(bucket_id, counter, doc_ids)`.
///
/// - `bucket_id` — the bucket that stored this posting; the loader uses the
///   id of the bucket it actually read instead.
/// - `counter`   — update counter of earlier releases; ignored on load and
///   written as `0`.
/// - `doc_ids`   — unique primary keys in ascending order. Earlier releases
///   wrote them in arrival order; loading sorts those.
type StoredPosting<PK> = (u32, u64, PostingList<PK>);

fn stored_posting<D: ?Sized>(bucket_id: u32, docs: &D) -> (u32, u64, &D) {
    (bucket_id, 0, docs)
}

/// Configuration parameters for the B-tree index
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BTreeConfig {
    /// Maximum size of a bucket before creating a new one
    /// When a bucket's stored data exceeds this size,
    /// a new bucket should be created for new data
    ///
    /// Values below [`BTreeConfig::MIN_BUCKET_OVERLOAD_SIZE`] are clamped up
    /// by [`BTreeIndex::new`] / [`BTreeIndex::load_metadata`].
    pub bucket_overload_size: usize,

    /// Whether one field value can belong to multiple different primary keys.
    /// The same (primary key, field value) pair is always idempotent.
    pub allow_duplicates: bool,
}

impl BTreeConfig {
    /// Minimum accepted `bucket_overload_size`.
    ///
    /// A zero (or tiny) value would make almost every new field value spill
    /// into its own bucket, exploding the bucket/file count without any
    /// correctness benefit, so constructors clamp smaller values up to this
    /// floor. The floor is deliberately low to keep small bucket sizes usable
    /// for testing.
    pub const MIN_BUCKET_OVERLOAD_SIZE: usize = 64;

    fn clamp(&mut self) {
        self.bucket_overload_size = self
            .bucket_overload_size
            .max(Self::MIN_BUCKET_OVERLOAD_SIZE);
    }
}

impl Default for BTreeConfig {
    fn default() -> Self {
        BTreeConfig {
            bucket_overload_size: 1024 * 512,
            allow_duplicates: true,
        }
    }
}

/// Index metadata containing configuration and statistics
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BTreeMetadata {
    /// Index name
    pub name: String,

    /// Index configuration
    pub config: BTreeConfig,

    /// Index statistics
    pub stats: BTreeStats,

    /// Bucket manifest: `bucket_id -> generation` of the durable object that
    /// currently holds the bucket's content (`0` = legacy un-suffixed object).
    /// Buckets without postings are omitted.
    ///
    /// The manifest is the loader's single source of truth: a posting exists
    /// only in the bucket objects it references. The loader separately tracks
    /// whether this field was absent in legacy metadata: a present empty map
    /// is a modern empty index and never scans old bucket objects.
    #[serde(default)]
    pub buckets: BTreeMap<u32, u64>,
}

/// Index statistics for monitoring and diagnostics
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BTreeStats {
    /// Last insertion timestamp (unix ms)
    pub last_inserted: u64,

    /// Last deletion timestamp (unix ms)
    pub last_deleted: u64,

    /// Last saved timestamp (unix ms)
    pub last_saved: u64,

    /// Updated version for the index. It will be incremented when the index is updated.
    pub version: u64,

    /// Number of elements in the index
    pub num_elements: u64,

    /// No longer maintained: always the value loaded from storage (`0` for
    /// new indexes). Counting every lookup on one shared atomic made
    /// concurrent reads slower than a single reader. The field stays because
    /// older releases require it when decoding metadata.
    pub query_count: u64,

    /// Number of insert operations performed
    pub insert_count: u64,

    /// Number of delete operations performed
    pub delete_count: u64,

    /// Maximum bucket ID currently in use
    pub max_bucket_id: u32,
}

// Preserve the distinction between an absent legacy manifest and a present,
// empty manifest without changing the public BTreeMetadata representation.
#[derive(Deserialize)]
struct IndexForLoad {
    metadata: MetadataForLoad,
}

#[derive(Deserialize)]
struct MetadataForLoad {
    name: String,
    config: BTreeConfig,
    stats: BTreeStats,
    #[serde(default, deserialize_with = "manifest_for_load")]
    buckets: Option<BTreeMap<u32, u64>>,
}

fn manifest_for_load<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<BTreeMap<u32, u64>>, D::Error> {
    // Only absence selects legacy mode. An explicit null is malformed.
    BTreeMap::deserialize(deserializer).map(Some)
}

// Reference structure for serializing the index
#[derive(Serialize)]
struct BTreeIndexRef<'a> {
    metadata: &'a BTreeMetadata,
}

/// One immutable bucket payload captured for a coordinated flush.
struct BucketPersistenceSnapshot {
    bucket_id: u32,
    dirty_version: u64,
    data: Vec<u8>,
}

// Owned form of a bucket payload, used when loading. `BTreeKey` already
// supplies the serde bounds.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(bound = "")]
struct BucketOwned<PK: BTreeKey, FV: BTreeKey> {
    #[serde(rename = "p")]
    postings: FxHashMap<FV, StoredPosting<PK>>,
}

pub use query::RangeQuery;
mod compaction;
mod mutation;
mod persistence;
mod query;

impl<PK: BTreeKey, FV: BTreeKey> BTreeIndex<PK, FV> {
    /// Default bounded concurrency for concurrent bucket load/flush helpers.
    pub const DEFAULT_BUCKET_CONCURRENCY: usize = 8;

    /// Default in-flight serialized payload budget for concurrent bucket flushes.
    pub const DEFAULT_MAX_IN_FLIGHT_BYTES: usize = 16 * 1024 * 1024;

    /// Creates a new empty B-tree index with the given configuration
    ///
    /// # Arguments
    ///
    /// * `name` - Name of the index
    /// * `config` - Optional B-tree configuration parameters
    ///
    /// # Returns
    ///
    /// * `BTreeIndex` - A new instance of the B-tree index
    pub fn new(name: String, config: Option<BTreeConfig>) -> Self {
        let mut config = config.unwrap_or_default();
        config.clamp();
        let stats = BTreeStats {
            version: 1,
            ..Default::default()
        };
        BTreeIndex {
            name: name.clone(),
            config: config.clone(),
            postings: DashSet::default(),
            btree: RwLock::new(BTreeSet::new()),
            writer: Mutex::new(Writer::new(0)),
            metadata: RwLock::new(BTreeMetadata {
                name,
                config,
                stats,
                buckets: BTreeMap::new(),
            }),
            last_saved_version: AtomicU64::new(0),
            load_state: LoadState::Ready,
            legacy_format: false,
        }
    }

    /// Returns the bootstrap state. Only `Ready` accepts mutations.
    pub fn load_state(&self) -> LoadState {
        self.load_state
    }

    fn generic_error(&self, source: impl Into<BoxError>) -> BTreeError {
        BTreeError::Generic {
            name: self.name.clone(),
            source: source.into(),
        }
    }

    fn serialization_error(&self, source: impl Into<BoxError>) -> BTreeError {
        BTreeError::Serialization {
            name: self.name.clone(),
            source: source.into(),
        }
    }

    fn ensure_ready(&self) -> Result<(), BTreeError> {
        if self.load_state != LoadState::Ready {
            return Err(self.generic_error(format!(
                "index is read-only ({:?}); load all required buckets first",
                self.load_state
            )));
        }
        Ok(())
    }

    /// Returns the number of keys in the index
    pub fn len(&self) -> usize {
        self.postings.len()
    }

    /// Returns whether the index is empty
    pub fn is_empty(&self) -> bool {
        self.postings.is_empty()
    }

    /// Returns the index name
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the index whether it allows duplicate keys
    pub fn allow_duplicates(&self) -> bool {
        self.config.allow_duplicates
    }

    /// Returns the index metadata
    /// This includes up-to-date statistics about the index
    pub fn metadata(&self) -> BTreeMetadata {
        let mut metadata = self.metadata.read().clone();
        metadata.stats.num_elements = self.postings.len() as u64;
        metadata
    }

    /// Gets current statistics about the index
    pub fn stats(&self) -> BTreeStats {
        let mut stats = { self.metadata.read().stats.clone() };
        stats.num_elements = self.postings.len() as u64;
        stats
    }

    /// Updates the index metadata
    ///
    /// # Arguments
    ///
    /// * `f` - Function that modifies the metadata
    fn update_metadata<F>(&self, f: F)
    where
        F: FnOnce(&mut BTreeMetadata),
    {
        let mut metadata = self.metadata.write();
        f(&mut metadata);
    }
}

impl<PK: BTreeKey> BTreeIndex<PK, String> {
    /// Specialized version of prefix query for String type
    /// Searches the index using a prefix.
    ///
    /// # Arguments
    ///
    /// * `prefix` - Prefix to query for
    /// * `f` - Function to apply to the posting value. The function should return a tuple
    ///   containing a boolean indicating if the query should continue and an optional result.
    ///
    /// # Returns
    /// * `Vec<R>` - Vector of results from the function applied to the posting values
    ///
    /// # Re-entrancy
    ///
    /// `f` runs while internal locks are held (including the btree read lock).
    /// It must not call back into the same index, or it may deadlock.
    pub fn prefix_query_with<F, R>(&self, prefix: &str, mut f: F) -> Vec<R>
    where
        F: FnMut(&str, &Vec<PK>) -> (bool, Option<R>),
    {
        let mut results = Vec::new();

        // 从 prefix 起正序遍历，遇到第一个不以 prefix 开头的键即终止。
        // 以 prefix 开头的键在 BTreeSet 中是连续区段，因此这种写法是完备的；
        // 而旧实现构造 "prefix + char::MAX" 作为闭区间上界，会漏掉
        // "prefix + char::MAX + 任意后缀" 这类键。空前缀自然退化为全量遍历。
        for entry in self
            .btree
            .read()
            .range::<str, _>((Bound::Included(prefix), Bound::Unbounded))
        {
            if !entry.key.starts_with(prefix) {
                break;
            }
            let (con, rt) = f(&entry.key, &entry.docs.read());
            if let Some(r) = rt {
                results.push(r);
            }
            if !con {
                break;
            }
        }

        results
    }
}

#[cfg(test)]
mod tests;
