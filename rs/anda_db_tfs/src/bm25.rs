//! # BM25 index implementation
//!
//! This module contains [`BM25Index`], the concurrent, bucket-sharded BM25
//! index that backs the crate. See the crate-level documentation for a
//! high-level overview.

use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use crate::error::*;
use crate::query::*;
use crate::tokenizer::*;
use bucket::Bucket;

pub use search::PreparedScope;

mod bucket;
mod legacy;
mod mutation;
mod persistence;
mod search;
#[cfg(test)]
mod tests;

/// Longest document prefix copied into [`BM25Error::TokenizeFailed`].
const MAX_ERROR_TEXT_BYTES: usize = 256;

/// Copies at most [`MAX_ERROR_TEXT_BYTES`] of `text` into an error value,
/// cutting at a char boundary and noting the original length.
fn truncate_error_text(text: &str) -> String {
    if text.len() <= MAX_ERROR_TEXT_BYTES {
        return text.to_string();
    }
    let mut end = MAX_ERROR_TEXT_BYTES;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}… [{} bytes total]", &text[..end], text.len())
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

/// Result of a [`BM25Index::flush`] / [`BM25Index::flush_with`] call.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FlushOutcome {
    /// Whether anything (metadata and possibly buckets) was persisted.
    pub saved: bool,
    /// Bucket objects that the newly committed manifest no longer references.
    /// The caller should delete them best-effort; a failed deletion only
    /// leaks storage space and never affects future loads.
    pub obsolete: Vec<BucketObject>,
}

/// Concurrent full-text index using BM25 scoring.
///
/// Documents are partitioned into *buckets*. Each bucket is a self-contained
/// inverted index over its documents and is stored as one object, so adding a
/// document rewrites the newest bucket only, and removing one rewrites the
/// bucket that holds it, whatever the size of the index. Persistence has two
/// parts:
///
/// * **Metadata** — name, configuration, statistics and the *bucket manifest*
///   mapping every live bucket id to the generation of its current durable
///   object. Committing the metadata is the single atomic point of a flush.
/// * **Buckets** — the token counts and postings of the documents they hold.
///   Only buckets modified since their last commit are written by [`flush`].
///
/// # Concurrency contract
///
/// Any method may be called from any thread: searches share the index, while
/// `insert`, `remove`, [`purge_ids`] and [`compact_buckets`] take it
/// exclusively for the short time they change it (text is tokenized before).
/// Running a flush concurrently with one of those, or two flushes at once, is
/// the **caller's** responsibility to prevent (`anda_db`'s `Collection` holds
/// an exclusive operation gate across every flush). A single writer per
/// durable index is a deployment contract.
///
/// [`flush`]: Self::flush
/// [`purge_ids`]: Self::purge_ids
/// [`compact_buckets`]: Self::compact_buckets
pub struct BM25Index<T: Tokenizer> {
    name: String,
    tokenizer: T,
    config: BM25Config,
    state: RwLock<State>,
    /// Number of search operations performed.
    search_count: AtomicU64,
}

#[derive(Default)]
struct State {
    buckets: BTreeMap<u32, Bucket>,
    /// Where each document is: bucket id and slot.
    docs: FxHashMap<u64, (u32, u32)>,
    /// Sum of the documents' token counts, which the average document length
    /// is derived from.
    total_tokens: u64,
    /// Counters without a source of truth above; [`BM25Index::stats`] fills
    /// in the others.
    stats: BM25Stats,
    /// Generation of every committed bucket object.
    manifest: BTreeMap<u32, u64>,
    /// `stats.version` of the committed metadata.
    saved_version: u64,
    /// Allocation identity shared with scopes that still refer to this layout.
    /// Each new or reopened index starts with a distinct allocation.
    layout: Arc<()>,
}

impl State {
    fn invalidate_slots(&mut self) {
        // Detach only if a prepared scope still holds the previous layout.
        Arc::make_mut(&mut self.layout);
    }

    /// Records the slots of the documents that `bucket_id` got from `start` on.
    fn locate_from(&mut self, bucket_id: u32, start: usize) {
        let ids = &self.buckets[&bucket_id].ids;
        for (slot, id) in ids.iter().enumerate().skip(start) {
            self.docs.insert(*id, (bucket_id, slot as u32));
        }
    }

    /// Reclaims the slots of removed documents and joins consecutive buckets
    /// that fit into `limit` together. With `dirty_only`, clean buckets are
    /// left alone, so a flush has nothing more to write because of it.
    fn repack(&mut self, limit: usize, dirty_only: bool) {
        let mut candidates = Vec::new();
        for (id, bucket) in &mut self.buckets {
            if bucket.is_dirty() {
                if bucket.live == bucket.ids.len() {
                    bucket.size = bucket.encoded_size();
                }
            } else if dirty_only {
                continue;
            }
            candidates.push(*id);
        }
        let mut target: Option<u32> = None;
        for id in candidates {
            let bucket = &self.buckets[&id];
            if bucket.live == 0 {
                self.buckets.remove(&id);
                self.invalidate_slots();
                continue;
            }
            // Compact buckets with removed slots before deciding whether they
            // fit in `target`, so dead headers do not block merging.
            let mut compact = None;
            let size = if bucket.live < bucket.ids.len() {
                let bucket = self.buckets.remove(&id).unwrap();
                self.invalidate_slots();
                let mut clean = Bucket::default();
                clean.absorb(bucket);
                let size = clean.size;
                compact = Some(clean);
                size
            } else {
                bucket.size
            };
            let joined = target.filter(|target| self.buckets[target].size + size <= limit);
            match (compact, joined) {
                (None, None) => target = Some(id),
                (Some(clean), None) => {
                    self.buckets.insert(id, clean);
                    self.locate_from(id, 0);
                    target = Some(id);
                }
                (compact, Some(home_id)) => {
                    let bucket = compact.unwrap_or_else(|| {
                        self.invalidate_slots();
                        self.buckets.remove(&id).unwrap()
                    });
                    let home = self.buckets.get_mut(&home_id).unwrap();
                    let start = home.ids.len();
                    home.absorb(bucket);
                    self.locate_from(home_id, start);
                    target = Some(home_id);
                }
            }
        }
    }

    fn has_dirty_buckets(&self) -> bool {
        self.buckets.values().any(Bucket::is_dirty)
    }

    /// Whether the committed manifest still references a bucket that is no
    /// longer live (for example, an empty pre-0.15 bucket dropped on load).
    fn has_retired_buckets(&self) -> bool {
        self.manifest
            .keys()
            .any(|id| !self.buckets.contains_key(id))
    }
}

/// Parameters controlling the BM25 scoring formula.
///
/// BM25 ranks a document `d` against a multi-term query `q` as:
///
/// ```text
/// score(d, q) = Σ_{t ∈ q} idf(t) · (tf · (k1 + 1))
///                                 / (tf + k1 · (1 − b + b · |d| / avgdl))
/// ```
///
/// - `k1` controls **term frequency saturation**. Larger values give more
///   weight to repeated occurrences of a term. Typical values: `1.2..=2.0`.
/// - `b` controls **document length normalization**. `0.0` disables length
///   normalization; `1.0` applies full normalization. Typical value: `0.75`.
///
/// Values outside their natural ranges are clamped at scoring time
/// (`k1` to `[0, `[`BM25Params::MAX_K1`]`]`, `b` to `[0, 1]`, non-finite values
/// back to the defaults) to avoid producing `NaN`/`inf` scores.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BM25Params {
    /// Term-frequency saturation factor.
    ///
    /// Higher values make repeated occurrences of a term contribute more to
    /// the score. Typical values are in the `1.2..=2.0` range.
    pub k1: f32,
    /// Document-length normalization factor.
    ///
    /// `0.0` disables length normalization; `1.0` applies full normalization.
    /// The usual BM25 default is `0.75`.
    pub b: f32,
}

impl Default for BM25Params {
    /// Returns default BM25 parameters (`k1 = 1.2`, `b = 0.75`) which work well
    /// for most use cases.
    fn default() -> Self {
        BM25Params { k1: 1.2, b: 0.75 }
    }
}

impl BM25Params {
    /// Largest `k1` honored at scoring time.
    ///
    /// Term-frequency saturation is already effectively linear far below this
    /// value, while an arbitrary finite `k1` (`f32::MAX` passes an `is_finite`
    /// check) overflows `tf + k1 · (1 − b + b · |d| / avgdl)` to `inf` and
    /// turns the score into `inf / inf = NaN`. Clamping here removes no useful
    /// ranking behavior and keeps the formula finite for any document length
    /// that can exist in memory.
    pub const MAX_K1: f32 = 1_000.0;

    /// Returns `(k1, b)` clamped into the domain where the BM25 formula is
    /// guaranteed to stay finite: non-finite values fall back to the defaults,
    /// `k1` to `[0, MAX_K1]` and `b` to `[0, 1]`.
    ///
    /// Parameters reach scoring straight from deserialized queries, so this
    /// runs per scored term instead of trusting the caller.
    fn sanitized(&self) -> (f32, f32) {
        let defaults = Self::default();
        let k1 = if self.k1.is_finite() {
            self.k1.clamp(0.0, Self::MAX_K1)
        } else {
            defaults.k1
        };
        let b = if self.b.is_finite() {
            self.b.clamp(0.0, 1.0)
        } else {
            defaults.b
        };
        (k1, b)
    }
}

/// Top-level configuration of a [`BM25Index`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BM25Config {
    /// BM25 scoring parameters used for all query scoring.
    pub bm25: BM25Params,
    /// Encoded size, in bytes, at which a bucket stops taking new documents.
    ///
    /// A flush rewrites whole buckets: smaller values make it cheaper after
    /// few changes, at the price of more objects to read when loading.
    pub bucket_overload_size: usize,
}

impl BM25Config {
    /// Minimum accepted `bucket_overload_size`; [`BM25Index::new`] and
    /// [`BM25Index::load_all`] raise smaller values to it.
    pub const MIN_BUCKET_OVERLOAD_SIZE: usize = 64;

    fn clamped(mut self) -> Self {
        self.bucket_overload_size = self
            .bucket_overload_size
            .max(Self::MIN_BUCKET_OVERLOAD_SIZE);
        self
    }
}

impl Default for BM25Config {
    /// Returns a default configuration with [`BM25Params::default`] and a
    /// 512 KiB bucket size limit.
    fn default() -> Self {
        BM25Config {
            bm25: BM25Params::default(),
            bucket_overload_size: 1024 * 512,
        }
    }
}

/// Index metadata.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BM25Metadata {
    /// Index name.
    pub name: String,

    /// BM25 algorithm parameters
    pub config: BM25Config,

    /// Index statistics.
    pub stats: BM25Stats,

    /// Bucket manifest: `bucket_id -> generation` of the durable object that
    /// currently holds the bucket's content. It is the loader's single source
    /// of truth: a document exists only in the objects it references.
    #[serde(default)]
    pub buckets: BTreeMap<u32, u64>,
}

/// Index statistics.
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct BM25Stats {
    /// Last insertion timestamp (unix ms).
    pub last_inserted: u64,

    /// Last deletion timestamp (unix ms).
    pub last_deleted: u64,

    /// Last saved timestamp (unix ms).
    pub last_saved: u64,

    /// Updated version for the index. It will be incremented when the index is updated.
    pub version: u64,

    /// Number of documents in the index.
    pub num_elements: u64,

    /// Number of search operations performed.
    pub search_count: u64,

    /// Number of insert operations performed.
    pub insert_count: u64,

    /// Number of delete operations performed.
    pub delete_count: u64,

    /// Maximum bucket ID currently in use
    pub max_bucket_id: u32,

    /// Maximum document ID currently in use
    pub max_document_id: u64,

    /// Average number of tokens per document
    pub avg_doc_tokens: f32,
}

impl<T: Tokenizer> BM25Index<T> {
    /// Default number of buckets loaded or written at the same time.
    pub const DEFAULT_BUCKET_CONCURRENCY: usize = 8;

    /// Creates a new empty BM25 index with the given tokenizer and optional config.
    pub fn new(name: String, tokenizer: T, config: Option<BM25Config>) -> Self {
        let state = State {
            stats: BM25Stats {
                version: 1,
                ..Default::default()
            },
            ..Default::default()
        };
        Self {
            name,
            tokenizer,
            config: config.unwrap_or_default().clamped(),
            state: RwLock::new(state),
            search_count: AtomicU64::new(0),
        }
    }

    /// Reinstalls the tokenizer used to build this index when opening it.
    /// Changing tokenization policy requires rebuilding existing postings.
    pub fn set_tokenizer(&mut self, tokenizer: T) {
        self.tokenizer = tokenizer;
    }

    /// Returns the number of documents in the index
    pub fn len(&self) -> usize {
        self.state.read().docs.len()
    }

    /// Returns whether the index is empty
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns the index name
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the metadata with current statistics and the manifest of the
    /// last commit.
    pub fn metadata(&self) -> BM25Metadata {
        self.metadata_of(&self.state.read())
    }

    fn metadata_of(&self, state: &State) -> BM25Metadata {
        BM25Metadata {
            name: self.name.clone(),
            config: self.config.clone(),
            stats: self.stats_of(state),
            buckets: state.manifest.clone(),
        }
    }

    /// Gets current statistics about the index
    pub fn stats(&self) -> BM25Stats {
        self.stats_of(&self.state.read())
    }

    fn stats_of(&self, state: &State) -> BM25Stats {
        let mut stats = state.stats.clone();
        stats.search_count = self.search_count.load(Ordering::Relaxed);
        stats.num_elements = state.docs.len() as u64;
        stats.max_bucket_id = state.buckets.last_key_value().map_or(0, |(id, _)| *id);
        stats.avg_doc_tokens = match state.docs.len() {
            0 => 0.0,
            count => state.total_tokens as f32 / count as f32,
        };
        stats
    }

    /// Gets the number of tokens for a document by its ID
    pub fn get_doc_tokens(&self, id: u64) -> Option<usize> {
        let state = self.state.read();
        let (bucket_id, slot) = state.docs.get(&id)?;
        Some(state.buckets[bucket_id].lengths[*slot as usize] as usize)
    }

    fn error(&self, source: impl Into<BoxError>) -> BM25Error {
        BM25Error::Generic {
            name: self.name.clone(),
            source: source.into(),
        }
    }
}
