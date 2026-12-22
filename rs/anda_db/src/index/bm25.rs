use anda_db_tfs::{BM25Index, BucketObject};
use bytes::Bytes;
use parking_lot::RwLock;
use std::{collections::BTreeSet, fmt::Debug};

use super::{IndexFlush, from_virtual_field_name};
pub use anda_db_tfs::{
    BM25Config, BM25Error, BM25Metadata, BM25Params, BM25Stats, TokenizerChain, collect_tokens,
    default_tokenizer, jieba_tokenizer,
};

use crate::{
    error::DBError,
    schema::DocumentId,
    storage::{ObjectVersion, PutMode, Storage},
    unix_ms,
};

/// Collection-level wrapper around the full-text BM25 index.
///
/// The wrapper keeps the index name, virtual field list, storage namespace, and
/// object versions needed for optimistic metadata updates.
///
/// The metadata CAS token is the last defense against a second writer, which
/// the single-writer deployment contract forbids. A `Precondition` conflict
/// (or a cancelled flush) is never reconciled in place: the error propagates,
/// the collection poisons its handle and reopening rebuilds this wrapper from
/// the durable objects.
pub struct BM25 {
    name: String,
    fields: Vec<String>,
    index: BM25Index<TokenizerChain>,
    storage: Storage, // shared with the owning collection
    metadata_version: RwLock<ObjectVersion>,
}

impl Debug for BM25 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "BM25Index({})", self.name)
    }
}

impl BM25 {
    pub(crate) fn search_in_ids(
        &self,
        query: &str,
        top_k: usize,
        params: Option<BM25Params>,
        ids: &[u64],
        logical: bool,
    ) -> Result<Vec<(u64, f32)>, DBError> {
        Ok(self
            .index
            .try_search_in_ids(query, top_k, params, ids, logical)?)
    }

    /// Scores `ids` as a corpus of their own: document count, average length
    /// and document frequencies come from the scope alone, so documents
    /// outside it (another tenant, a record the caller may not see) cannot
    /// move a score inside it. Ids without indexed text are ignored.
    pub fn search_scoped(
        &self,
        query: &str,
        top_k: usize,
        params: Option<BM25Params>,
        ids: &[u64],
    ) -> Vec<(u64, f32)> {
        self.index.search_scoped(query, top_k, params, ids)
    }

    /// Precomputes reusable corpus membership and length statistics.
    pub fn prepare_scope(&self, ids: &[u64]) -> anda_db_tfs::PreparedScope {
        self.index.prepare_scope(ids)
    }

    /// Searches a prepared corpus with stable caller-defined boundary ties.
    /// The scope is used as prepared: compare `PreparedScope::version` with
    /// the index stats version, or key it by something that pins its rows.
    pub fn search_prepared_by<F>(
        &self,
        query: &str,
        top_k: usize,
        params: Option<BM25Params>,
        scope: &anda_db_tfs::PreparedScope,
        compare: F,
    ) -> Vec<(u64, f32)>
    where
        F: Fn(&(u64, f32), &(u64, f32)) -> std::cmp::Ordering,
    {
        self.index
            .search_prepared_by(query, top_k, params, scope, compare)
    }

    pub(crate) fn set_tokenizer(&mut self, tokenizer: TokenizerChain) {
        self.index.set_tokenizer(tokenizer);
    }

    pub(crate) fn dir_path(name: &str) -> String {
        format!("bm25_indexes/{name}/")
    }

    fn metadata_path(name: &str) -> String {
        format!("bm25_indexes/{name}/meta.cbor")
    }

    /// Object path of a bucket generation. Generation `0` is the legacy
    /// (pre-manifest) un-suffixed object and is only ever read.
    fn bucket_path(name: &str, object: BucketObject) -> String {
        super::persistence::bucket_path(&BM25::dir_path(name), object.bucket_id, object.generation)
    }

    /// Tokenizes `text` with `tokenizer` and returns the unique indexed terms.
    pub fn collect_tokens(tokenizer: &TokenizerChain, text: &str) -> Vec<String> {
        let mut tokenizer = tokenizer.clone();
        let token_freqs = collect_tokens(&mut tokenizer, text, None);
        token_freqs.into_keys().collect()
    }

    /// Creates a new persisted BM25 index for the provided fields.
    ///
    /// The initial metadata object is written immediately; the caller is
    /// responsible for backfilling existing documents before publishing the
    /// index in collection metadata.
    pub(crate) async fn new(
        fields: Vec<String>,
        tokenizer: TokenizerChain,
        storage: Storage,
        now_ms: u64,
    ) -> Result<Self, DBError> {
        let name = fields.join("-");
        let config = BM25Config {
            bucket_overload_size: storage.bucket_overload_size(),
            ..Default::default()
        };
        let index = BM25Index::new(name.clone(), tokenizer, Some(config));
        let mut data = Vec::new();
        index
            .flush(&mut data, now_ms, |_, _| std::future::ready(Ok(())))
            .await?;
        // The collection metadata is the source of truth for which indexes
        // exist, so overwrite any leftover files from a crashed creation or a
        // previously removed index instead of failing with AlreadyExists.
        let ver = storage
            .put_internal_bytes(&BM25::metadata_path(&name), data.into(), PutMode::Overwrite)
            .await?;
        Ok(Self {
            name,
            fields,
            index,
            storage,
            metadata_version: RwLock::new(ver),
        })
    }

    /// Loads an existing BM25 index from persisted metadata and bucket objects.
    pub(crate) async fn bootstrap(
        name: String,
        tokenizer: TokenizerChain,
        storage: Storage,
    ) -> Result<Self, DBError> {
        let fields = from_virtual_field_name(&name);
        let (metadata, ver) = storage
            .fetch_internal_bytes(&BM25::metadata_path(&name))
            .await?;
        let bucket_storage = storage.clone();
        let bucket_name = name.clone();
        let index = BM25Index::load_all(
            tokenizer,
            &metadata[..],
            BM25Index::<TokenizerChain>::DEFAULT_BUCKET_CONCURRENCY,
            move |object| {
                let path = BM25::bucket_path(&bucket_name, object);
                let storage = bucket_storage.clone();
                async move { super::persistence::load_object(&storage, &path).await }
            },
        )
        .await?;

        Ok(Self {
            name,
            fields,
            index,
            storage,
            metadata_version: RwLock::new(ver),
        })
    }

    /// Persists dirty metadata and buckets.
    ///
    /// Delegates to [`BM25Index::flush_with`], which implements the manifest
    /// commit protocol: every dirty bucket is written to a fresh
    /// generation-suffixed object, then the metadata (whose manifest
    /// references them) is committed with a single conditional PUT. Objects
    /// the new manifest no longer references are deleted best-effort
    /// afterwards. Like every method that changes an index, it must not
    /// overlap another flush or compaction of this index.
    ///
    /// Returns `true` when any object was written.
    pub(crate) async fn flush(&self, now_ms: u64) -> Result<bool, DBError> {
        let flush = self.flush_objects(now_ms).await?;
        Ok(flush.finish(&self.storage, &self.name).await)
    }

    /// Like [`Self::flush`], leaving the obsolete objects to the caller.
    pub(crate) async fn flush_objects(&self, now_ms: u64) -> Result<IndexFlush, DBError> {
        let metadata_path = BM25::metadata_path(&self.name);
        let outcome = self
            .index
            .flush_with(
                now_ms,
                BM25Index::<TokenizerChain>::DEFAULT_BUCKET_CONCURRENCY,
                move |data: Vec<u8>| {
                    // The manifest commit. A single conditional PUT is the
                    // remaining second-writer defense: a `Precondition`
                    // conflict is not reconciled in place — the error
                    // propagates, the collection poisons its handle and
                    // recovery happens on reopen.
                    let metadata_path = metadata_path.clone();
                    async move {
                        super::persistence::commit_metadata(
                            &self.storage,
                            &metadata_path,
                            &self.metadata_version,
                            data,
                        )
                        .await
                    }
                },
                |object: BucketObject, data: Vec<u8>| async move {
                    let path = BM25::bucket_path(&self.name, object);
                    let _ = self
                        .storage
                        .put_internal_bytes(&path, Bytes::from(data), PutMode::Overwrite)
                        .await?;
                    Ok(())
                },
            )
            .await?;

        Ok(IndexFlush {
            saved: outcome.saved,
            obsolete: outcome
                .obsolete
                .into_iter()
                .map(|object| BM25::bucket_path(&self.name, object))
                .collect(),
        })
    }

    /// Compacts bucket layout and persists the new layout if the bucket count
    /// shrinks.
    ///
    /// Under the manifest protocol compaction needs no special write
    /// ordering: the repacked layout becomes visible atomically with the
    /// manifest commit of the following flush, which also retires every
    /// pre-compaction bucket object best-effort.
    pub(crate) async fn compact_index(&self) -> Result<(), DBError> {
        let (old_bucket_count, new_bucket_count) = self.index.compact_buckets();
        if !self.has_pending_flush() {
            return Ok(());
        }

        log::info!(
            "Compacted BM25 index '{}': {} -> {} buckets",
            self.name,
            old_bucket_count,
            new_bucket_count
        );

        // Delegate to the same coordinated persistence path used by normal
        // production flushes; it commits the manifest and deletes the
        // replaced objects.
        self.flush(unix_ms()).await?;

        Ok(())
    }

    /// Returns whether metadata or buckets have in-memory changes to flush.
    pub(crate) fn has_pending_flush(&self) -> bool {
        self.index.has_pending_flush()
    }

    /// Returns the stable index name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the physical fields represented by this BM25 index.
    pub fn virtual_field(&self) -> &[String] {
        &self.fields
    }

    /// Returns a snapshot of BM25 runtime statistics.
    pub fn stats(&self) -> BM25Stats {
        self.index.stats()
    }

    /// Returns a snapshot of BM25 metadata.
    pub fn metadata(&self) -> BM25Metadata {
        self.index.metadata()
    }

    /// Inserts or updates the text indexed for `id`.
    ///
    /// Empty-token documents are ignored because they are not searchable.
    pub(crate) fn insert(&self, id: DocumentId, text: &str, now_ms: u64) -> Result<(), DBError> {
        match self.index.insert(id, text, now_ms) {
            Ok(()) => Ok(()),
            Err(BM25Error::TokenizeFailed { .. }) => Ok(()), // Ignore tokenize errors
            Err(e) => Err(e.into()),
        }
    }

    /// Removes the indexed text for `id`.
    pub(crate) fn remove(&self, id: DocumentId, text: &str, now_ms: u64) -> bool {
        self.index.remove(id, text, now_ms)
    }

    /// Erases `ids` from the index without needing their indexed text.
    ///
    /// Used by the dead-id repair path, where the document bodies are gone and
    /// [`remove`](Self::remove) therefore has no text to re-tokenize; see
    /// [`BM25Index::purge_ids`].
    ///
    /// Returns the number of ids that were actually present in the index.
    pub(crate) fn purge_ids(&self, ids: &BTreeSet<DocumentId>, now_ms: u64) -> usize {
        self.index.purge_ids(ids, now_ms)
    }

    /// Searches the index and returns `(document_id, score)` pairs.
    pub fn search(&self, query: &str, top_k: usize, params: Option<BM25Params>) -> Vec<(u64, f32)> {
        self.index.search(query, top_k, params)
    }

    /// Searches with advanced query parsing and returns `(document_id, score)` pairs.
    pub fn search_advanced(
        &self,
        query: &str,
        top_k: usize,
        params: Option<BM25Params>,
    ) -> Vec<(u64, f32)> {
        self.index.search_advanced(query, top_k, params)
    }

    /// Searches with advanced query parsing and resource guards.
    pub fn try_search_advanced(
        &self,
        query: &str,
        top_k: usize,
        params: Option<BM25Params>,
    ) -> Result<Vec<(u64, f32)>, DBError> {
        Ok(self.index.try_search_advanced(query, top_k, params)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::StorageConfig;
    use object_store::memory::InMemory;
    use std::sync::Arc;

    #[tokio::test]
    async fn bootstrap_rejects_a_missing_manifest_bucket() -> Result<(), DBError> {
        let storage = Storage::connect(
            "bm25_missing_bucket".into(),
            Arc::new(InMemory::new()),
            StorageConfig {
                compress_level: 0,
                ..Default::default()
            },
        )
        .await?;
        let index = BM25::new(vec!["body".into()], default_tokenizer(), storage.clone(), 0).await?;
        index.insert(1, "alpha", 1)?;
        index.flush(2).await?;
        let (bucket_id, generation) = index.metadata().buckets.into_iter().next().unwrap();
        storage
            .delete(&BM25::bucket_path(
                "body",
                BucketObject {
                    bucket_id,
                    generation,
                },
            ))
            .await?;
        let err = BM25::bootstrap("body".into(), default_tokenizer(), storage)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("missing referenced bucket"),
            "{err}"
        );
        Ok(())
    }

    /// The wrapper's metadata CAS token is the last defense against a second
    /// writer: after a foreign overwrite the next flush must fail instead of
    /// being silently reconciled in place. Recovery is a reopen, which reads
    /// the durable objects and their fresh versions.
    #[tokio::test]
    async fn test_foreign_metadata_writer_fails_flush() -> Result<(), DBError> {
        let object_store = Arc::new(InMemory::new());
        let storage = Storage::connect(
            "bm25_foreign_writer".to_string(),
            object_store,
            StorageConfig {
                compress_level: 0,
                ..Default::default()
            },
        )
        .await?;
        let bm25 = BM25::new(
            vec!["body".to_string()],
            default_tokenizer(),
            storage.clone(),
            1,
        )
        .await?;
        bm25.insert(1, "alpha", 2)?;
        assert!(bm25.flush(3).await?);

        // Simulate a second writer replacing the durable metadata object.
        let (data, _) = storage.fetch_bytes(&BM25::metadata_path("body")).await?;
        storage
            .put_bytes(&BM25::metadata_path("body"), data, PutMode::Overwrite)
            .await?;

        bm25.insert(2, "beta", 4)?;
        assert!(
            bm25.flush(5).await.is_err(),
            "stale CAS token must remain a conflict",
        );

        // Reopening loads the durable state (generation "alpha"); the
        // unflushed beta insert is recovered by the collection's repair scan,
        // not by this wrapper.
        let reopened = BM25::bootstrap("body".to_string(), default_tokenizer(), storage).await?;
        assert!(
            reopened
                .search("alpha", 10, None)
                .iter()
                .any(|(id, _)| *id == 1)
        );
        Ok(())
    }

    #[tokio::test]
    async fn default_bm25_capacity_handles_one_hundred_thousand_common_texts() {
        let storage = Storage::connect(
            "default_capacity".into(),
            Arc::new(InMemory::new()),
            StorageConfig::default(),
        )
        .await
        .unwrap();
        let index = BM25::new(vec!["body".into()], default_tokenizer(), storage.clone(), 1)
            .await
            .unwrap();
        for id in 1..=100_000 {
            index.insert(id, "memory knowledge database", 2).unwrap();
        }
        index.flush(3).await.unwrap();
        let index = BM25::bootstrap("body".into(), default_tokenizer(), storage)
            .await
            .unwrap();
        assert_eq!(index.stats().num_elements, 100_000);
        assert_eq!(index.search("knowledge", 10, None).len(), 10);
        index
            .insert(100_001, "memory knowledge database", 4)
            .unwrap();
        index.flush(5).await.unwrap();
    }

    /// Compaction changes the layout but no document, and must still be persisted
    /// by the call itself. Repeating it must write nothing.
    #[tokio::test]
    async fn regression_bm25_compaction_persists_its_layout() {
        let storage = Storage::connect(
            "compact_review".into(),
            Arc::new(InMemory::new()),
            StorageConfig {
                compress_level: 0,
                bucket_overload_size: 64,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let index = BM25::new(vec!["body".into()], default_tokenizer(), storage.clone(), 1)
            .await
            .unwrap();
        let text = |id: u64| char::from(b'a' + id as u8).to_string().repeat(20);
        for id in 0..6 {
            index.insert(id, &text(id), 2).unwrap();
        }
        index.flush(3).await.unwrap();
        assert_eq!(index.metadata().buckets.len(), 3);
        // One document less in the first two buckets, in separate flushes: neither
        // flush may touch the other bucket, but together they fit into one.
        for id in [0, 2] {
            assert!(index.remove(id, &text(id), 4));
            index.flush(5 + id).await.unwrap();
        }
        assert_eq!(index.metadata().buckets.len(), 3);
        index.compact_index().await.unwrap();
        assert_eq!(index.metadata().buckets.len(), 2);
        assert!(
            !index.has_pending_flush(),
            "compaction must persist its changed layout"
        );
        let durable = BM25::bootstrap("body".into(), default_tokenizer(), storage)
            .await
            .unwrap();
        assert_eq!(
            durable.metadata().stats.version,
            index.metadata().stats.version
        );
        for id in 0..6 {
            let hits = durable.search(&text(id), 10, None);
            assert_eq!(hits.len(), usize::from(id != 0 && id != 2));
        }
        let stats = index.metadata();
        index.compact_index().await.unwrap();
        assert_eq!(stats.stats.version, index.metadata().stats.version);
    }
}
