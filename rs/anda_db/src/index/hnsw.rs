use anda_db_hnsw::{HnswIndex, HnswObject};
use parking_lot::RwLock;
use std::{fmt::Debug, hash::Hash};

pub use anda_db_hnsw::{HnswConfig, HnswMetadata, HnswStats};

use crate::{
    error::DBError,
    schema::{Fe, Vector},
    storage::{ObjectVersion, PutMode, Storage},
};

/// Collection-level wrapper around an HNSW vector index.
///
/// The wrapper stores the objects of the index and delegates everything else
/// to `anda_db_hnsw::HnswIndex`.
///
/// The metadata CAS token is the last defense against a second writer, which
/// the single-writer deployment contract forbids. A `Precondition` conflict
/// (or a cancelled flush) is never reconciled in place: the error propagates,
/// the collection poisons its handle and reopening rebuilds this wrapper from
/// the durable objects.
pub struct Hnsw {
    name: String,
    index: HnswIndex,
    storage: Storage, // shared with the owning collection
    metadata_version: RwLock<ObjectVersion>,
}

impl Debug for Hnsw {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "HnswIndex({})", self.name)
    }
}

impl PartialEq for &Hnsw {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}

impl Eq for &Hnsw {}
impl Hash for &Hnsw {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.name.hash(state);
    }
}

impl Hnsw {
    /// Exact scoring of a bounded external candidate set. This does not walk
    /// the graph, so it does not increment graph-search statistics.
    pub(crate) fn search_in_ids(
        &self,
        query: &[f32],
        top_k: usize,
        ids: &[u64],
    ) -> Result<Vec<(u64, f32)>, DBError> {
        Ok(self.index.search_f32_in_ids(query, top_k, ids)?)
    }

    pub(crate) fn dir_path(name: &str) -> String {
        format!("hnsw_indexes/{name}/")
    }

    fn metadata_path(name: &str) -> String {
        format!("hnsw_indexes/{name}/meta.cbor")
    }

    fn object_path(name: &str, object: HnswObject) -> String {
        let dir = Hnsw::dir_path(name);
        match object {
            HnswObject::Vectors {
                segment,
                generation,
            } => format!("{dir}v_{segment}_{generation}.cbor"),
            HnswObject::Links { part, generation } => format!("{dir}l_{part}_{generation}.cbor"),
            HnswObject::LegacyIds => format!("{dir}ids.cbor"),
            HnswObject::LegacyNode { id } => format!("{dir}n_{id}.cbor"),
        }
    }

    /// Creates a new persisted HNSW index for `field`.
    pub async fn new(
        field: &Fe,
        config: HnswConfig,
        storage: Storage,
        now_ms: u64,
    ) -> Result<Self, DBError> {
        let name = field.name().to_string();
        let index = HnswIndex::try_new(name.clone(), Some(config))?;
        // Collection metadata has not published this index yet, so any
        // objects under its path belong to an interrupted earlier creation.
        storage.drop_prefix(&Hnsw::dir_path(&name)).await?;
        let mut metadata = Vec::new();
        index
            .flush_with(
                now_ms,
                1,
                async |data| {
                    metadata = data;
                    Ok(())
                },
                async |_, _| Ok(()),
            )
            .await?;
        let metadata_version = storage
            .put_internal_bytes(
                &Hnsw::metadata_path(&name),
                metadata.into(),
                PutMode::Create,
            )
            .await?;
        Ok(Self {
            name,
            index,
            storage,
            metadata_version: RwLock::new(metadata_version),
        })
    }

    pub(crate) async fn drop_data(&self) {
        // Delete the metadata and all other objects under the index directory.
        if let Err(err) = self.storage.drop_prefix(&Hnsw::dir_path(&self.name)).await {
            log::warn!(
                action = "Hnsw::drop_data",
                index = self.name;
                "Failed to drop HNSW index data: {err:?}",
            );
        }
    }

    /// Loads an existing HNSW index from its persisted objects.
    pub async fn bootstrap(name: String, storage: Storage) -> Result<Self, DBError> {
        let (metadata, metadata_version) = storage
            .fetch_internal_bytes(&Hnsw::metadata_path(&name))
            .await?;
        let object_storage = storage.clone();
        let object_name = name.clone();
        let index = HnswIndex::load_all(
            &metadata[..],
            HnswIndex::DEFAULT_CONCURRENCY,
            move |object| {
                let path = Hnsw::object_path(&object_name, object);
                let storage = object_storage.clone();
                async move { super::persistence::load_object(&storage, &path).await }
            },
        )
        .await?;
        Ok(Self {
            name,
            index,
            storage,
            metadata_version: RwLock::new(metadata_version),
        })
    }

    /// Persists the changes since the last flush.
    ///
    /// Delegates to [`HnswIndex::flush_with`]: changed objects are written
    /// under new names, then a single conditional PUT of the metadata commits
    /// them. The objects they replace are deleted best-effort afterwards.
    ///
    /// Returns `true` when any object was written.
    pub async fn flush(&self, now_ms: u64) -> Result<bool, DBError> {
        let metadata_path = Hnsw::metadata_path(&self.name);
        let outcome = self
            .index
            .flush_with(
                now_ms,
                HnswIndex::DEFAULT_CONCURRENCY,
                |data| {
                    super::persistence::commit_metadata(
                        &self.storage,
                        &metadata_path,
                        &self.metadata_version,
                        data,
                    )
                },
                |object, data| async move {
                    let path = Hnsw::object_path(&self.name, object);
                    let _ = self
                        .storage
                        .put_internal_bytes(&path, data.into(), PutMode::Overwrite)
                        .await?;
                    Ok(())
                },
            )
            .await?;
        super::persistence::retire_objects(
            &self.storage,
            &self.name,
            outcome
                .obsolete
                .into_iter()
                .map(|object| Hnsw::object_path(&self.name, object)),
        )
        .await;
        Ok(outcome.saved)
    }

    /// Returns whether there are in-memory changes to flush.
    pub fn has_pending_flush(&self) -> bool {
        self.index.has_pending_flush()
    }

    /// Returns the stable index name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the field indexed by this HNSW index.
    pub fn field_name(&self) -> &str {
        &self.name
    }

    /// Returns the vector dimension this index was configured with.
    pub fn dimension(&self) -> usize {
        self.index.dimension()
    }

    /// Returns a snapshot of HNSW runtime statistics.
    pub fn stats(&self) -> HnswStats {
        self.index.stats()
    }

    /// Returns a snapshot of HNSW metadata.
    pub fn metadata(&self) -> HnswMetadata {
        self.index.metadata()
    }

    /// Inserts the vector for `id`.
    pub fn insert(&self, id: u64, vector: Vector, now_ms: u64) -> Result<(), DBError> {
        self.index.insert(id, vector, now_ms)?;
        Ok(())
    }

    /// Removes the vector for `id` if present.
    pub fn remove(&self, id: u64, now_ms: u64) -> bool {
        self.index.remove(id, now_ms)
    }

    /// Searches for the nearest vectors and returns `(document_id, distance)` pairs.
    pub fn try_search(&self, query: &[f32], top_k: usize) -> Result<Vec<(u64, f32)>, DBError> {
        Ok(self.index.search_f32(query, top_k)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        schema::{Ft, vector_from_f32},
        storage::StorageConfig,
    };
    use anda_object_store::{FaultHandle, FaultKind, FaultOp, FaultOutcome, FaultRule, FaultStore};
    use object_store::memory::InMemory;
    use std::sync::Arc;

    const NAME: &str = "embedding";

    /// An index that stores links from its first vector on, with one vector
    /// that was not flushed.
    async fn fault_index() -> (Hnsw, Storage, FaultHandle) {
        let (object_store, faults) = FaultStore::wrap(InMemory::new());
        let storage = Storage::connect(
            "hnsw_fault_tests".to_string(),
            Arc::new(object_store),
            StorageConfig {
                compress_level: 0,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let field = Fe::new(NAME.to_string(), Ft::Vector).unwrap();
        let config = HnswConfig {
            dimension: 2,
            graph_threshold: 0,
            ..Default::default()
        };
        let index = Hnsw::new(&field, config, storage.clone(), 1).await.unwrap();
        faults.reset();
        insert(&index, 1);
        (index, storage, faults)
    }

    fn insert(index: &Hnsw, id: u64) {
        let vector = vector_from_f32(vec![id as f32, 1.0]);
        index.insert(id, vector, 2).unwrap();
    }

    async fn reopen(storage: &Storage) -> Vec<u64> {
        let index = Hnsw::bootstrap(NAME.to_string(), storage.clone())
            .await
            .unwrap();
        let hits = index.try_search(&[1.0, 1.0], 10).unwrap();
        hits.into_iter().map(|(id, _)| id).collect()
    }

    /// The names of the objects of every attempted request, rejected ones
    /// included.
    fn requests(faults: &FaultHandle, op: FaultOp) -> Vec<String> {
        let events = faults.event_log().into_iter();
        events
            .filter(|event| event.op == op && event.outcome == FaultOutcome::Attempted)
            .map(|event| event.path.rsplit('/').next().unwrap().to_string())
            .collect()
    }

    /// Objects are written under new names, then the metadata commits them,
    /// then the replaced ones are deleted. Repeating a flush writes nothing.
    #[tokio::test]
    async fn flush_commits_with_the_metadata_and_then_deletes() {
        let (index, storage, faults) = fault_index().await;
        assert!(index.flush(3).await.unwrap());
        assert_eq!(
            requests(&faults, FaultOp::Put),
            ["v_0_2.cbor", "l_0_2.cbor", "meta.cbor"]
        );
        assert!(requests(&faults, FaultOp::Delete).is_empty());

        // Both objects changed: in a graph this small, one more vector counts.
        faults.reset();
        insert(&index, 2);
        assert!(index.flush(4).await.unwrap());
        assert_eq!(
            requests(&faults, FaultOp::Put),
            ["v_0_3.cbor", "l_0_3.cbor", "meta.cbor"]
        );
        let mut deleted = requests(&faults, FaultOp::Delete);
        deleted.sort_unstable();
        assert_eq!(deleted, ["l_0_2.cbor", "v_0_2.cbor"]);

        faults.reset();
        assert!(!index.has_pending_flush());
        assert!(!index.flush(5).await.unwrap());
        assert!(requests(&faults, FaultOp::Put).is_empty());
        assert_eq!(reopen(&storage).await, [1, 2]);
    }

    /// At every write of a flush, the write is rejected, or takes effect and
    /// its result is lost. A restart finds the last commit in both cases.
    #[tokio::test]
    async fn interrupted_flush_leaves_one_of_two_commits() {
        for object in ["v_0_2.cbor", "l_0_2.cbor", "meta.cbor"] {
            for kind in [FaultKind::Error, FaultKind::ErrorAfter] {
                let (index, storage, faults) = fault_index().await;
                faults.push_rule(FaultRule {
                    kind: kind.clone(),
                    ..FaultRule::fail_once(FaultOp::Put, object)
                });
                assert!(index.flush(3).await.is_err());
                let committed = object == "meta.cbor" && matches!(kind, FaultKind::ErrorAfter);
                let expected: &[u64] = if committed { &[1] } else { &[] };
                assert_eq!(reopen(&storage).await, expected, "{object}, {kind:?}");

                // The same writer may retry, unless it lost track of the
                // version of the metadata. Then its collection is reopened.
                assert!(index.has_pending_flush());
                insert(&index, 2);
                assert_eq!(index.flush(4).await.is_err(), committed);
                let expected: &[u64] = if committed { &[1] } else { &[1, 2] };
                assert_eq!(reopen(&storage).await, expected, "{object}, {kind:?}");
            }
        }
    }

    #[tokio::test]
    async fn missing_vectors_are_an_error_and_missing_links_are_not() {
        let (index, storage, _faults) = fault_index().await;
        index.flush(3).await.unwrap();
        let path = |object: &str| format!("{}{object}", Hnsw::dir_path(NAME));
        storage.delete(&path("l_0_2.cbor")).await.unwrap();
        assert_eq!(reopen(&storage).await, [1]);
        storage.delete(&path("v_0_2.cbor")).await.unwrap();
        let result = Hnsw::bootstrap(NAME.to_string(), storage).await;
        assert!(result.is_err());
    }

    /// Nothing refers to objects under the path of an index that is only now
    /// created.
    #[tokio::test]
    async fn creating_an_index_removes_leftovers() {
        let (index, storage, _faults) = fault_index().await;
        index.flush(3).await.unwrap();
        let field = Fe::new(NAME.to_string(), Ft::Vector).unwrap();
        let config = index.metadata().config;
        let index = Hnsw::new(&field, config, storage.clone(), 4).await.unwrap();
        assert_eq!(index.stats().num_elements, 0);
        assert!(reopen(&storage).await.is_empty());
        let leftover = format!("{}v_0_2.cbor", Hnsw::dir_path(NAME));
        assert!(matches!(
            storage.fetch_internal_bytes(&leftover).await,
            Err(DBError::NotFound { .. })
        ));
    }
}
