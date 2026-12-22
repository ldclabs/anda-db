//! Collection index ops implementation.
use super::*;

/// What creating, finding and removing an index needs to know about its kind.
pub(super) trait CollectionIndex: Sized + Send + Sync {
    const KIND: &'static str;

    fn name(&self) -> &str;
    fn dir_path(name: &str) -> String;
    /// The indexes of this kind the collection metadata registers.
    fn registered(meta: &mut CollectionMetadata) -> &mut BTreeMap<String, FieldEntry>;
    fn loaded(collection: &Collection) -> &Vec<Self>;
    fn loaded_mut(collection: &mut Collection) -> &mut Vec<Self>;
    /// Indexes the value `hooks` derive from `doc`, if any.
    fn insert_document(
        &self,
        hooks: &dyn IndexHooks,
        id: DocumentId,
        doc: &Document,
        now_ms: u64,
    ) -> Result<(), DBError>;
}

macro_rules! impl_collection_index {
    ($ty:ty, $kind:literal, $indexes:ident, |$index:ident, $hooks:ident, $id:ident, $doc:ident, $now:ident| $insert:block) => {
        impl CollectionIndex for $ty {
            const KIND: &'static str = $kind;

            fn name(&self) -> &str {
                <$ty>::name(self)
            }
            fn dir_path(name: &str) -> String {
                <$ty>::dir_path(name)
            }
            fn registered(meta: &mut CollectionMetadata) -> &mut BTreeMap<String, FieldEntry> {
                &mut meta.$indexes
            }
            fn loaded(collection: &Collection) -> &Vec<Self> {
                &collection.$indexes
            }
            fn loaded_mut(collection: &mut Collection) -> &mut Vec<Self> {
                &mut collection.$indexes
            }
            fn insert_document(
                &self,
                $hooks: &dyn IndexHooks,
                $id: DocumentId,
                $doc: &Document,
                $now: u64,
            ) -> Result<(), DBError> {
                let $index = self;
                $insert
                Ok(())
            }
        }
    };
}

impl_collection_index!(
    BTree,
    "BTree",
    btree_indexes,
    |index, hooks, id, doc, now| {
        if let Some(value) = hooks.btree_index_value(index, doc) {
            index.insert(id, &value, now)?;
        }
    }
);
impl_collection_index!(BM25, "BM25", bm25_indexes, |index, hooks, id, doc, now| {
    if let Some(text) = hooks.bm25_index_value(index, doc) {
        index.insert(id, &text, now)?;
    }
});
impl_collection_index!(Hnsw, "HNSW", hnsw_indexes, |index, hooks, id, doc, now| {
    if let Some(vector) = hooks.hnsw_index_value(index, doc) {
        index.insert(id, vector.into_owned(), now)?;
    }
});

impl Collection {
    /// Loads all indexes from storage.
    ///
    /// # Returns
    /// Ok(()) if successful, or an error if loading fails
    pub(super) async fn load_indexes(&mut self) -> Result<(), DBError> {
        let (btree_meta, bm25_names, hnsw_names) = {
            let meta = self.metadata.read();
            (
                meta.btree_indexes.clone(),
                meta.bm25_indexes.keys().cloned().collect::<Vec<_>>(),
                meta.hnsw_indexes.keys().cloned().collect::<Vec<_>>(),
            )
        };
        let (mut btree_indexes, bm25_indexes, hnsw_indexes) = try_join_await!(
            try_join_all(btree_meta.iter().map(|(name, field)| {
                BTree::bootstrap(name.clone(), field.r#type(), self.storage.clone())
            })),
            try_join_all(bm25_names.into_iter().map(|name| {
                BM25::bootstrap(name, self.tokenizer.clone(), self.storage.clone())
            })),
            try_join_all(
                hnsw_names
                    .into_iter()
                    .map(|name| Hnsw::bootstrap(name, self.storage.clone()))
            ),
        )?;
        // Unique indexes first, so a conflicting write fails before any
        // non-unique index changes (the same order index creation keeps).
        btree_indexes.sort_by_key(BTree::allow_duplicates);

        self.btree_indexes = btree_indexes;
        self.bm25_indexes = bm25_indexes;
        self.hnsw_indexes = hnsw_indexes;
        Ok(())
    }

    /// Streams every existing document through `f`, one at a time.
    ///
    /// Documents are fetched with `Storage::fetch` (bypassing the cache) so a
    /// full backfill scan does not evict the hot working set, and are never
    /// collected into memory as a whole — large collections would otherwise
    /// risk OOM during index creation.
    pub(super) async fn for_each_existing_document<F>(&self, mut f: F) -> Result<(), DBError>
    where
        F: FnMut(DocumentId, Document) -> Result<(), DBError>,
    {
        let schema = self.schema();
        let mut stream = self.fetch_documents(self.ids());
        while let Some((id, result)) = stream.next().await {
            match result {
                Ok(doc) => {
                    f(id, Document::try_from_doc(schema.clone(), doc)?)?;
                }
                Err(DBError::NotFound { .. }) => {}
                Err(err) => return Err(err),
            }
        }

        Ok(())
    }

    /// Checks the request for a new index over `fields` and returns its name.
    async fn prepare_index<I: CollectionIndex>(&self, fields: &[&str]) -> Result<String, DBError> {
        self.ensure_recovered().await?;
        self.ensure_mutable()?;
        let name = self.index_name::<I>(fields)?;
        if I::registered(&mut self.metadata.write()).contains_key(&name) {
            return Err(DBError::AlreadyExists {
                name,
                path: self.name.clone(),
                source: format!("{} index already exists", I::KIND).into(),
                _id: 0,
            });
        }
        for field in fields {
            self.schema.get_field_or_err(field)?;
        }
        Ok(name)
    }

    fn index_name<I: CollectionIndex>(&self, fields: &[&str]) -> Result<String, DBError> {
        if fields.is_empty() {
            return Err(DBError::Schema {
                name: self.name.clone(),
                source: format!("{} index requires at least one field", I::KIND).into(),
            });
        }
        Ok(virtual_field_name(fields))
    }

    /// Fills a new index with the existing documents and registers it. The
    /// next flush makes the registration durable, after the index itself.
    async fn publish_index<I: CollectionIndex>(
        &mut self,
        index: I,
        entry: FieldEntry,
        now_ms: u64,
    ) -> Result<(), DBError> {
        if !self.is_empty() {
            let hooks = &*self.index_hooks;
            let filled = self
                .for_each_existing_document(|id, doc| {
                    index.insert_document(hooks, id, &doc, now_ms)
                })
                .await;
            if let Err(err) = filled {
                self.drop_index_objects(&I::dir_path(index.name())).await;
                return Err(err);
            }
        }
        self.update_metadata(|meta| {
            I::registered(meta).insert(index.name().to_string(), entry);
            meta.stats.version += 1;
        });
        I::loaded_mut(self).push(index);
        Ok(())
    }

    /// Unregisters an index and deletes its objects. Returns whether it
    /// existed.
    ///
    /// The order matters for crash safety: metadata must stop referencing the
    /// index before its objects disappear, otherwise reopening the collection
    /// would fail to load the index. Objects left behind by a failed deletion
    /// are harmless and will be overwritten if the index is re-created.
    ///
    /// Like every other durable-write path, this holds an `operation_gate`
    /// lease (required by [`Self::store_metadata_unclaimed`], which relies on
    /// it to be serialized against flush) and arms a [`CancelGuard`].
    async fn remove_index<I: CollectionIndex>(&mut self, name: &str) -> Result<bool, DBError> {
        self.ensure_recovered().await?;
        self.ensure_mutable()?;
        let indexes = I::loaded_mut(self);
        let loaded = indexes.len();
        indexes.retain(|index| index.name() != name);
        let unloaded = indexes.len() < loaded;
        let unregistered = self.update_metadata(|meta| {
            let removed = I::registered(meta).remove(name).is_some();
            meta.stats.version += u64::from(removed);
            removed
        });
        if !unloaded && !unregistered {
            return Ok(false);
        }

        let _operation_lease = self.mutation_lease().await?;
        self.guarded("Collection::remove_index", async {
            self.store_metadata_unclaimed().await?;
            self.drop_index_objects(&I::dir_path(name)).await;
            Ok(true)
        })
        .await
    }

    async fn drop_index_objects(&self, dir_path: &str) {
        if let Err(err) = self.storage.drop_prefix(dir_path).await {
            log::warn!(
                action = "Collection::drop_index_objects",
                collection = self.name,
                index_dir = dir_path;
                "Failed to drop index data: {err:?}",
            );
        }
    }

    fn find_index<I: CollectionIndex>(&self, name: String) -> Result<&I, DBError> {
        I::loaded(self)
            .iter()
            .find(|index| index.name() == name)
            .ok_or_else(|| DBError::Index {
                name,
                source: format!("{} index not found", I::KIND).into(),
            })
    }

    /// Tokenizes the given text using the collection's tokenizer.
    pub fn tokenize(&self, text: &str) -> Vec<String> {
        BM25::collect_tokens(&self.tokenizer, text)
    }

    /// Creates a BTree index on the specified field.
    ///
    /// # Uniqueness semantics
    ///
    /// - A **single-field** index enforces uniqueness only when the field is
    ///   declared `unique` in the schema.
    /// - A **multi-field** index (two or more fields) always acts as a
    ///   composite **unique** index: inserting a second document with the
    ///   same combination of field values is rejected. Existing documents
    ///   are backfilled at creation time and can make creation fail if they
    ///   already violate the constraint.
    ///
    /// # Arguments
    /// * `fields` - Fields to index
    ///
    /// # Returns
    /// Ok(()) if successful, or an error if creation fails
    pub fn create_btree_index(
        &mut self,
        fields: &[&str],
    ) -> impl Future<Output = Result<(), DBError>> + Send {
        Box::pin(async move {
            // The primary key is served directly from the always-present id
            // set, so an index registered under this exact name could never
            // answer a query. It would only be backfilled, persisted and
            // flushed forever.
            if fields == [Schema::ID_KEY] {
                return Err(DBError::Schema {
                    name: self.name.clone(),
                    source: format!(
                        "BTree index on {:?} is not supported: the primary key is always queryable through the collection id index",
                        Schema::ID_KEY
                    )
                    .into(),
                });
            }

            let now_ms = unix_ms();
            let name = self.prepare_index::<BTree>(fields).await?;
            let storage = self.storage.clone();
            let (index, entry) = match fields {
                [field] => {
                    let entry = self.schema.get_field_or_err(field)?.clone();
                    (BTree::new(entry.clone(), storage, now_ms).await?, entry)
                }
                _ => {
                    let entry = FieldEntry::new("_virtual_field_".to_string(), FieldType::Bytes)?
                        .with_unique()
                        .with_description(name);
                    let fields = fields.iter().map(|s| s.to_string()).collect();
                    let index = BTree::with_virtual_field(fields, storage, now_ms).await?;
                    (index, entry)
                }
            };
            self.publish_index(index, entry, now_ms).await?;
            // See `load_indexes`.
            self.btree_indexes.sort_by_key(BTree::allow_duplicates);
            Ok(())
        })
    }

    /// Creates a BTree index if it doesn't already exist.
    ///
    /// A B-tree index takes no configuration beyond its field list (which is
    /// its identity) and the schema entry those fields resolve to, so an
    /// existing index can never disagree with the request — unlike
    /// [`Collection::create_hnsw_index_nx`].
    ///
    /// # Arguments
    /// * `fields` - Fields to index
    ///
    /// # Returns
    /// Ok(()) if successful, or an error if creation fails
    pub async fn create_btree_index_nx(&mut self, fields: &[&str]) -> Result<(), DBError> {
        self.ensure_mutable()?;
        if self.get_btree_index(fields).is_ok() {
            return Ok(());
        }
        self.create_btree_index(fields).await
    }

    /// Creates a BM25 text search index.
    ///
    /// # Arguments
    /// * `field` - Name of the field to index
    ///
    /// # Returns
    /// Ok(()) if successful, or an error if creation fails
    pub fn create_bm25_index(
        &mut self,
        fields: &[&str],
    ) -> impl Future<Output = Result<(), DBError>> + Send {
        Box::pin(async move {
            let now_ms = unix_ms();
            let name = self.prepare_index::<BM25>(fields).await?;
            let index = BM25::new(
                fields.iter().map(|s| s.to_string()).collect(),
                self.tokenizer.clone(),
                self.storage.clone(),
                now_ms,
            )
            .await?;
            let entry = FieldEntry::new("_virtual_field_".to_string(), FieldType::Text)?
                .with_description(name);
            self.publish_index(index, entry, now_ms).await
        })
    }

    /// Creates a BM25 index if it doesn't already exist.
    ///
    /// Like [`Collection::create_btree_index_nx`], a BM25 index takes no
    /// configuration beyond its field list, so an existing index cannot
    /// disagree with the request.
    ///
    /// # Arguments
    /// * `fields` - Fields to index
    ///
    /// # Returns
    /// Ok(()) if successful, or an error if creation fails
    pub fn create_bm25_index_nx(
        &mut self,
        fields: &[&str],
    ) -> impl Future<Output = Result<(), DBError>> + Send {
        Box::pin(async move {
            match self.create_bm25_index(fields).await {
                Ok(_) => Ok(()),
                Err(DBError::AlreadyExists { .. }) => {
                    // Ignore the error if the index already exists
                    Ok(())
                }
                Err(err) => Err(err),
            }
        })
    }

    /// Creates a HNSW (vector) search index.
    ///
    /// # Arguments
    /// * `field` - Name of the field to index
    /// * `config` - HNSW index configuration
    ///
    /// # Returns
    /// Ok(()) if successful, or an error if creation fails
    pub fn create_hnsw_index(
        &mut self,
        field: &str,
        config: HnswConfig,
    ) -> impl Future<Output = Result<(), DBError>> + Send {
        Box::pin(async move {
            validate_field_name(field)?;
            let now_ms = unix_ms();
            self.prepare_index::<Hnsw>(&[field]).await?;
            let entry = self.schema.get_field_or_err(field)?.clone();
            let value_type = match entry.r#type() {
                FieldType::Option(inner) => inner.as_ref(),
                value_type => value_type,
            };
            if value_type != &FieldType::Vector {
                return Err(DBError::Schema {
                    name: self.name.clone(),
                    source: "The type of field for HNSW index should be Vector or Option<Vector>"
                        .into(),
                });
            }

            let index = Hnsw::new(&entry, config, self.storage.clone(), now_ms).await?;
            self.publish_index(index, entry, now_ms).await
        })
    }

    /// Creates a HNSW index if it doesn't already exist.
    ///
    /// # Configuration conflicts
    ///
    /// "If it doesn't already exist" means exactly that: an existing index is
    /// never reconfigured in place. When the field already carries an index
    /// whose **persisted** configuration differs from `config`, this returns
    /// an error instead of silently keeping the old one — a discarded
    /// `dimension` change used to surface much later as a `DimensionMismatch`
    /// on every insert. Remove the index and recreate it to change its
    /// configuration.
    ///
    /// # Arguments
    /// * `field` - Name of the field to index
    /// * `config` - HNSW index configuration
    ///
    /// # Returns
    /// Ok(()) if successful, or an error if creation fails
    pub fn create_hnsw_index_nx(
        &mut self,
        field: &str,
        config: HnswConfig,
    ) -> impl Future<Output = Result<(), DBError>> + Send {
        Box::pin(async move {
            match self.create_hnsw_index(field, config.clone()).await {
                Ok(_) => Ok(()),
                Err(DBError::AlreadyExists {
                    name,
                    path,
                    source,
                    _id,
                }) => match self.hnsw_indexes.iter().find(|i| i.field_name() == field) {
                    Some(index) => {
                        let persisted = index.metadata().config;
                        if persisted == config {
                            return Ok(());
                        }
                        Err(DBError::Index {
                            name: field.to_string(),
                            source: format!(
                                "HNSW index already exists with a different configuration; \
                                 remove it before recreating it. persisted={persisted:?}, requested={config:?}"
                            )
                            .into(),
                        })
                    }
                    // The name is registered in metadata but no index is loaded,
                    // or the duplicate came from somewhere else entirely: there is
                    // no configuration to compare, so surface the original error.
                    None => Err(DBError::AlreadyExists {
                        name,
                        path,
                        source,
                        _id,
                    }),
                },
                Err(err) => Err(err),
            }
        })
    }

    /// Removes a B-tree index and its persisted files.
    ///
    /// Returns `true` when either metadata or an in-memory index entry was
    /// removed. Returns `false` if the requested index did not exist.
    pub fn remove_btree_index(
        &mut self,
        fields: &[&str],
    ) -> impl Future<Output = Result<bool, DBError>> + Send {
        Box::pin(async move {
            let name = self.index_name::<BTree>(fields)?;
            self.remove_index::<BTree>(&name).await
        })
    }

    /// Removes a BM25 full-text index and its persisted files.
    ///
    /// Returns `true` when either metadata or an in-memory index entry was
    /// removed. Returns `false` if the requested index did not exist.
    pub fn remove_bm25_index(
        &mut self,
        fields: &[&str],
    ) -> impl Future<Output = Result<bool, DBError>> + Send {
        Box::pin(async move {
            let name = self.index_name::<BM25>(fields)?;
            self.remove_index::<BM25>(&name).await
        })
    }

    /// Removes an HNSW vector index and its persisted files.
    ///
    /// Returns `true` when either metadata or an in-memory index entry was
    /// removed. Returns `false` if the requested field has no HNSW index.
    pub fn remove_hnsw_index(
        &mut self,
        field: &str,
    ) -> impl Future<Output = Result<bool, DBError>> + Send {
        Box::pin(async move {
            validate_field_name(field)?;
            self.remove_index::<Hnsw>(field).await
        })
    }

    /// Returns the B-tree index over `fields`.
    ///
    /// Multi-field indexes are addressed by the same virtual field name used
    /// during index creation.
    pub fn get_btree_index(&self, fields: &[&str]) -> Result<&BTree, DBError> {
        self.find_index(virtual_field_name(fields))
    }

    /// Returns the BM25 full-text index over `fields`.
    ///
    /// Multi-field indexes are addressed by the same virtual field name used
    /// during index creation.
    pub fn get_bm25_index(&self, fields: &[&str]) -> Result<&BM25, DBError> {
        self.find_index(virtual_field_name(fields))
    }

    /// Returns the HNSW vector index for `field`.
    pub fn get_hnsw_index(&self, field: &str) -> Result<&Hnsw, DBError> {
        self.find_index(field.to_string())
    }

    /// Compacts the specified BM25 index to optimize storage and performance.
    ///
    /// Takes the **exclusive** operation gate, like [`Collection::flush`] and
    /// not like the shared lease `add`/`update`/`remove` hold: compaction ends
    /// in a persistence pass over the index, and a checkpoint must never
    /// interleave with document mutations. The index crate's own gate is the
    /// first lock a mutator takes and is always released before it returns, so
    /// acquiring the collection gate first cannot deadlock against it.
    pub fn compact_bm25_index(
        &self,
        fields: &[&str],
    ) -> impl Future<Output = Result<(), DBError>> + Send {
        Box::pin(async move {
            self.ensure_recovered().await?;
            let _operation_guard = self.operation_gate.clone().write_owned().await;
            self.ensure_mutable()?;
            let index = self.get_bm25_index(fields)?;
            let result = self
                .guarded("Collection::compact_bm25_index", index.compact_index())
                .await;
            if result.is_err() {
                self.poison("Collection::compact_bm25_index");
            }
            result
        })
    }

    /// Compacts the specified BTree index to optimize storage and performance.
    ///
    /// See [`Collection::compact_bm25_index`] for why this takes the exclusive
    /// operation gate.
    pub fn compact_btree_index(
        &self,
        fields: &[&str],
    ) -> impl Future<Output = Result<(), DBError>> + Send {
        Box::pin(async move {
            self.ensure_recovered().await?;
            let _operation_guard = self.operation_gate.clone().write_owned().await;
            self.ensure_mutable()?;
            let index = self.get_btree_index(fields)?;
            let result = self
                .guarded("Collection::compact_btree_index", index.compact_index())
                .await;
            if result.is_err() {
                self.poison("Collection::compact_btree_index");
            }
            result
        })
    }
}
