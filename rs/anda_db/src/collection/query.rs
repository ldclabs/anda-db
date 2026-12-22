//! Collection query implementation.
use super::*;

impl Collection {
    /// Searches for documents matching the given query and returns them.
    ///
    /// # Arguments
    /// * `query` - The search query parameters
    ///
    /// # Returns
    /// A vector of matching documents, or an error if the search fails
    pub async fn search(&self, query: Query) -> Result<Vec<Document>, DBError> {
        self.search_with_options(query, SearchOptions::default())
            .await
    }

    /// Searches using explicit resource and recall controls.
    pub async fn search_with_options(
        &self,
        query: Query,
        options: SearchOptions,
    ) -> Result<Vec<Document>, DBError> {
        let ids = self.search_ids_with_options(query, options).await?;
        let schema = self.schema();
        let mut docs = Vec::with_capacity(ids.len());
        let mut stream = futures::stream::iter(ids)
            .map(|id| async move { (id, self.load_document(id).await) })
            .buffered(self.io_concurrency());
        while let Some((id, result)) = stream.next().await {
            match result {
                Ok((doc, _)) => match Document::try_from_doc(schema.clone(), doc) {
                    Ok(doc) => docs.push(doc),
                    Err(err) => {
                        // One stored document that no longer satisfies the
                        // schema (legacy data a later validation tightening
                        // rejects) must not fail every search that matches
                        // it. Skip it; `get`/`update` on the id still report
                        // the error, and `remove` can delete it.
                        log::warn!(
                            action = "Collection::search",
                            collection = self.name,
                            doc_id = id;
                            "Skipping document that does not match the schema: {err:?}",
                        );
                    }
                },
                Err(DBError::NotFound { .. }) => {
                    // Under the poison-on-unknown-outcome contract a live
                    // handle should never observe a dead id: crash recovery
                    // happens on reopen. Log the anomaly; `reconcile_storage`
                    // is the explicit repair path.
                    log::warn!(
                        action = "Collection::search",
                        collection = self.name,
                        doc_id = id;
                        "Skipping dead document id without a backing object",
                    );
                }
                Err(err) => return Err(err),
            }
        }
        Ok(docs)
    }

    /// Drops document ids whose objects are missing from storage, from the
    /// in-memory id structures **and from every index that can still be
    /// purged**, so the next flush persists the repair.
    ///
    /// Only [`Self::reconcile_storage`] calls this: under the
    /// poison-on-unknown-outcome contract, dead ids (bitmap entry without a
    /// backing object) can only be produced by a crash, and reopen recovery
    /// resolves them before the handle serves reads. No-op in read-only mode
    /// or when the ids are not in the bitmap.
    ///
    /// Dropping the id from the bitmap alone is not a repair: the derived
    /// index postings survive, so a unique B-tree key keeps rejecting new
    /// documents (`AlreadyExists`) forever and `query_ids` / `search_ids`
    /// keep returning the dead id. The document body is gone, so its indexed
    /// values cannot be recomputed; each index is purged as far as its API
    /// allows — see [`Self::purge_dead_ids_from_indexes`].
    pub(super) fn heal_missing_docs(&self, ids: &BTreeSet<DocumentId>, now_ms: u64) {
        if ids.is_empty() || self.is_read_only() {
            return;
        }

        self.purge_dead_ids_from_indexes(ids, now_ms);

        // Update both id representations under one lock for the batch.
        let removed: Vec<DocumentId> = {
            let mut doc_ids = self.doc_ids.write();
            let mut removed = Vec::new();
            for id in ids {
                if doc_ids.remove(id) {
                    removed.push(*id);
                }
            }
            removed
        };

        if !removed.is_empty() {
            self.update_metadata(|meta| {
                meta.stats.version += 1;
            });
            log::warn!(
                action = "Collection::heal_missing_docs",
                collection = self.name,
                dropped = removed.len();
                "Removed {} dead document ids without a backing object: {removed:?}",
                removed.len(),
            );
        }
    }

    /// Removes index postings that reference the given document ids without
    /// knowing the indexed values.
    ///
    /// Used for dead ids (the document bodies are gone) and for live ids
    /// that changed after the last checkpoint (nothing records what they were
    /// indexed under). In both cases value-keyed removal is impossible, so
    /// each index is purged by id:
    ///
    /// - **HNSW** stores one vector per id and is purged directly.
    /// - **B-tree** needs the key, so the key space is swept **once** for the
    ///   whole dead set and every posting list that references a dead id is
    ///   repaired. That is O(distinct keys) per index, which is proportional
    ///   to the `data/` listing [`Self::reconcile_storage`] already performs.
    /// - **BM25** postings are keyed by the document's tokens, so the inverted
    ///   index is swept **once** for the whole dead set as well
    ///   ([`anda_db_tfs::BM25Index::purge_ids`]), which also drops the dead
    ///   documents' lengths from the BM25 counters the scores are derived
    ///   from.
    ///
    /// Both sweeps are `O(index size)` per index, which is proportional to the
    /// `data/` listing [`Self::reconcile_storage`] already performs.
    pub(super) fn purge_dead_ids_from_indexes(&self, dead_ids: &BTreeSet<DocumentId>, now_ms: u64) {
        for index in &self.btree_indexes {
            index.purge_ids(dead_ids, now_ms);
        }

        for index in &self.hnsw_indexes {
            for id in dead_ids {
                index.remove(*id, now_ms);
            }
        }

        for index in &self.bm25_indexes {
            index.purge_ids(dead_ids, now_ms);
        }
    }

    /// Searches for documents matching the given query and deserializes them into the specified type.
    ///
    /// # Type Parameters
    /// * `T` - The type to deserialize documents into
    ///
    /// # Arguments
    /// * `query` - The search query parameters
    ///
    /// # Returns
    /// A vector of deserialized objects of type T, or an error if the search or deserialization fails
    pub async fn search_as<T>(&self, query: Query) -> Result<Vec<T>, DBError>
    where
        T: DeserializeOwned,
    {
        let docs = self.search(query).await?;
        let mut rt = Vec::with_capacity(docs.len());
        for doc in docs {
            rt.push(doc.try_into()?);
        }
        Ok(rt)
    }

    /// Searches for documents matching the given query and returns only their IDs.
    ///
    /// This is more efficient than retrieving full documents when only IDs are needed.
    ///
    /// # Limit semantics
    ///
    /// `Query::limit` defaults to `10` and is clamped to
    /// [`Collection::MAX_SEARCH_LIMIT`]. An explicit `limit` of `0` returns
    /// an empty result (consistent with the underlying indexes' `top_k = 0`
    /// behavior). Each search index is asked for up to `limit * 10`
    /// candidates before reranking and filtering, capped at 4096 to bound
    /// the per-query search breadth.
    ///
    /// # Arguments
    /// * `query` - The search query parameters
    ///
    /// # Returns
    /// A vector of matching document IDs, or an error if the search fails
    pub async fn search_ids(&self, query: Query) -> Result<Vec<DocumentId>, DBError> {
        self.search_ids_with_options(query, SearchOptions::default())
            .await
    }

    /// Every query entry point starts here: recovery first, then the shape
    /// bound that keeps one request from allocating an arbitrary plan.
    async fn admit_filter(&self, filter: Option<&Filter>) -> Result<(), DBError> {
        self.ensure_recovered().await?;
        filter
            .map_or(Ok(()), Filter::validate_complexity)
            .map_err(|source| DBError::Generic {
                name: self.name.clone(),
                source: source.into(),
            })
    }

    /// Hybrid search with bounded oversampling and optional selective subset
    /// scoring. Prefiltered fusion ranks within the matching subset; disable
    /// prefiltering for the historical global-rank-then-filter behavior.
    pub async fn search_ids_with_options(
        &self,
        query: Query,
        options: SearchOptions,
    ) -> Result<Vec<DocumentId>, DBError> {
        self.admit_filter(query.filter.as_ref()).await?;
        self.search_count.fetch_add(1, Ordering::Relaxed);
        let limit = query.limit.unwrap_or(10).min(Self::MAX_SEARCH_LIMIT);
        if limit == 0 {
            return Ok(Vec::new());
        }
        let Some(params) = query.search else {
            return match query.filter {
                Some(filter) => self.first_ids(&filter, limit),
                None => Ok(Vec::new()),
            };
        };
        if params.text.is_some() && self.bm25_indexes.is_empty() {
            return Err(DBError::Index {
                name: self.name.clone(),
                source: "text search requires a BM25 index, but none exists".into(),
            });
        }
        let matching_hnsw: Vec<_> = self
            .hnsw_indexes
            .iter()
            .filter(|index| {
                params
                    .vector
                    .as_ref()
                    .is_some_and(|v| v.len() == index.dimension())
            })
            .collect();
        if let Some(vector) = &params.vector
            && matching_hnsw.is_empty()
        {
            if params.text.is_none() {
                return Err(DBError::Index {
                    name: self.name.clone(),
                    source: format!(
                        "no HNSW index matches the query vector dimension {}",
                        vector.len()
                    )
                    .into(),
                });
            }
            // A hybrid query keeps its BM25 hits, but the dropped vector half
            // must stay visible: it usually means an embedding-model change.
            log::warn!(
                action = "Collection::search_ids",
                collection = self.name,
                dimension = vector.len();
                "No HNSW index matches the query vector dimension; returning text-only results",
            );
        }
        let settled = self.settled_below();
        let prefilter_limit = options.prefilter_limit.min(4096);
        let selected = if let Some(filter) = &query.filter
            && prefilter_limit > 0
            && self.filter_cardinality_hint(filter) <= prefilter_limit
        {
            let ids = self.first_ids(filter, prefilter_limit + 1)?;
            (ids.len() <= prefilter_limit).then_some(ids)
        } else {
            None
        };
        let max_candidates = options.max_candidates.clamp(limit, 4096);
        let mut breadth = limit
            .saturating_mul(options.oversample.max(1))
            .min(max_candidates);
        let reranker = params.reranker.unwrap_or_default();
        // BM25 already scores every matching posting for any top-k. Retain
        // one bounded ranking and reuse prefixes when adaptive filtering asks
        // for a wider window, instead of tokenizing/scoring again each round.
        let text_rankings = if selected.is_none() && query.filter.is_some() && options.adaptive {
            if let Some(text) = &params.text {
                let mut rankings = Vec::new();
                for index in &self.bm25_indexes {
                    let hits = if params.logical_search {
                        index.try_search_advanced(
                            text,
                            max_candidates,
                            params.bm25_params.clone(),
                        )?
                    } else {
                        index.search(text, max_candidates, params.bm25_params.clone())
                    };
                    rankings.push(hits.into_iter().map(|hit| hit.0).collect::<Vec<_>>());
                }
                Some(rankings)
            } else {
                None
            }
        } else {
            None
        };
        loop {
            let mut rankings = Vec::new();
            if let Some(text) = &params.text {
                for (number, index) in self.bm25_indexes.iter().enumerate() {
                    if let Some(cached) = &text_rankings {
                        rankings.push(
                            cached[number]
                                .iter()
                                .take(breadth)
                                .copied()
                                .collect::<Vec<_>>(),
                        );
                        continue;
                    }
                    let hits = if let Some(ids) = &selected {
                        index.search_in_ids(
                            text,
                            breadth,
                            params.bm25_params.clone(),
                            ids,
                            params.logical_search,
                        )?
                    } else if params.logical_search {
                        index.try_search_advanced(text, breadth, params.bm25_params.clone())?
                    } else {
                        index.search(text, breadth, params.bm25_params.clone())
                    };
                    rankings.push(hits.into_iter().map(|hit| hit.0).collect::<Vec<_>>());
                }
            }
            if let Some(vector) = &params.vector {
                for index in &matching_hnsw {
                    let hits = if let Some(ids) = &selected {
                        index.search_in_ids(vector, breadth, ids)?
                    } else {
                        index.try_search(vector, breadth)?
                    };
                    rankings.push(hits.into_iter().map(|hit| hit.0).collect::<Vec<_>>());
                }
            }
            let exhausted = rankings.iter().all(|list| list.len() < breadth);
            // Each index list and RRF's score map already contain unique ids.
            let candidates = if rankings.len() == 1 {
                rankings.pop().unwrap()
            } else {
                reranker
                    .rerank(&rankings)
                    .into_iter()
                    .map(|(id, _)| id)
                    .collect()
            };
            if candidates.is_empty() {
                return Ok(Vec::new());
            }
            let mut matched = if selected.is_some() {
                candidates
            } else if let Some(filter) = &query.filter {
                self.filter_candidates(filter, &candidates)?
            } else {
                candidates
            };
            // The indexes may already know documents whose add is unfinished.
            matched.retain(|id| *id < settled || self.contains(*id));
            if matched.len() >= limit
                || selected.is_some()
                || query.filter.is_none()
                || !options.adaptive
                || exhausted
                || breadth == max_candidates
            {
                matched.truncate(limit);
                return Ok(matched);
            }
            breadth = breadth.saturating_mul(2).min(max_candidates);
        }
    }

    /// Cheap hints only: wrong estimates can change the plan, never results.
    pub(super) fn filter_cardinality_hint(&self, filter: &Filter) -> usize {
        match filter {
            Filter::Field((name, RangeQuery::Eq(value))) => {
                if name == Schema::ID_KEY {
                    1
                } else {
                    self.btree_indexes
                        .iter()
                        .find(|i| i.name() == name)
                        .map_or(usize::MAX, |index| {
                            index.query_with(value, |ids| Some(ids.len())).unwrap_or(0)
                        })
                }
            }
            Filter::Field((name, RangeQuery::Include(ids))) if name == Schema::ID_KEY => ids.len(),
            Filter::And(filters) => filters
                .iter()
                .map(|f| self.filter_cardinality_hint(f))
                .min()
                .unwrap_or(0),
            Filter::Or(filters) => filters.iter().fold(0usize, |sum, f| {
                sum.saturating_add(self.filter_cardinality_hint(f))
            }),
            Filter::Field((name, query)) if name != Schema::ID_KEY => self
                .btree_indexes
                .iter()
                .find(|index| index.name() == name)
                .and_then(|index| index.estimate_cardinality(query.clone(), 4097).ok())
                .filter(|count| *count < 4097)
                .unwrap_or(usize::MAX),
            _ => usize::MAX,
        }
    }

    /// Queries the **smallest** matching document IDs.
    ///
    /// # Page semantics
    ///
    /// The result is the first `limit` matching ids in ascending id order, for
    /// every filter shape. Which end you get is a property of the method you
    /// call, never of the filter you pass: `_id Lt cursor` and
    /// `And([user Eq u, _id Lt cursor])` page identically here, and
    /// [`Collection::query_last_ids`] returns the other end for both. `_id`
    /// scans walk in the direction the method asks for and stop after one
    /// page. A B-tree range visits every matching key and keeps the requested
    /// end of the union of its postings.
    ///
    /// # Limit semantics
    ///
    /// `limit` is clamped to [`Collection::MAX_SEARCH_LIMIT`], and `None`
    /// means "as many as that bound allows" rather than "every match": this
    /// is a public entry point (reachable over HTTP as `doc.query_ids`) and
    /// an unbounded filter materializes one `u64` per matching document.
    /// An explicit `Some(0)` returns an empty result, deliberately keeping
    /// the same zero-is-nothing convention as [`Collection::search_ids`]
    /// instead of overloading it as "unlimited" — the internal scan already
    /// uses `0` for "unbounded", and letting a caller reach that meaning is
    /// exactly the trap this bound removes. [`Collection::query_all_ids`] is
    /// the unbounded entry point.
    ///
    /// # Arguments
    /// * `filter` - The filter condition to apply
    /// * `limit` - Maximum number of results to return, clamped as above.
    ///
    /// # Returns
    /// Matching document IDs in ascending order, or an error if filtering fails.
    pub async fn query_ids(
        &self,
        filter: Filter,
        limit: Option<usize>,
    ) -> Result<Vec<DocumentId>, DBError> {
        self.query_ids_from(filter, limit, ScanOrder::Ascending)
            .await
    }

    /// Queries the **largest** matching document IDs — the newest page, for
    /// collections whose ids grow with time.
    ///
    /// Identical to [`Collection::query_ids`] except for which end of the
    /// match set it keeps: the result is the last `limit` matching ids, still
    /// returned in ascending id order. This is the entry point for
    /// newest-first cursor pagination (`And([owner Eq u, _id Lt cursor])`),
    /// which otherwise has to load every match and sort it in the caller.
    ///
    /// # Arguments
    /// * `filter` - The filter condition to apply
    /// * `limit` - Maximum number of results to return, clamped as in
    ///   [`Collection::query_ids`].
    ///
    /// # Returns
    /// Matching document IDs in ascending order, or an error if filtering fails.
    pub async fn query_last_ids(
        &self,
        filter: Filter,
        limit: Option<usize>,
    ) -> Result<Vec<DocumentId>, DBError> {
        self.query_ids_from(filter, limit, ScanOrder::Descending)
            .await
    }

    pub(super) async fn query_ids_from(
        &self,
        filter: Filter,
        limit: Option<usize>,
        order: ScanOrder,
    ) -> Result<Vec<DocumentId>, DBError> {
        self.admit_filter(Some(&filter)).await?;

        self.search_count.fetch_add(1, Ordering::Relaxed);
        if limit == Some(0) {
            return Ok(Vec::new());
        }
        let limit = limit
            .unwrap_or(Self::MAX_SEARCH_LIMIT)
            .min(Self::MAX_SEARCH_LIMIT);
        self.filter_ids(&filter, limit, order, &mut QueryStats::default())
    }

    /// Queries **every** document ID matching a filter, with no result bound.
    ///
    /// [`Collection::query_ids`] clamps its result to
    /// [`Collection::MAX_SEARCH_LIMIT`] because it is reachable over HTTP.
    /// In-process callers whose correctness depends on completeness — cascade
    /// deletion, link re-pointing, set-difference (`NOT`) evaluation — must
    /// use this method instead: a silently truncated result there corrupts
    /// data rather than shortening a page. The caller owns bounding the
    /// result (memory is one `u64` per match) and must not expose this
    /// entry point to untrusted request paths.
    ///
    /// # Arguments
    /// * `filter` - The filter condition to apply
    ///
    /// # Returns
    /// All matching document IDs in ascending order, or an error if filtering
    /// fails.
    pub async fn query_all_ids(&self, filter: Filter) -> Result<Vec<DocumentId>, DBError> {
        self.admit_filter(Some(&filter)).await?;

        self.search_count.fetch_add(1, Ordering::Relaxed);
        self.all_ids(&filter)
    }

    /// Owned-handle variant that offloads broad CPU scans to the bounded
    /// query pool. Selective point lookups avoid the scheduling overhead.
    pub async fn query_candidate_ids_on_worker(
        self: Arc<Self>,
        filter: Filter,
        limit: usize,
    ) -> Result<Vec<DocumentId>, DBError> {
        self.admit_filter(Some(&filter)).await?;
        if limit == 0 {
            return Ok(Vec::new());
        }
        if self.filter_cardinality_hint(&filter) <= 4096 {
            return self.query_candidate_ids(filter, limit).await;
        }
        self.search_count.fetch_add(1, Ordering::Relaxed);
        crate::query::run_query_task(move || self.first_ids(&filter, limit)).await?
    }

    /// Complete owned-handle scan on the bounded query worker pool.
    pub async fn query_all_ids_on_worker(
        self: Arc<Self>,
        filter: Filter,
    ) -> Result<Vec<DocumentId>, DBError> {
        self.admit_filter(Some(&filter)).await?;
        self.search_count.fetch_add(1, Ordering::Relaxed);
        crate::query::run_query_task(move || self.all_ids(&filter)).await?
    }

    /// In-process bounded candidate query. Unlike query_ids, the explicit
    /// caller budget is not clamped to the HTTP page cap. Reaching the limit
    /// is not proof of completeness: callers request budget + 1 to detect
    /// exhaustion before loading documents. Zero returns no ids.
    pub async fn query_candidate_ids(
        &self,
        filter: Filter,
        limit: usize,
    ) -> Result<Vec<DocumentId>, DBError> {
        self.admit_filter(Some(&filter)).await?;
        self.search_count.fetch_add(1, Ordering::Relaxed);
        if limit == 0 {
            return Ok(Vec::new());
        }
        self.first_ids(&filter, limit)
    }

    /// Applies a filter to an explicit candidate set, preserving its order.
    /// An empty set is empty, unlike the internal unbounded-scan sentinel.
    pub async fn filter_candidate_ids(
        &self,
        filter: Filter,
        candidates: &[DocumentId],
    ) -> Result<Vec<DocumentId>, DBError> {
        self.admit_filter(Some(&filter)).await?;
        if candidates.is_empty() {
            return Ok(Vec::new());
        }
        self.filter_candidates(&filter, candidates)
    }

    /// Bounded ascending ID query plus per-query execution work counters.
    pub async fn query_ids_with_stats(
        &self,
        filter: Filter,
        limit: Option<usize>,
    ) -> Result<(Vec<DocumentId>, QueryStats), DBError> {
        self.admit_filter(Some(&filter)).await?;
        let mut stats = QueryStats::default();
        let limit = limit
            .unwrap_or(Self::MAX_SEARCH_LIMIT)
            .min(Self::MAX_SEARCH_LIMIT);
        if limit == 0 {
            return Ok((Vec::new(), stats));
        }
        self.search_count.fetch_add(1, Ordering::Relaxed);
        let ids = self.filter_ids(&filter, limit, ScanOrder::Ascending, &mut stats)?;
        stats.returned_ids = ids.len();
        Ok((ids, stats))
    }

    /// Reads a stored document, through the cache. The caller checks it
    /// against the schema with [`Document::try_from_doc`].
    pub(super) async fn load_document(
        &self,
        id: DocumentId,
    ) -> Result<(DocumentOwned, ObjectVersion), DBError> {
        let decode = |bytes: &[u8]| DocumentOwned::from_stored(&self.schema, bytes);
        self.storage.get_with(&Self::doc_path(id), decode).await
    }

    /// Gets a document by its ID.
    ///
    /// # Arguments
    /// * `id` - The ID of the document to retrieve
    ///
    /// # Returns
    /// The document if found, or an error if retrieval fails
    pub async fn get(&self, id: DocumentId) -> Result<Document, DBError> {
        self.ensure_recovered().await?;
        if self.doc_ids.read().contains(&id) {
            self.get_count.fetch_add(1, Ordering::Relaxed);

            match self.load_document(id).await {
                Ok((doc, _)) => {
                    let doc = Document::try_from_doc(self.schema(), doc)?;
                    return Ok(doc);
                }
                Err(DBError::NotFound { .. }) => {
                    // See the search path: a dead id on a live handle is an
                    // anomaly, repaired explicitly via `reconcile_storage`.
                    log::warn!(
                        action = "Collection::get",
                        collection = self.name,
                        doc_id = id;
                        "Document id has no backing object",
                    );
                }
                Err(err) => return Err(err),
            }
        }

        Err(DBError::NotFound {
            name: "document".to_string(),
            path: self.name.clone(),
            source: format!("Document {id} not found").into(),
            _id: id,
        })
    }

    /// Gets a document by its ID and deserializes it into the specified type.
    ///
    /// # Type Parameters
    /// * `T` - The type to deserialize the document into
    ///
    /// # Arguments
    /// * `id` - The ID of the document to retrieve
    ///
    /// # Returns
    /// The deserialized object of type T if found, or an error if retrieval or deserialization fails
    pub async fn get_as<T>(&self, id: DocumentId) -> Result<T, DBError>
    where
        T: DeserializeOwned,
    {
        let doc = self.get(id).await?;
        let obj = doc.try_into()?;
        Ok(obj)
    }

    fn first_ids(&self, filter: &Filter, limit: usize) -> Result<Vec<DocumentId>, DBError> {
        let mut stats = QueryStats::default();
        self.filter_ids(filter, limit, ScanOrder::Ascending, &mut stats)
    }

    fn all_ids(&self, filter: &Filter) -> Result<Vec<DocumentId>, DBError> {
        // The internal scan uses `0` for "unbounded".
        self.first_ids(filter, 0)
    }

    /// The ids matching `filter`, ascending: the `limit` ids at the end `order`
    /// asks for, or every one of them for `0`. Documents whose add has not
    /// finished are left out.
    ///
    /// Id filters and equality filters are answered by walking an ordered list
    /// from the requested end, so a page costs what it returns. Everything
    /// else is evaluated as a whole by [`Self::matching`].
    pub(super) fn filter_ids(
        &self,
        filter: &Filter,
        limit: usize,
        order: ScanOrder,
        stats: &mut QueryStats,
    ) -> Result<Vec<DocumentId>, DBError> {
        if let Some(query) = self.id_query(filter)? {
            return Ok(self.filter_by_id(&query, limit, order));
        }
        if let Some((equalities, id_query)) = self.equality_query(filter)?
            && (limit > 0 || equalities.len() == 1)
        {
            return self.equality_page(&equalities, &id_query, limit, order, stats);
        }
        if let Filter::Or(branches) = filter
            && limit > 0
        {
            // The first/last K of a union is contained in the same end of
            // each branch.
            let mut page: Vec<DocumentId> = Vec::new();
            for branch in branches {
                page.extend(self.filter_ids(branch, limit, order, stats)?);
                // Two sorted runs: the stable sort merges them linearly.
                page.sort();
                page.dedup();
                if page.len() > limit {
                    page = order.slice(&page, limit).to_vec();
                }
            }
            return Ok(page);
        }
        if let Filter::Field((name, query)) = filter {
            let index = self.filter_index(name)?;
            if limit > 0 {
                return self.range_page(index, query, limit, order, stats);
            }
            let settled = self.settled_below();
            let mut ids = Self::scan_field(index, query, stats)?;
            if ids.last().is_some_and(|last| *last >= settled) {
                ids.retain(|id| *id < settled || self.contains(*id));
            }
            return Ok(ids);
        }
        let ids = self.matching_committed(filter, stats)?;
        Ok(order.collect(IdRange::new(&ids, 0..=u64::MAX), limit))
    }

    /// The `candidates` matching `filter`, in their given order (relevance
    /// descending for a hybrid search).
    pub(super) fn filter_candidates(
        &self,
        filter: &Filter,
        candidates: &[DocumentId],
    ) -> Result<Vec<DocumentId>, DBError> {
        let within: Treemap = candidates.iter().copied().collect();
        let matched = self.matching(filter, Some(&within), &mut QueryStats::default())?;
        let live = self.doc_ids.read();
        Ok(candidates
            .iter()
            .copied()
            .filter(|id| matched.contains(*id) && live.contains(id))
            .collect())
    }

    /// [`Self::matching`] without the documents whose add has not finished.
    fn matching_committed(
        &self,
        filter: &Filter,
        stats: &mut QueryStats,
    ) -> Result<Treemap, DBError> {
        let settled = self.settled_below();
        let mut ids = self.matching(filter, None, stats)?;
        if ids.maximum().is_some_and(|last| last >= settled) {
            ids.and_inplace(self.doc_ids.read().bitmap());
        }
        Ok(ids)
    }

    /// Evaluates `filter` completely, restricted to `within` when given.
    fn matching(
        &self,
        filter: &Filter,
        within: Option<&Treemap>,
        stats: &mut QueryStats,
    ) -> Result<Treemap, DBError> {
        if within.is_some_and(Treemap::is_empty) {
            return Ok(Treemap::new());
        }
        if let Some(query) = self.id_query(filter)? {
            return Ok(match (within, id_envelope(&query)) {
                (_, None) => Treemap::new(),
                (Some(ids), Some((lo, hi))) => IdRange::new(ids, lo..=hi)
                    .filter(|id| matches_id_query(&query, *id))
                    .collect(),
                (None, _) => self
                    .filter_by_id(&query, 0, ScanOrder::Ascending)
                    .into_iter()
                    .collect(),
            });
        }
        let ids = match filter {
            Filter::Field((name, query)) => {
                self.matching_field(self.filter_index(name)?, query, within, stats)?
            }
            Filter::Or(branches) => {
                let mut ids = Treemap::new();
                for branch in branches {
                    ids.or_inplace(&self.matching(branch, within, stats)?);
                }
                ids
            }
            Filter::And(operands) => {
                // The most selective operand first: each one narrows the next.
                let mut operands: Vec<&Filter> = operands.iter().map(|op| &**op).collect();
                operands.sort_by_cached_key(|op| self.filter_cardinality_hint(op));
                let mut ids: Option<Treemap> = None;
                for operand in operands {
                    ids = Some(self.matching(operand, ids.as_ref().or(within), stats)?);
                }
                ids.unwrap_or_default()
            }
            Filter::Not(operand) => {
                let mut ids = match within {
                    Some(within) => within.clone(),
                    None => self.doc_ids.read().bitmap().clone(),
                };
                ids.andnot_inplace(&self.matching(operand, within, stats)?);
                ids
            }
        };
        stats.peak_intermediate_ids = stats.peak_intermediate_ids.max(ids.cardinality() as usize);
        Ok(ids)
    }

    /// Evaluates one B-tree filter, restricted to `within` when given.
    fn matching_field(
        &self,
        index: &BTree,
        query: &RangeQuery<Fv>,
        within: Option<&Treemap>,
        stats: &mut QueryStats,
    ) -> Result<Treemap, DBError> {
        // Building a bitmap costs a few nanoseconds per posting id, a
        // membership probe some tens of them per candidate.
        const PROBE_COST: usize = 8;
        const MAX_PROBED_IDS: usize = 4096;

        let mut ids = if let RangeQuery::Eq(value) = query {
            let posting = index.ordered_ids(value)?.unwrap_or_default();
            stats.index_keys += 1;
            stats.ordered_snapshot_ids += posting.len();
            if let Some(within) = within {
                let candidates = within.cardinality() as usize;
                if candidates.saturating_mul(PROBE_COST) <= posting.len() {
                    stats.membership_probes += candidates;
                    let mut rest = &posting[..];
                    let matched = within.iter().filter(|id| {
                        rest = &rest[rest.partition_point(|posted| posted < id)..];
                        rest.first() == Some(id)
                    });
                    return Ok(matched.collect());
                }
            }
            stats.posting_ids += posting.len();
            id_set(&posting)
        } else {
            if let Some(within) = within
                && within.cardinality() as usize <= MAX_PROBED_IDS
            {
                let candidates: FxHashSet<DocumentId> = within.iter().collect();
                let (ids, probes) = index.intersect_ids(query.clone(), &candidates)?;
                stats.membership_probes += probes;
                return Ok(ids.into_iter().collect());
            }
            id_set(&Self::scan_field(index, query, stats)?)
        };
        if let Some(within) = within {
            ids.and_inplace(within);
        }
        Ok(ids)
    }

    /// Key order differs from id order, but each posting is sorted. Once an
    /// id falls outside a full page, the rest of that posting does too.
    fn range_page(
        &self,
        index: &BTree,
        query: &RangeQuery<Fv>,
        limit: usize,
        order: ScanOrder,
        stats: &mut QueryStats,
    ) -> Result<Vec<DocumentId>, DBError> {
        let settled = self.settled_below();
        let mut page = BTreeSet::new();
        index.try_range_query_ids(query.clone(), order.is_descending(), |mut posting| {
            stats.index_keys += 1;
            while let Some((&id, rest)) = match order {
                ScanOrder::Ascending => posting.split_first(),
                ScanOrder::Descending => posting.split_last(),
            } {
                stats.posting_ids += 1;
                if page.len() == limit {
                    match order {
                        ScanOrder::Ascending if page.last() <= Some(&id) => break,
                        ScanOrder::Descending if page.first() >= Some(&id) => break,
                        _ => {}
                    }
                }
                if id < settled || self.contains(id) {
                    page.insert(id);
                    if page.len() > limit {
                        match order {
                            ScanOrder::Ascending => page.pop_last(),
                            ScanOrder::Descending => page.pop_first(),
                        };
                    }
                }
                posting = rest;
            }
            true
        })?;
        stats.peak_intermediate_ids = stats.peak_intermediate_ids.max(page.len());
        Ok(page.into_iter().collect())
    }

    /// The ids a range query matches, ascending.
    fn scan_field(
        index: &BTree,
        query: &RangeQuery<Fv>,
        stats: &mut QueryStats,
    ) -> Result<Vec<DocumentId>, DBError> {
        let mut ids = Vec::new();
        index.try_range_query_ids(query.clone(), false, |posting| {
            stats.index_keys += 1;
            stats.posting_ids += posting.len();
            ids.extend_from_slice(posting);
            true
        })?;
        sort_unique(&mut ids);
        Ok(ids)
    }

    /// The B-tree index a filter names.
    fn filter_index(&self, name: &str) -> Result<&BTree, DBError> {
        self.btree_indexes
            .iter()
            .find(|index| index.name() == name)
            .ok_or_else(|| DBError::Index {
                name: self.name.clone(),
                source: format!("BTree index {name:?} not found").into(),
            })
    }

    /// The filter as one id query, when it constrains nothing but `_id`.
    fn id_query(&self, filter: &Filter) -> Result<Option<RangeQuery<DocumentId>>, DBError> {
        if !only_id_fields(filter) {
            return Ok(None);
        }
        self.convert_id_query(id_filter_range(filter)).map(Some)
    }

    fn convert_id_query(&self, query: RangeQuery<Fv>) -> Result<RangeQuery<DocumentId>, DBError> {
        let mut query = RangeQuery::try_convert_from(query).map_err(|source| DBError::Generic {
            name: self.name.clone(),
            source,
        })?;
        normalize_id_query(&mut query);
        Ok(query)
    }

    /// Splits a filter into equality operands and one id query, when it is a
    /// (nested) conjunction of nothing else and has at least one equality.
    #[allow(clippy::type_complexity)]
    fn equality_query<'a>(
        &self,
        filter: &'a Filter,
    ) -> Result<Option<(Vec<(&'a str, &'a Fv)>, RangeQuery<DocumentId>)>, DBError> {
        let mut equalities = Vec::new();
        let mut id_queries = Vec::new();
        let mut operands = vec![filter];
        while let Some(operand) = operands.pop() {
            match operand {
                _ if only_id_fields(operand) => {
                    id_queries.push(Box::new(id_filter_range(operand)));
                }
                Filter::Field((name, RangeQuery::Eq(value))) => {
                    equalities.push((name.as_str(), value));
                }
                Filter::And(nested) => operands.extend(nested.iter().map(|op| &**op)),
                _ => return Ok(None),
            }
        }
        if equalities.is_empty() {
            return Ok(None);
        }
        let id_query = match id_queries.len() {
            0 => RangeQuery::Ge(0),
            1 => self.convert_id_query(*id_queries.remove(0))?,
            _ => self.convert_id_query(RangeQuery::And(id_queries))?,
        };
        Ok(Some((equalities, id_query)))
    }

    /// Intersects equality postings in id order. A shared ordered snapshot of
    /// the shortest one avoids holding index locks while testing the others
    /// (which may belong to the same index).
    fn equality_page(
        &self,
        equalities: &[(&str, &Fv)],
        id_query: &RangeQuery<DocumentId>,
        limit: usize,
        order: ScanOrder,
        stats: &mut QueryStats,
    ) -> Result<Vec<DocumentId>, DBError> {
        let settled = self.settled_below();
        let mut postings = Vec::with_capacity(equalities.len());
        for (name, value) in equalities {
            let index = self.filter_index(name)?;
            let len = index.query_with(value, |ids| Some(ids.len())).unwrap_or(0);
            postings.push((len, index, *value));
        }
        postings.sort_by_key(|(len, ..)| *len);
        stats.index_keys += postings.len();
        let (_, driver, value) = postings[0];
        let others = &postings[1..];
        let Some((lo, hi)) = id_envelope(id_query) else {
            return Ok(Vec::new());
        };
        let ids = driver.ordered_ids(value)?.unwrap_or_default();
        stats.ordered_snapshot_ids += ids.len();
        let first = ids.partition_point(|id| *id < lo);
        let last = ids.partition_point(|id| *id <= hi);
        let posting = &ids[first..last];

        // One posting and a plain interval: the page is a slice of it.
        let interval = !matches!(
            id_query,
            RangeQuery::Include(_) | RangeQuery::And(_) | RangeQuery::Or(_) | RangeQuery::Not(_)
        );
        if others.is_empty() && interval && posting.last().is_none_or(|id| *id < settled) {
            let page = order.slice(posting, limit);
            stats.posting_ids += page.len();
            return Ok(page.to_vec());
        }

        // A short Include can span the entire posting. Both lists are sorted
        // and unique, so walk the smaller one in page order.
        let (scan, probe_posting) = match id_query {
            RangeQuery::Include(keys) if keys.len() < posting.len() => (keys.as_slice(), true),
            _ => (posting, false),
        };
        let mut result = Vec::new();
        let walk: Box<dyn Iterator<Item = &u64>> = if order.is_descending() {
            Box::new(scan.iter().rev())
        } else {
            Box::new(scan.iter())
        };
        'walk: for &id in walk {
            let matched = if probe_posting {
                stats.membership_probes += 1;
                posting.binary_search(&id).is_ok()
            } else {
                stats.posting_ids += 1;
                matches_id_query(id_query, id)
            };
            if !matched || (id >= settled && !self.contains(id)) {
                continue;
            }
            for (_, index, value) in others {
                stats.membership_probes += 1;
                if !index.contains_id(value, id)? {
                    continue 'walk;
                }
            }
            result.push(id);
            if limit > 0 && result.len() == limit {
                break;
            }
        }
        if order.is_descending() {
            result.reverse();
        }
        Ok(result)
    }

    /// Answers a normalized id query from the id set.
    fn filter_by_id(
        &self,
        query: &RangeQuery<DocumentId>,
        limit: usize,
        order: ScanOrder,
    ) -> Vec<DocumentId> {
        let live = self.doc_ids.read();
        if let RangeQuery::Include(ids) = query {
            let ids = ids.iter().copied().filter(|id| live.contains(id));
            return order.collect(ids, limit);
        }
        // An inverted `Between` has no envelope and matches nothing.
        let Some((lo, hi)) = id_envelope(query) else {
            return Vec::new();
        };
        let ids = live.range(lo..=hi);
        order.collect(ids.filter(|id| matches_id_query(query, *id)), limit)
    }
}

fn normalize_id_query(query: &mut RangeQuery<u64>) {
    match query {
        RangeQuery::Include(ids) => {
            ids.sort_unstable();
            ids.dedup();
        }
        RangeQuery::And(queries) | RangeQuery::Or(queries) => {
            for q in queries {
                normalize_id_query(q);
            }
        }
        RangeQuery::Not(q) => normalize_id_query(q),
        _ => {}
    }
}

fn matches_id_query(query: &RangeQuery<u64>, id: u64) -> bool {
    match query {
        RangeQuery::Eq(key) => id == *key,
        RangeQuery::Gt(key) => id > *key,
        RangeQuery::Ge(key) => id >= *key,
        RangeQuery::Lt(key) => id < *key,
        RangeQuery::Le(key) => id <= *key,
        RangeQuery::Between(lo, hi) => *lo <= id && id <= *hi,
        RangeQuery::Include(ids) => ids.binary_search(&id).is_ok(),
        RangeQuery::And(queries) => {
            !queries.is_empty() && queries.iter().all(|q| matches_id_query(q, id))
        }
        RangeQuery::Or(queries) => queries.iter().any(|q| matches_id_query(q, id)),
        RangeQuery::Not(q) => !matches_id_query(q, id),
    }
}

fn only_id_fields(filter: &Filter) -> bool {
    match filter {
        Filter::Field((name, _)) => name == Schema::ID_KEY,
        Filter::And(filters) | Filter::Or(filters) => filters.iter().all(|f| only_id_fields(f)),
        Filter::Not(filter) => only_id_fields(filter),
    }
}

fn id_filter_range(filter: &Filter) -> RangeQuery<Fv> {
    let nested = |filters: &[Box<Filter>]| {
        filters
            .iter()
            .map(|f| Box::new(id_filter_range(f)))
            .collect()
    };
    match filter {
        Filter::Field((_, query)) => query.clone(),
        Filter::And(filters) => RangeQuery::And(nested(filters)),
        Filter::Or(filters) => RangeQuery::Or(nested(filters)),
        Filter::Not(filter) => RangeQuery::Not(Box::new(id_filter_range(filter))),
    }
}

/// A conservative interval containing every possible match. The exact
/// predicate is still tested, so disjoint unions and complements stay correct.
fn id_envelope(query: &RangeQuery<u64>) -> Option<(u64, u64)> {
    match query {
        RangeQuery::Eq(key) => Some((*key, *key)),
        RangeQuery::Gt(key) => key.checked_add(1).map(|lo| (lo, u64::MAX)),
        RangeQuery::Ge(key) => Some((*key, u64::MAX)),
        RangeQuery::Lt(key) => key.checked_sub(1).map(|hi| (0, hi)),
        RangeQuery::Le(key) => Some((0, *key)),
        RangeQuery::Between(lo, hi) => (lo <= hi).then_some((*lo, *hi)),
        RangeQuery::Include(ids) => Some((*ids.first()?, *ids.last()?)),
        RangeQuery::And(queries) => {
            if queries.is_empty() {
                return None;
            }
            queries.iter().try_fold((0, u64::MAX), |(lo, hi), query| {
                let (a, b) = id_envelope(query)?;
                (lo.max(a) <= hi.min(b)).then_some((lo.max(a), hi.min(b)))
            })
        }
        RangeQuery::Or(queries) => queries
            .iter()
            .filter_map(|q| id_envelope(q))
            .reduce(|(lo, hi), (a, b)| (lo.min(a), hi.max(b))),
        RangeQuery::Not(query) => match query.as_ref() {
            RangeQuery::Not(inner) => id_envelope(inner),
            _ => Some((0, u64::MAX)),
        },
    }
}
