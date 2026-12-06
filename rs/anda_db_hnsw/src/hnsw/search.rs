use super::*;
use crate::distance::PreparedQuery;
use std::cell::RefCell;

/// Per-query search breadth. Values must be in 1..=MAX_EF_SEARCH.
#[derive(Debug, Clone, Copy, Default)]
pub struct SearchOptions {
    pub ef_search: Option<usize>,
}

/// Reusable search allocations, exclusively borrowed by one query at a time.
/// The default APIs use one workspace per thread, with a reentrant fallback.
///
/// Dense slots use generation stamps; higher slots use a set proportional to
/// the nodes actually visited, keeping each worker's scratch space bounded.
pub struct SearchWorkspace {
    visited: Vec<u16>,
    visited_gen: u16,
    overflow: FxHashSet<u32>,
    candidates: BinaryHeap<(Reverse<OrderedFloat<f32>>, u64, u32)>,
    results: BinaryHeap<(OrderedFloat<f32>, u64, u32)>,
}

impl Default for SearchWorkspace {
    fn default() -> Self {
        Self {
            visited: Vec::new(),
            visited_gen: 1,
            overflow: FxHashSet::default(),
            candidates: BinaryHeap::new(),
            results: BinaryHeap::new(),
        }
    }
}

thread_local! {
    static WORKSPACE: RefCell<SearchWorkspace> = RefCell::new(SearchWorkspace::default());
}

fn with_workspace<R>(f: impl FnOnce(&mut SearchWorkspace) -> R) -> R {
    WORKSPACE.with(|cell| {
        if let Ok(mut workspace) = cell.try_borrow_mut() {
            let result = f(&mut workspace);
            workspace.trim();
            result
        } else {
            f(&mut SearchWorkspace::default())
        }
    })
}

const MAX_DENSE_VISITED: usize = 1 << 20;

impl SearchWorkspace {
    pub(super) fn reset(&mut self, slot_len: usize) {
        let dense_len = slot_len.min(MAX_DENSE_VISITED);
        self.visited_gen = self.visited_gen.wrapping_add(1);
        if self.visited_gen == 0 {
            self.visited.fill(0);
            self.visited_gen = 1;
        }
        if self.visited.len() < dense_len {
            self.visited.resize(dense_len, 0);
        }
        self.overflow.clear();
        self.candidates.clear();
        self.results.clear();
    }

    #[inline]
    fn mark_visited(&mut self, slot: u32) -> bool {
        let idx = slot as usize;
        if let Some(mark) = self.visited.get_mut(idx) {
            if *mark == self.visited_gen {
                return false;
            }
            *mark = self.visited_gen;
            return true;
        }
        self.overflow.insert(slot)
    }

    pub(super) fn trim(&mut self) {
        // A single unusually expensive traversal or large index must not
        // permanently retain an unbounded allocation on every worker thread.
        if self.overflow.capacity() > 131_072 {
            self.overflow = FxHashSet::default();
        }
        if self.candidates.capacity() > 131_072 {
            self.candidates = BinaryHeap::new();
        }
    }
}

impl HnswIndex {
    /// Finds at most top_k neighbors, sorted by ascending distance.
    /// top_k=0 is always a no-op; top_k>4096 is an error, not silent truncation.
    /// Search acquires a shared read lock over the dense slot table and retries
    /// missing entry points up to SEARCH_MAX_ATTEMPTS times.
    pub fn search(&self, query: &[bf16], top_k: usize) -> Result<Vec<(u64, f32)>, HnswError> {
        if top_k == 0 {
            return Ok(Vec::new());
        }
        let ef = self.validate_query(
            query.len(),
            query.iter().all(|v| v.is_finite()),
            top_k,
            SearchOptions::default(),
        )?;
        let query: Vec<f32> = query.iter().map(|v| v.to_f32()).collect();
        with_workspace(|workspace| self.search_validated(&query, top_k, ef, workspace))
    }

    /// Searches without quantizing the f32 query. See Self::search for limits.
    pub fn search_f32(&self, query: &[f32], top_k: usize) -> Result<Vec<(u64, f32)>, HnswError> {
        self.search_f32_with_options(query, top_k, SearchOptions::default())
    }

    /// Overrides the search breadth without changing persisted configuration.
    pub fn search_f32_with_options(
        &self,
        query: &[f32],
        top_k: usize,
        options: SearchOptions,
    ) -> Result<Vec<(u64, f32)>, HnswError> {
        with_workspace(|workspace| self.search_f32_with_workspace(query, top_k, options, workspace))
    }

    /// Searches using caller-owned scratch allocations.
    pub fn search_f32_with_workspace(
        &self,
        query: &[f32],
        top_k: usize,
        options: SearchOptions,
        workspace: &mut SearchWorkspace,
    ) -> Result<Vec<(u64, f32)>, HnswError> {
        if top_k == 0 {
            return Ok(Vec::new());
        }
        let ef = self.validate_query(
            query.len(),
            query.iter().all(|v| v.is_finite()),
            top_k,
            options,
        )?;
        self.search_validated(query, top_k, ef, workspace)
    }

    /// Exactly scores a caller-bounded candidate set, such as ids selected by
    /// a metadata prefilter, without walking the graph. Missing ids are
    /// skipped. Returns at most top_k hits sorted by distance, then id, using
    /// the same distances as graph search. Not counted in `search_count`.
    pub fn search_f32_in_ids(
        &self,
        query: &[f32],
        top_k: usize,
        ids: &[u64],
    ) -> Result<Vec<(u64, f32)>, HnswError> {
        if top_k == 0 {
            return Ok(Vec::new());
        }
        self.validate_query(
            query.len(),
            query.iter().all(|v| v.is_finite()),
            top_k,
            SearchOptions::default(),
        )?;
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let query = PreparedQuery::new(self.config.distance_metric, query);
        let graph = self.graph.read();
        // Keep only the top_k smallest `(distance, id)` entries in a bounded max-heap
        // instead of allocating and full-sorting all `ids.len()` items.
        #[derive(Clone, Copy)]
        struct Hit(f32, u64);
        impl PartialEq for Hit {
            fn eq(&self, other: &Self) -> bool {
                self.0.total_cmp(&other.0).is_eq() && self.1 == other.1
            }
        }
        impl Eq for Hit {}
        impl PartialOrd for Hit {
            fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
                Some(self.cmp(other))
            }
        }
        impl Ord for Hit {
            fn cmp(&self, other: &Self) -> std::cmp::Ordering {
                self.0
                    .total_cmp(&other.0)
                    .then_with(|| self.1.cmp(&other.1))
            }
        }
        let mut heap: BinaryHeap<Hit> = BinaryHeap::with_capacity(top_k.min(ids.len()) + 1);
        for &id in ids {
            if let Some(node) = graph.get_by_id(id) {
                let hit = Hit(self.search_distance(&query, node)?, id);
                if heap.len() < top_k {
                    heap.push(hit);
                } else if let Some(&worst) = heap.peek()
                    && hit < worst
                {
                    heap.pop();
                    heap.push(hit);
                }
            }
        }
        let mut results: Vec<(u64, f32)> = heap.into_iter().map(|h| (h.1, h.0)).collect();
        results.sort_unstable_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
        Ok(results)
    }

    fn search_validated(
        &self,
        query: &[f32],
        top_k: usize,
        ef: usize,
        workspace: &mut SearchWorkspace,
    ) -> Result<Vec<(u64, f32)>, HnswError> {
        let query = PreparedQuery::new(self.config.distance_metric, query);
        for attempt in 0..Self::SEARCH_MAX_ATTEMPTS {
            if self.is_empty() {
                return Ok(Vec::new());
            }
            match self.search_attempt(&query, top_k, ef, workspace) {
                Ok(results) => {
                    self.search_count.fetch_add(1, Ordering::Relaxed);
                    return Ok(results);
                }
                Err(HnswError::NotFound { .. }) if attempt + 1 < Self::SEARCH_MAX_ATTEMPTS => {}
                Err(err) => return Err(err),
            }
        }
        unreachable!("the final attempt always returns")
    }

    fn validate_query(
        &self,
        dimension: usize,
        finite: bool,
        top_k: usize,
        options: SearchOptions,
    ) -> Result<usize, HnswError> {
        if dimension != self.dimension() {
            return Err(HnswError::DimensionMismatch {
                name: self.name.clone(),
                expected: self.dimension(),
                got: dimension,
            });
        }
        let ef = options.ef_search.unwrap_or(self.config.ef_search);
        if !finite
            || top_k > HnswConfig::MAX_EF_SEARCH
            || !(1..=HnswConfig::MAX_EF_SEARCH).contains(&ef)
        {
            return Err(HnswError::Generic { name: self.name.clone(),
                source: "Query values must be finite; top_k and ef_search must not exceed 4096, and ef_search must be positive".into() });
        }
        Ok(ef.max(top_k))
    }

    fn search_attempt(
        &self,
        query: &PreparedQuery<'_>,
        top_k: usize,
        ef: usize,
        workspace: &mut SearchWorkspace,
    ) -> Result<Vec<(u64, f32)>, HnswError> {
        let graph = self.graph.read();
        if graph.is_empty() {
            return Ok(Vec::new());
        }
        let (entry_id, level) = *self.entry_point.read();
        let mut slot = graph
            .slot_of(entry_id)
            .ok_or_else(|| self.missing_node(entry_id))?;
        for layer in (1..=level).rev() {
            slot = self
                .greedy_search_locked(&graph, query, slot, entry_id, layer)?
                .0;
        }
        let mut slot_results = Vec::new();
        self.search_layer_locked(
            &graph,
            query,
            slot,
            entry_id,
            0,
            ef,
            workspace,
            &mut slot_results,
        )?;
        slot_results.truncate(top_k);
        Ok(slot_results
            .into_iter()
            .filter_map(|(s, dist)| graph.get_slot(s).map(|n| (n.id, dist)))
            .collect())
    }

    /// Allocation-free ef=1 descent reusing a single graph guard and holding
    /// the current `&GraphNode` across iterations without re-looking it up.
    pub(super) fn greedy_search_locked(
        &self,
        graph: &GraphTable,
        query: &PreparedQuery<'_>,
        entry_slot: u32,
        entry_id: u64,
        layer: u8,
    ) -> Result<SlotNeighbor, HnswError> {
        let mut current = graph
            .get_slot(entry_slot)
            .ok_or_else(|| self.missing_node(entry_id))?;
        let mut best_slot = entry_slot;
        let mut best_dist = self.search_distance(query, current)?;
        loop {
            let previous = best_slot;
            if let Some(neighbors) = current.neighbors.get(layer as usize) {
                for &neighbor_slot in neighbors {
                    if let Some(candidate) = graph.get_slot(neighbor_slot)
                        && candidate.layer >= layer
                    {
                        let distance = self.search_distance(query, candidate)?;
                        if distance < best_dist {
                            best_slot = neighbor_slot;
                            best_dist = distance;
                            current = candidate;
                        }
                    }
                }
            }
            if best_slot == previous {
                return Ok((best_slot, best_dist));
            }
        }
    }

    /// Beam search within one layer over dense `u32` slots; output is sorted by
    /// ascending distance.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn search_layer_locked(
        &self,
        graph: &GraphTable,
        query: &PreparedQuery<'_>,
        entry_slot: u32,
        entry_id: u64,
        layer: u8,
        ef: usize,
        workspace: &mut SearchWorkspace,
        output: &mut Vec<SlotNeighbor>,
    ) -> Result<(), HnswError> {
        output.clear();
        if ef <= 1 {
            output.push(self.greedy_search_locked(graph, query, entry_slot, entry_id, layer)?);
            return Ok(());
        }
        workspace.reset(graph.slot_len());
        let node = graph
            .get_slot(entry_slot)
            .ok_or_else(|| self.missing_node(entry_id))?;
        let distance = self.search_distance(query, node)?;
        workspace.mark_visited(entry_slot);
        workspace
            .candidates
            .push((Reverse(OrderedFloat(distance)), node.id, entry_slot));
        workspace
            .results
            .push((OrderedFloat(distance), node.id, entry_slot));

        while let Some((Reverse(OrderedFloat(distance)), _, slot)) = workspace.candidates.pop() {
            if workspace.results.len() >= ef
                && workspace.results.peek().is_some_and(|r| distance > r.0.0)
            {
                break;
            }
            if let Some(node) = graph.get_slot(slot)
                && let Some(neighbors) = node.neighbors.get(layer as usize)
            {
                for &neighbor_slot in neighbors {
                    if workspace.mark_visited(neighbor_slot)
                        && let Some(candidate) = graph.get_slot(neighbor_slot)
                        && candidate.layer >= layer
                    {
                        let distance = self.search_distance(query, candidate)?;
                        if workspace.results.len() < ef
                            || workspace.results.peek().is_some_and(|r| distance < r.0.0)
                        {
                            workspace.candidates.push((
                                Reverse(OrderedFloat(distance)),
                                candidate.id,
                                neighbor_slot,
                            ));
                            workspace.results.push((
                                OrderedFloat(distance),
                                candidate.id,
                                neighbor_slot,
                            ));
                            if workspace.results.len() > ef {
                                workspace.results.pop();
                            }
                        }
                    }
                }
            }
        }
        output.reserve(workspace.results.len());
        while let Some((distance, _, slot)) = workspace.results.pop() {
            output.push((slot, distance.0));
        }
        output.reverse();
        Ok(())
    }

    fn search_distance(
        &self,
        query: &PreparedQuery<'_>,
        node: &GraphNode,
    ) -> Result<f32, HnswError> {
        query
            .compute(&node.vector, node.norm)
            .map_err(|err| HnswError::Generic {
                name: self.name.clone(),
                source: err.into(),
            })
    }

    fn missing_node(&self, id: u64) -> HnswError {
        HnswError::NotFound {
            name: self.name.clone(),
            id,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn large_graph_visits_reuse_dense_marks_and_reset_sparse_marks() {
        let mut workspace = SearchWorkspace::default();
        let high = MAX_DENSE_VISITED as u32 + 17;
        for _ in 0..2 {
            workspace.reset(high as usize + 1);
            for slot in [0, high] {
                assert!(workspace.mark_visited(slot));
                assert!(!workspace.mark_visited(slot));
            }
            workspace.trim();
            assert_eq!(workspace.visited.len(), MAX_DENSE_VISITED);
        }
    }
}
