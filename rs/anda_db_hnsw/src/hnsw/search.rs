use super::{HnswIndex, graph::Query};
use crate::{DistanceMetric, HnswConfig, HnswError};
use half::bf16;
use std::{
    cell::RefCell,
    cmp::{Ordering, Reverse},
    collections::BinaryHeap,
    sync::atomic,
};

/// Per-query search breadth. Values must be in 1..=MAX_EF_SEARCH.
#[derive(Debug, Clone, Copy, Default)]
pub struct SearchOptions {
    pub ef_search: Option<usize>,
}

/// Something found at a distance, ordered by the distance and then by itself.
#[derive(Debug, Clone, Copy)]
pub(super) struct Ranked<T>(pub f32, pub T);

impl<T: Ord> Ord for Ranked<T> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0
            .total_cmp(&other.0)
            .then_with(|| self.1.cmp(&other.1))
    }
}

impl<T: Ord> PartialOrd for Ranked<T> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<T: Ord> PartialEq for Ranked<T> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl<T: Ord> Eq for Ranked<T> {}

/// The allocations of a beam search, reused from one to the next.
#[derive(Default)]
pub(super) struct Workspace {
    /// Number of the search that last visited each slot.
    visited: Vec<u16>,
    search: u16,
    /// Nodes whose links are still to be followed.
    open: BinaryHeap<Reverse<Ranked<u32>>>,
    closest: BinaryHeap<Ranked<u32>>,
    pub found: Vec<Ranked<u32>>,
}

impl Workspace {
    pub fn start(&mut self, slots: u32) {
        self.search = self.search.wrapping_add(1);
        if self.search == 0 {
            self.visited.fill(0);
            self.search = 1;
        }
        if self.visited.len() < slots as usize {
            self.visited.resize(slots as usize, 0);
        }
        self.open.clear();
        self.closest.clear();
        self.found.clear();
    }

    /// Returns whether this is the first visit of the search.
    #[inline]
    pub fn visit(&mut self, slot: u32) -> bool {
        std::mem::replace(&mut self.visited[slot as usize], self.search) != self.search
    }

    /// Considers a visited node, which can only be a result if it is `live`.
    #[inline]
    pub fn offer(&mut self, node: Ranked<u32>, ef: usize, live: bool) {
        let full = self.closest.len() >= ef;
        if full && self.closest.peek().is_some_and(|worst| node.0 >= worst.0) {
            return;
        }
        self.open.push(Reverse(node));
        if live {
            if full {
                self.closest.pop();
            }
            self.closest.push(node);
        }
    }

    /// The closest open node, unless it is too far away to lead anywhere.
    #[inline]
    pub fn next(&mut self, ef: usize) -> Option<u32> {
        let Reverse(node) = self.open.pop()?;
        let done =
            self.closest.len() >= ef && self.closest.peek().is_some_and(|worst| node.0 > worst.0);
        (!done).then_some(node.1)
    }

    pub fn finish(&mut self) {
        self.found.extend(self.closest.drain());
        self.found.sort_unstable();
    }
}

thread_local! {
    static WORKSPACE: RefCell<Workspace> = RefCell::default();
}

/// Keeps the `limit` closest of the ids it is given.
struct Closest {
    limit: usize,
    metric: DistanceMetric,
    heap: BinaryHeap<Ranked<u64>>,
    /// Ranks above this one were found to be too far away. It turns down most
    /// candidates of a scan with a single comparison.
    too_far: f32,
}

impl Closest {
    fn new(limit: usize, metric: DistanceMetric) -> Self {
        Self {
            limit,
            metric,
            heap: BinaryHeap::with_capacity(limit),
            too_far: f32::INFINITY,
        }
    }

    #[inline]
    fn offer(&mut self, rank: f32, id: u64) {
        if rank > self.too_far {
            return;
        }
        // Different squared distances can round to the same Euclidean distance.
        let hit = Ranked(self.metric.finish(rank), id);
        if self.heap.len() < self.limit {
            self.heap.push(hit);
        } else if let Some(mut worst) = self.heap.peek_mut() {
            if hit < *worst {
                *worst = hit;
            } else if hit.0 > worst.0 {
                self.too_far = rank;
            }
        }
    }

    fn results(self) -> Vec<(u64, f32)> {
        self.heap
            .into_sorted_vec()
            .into_iter()
            .map(|Ranked(distance, id)| (id, distance))
            .collect()
    }
}

impl HnswIndex {
    /// Finds at most `top_k` neighbors, sorted by ascending distance.
    ///
    /// `top_k` = 0 returns nothing; `top_k` > 4096 is an error, not silent
    /// truncation.
    pub fn search(&self, query: &[bf16], top_k: usize) -> Result<Vec<(u64, f32)>, HnswError> {
        if top_k == 0 {
            return Ok(Vec::new());
        }
        let query: Vec<f32> = query.iter().map(|v| v.to_f32()).collect();
        self.search_f32(&query, top_k)
    }

    /// Searches without quantizing the f32 query. See [`Self::search`] for
    /// limits.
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
        if top_k == 0 {
            return Ok(Vec::new());
        }
        let ef = options.ef_search.unwrap_or(self.config.ef_search);
        let query = self.check_query(query, top_k, ef)?;
        let state = self.state.read();
        let graph = &state.graph;
        let mut closest = Closest::new(top_k, graph.metric);
        if graph.entry.is_some() && graph.slots.len() <= self.config.graph_threshold {
            // Deletions can leave a graph in memory below the search threshold.
            for slot in graph.live_slots() {
                closest.offer(graph.rank(&query, slot), graph.node(slot).id);
            }
        } else {
            for slot in &graph.unlinked {
                closest.offer(graph.rank(&query, *slot), graph.node(*slot).id);
            }
            if let Some(entry) = graph.entry {
                WORKSPACE.with_borrow_mut(|workspace| {
                    let entry = graph.descend(&query, entry, 0);
                    graph.beam(&query, entry, 0, ef.max(top_k), workspace);
                    // The beam breaks ties by slot. Apply the id tie-break before truncating.
                    for Ranked(rank, slot) in &workspace.found {
                        closest.offer(*rank, graph.node(*slot).id);
                    }
                });
            }
        }
        drop(state);
        self.search_count.fetch_add(1, atomic::Ordering::Relaxed);
        Ok(closest.results())
    }

    /// Exactly scores a caller-bounded candidate set, such as ids selected by
    /// a metadata prefilter, without walking the graph. Missing ids are
    /// skipped. Returns at most `top_k` hits sorted by distance, then id,
    /// using the same distances as [`Self::search_f32`]. Not counted in
    /// `search_count`.
    pub fn search_f32_in_ids(
        &self,
        query: &[f32],
        top_k: usize,
        ids: &[u64],
    ) -> Result<Vec<(u64, f32)>, HnswError> {
        if top_k == 0 {
            return Ok(Vec::new());
        }
        let query = self.check_query(query, top_k, self.config.ef_search)?;
        let state = self.state.read();
        let mut closest = Closest::new(top_k.min(ids.len()), state.graph.metric);
        for id in ids {
            if let Some(slot) = state.graph.slots.get(id) {
                closest.offer(state.graph.rank(&query, *slot), *id);
            }
        }
        drop(state);
        Ok(closest.results())
    }

    fn check_query<'a>(
        &self,
        query: &'a [f32],
        top_k: usize,
        ef: usize,
    ) -> Result<Query<'a>, HnswError> {
        if top_k > HnswConfig::MAX_EF_SEARCH || !(1..=HnswConfig::MAX_EF_SEARCH).contains(&ef) {
            return Err(self.error(format!(
                "top_k and ef_search must not exceed {}, and ef_search must be positive",
                HnswConfig::MAX_EF_SEARCH
            )));
        }
        Ok(Query {
            values: query,
            scale: self.check_vector(query)?,
        })
    }
}
