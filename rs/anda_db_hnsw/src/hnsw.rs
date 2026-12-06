//! # Anda-DB HNSW Vector Search Library
//!
//! Approximate nearest-neighbor (ANN) search over high-dimensional vectors based
//! on the Hierarchical Navigable Small World graph (Malkov & Yashunin, 2018).
//!
//! The [`HnswIndex`] type is the user-facing entry point. It owns:
//!
//! * a concurrent id → [`HnswNode`] map (for reads and in-place updates),
//! * a compact [`croaring::Treemap`] of live ids (fast cardinality / iteration),
//! * a dirty-node set and a saved-version watermark for incremental persistence.
//!
//! Vector elements use two-byte [`bf16`] storage. Distances use f32 kernels
//! with wider fallbacks at numeric boundaries; recall is measured separately.
//!
//! See the crate-level [`DistanceMetric`] and [`LayerGen`] for the math used in
//! the graph construction and query layers.

use croaring::{Portable, Treemap};
use half::bf16;
use ordered_float::OrderedFloat;
use parking_lot::{Mutex, RwLock};
use rustc_hash::{FxHashMap, FxHashSet};
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet, BinaryHeap, hash_map::Entry},
    future::Future,
    io::{Read, Write},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

mod persistence;
pub use persistence::{FlushOptions, FlushOutcome};
mod search;
pub use search::{SearchOptions, SearchWorkspace};

use crate::node::{GraphNode, PersistedNode};
pub use half;
use rand::SeedableRng;

use crate::{
    DistanceMetric, HnswConfig, HnswNode, LayerGen, SelectNeighborsStrategy,
    error::{BoxError, HnswError},
};

/// Concurrent, persistable HNSW index for approximate nearest-neighbor search.
///
/// Structural writes are serialized internally; queries may overlap with them.
/// Search briefly reads the entry-point RwLock and is not a transactional snapshot.
/// The caller must serialize all flush/store/purge calls. Bootstrap loaders require
/// exclusive ownership and publish a replacement graph only after validation.
///
/// Persistence separates metadata, an IDs bitmap, and generation-marked node blobs.
/// Generation markers detect partial progress; bootstrap recovers mixed images.
/// See [`Self::flush_with_options`] for callback, byte-budget and commit semantics.
pub struct HnswIndex {
    /// Human-readable name of the index; propagated into error variants.
    name: String,

    /// Frozen copy of the configuration used to build the graph.
    config: HnswConfig,

    /// Layer generator that assigns a layer to each new node.
    layer_gen: LayerGen,

    /// Serializes structural graph mutations and owns writer-only state.
    ///
    /// Search does not acquire this mutex, but insert/remove both clone
    /// and rewrite adjacency lists. Without this mutex, concurrent writers can
    /// overwrite each other's neighbor-list updates.
    structural_lock: Mutex<WriterState>,

    /// Dense slot-indexed graph table mapping external `u64` IDs to `u32` slots
    /// and storing immutable `Arc<GraphNode>` entries for cache-friendly,
    /// hash-free neighbor hops during search.
    graph: RwLock<GraphTable>,

    pending_ids: Option<Treemap>,
    full_saved_version: AtomicU64,

    /// Repairs performed at the last bootstrap.
    recovery: RecoveryReport,

    /// Current entry point for top-down search: `(node_id, layer)`.
    entry_point: RwLock<(u64, u8)>,

    /// Metadata (name, config, live stats) — cloned by [`Self::metadata`] /
    /// [`Self::stats`] for read-only snapshots.
    metadata: RwLock<HnswMetadata>,

    /// Ids that have been mutated since the last successful flush. Consumed
    /// by [`Self::store_dirty_nodes`].
    dirty_nodes: RwLock<BTreeSet<u64>>,

    /// Ids removed since the last successful purge. Consumed by
    /// [`Self::purge_removed_nodes`] so the caller can delete the
    /// corresponding persisted node blobs; without this, removed node files
    /// would accumulate forever. Also persisted alongside the metadata so a
    /// crash between a flush and the next purge re-queues the pending
    /// deletions on reload.
    removed_nodes: RwLock<BTreeMap<u64, Tombstone>>,

    /// Roaring-bitmap index of live node ids. Staged loader IDs are separate.
    ids: RwLock<Treemap>,

    /// Total number of queries served (exposed via `stats()`).
    search_count: AtomicU64,

    /// Highest metadata version already flushed to disk. Used to short-circuit
    /// no-op calls to [`Self::store_metadata`] and to make flushes idempotent
    /// when persistence calls are serialized by the caller.
    last_saved_version: AtomicU64,
}

/// Index metadata.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HnswMetadata {
    /// Index name
    pub name: String,

    /// Index configuration.
    pub config: HnswConfig,

    /// Index statistics.
    pub stats: HnswStats,
}

/// Runtime statistics exported alongside the metadata.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct HnswStats {
    /// Timestamp (unix ms) of the most recent `insert`.
    pub last_inserted: u64,

    /// Timestamp (unix ms) of the most recent `remove`.
    pub last_deleted: u64,

    /// Timestamp (unix ms) of the most recent successful metadata flush.
    pub last_saved: u64,

    /// Monotonic index version. Incremented on every structural change
    /// (insert or delete).
    pub version: u64,

    /// Current number of live nodes.
    pub num_elements: u64,

    /// Total search queries served since process start / load.
    pub search_count: u64,

    /// Total successful inserts since process start / load.
    pub insert_count: u64,

    /// Total successful deletes since process start / load.
    pub delete_count: u64,

    /// Highest layer currently present in the graph.
    pub max_layer: u8,
}

/// Serializable HNSW index structure (owned version).
#[derive(Clone, PartialEq, Serialize, Deserialize)]
struct HnswIndexOwned {
    pub entry_point: (u64, u8),
    pub metadata: HnswMetadata,
    /// Tombstones of removed nodes whose persisted blobs have not been purged
    /// yet. Persisted with the metadata so a crash between a flush and the
    /// next [`HnswIndex::purge_removed_nodes`] re-queues the deletions on
    /// reload instead of leaking the blobs forever. Missing in metadata
    /// written by older versions, hence the default.
    #[serde(default)]
    pub removed_nodes: Vec<u64>,
}

/// Serializable HNSW index structure (reference version).
#[derive(Clone, Serialize)]
struct HnswIndexRef<'a> {
    entry_point: (u64, u8),
    metadata: &'a HnswMetadata,
    removed_nodes: Vec<u64>,
}

pub(super) type SlotNeighbor = (u32, f32);
type PairDistanceCache = FxHashMap<(u32, u32), f32>;
type NeighborUpdates = FxHashMap<u32, SmallVec<[(u8, u32); 8]>>;

/// Dense slot table giving O(1) slice-indexed graph traversal and exact
/// ABA-free reader snapshots under `RwLock`.
#[derive(Default)]
pub(super) struct GraphTable {
    slots: Vec<Option<Arc<GraphNode>>>,
    id_to_slot: FxHashMap<u64, u32>,
    free_slots: Vec<u32>,
}

impl GraphTable {
    #[inline]
    pub(super) fn len(&self) -> usize {
        self.id_to_slot.len()
    }

    #[inline]
    pub(super) fn is_empty(&self) -> bool {
        self.id_to_slot.is_empty()
    }

    #[inline]
    pub(super) fn slot_len(&self) -> usize {
        self.slots.len()
    }

    #[inline]
    pub(super) fn contains_id(&self, id: u64) -> bool {
        self.id_to_slot.contains_key(&id)
    }

    #[inline]
    pub(super) fn slot_of(&self, id: u64) -> Option<u32> {
        self.id_to_slot.get(&id).copied()
    }

    #[inline]
    pub(super) fn get_slot(&self, slot: u32) -> Option<&Arc<GraphNode>> {
        self.slots.get(slot as usize)?.as_ref()
    }

    #[inline]
    pub(super) fn get_by_id(&self, id: u64) -> Option<&Arc<GraphNode>> {
        let slot = self.slot_of(id)?;
        self.get_slot(slot)
    }

    pub(super) fn alloc_slot(&mut self, index_name: &str) -> Result<u32, HnswError> {
        if let Some(slot) = self.free_slots.pop() {
            return Ok(slot);
        }
        let slot = u32::try_from(self.slots.len()).map_err(|_| HnswError::Generic {
            name: index_name.to_string(),
            source: "HNSW index exceeds maximum supported capacity of 2^32 nodes".into(),
        })?;
        self.slots.push(None);
        Ok(slot)
    }

    pub(super) fn set_node(&mut self, node: Arc<GraphNode>) {
        let idx = node.slot as usize;
        if idx >= self.slots.len() {
            self.slots.resize(idx + 1, None);
        }
        self.id_to_slot.insert(node.id, node.slot);
        self.slots[idx] = Some(node);
    }

    pub(super) fn remove_id(&mut self, id: u64) -> Option<Arc<GraphNode>> {
        let slot = self.id_to_slot.remove(&id)?;
        self.slots.get_mut(slot as usize)?.take()
    }

    pub(super) fn recycle_slot(&mut self, slot: u32) {
        self.free_slots.push(slot);
    }

    pub(super) fn iter_nodes(&self) -> impl Iterator<Item = &Arc<GraphNode>> {
        self.slots.iter().filter_map(Option::as_ref)
    }
}

/// Compact exact incoming edge tracker indexed by dense `u32` target slot.
/// Layer 0 (95%+ of nodes) is kept in a flat `Vec<Vec<u32>>` without hash-map
/// or `FxHashSet` overhead; upper layers use a sparse map.
#[derive(Default)]
struct IncomingEdges {
    layer0: Vec<Vec<u32>>,
    upper: FxHashMap<(u32, u8), Vec<u32>>,
}

impl IncomingEdges {
    fn clear(&mut self) {
        self.layer0.clear();
        self.upper.clear();
    }

    fn insert(&mut self, target: u32, layer: u8, source: u32) {
        let list = if layer == 0 {
            let idx = target as usize;
            if idx >= self.layer0.len() {
                self.layer0.resize_with(idx + 1, Vec::new);
            }
            &mut self.layer0[idx]
        } else {
            self.upper.entry((target, layer)).or_default()
        };
        if !list.contains(&source) {
            list.push(source);
        }
    }

    fn remove(&mut self, target: u32, layer: u8, source: u32) {
        if layer == 0 {
            if let Some(list) = self.layer0.get_mut(target as usize)
                && let Some(pos) = list.iter().position(|&s| s == source)
            {
                list.swap_remove(pos);
                if list.capacity() > 64 && list.len().saturating_mul(4) < list.capacity() {
                    list.shrink_to(list.len().saturating_mul(2).max(16));
                }
            }
        } else if let Some(list) = self.upper.get_mut(&(target, layer))
            && let Some(pos) = list.iter().position(|&s| s == source)
        {
            list.swap_remove(pos);
            if list.is_empty() {
                self.upper.remove(&(target, layer));
            }
        }
    }

    fn take_sources(&mut self, target: u32, max_layer: u8, out: &mut FxHashSet<u32>) {
        if let Some(list) = self.layer0.get_mut(target as usize) {
            out.extend(std::mem::take(list));
        }
        for layer in 1..=max_layer {
            if let Some(list) = self.upper.remove(&(target, layer)) {
                out.extend(list);
            }
        }
    }
}

#[derive(Default)]
struct NeighborScratch {
    seen: FxHashSet<u32>,
    selected: Vec<SlotNeighbor>,
    discarded: Vec<SlotNeighbor>,
}

/// Shared by serialized writers, so batch construction retains its allocations
/// without one scratch set per index per worker thread.
#[derive(Default)]
struct ConstructionWorkspace {
    search: SearchWorkspace,
    vector: Vec<f32>,
    candidates: Vec<SlotNeighbor>,
    distances: PairDistanceCache,
    selection: NeighborScratch,
    updates: NeighborUpdates,
}

/// State that only structural writers (or exclusive bootstrap) may touch.
#[derive(Default)]
struct WriterState {
    incoming: IncomingEdges,
    /// Optional deterministic construction stream. Not part of the wire configuration.
    layer_rng: Option<rand::rngs::StdRng>,
    scratch: ConstructionWorkspace,
}

impl ConstructionWorkspace {
    fn reset(&mut self) {
        self.vector.clear();
        self.candidates.clear();
        self.distances.clear();
        self.updates.clear();
    }

    fn trim(&mut self) {
        self.search.trim();
        if self.distances.capacity() > 131_072 {
            self.distances = PairDistanceCache::default();
        }
    }
}

impl HnswIndex {
    /// Maximum number of in-flight node loads used by [`Self::load_nodes`].
    pub const LOAD_NODES_CONCURRENCY: usize = 32;

    /// Maximum number of attempts a search makes when nodes on its path are
    /// being removed concurrently (each retry re-reads the repaired entry
    /// point).
    pub const SEARCH_MAX_ATTEMPTS: usize = 3;

    /// Pending removed-node tombstone count at which [`Self::remove`] starts
    /// warning (once per further multiple) that
    /// [`Self::purge_removed_nodes`] should be called.
    pub const REMOVED_NODES_WARN_THRESHOLD: usize = 10_000;

    /// Creates a new HNSW index.
    ///
    /// # Arguments
    ///
    /// * `name` - Name of the index
    /// * `config` - Optional HNSW configuration parameters
    ///
    /// # Returns
    ///
    /// * `HnswIndex` - New HNSW index instance
    pub fn new(name: String, config: Option<HnswConfig>) -> Self {
        let config = config.unwrap_or_default().normalized();
        Self::new_with_config(name, config)
    }

    /// Creates a new HNSW index after strictly validating the configuration.
    pub fn try_new(name: String, config: Option<HnswConfig>) -> Result<Self, HnswError> {
        let config = config.unwrap_or_default();
        config.validate(&name)?;
        Ok(Self::new_with_config(name, config))
    }

    fn new_with_config(name: String, config: HnswConfig) -> Self {
        let layer_gen = config.layer_gen();
        let stats = HnswStats {
            version: 1,
            ..Default::default()
        };
        Self {
            name: name.clone(),
            config: config.clone(),
            layer_gen,
            structural_lock: Mutex::new(WriterState::default()),
            graph: RwLock::new(GraphTable::default()),
            pending_ids: None,
            full_saved_version: AtomicU64::new(0),
            recovery: RecoveryReport::default(),
            entry_point: RwLock::new((0, 0)),
            metadata: RwLock::new(HnswMetadata {
                name,
                config,
                stats,
            }),
            dirty_nodes: RwLock::new(BTreeSet::new()),
            removed_nodes: RwLock::new(BTreeMap::new()),
            ids: RwLock::new(Treemap::new()),
            search_count: AtomicU64::new(0),
            last_saved_version: AtomicU64::new(0),
        }
    }

    /// Returns the number of vectors in the index.
    ///
    /// # Returns
    ///
    /// * `usize` - Number of vectors
    pub fn len(&self) -> usize {
        self.graph.read().len()
    }

    /// Checks if the index is empty
    ///
    /// # Returns
    ///
    /// * `bool` - True if the index contains no vectors
    pub fn is_empty(&self) -> bool {
        self.graph.read().is_empty()
    }

    /// Returns the index name
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the dimensionality of vectors in the index
    ///
    /// # Returns
    ///
    /// * `usize` - Vector dimension
    pub fn dimension(&self) -> usize {
        self.config.dimension
    }

    /// Returns the index metadata
    pub fn metadata(&self) -> HnswMetadata {
        let mut metadata = { self.metadata.read().clone() };
        self.refresh_live_stats(&mut metadata.stats);
        metadata
    }

    /// Gets current statistics about the index
    ///
    /// # Returns
    ///
    /// * `IndexStats` - Current statistics
    pub fn stats(&self) -> HnswStats {
        let mut stats = { self.metadata.read().stats.clone() };
        self.refresh_live_stats(&mut stats);
        stats
    }

    /// Overlays the live atomic/runtime counters onto a snapshot of the
    /// persisted statistics so callers always observe up-to-date values.
    fn refresh_live_stats(&self, stats: &mut HnswStats) {
        stats.num_elements = self.graph.read().len() as u64;
        stats.search_count = self.search_count.load(Ordering::Relaxed);
    }

    /// Gets all node IDs in the index.
    pub fn node_ids(&self) -> Vec<u64> {
        self.ids.read().iter().collect()
    }

    pub(super) fn resolve_wire_neighbors<'a>(
        &self,
        node: &GraphNode,
        mut lookup: impl FnMut(u32) -> Option<&'a GraphNode>,
    ) -> Result<Vec<Vec<(u64, bf16)>>, HnswError> {
        let mut wire = Vec::with_capacity(node.neighbors.len());
        for edges in &node.neighbors {
            let mut layer = Vec::with_capacity(edges.len());
            for &target_slot in edges {
                if let Some(target) = lookup(target_slot) {
                    let dist = self.config.distance_metric.stored_with_norms(
                        &node.vector,
                        node.norm,
                        &target.vector,
                        target.norm,
                    )?;
                    layer.push((target.id, bf16::from_f32(dist)));
                }
            }
            layer.sort_unstable_by_key(|edge| edge.0);
            wire.push(layer);
        }
        Ok(wire)
    }

    /// Gets a node by ID and applies a function to it.
    pub fn get_node_with<R, F>(&self, id: u64, f: F) -> Result<R, HnswError>
    where
        F: FnOnce(&HnswNode) -> R,
    {
        let graph = self.graph.read();
        let node = graph.get_by_id(id).ok_or_else(|| HnswError::NotFound {
            name: self.name.clone(),
            id,
        })?;
        let wire =
            self.resolve_wire_neighbors(node, |slot| graph.get_slot(slot).map(Arc::as_ref))?;
        let public = node.to_public(wire);
        drop(graph);
        Ok(f(&public))
    }

    /// Borrows a node's stored vector and applies `f` without materializing a
    /// public node or cloning its vector and neighbor layers.
    pub fn get_vector_with<R, F>(&self, id: u64, f: F) -> Result<R, HnswError>
    where
        F: FnOnce(&[bf16]) -> R,
    {
        let vector = self
            .graph
            .read()
            .get_by_id(id)
            .map(|node| Arc::clone(&node.vector))
            .ok_or_else(|| HnswError::NotFound {
                name: self.name.clone(),
                id,
            })?;
        Ok(f(&vector))
    }

    /// Inserts a vector.
    ///
    /// Complexity: O(log N) expected; the exact cost is dominated by
    /// `ef_construction` distance computations at each visited layer.
    ///
    /// Implementation outline:
    /// 1. Randomly draw the node's layer from the exponential distribution.
    /// 2. Descend from the top layer, using beam-1 search to pick a good
    ///    entry point for the target layer.
    /// 3. For every layer `≤` the node's layer, run layer-local ANN search
    ///    (beam width = `ef_construction`) and pick the best neighbors via
    ///    the configured [`SelectNeighborsStrategy`].
    /// 4. Publish the new node, queue reverse-edge updates on the selected
    ///    neighbors, then apply those updates in place — pruning any node
    ///    whose connection list exceeded `1.2 * max_connections`.
    ///
    /// # Errors
    /// * [`HnswError::DimensionMismatch`] if `vector.len() != config.dimension`.
    /// * [`HnswError::Generic`] for non-finite values or excessive vector magnitude.
    /// * [`HnswError::AlreadyExists`] if `id` is already present.
    pub fn insert(&self, id: u64, vector: Vec<bf16>, now_ms: u64) -> Result<(), HnswError> {
        if vector.len() != self.config.dimension {
            return Err(HnswError::DimensionMismatch {
                name: self.name.clone(),
                expected: self.config.dimension,
                got: vector.len(),
            });
        }

        self.config
            .distance_metric
            .validate_stored(&vector, &self.name)?;

        let mut writer = self.structural_lock.lock();
        writer.scratch.reset();
        let result = self.insert_locked(id, vector, now_ms, &mut writer);
        writer.scratch.trim();
        result
    }

    /// Called only while holding the structural lock.
    fn insert_locked(
        &self,
        id: u64,
        vector: Vec<bf16>,
        now_ms: u64,
        writer: &mut WriterState,
    ) -> Result<(), HnswError> {
        let (first, mut entry_point, entry_slot) = {
            let graph = self.graph.read();
            if graph.contains_id(id) {
                return Err(HnswError::AlreadyExists {
                    name: self.name.clone(),
                    id,
                });
            }
            let ep = *self.entry_point.read();
            (graph.is_empty(), ep, graph.slot_of(ep.0))
        };
        // Self-heal a stale entry point (e.g. left behind by interrupted
        // bootstrap or external state corruption).
        let entry_slot = if !first && entry_slot.is_none() {
            self.repair_entry_point();
            entry_point = *self.entry_point.read();
            self.graph.read().slot_of(entry_point.0)
        } else {
            entry_slot
        };

        // Randomly determine the node's layer
        let layer = match writer.layer_rng.as_mut() {
            Some(rng) => self.layer_gen.generate_with(entry_point.1, rng),
            None => self.layer_gen.generate(entry_point.1),
        };
        let mut node_neighbors: Vec<Vec<u32>> = (0..=layer)
            .map(|layer| Vec::with_capacity(self.config.layer_limit(layer) + 1))
            .collect();

        // Reserve a dense slot for the new node only after duplicate check.
        let new_slot = self.graph.write().alloc_slot(&self.name)?;

        if !first && let Some(ep_slot) = entry_slot {
            let graph = self.graph.read();
            if let Err(err) = self.link_new_node(
                &graph,
                new_slot,
                &vector,
                layer,
                (ep_slot, entry_point.0, entry_point.1),
                &mut writer.scratch,
                &mut node_neighbors,
            ) {
                drop(graph);
                self.graph.write().recycle_slot(new_slot);
                return Err(err);
            }
        }

        // --- Phase 2: publish the new node ---
        let WriterState {
            incoming, scratch, ..
        } = writer;
        let new_node = GraphNode::new(id, new_slot, layer, vector, node_neighbors);
        {
            let mut graph = self.graph.write();
            self.put_node_locked(&mut graph, incoming, new_node);
            // Update entry_point while holding `graph.write()` so concurrent
            // readers never observe a non-empty graph with a stale `(0, 0)`
            // or deleted entry point. Lock order is always `graph -> entry_point`.
            let mut ep = self.entry_point.write();
            if first || layer > ep.1 || !graph.contains_id(ep.0) {
                *ep = (id, layer);
            }
        }
        self.ids.write().add(id);
        // A re-inserted id must not have its (new) blob purged by a pending
        // tombstone from an earlier remove().
        self.removed_nodes.write().remove(&id);

        let mut local_dirty_nodes = BTreeSet::new();
        local_dirty_nodes.insert(id);

        self.update_metadata(|m| {
            m.stats.version += 1; // Increment index version
            m.stats.last_inserted = now_ms;
            if first || layer > m.stats.max_layer {
                m.stats.max_layer = layer;
            }
            m.stats.insert_count += 1;
        });

        // --- Phase 3: apply reverse edges + in-place pruning under shared read,
        // then publish the updated Arc<GraphNode> pointers in one brief write lock. ---
        let ConstructionWorkspace {
            candidates,
            distances,
            selection,
            updates,
            ..
        } = scratch;
        let mut updated_nodes: Vec<GraphNode> = Vec::with_capacity(updates.len());
        {
            let graph = self.graph.read();
            for (neighbor_slot, layer_updates) in updates.drain() {
                let Some(neighbor) = graph.get_slot(neighbor_slot) else {
                    continue;
                };
                let mut neighbor_node = (**neighbor).clone();

                for (update_layer, target_slot) in layer_updates {
                    let Some(n_layer_list) = neighbor_node.neighbors.get_mut(update_layer as usize)
                    else {
                        continue;
                    };

                    let max_conns = self.config.layer_capacity(update_layer);
                    let should_truncate = self.config.layer_limit(update_layer);
                    if !n_layer_list.contains(&target_slot) {
                        n_layer_list.push(target_slot);
                    }
                    if n_layer_list.len() > should_truncate {
                        candidates.clear();
                        for &cslot in n_layer_list.iter() {
                            if let Some(target) = graph.get_slot(cslot)
                                && let Ok(distance) =
                                    self.node_distance(neighbor, target, distances)
                            {
                                candidates.push((cslot, distance));
                            }
                        }
                        if self
                            .select_neighbors_in_place(
                                &graph,
                                candidates,
                                max_conns,
                                self.config.select_neighbors_strategy,
                                distances,
                                selection,
                                false,
                            )
                            .is_ok()
                        {
                            n_layer_list.clear();
                            n_layer_list.extend(candidates.drain(..).map(|(s, _)| s));
                        }
                    }
                }

                neighbor_node.version += 1;
                local_dirty_nodes.insert(neighbor_node.id);
                updated_nodes.push(neighbor_node);
            }
        }
        if !updated_nodes.is_empty() {
            let mut graph = self.graph.write();
            for neighbor_node in updated_nodes {
                self.put_node_locked(&mut graph, incoming, neighbor_node);
            }
        }

        // --- Phase 4: commit the dirty set ---
        self.dirty_nodes.write().extend(local_dirty_nodes);

        Ok(())
    }

    /// Phase 1 of insert: descends from `entry`, selects the new node's
    /// forward edges into `node_neighbors` and queues the matching reverse
    /// edges in `scratch.updates`. Does not mutate the graph.
    #[allow(clippy::too_many_arguments)]
    fn link_new_node(
        &self,
        graph: &GraphTable,
        new_slot: u32,
        vector: &[bf16],
        layer: u8,
        (mut entry_slot, entry_id, current_max_layer): (u32, u64, u8),
        scratch: &mut ConstructionWorkspace,
        node_neighbors: &mut [Vec<u32>],
    ) -> Result<(), HnswError> {
        let ConstructionWorkspace {
            search,
            vector: vector_f32,
            candidates,
            distances,
            selection,
            updates,
        } = scratch;
        vector_f32.extend(vector.iter().map(|v| v.to_f32()));
        let query = crate::distance::PreparedQuery::new(self.config.distance_metric, vector_f32);
        let mut entry_dist = f32::MAX;
        for current_layer in (layer + 1..=current_max_layer).rev() {
            (entry_slot, entry_dist) =
                self.greedy_search_locked(graph, &query, entry_slot, entry_id, current_layer)?;
        }

        for current_layer in (0..=layer.min(current_max_layer)).rev() {
            self.search_layer_locked(
                graph,
                &query,
                entry_slot,
                entry_id,
                current_layer,
                self.config.ef_construction,
                search,
                candidates,
            )?;
            self.select_neighbors_in_place(
                graph,
                candidates,
                self.config.layer_capacity(current_layer),
                self.config.select_neighbors_strategy,
                distances,
                selection,
                true,
            )?;

            if let Some(&(closest, dist)) = candidates.first()
                && dist < entry_dist
            {
                entry_slot = closest;
                entry_dist = dist;
            }

            for (neighbor_slot, _) in candidates.drain(..) {
                node_neighbors[current_layer as usize].push(neighbor_slot);
                updates
                    .entry(neighbor_slot)
                    .or_default()
                    .push((current_layer, new_slot));
            }
        }
        Ok(())
    }

    /// Inserts a vector with f32 values into the index
    ///
    /// Automatically converts f32 values to bf16 for storage efficiency
    ///
    /// # Arguments
    ///
    /// * `id` - Unique identifier for the vector
    /// * `vector` - Vector data as f32 values
    /// * `now_ms` - Current timestamp in milliseconds
    ///
    /// # Returns
    ///
    /// * `Result<(), HnswError>` - Ok(()) if successful, or an error.
    pub fn insert_f32(&self, id: u64, vector: Vec<f32>, now_ms: u64) -> Result<(), HnswError> {
        if vector.len() != self.config.dimension {
            return Err(HnswError::DimensionMismatch {
                name: self.name.clone(),
                expected: self.config.dimension,
                got: vector.len(),
            });
        }
        self.insert(id, vector.into_iter().map(bf16::from_f32).collect(), now_ms)
    }

    /// Removes a node and prunes the reverse edges that point to it,
    /// optionally re-linking its former neighbors to each other.
    ///
    /// This method only mutates the in-memory graph. The id is recorded as a
    /// tombstone; call [`Self::purge_removed_nodes`] after flushing so the
    /// persistence layer deletes the corresponding on-disk node blob,
    /// otherwise removed node files accumulate forever.
    ///
    /// Exact reverse references include asymmetric edges created by pruning,
    /// so a removed ID can safely be reused for a different vector. The work is
    /// proportional to its incoming references and affected adjacency lists.
    /// Only deleting the entry point needs an O(N) replacement scan.
    ///
    /// With `reconnect_on_delete`, affected neighbors also consider the deleted
    /// node's peers. This can improve recall under churn, at the cost of extra
    /// distance work under the structural lock; it does not guarantee graph
    /// connectivity for arbitrary data and deletion sequences.
    ///
    /// # Returns
    /// * `true` if a node with `id` existed and was removed.
    /// * `false` otherwise.
    pub fn remove(&self, id: u64, now_ms: u64) -> bool {
        let mut writer = self.structural_lock.lock();
        let WriterState {
            incoming, scratch, ..
        } = &mut *writer;
        scratch.reset();
        let (node, entry_was_removed, replacement_entry) = {
            let mut graph = self.graph.write();
            let Some(node) = graph.remove_id(id) else {
                return false;
            };
            let entry_was_removed = self.entry_point.read().0 == id;
            let replacement = if entry_was_removed {
                let next = graph
                    .iter_nodes()
                    .max_by_key(|n| (n.layer, Reverse(n.id)))
                    .map(|n| (n.id, n.layer));
                *self.entry_point.write() = next.unwrap_or((0, 0));
                next
            } else {
                None
            };
            (node, entry_was_removed, replacement)
        };
        let removed_slot = node.slot;

        self.ids.write().remove(id);
        self.dirty_nodes.write().remove(&id);
        let pending_tombstones = {
            let mut removed_nodes = self.removed_nodes.write();
            removed_nodes.insert(id, Tombstone::new(false));
            removed_nodes.len()
        };
        if pending_tombstones >= Self::REMOVED_NODES_WARN_THRESHOLD
            && pending_tombstones.is_multiple_of(Self::REMOVED_NODES_WARN_THRESHOLD)
        {
            log::warn!(
                action = "remove",
                index = self.name.as_str(),
                pending_tombstones = pending_tombstones;
                "HnswIndex '{}': {} removed-node tombstones are pending purge; \
                 call purge_removed_nodes (then flush) to delete the persisted \
                 blobs and stop the tombstone set from growing unboundedly",
                self.name,
                pending_tombstones,
            );
        }
        let recalculated_max_layer = if entry_was_removed {
            Some(replacement_entry.map_or(0, |(_, layer)| layer))
        } else {
            None
        };
        self.update_metadata(|m| {
            m.stats.version += 1;
            m.stats.last_deleted = now_ms;
            m.stats.delete_count += 1;
            if let Some(max_layer) = recalculated_max_layer {
                m.stats.max_layer = max_layer;
            }
        });

        // Track incoming references independently of outgoing edges.
        let mut neighbor_slots = FxHashSet::default();
        incoming.take_sources(removed_slot, node.layer, &mut neighbor_slots);
        for layer in 0..=node.layer {
            for &target_slot in &node.neighbors[layer as usize] {
                incoming.remove(target_slot, layer, removed_slot);
            }
        }

        // Compute pruned/re-linked adjacency lists under shared read lock.
        let ConstructionWorkspace {
            distances: pair_distance_cache,
            selection,
            candidates,
            ..
        } = &mut *scratch;
        let mut dirty_nodes = BTreeSet::new();
        let mut updated_nodes: Vec<GraphNode> = Vec::with_capacity(neighbor_slots.len());
        {
            let graph = self.graph.read();
            for &neighbor_slot in &neighbor_slots {
                if let Some(n) = graph.get_slot(neighbor_slot) {
                    let mut updated = false;
                    let mut o = (**n).clone();
                    for layer in 0..=(n.layer as usize) {
                        let edges = &mut o.neighbors[layer];
                        let before = edges.len();
                        edges.retain(|&target| target != removed_slot);
                        if edges.len() == before {
                            continue;
                        }
                        updated = true;

                        if !self.config.reconnect_on_delete {
                            continue;
                        }

                        let Some(peers) = node.neighbors.get(layer) else {
                            continue;
                        };
                        let current_list = &o.neighbors[layer];
                        selection.seen.clear();
                        selection.seen.extend(current_list.iter().copied());
                        candidates.clear();
                        for &cslot in current_list {
                            if let Some(target) = graph.get_slot(cslot)
                                && let Ok(distance) =
                                    self.node_distance(n, target, pair_distance_cache)
                            {
                                candidates.push((cslot, distance));
                            }
                        }
                        let existing_len = candidates.len();
                        for &peer_slot in peers {
                            if peer_slot == neighbor_slot
                                || peer_slot == removed_slot
                                || !selection.seen.insert(peer_slot)
                            {
                                continue;
                            }
                            let Some(peer_node) = graph.get_slot(peer_slot) else {
                                continue;
                            };
                            if (peer_node.layer as usize) < layer {
                                continue;
                            }
                            let Ok(dist) = self.node_distance(n, peer_node, pair_distance_cache)
                            else {
                                continue;
                            };
                            candidates.push((peer_slot, dist));
                        }

                        if candidates.len() > existing_len {
                            let max_conns = self.config.layer_capacity(layer as u8);
                            if self
                                .select_neighbors_in_place(
                                    &graph,
                                    candidates,
                                    max_conns,
                                    self.config.select_neighbors_strategy,
                                    pair_distance_cache,
                                    selection,
                                    false,
                                )
                                .is_ok()
                            {
                                let layer_list = &mut o.neighbors[layer];
                                layer_list.clear();
                                layer_list.extend(candidates.drain(..).map(|(s, _)| s));
                            }
                        }
                    }
                    if updated {
                        o.version += 1;
                        dirty_nodes.insert(o.id);
                        updated_nodes.push(o);
                    }
                }
            }
        }
        {
            let mut graph = self.graph.write();
            for o in updated_nodes {
                self.put_node_locked(&mut graph, incoming, o);
            }
            // Safe to recycle the slot only after every incoming edge to it has
            // been pruned from the live graph table.
            graph.recycle_slot(removed_slot);
        }

        if !dirty_nodes.is_empty() {
            self.dirty_nodes.write().extend(dirty_nodes);
        }

        scratch.trim();
        true
    }

    fn node_distance(
        &self,
        a: &GraphNode,
        b: &GraphNode,
        cache: &mut PairDistanceCache,
    ) -> Result<f32, HnswError> {
        let key = if a.slot < b.slot {
            (a.slot, b.slot)
        } else {
            (b.slot, a.slot)
        };
        match cache.entry(key) {
            Entry::Occupied(entry) => Ok(*entry.get()),
            Entry::Vacant(entry) => {
                let distance = self
                    .config
                    .distance_metric
                    .stored_with_norms(&a.vector, a.norm, &b.vector, b.norm)?;
                entry.insert(distance);
                Ok(distance)
            }
        }
    }

    /// Selects in reusable buffers. Callers hold the structural lock; sorted
    /// layer-search output can bypass sorting, while pruning sorts fresh scores.
    #[allow(clippy::too_many_arguments)]
    fn select_neighbors_in_place(
        &self,
        graph: &GraphTable,
        candidates: &mut Vec<SlotNeighbor>,
        m: usize,
        strategy: SelectNeighborsStrategy,
        distance_cache: &mut PairDistanceCache,
        scratch: &mut NeighborScratch,
        sorted: bool,
    ) -> Result<(), HnswError> {
        if m == 0 {
            candidates.clear();
            return Ok(());
        }
        scratch.seen.clear();
        candidates.retain(|&(slot, distance)| {
            distance.is_finite() && graph.get_slot(slot).is_some() && scratch.seen.insert(slot)
        });
        if candidates.len() <= m {
            return Ok(());
        }
        if !sorted {
            candidates.sort_unstable_by(|a, b| a.1.total_cmp(&b.1));
        }
        if strategy == SelectNeighborsStrategy::Simple {
            candidates.truncate(m);
            return Ok(());
        }

        scratch.selected.clear();
        scratch.discarded.clear();
        for candidate in candidates.drain(..) {
            if scratch.selected.len() >= m {
                break;
            }
            let Some(node) = graph.get_slot(candidate.0) else {
                continue;
            };
            let mut keep = true;
            for &(selected_slot, _) in &scratch.selected {
                let Some(selected) = graph.get_slot(selected_slot) else {
                    continue;
                };
                if node.vector == selected.vector
                    || self.node_distance(node, selected, distance_cache)? < candidate.1
                {
                    keep = false;
                    break;
                }
            }
            if keep {
                scratch.selected.push(candidate);
            } else {
                scratch.discarded.push(candidate);
            }
        }
        let remaining = m - scratch.selected.len();
        scratch
            .selected
            .extend(scratch.discarded.drain(..).take(remaining));
        std::mem::swap(candidates, &mut scratch.selected);
        Ok(())
    }

    #[cfg(test)]
    fn select_neighbors(
        &self,
        candidates: Vec<(u64, f32)>,
        m: usize,
        strategy: SelectNeighborsStrategy,
        cache: &mut PairDistanceCache,
    ) -> Result<Vec<(u64, f32)>, HnswError> {
        let graph = self.graph.read();
        let mut slot_candidates: Vec<SlotNeighbor> = candidates
            .into_iter()
            .filter_map(|(id, d)| graph.slot_of(id).map(|s| (s, d)))
            .collect();
        self.select_neighbors_in_place(
            &graph,
            &mut slot_candidates,
            m,
            strategy,
            cache,
            &mut NeighborScratch::default(),
            false,
        )?;
        Ok(slot_candidates
            .into_iter()
            .filter_map(|(s, d)| graph.get_slot(s).map(|n| (n.id, d)))
            .collect())
    }

    /// Repairs the entry point by selecting the live node with the highest layer.
    fn repair_entry_point(&self) -> u8 {
        let next_ep = self
            .graph
            .read()
            .iter_nodes()
            .max_by_key(|node| (node.layer, Reverse(node.id)))
            .map_or((0, 0), |node| (node.id, node.layer));
        *self.entry_point.write() = next_ep;
        let max_layer = next_ep.1;

        if log::log_enabled!(log::Level::Debug) {
            let entry_point = self.entry_point.read();
            log::debug!(
                "Updated entry point to {} at layer {}",
                entry_point.0,
                entry_point.1
            );
        }

        max_layer
    }

    /// Updates the index metadata
    ///
    /// # Arguments
    ///
    /// * `f` - Function that modifies the metadata
    fn update_metadata<F>(&self, f: F)
    where
        F: FnOnce(&mut HnswMetadata),
    {
        let mut metadata = self.metadata.write();
        f(&mut metadata);
    }
}

#[cfg(test)]
mod tests;

/// Bootstrap repairs, separate from persisted operation counters.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RecoveryReport {
    /// Referenced node blobs that were absent.
    pub missing_nodes: usize,
    /// Loaded adjacency lists or entry-point metadata repaired.
    pub repaired_nodes: usize,
    /// A mixed-generation image was rebuilt from its vectors.
    pub rebuilt: bool,
}

#[derive(Clone)]
struct Tombstone {
    token: Arc<()>,
    committed: bool,
}
impl Tombstone {
    fn new(committed: bool) -> Self {
        Self {
            token: Arc::new(()),
            committed,
        }
    }
}

impl HnswIndex {
    /// Strict constructor with repeatable graph layer assignment.
    pub fn try_new_seeded(
        name: String,
        config: Option<HnswConfig>,
        seed: u64,
    ) -> Result<Self, HnswError> {
        let mut index = Self::try_new(name, config)?;
        index.structural_lock.get_mut().layer_rng = Some(rand::rngs::StdRng::seed_from_u64(seed));
        Ok(index)
    }

    /// Reports repairs performed by the latest successful node load.
    pub fn recovery_report(&self) -> &RecoveryReport {
        &self.recovery
    }

    /// Publishes one immutable node and maintains the exact reverse references.
    fn put_node_locked(
        &self,
        graph: &mut GraphTable,
        incoming: &mut IncomingEdges,
        mut node: GraphNode,
    ) {
        for (layer, neighbors) in node.neighbors.iter_mut().enumerate() {
            neighbors.sort_unstable();
            neighbors.dedup();
            neighbors.shrink_to(self.config.layer_limit(layer as u8) + 1);
        }
        let source_slot = node.slot;
        let previous = graph.get_slot(source_slot);
        for layer in 0..node
            .neighbors
            .len()
            .max(previous.map_or(0, |n| n.neighbors.len()))
        {
            let old = previous
                .and_then(|n| n.neighbors.get(layer))
                .map_or(&[][..], |n| n.as_slice());
            let new = node.neighbors.get(layer).map_or(&[][..], |n| n.as_slice());
            let mut old = old.iter().copied().peekable();
            let mut new = new.iter().copied().peekable();
            loop {
                match (old.peek().copied(), new.peek().copied()) {
                    (Some(a), Some(b)) if a == b => {
                        old.next();
                        new.next();
                    }
                    (Some(a), b) if b.is_none_or(|b| a < b) => {
                        incoming.remove(a, layer as u8, source_slot);
                        old.next();
                    }
                    (_, Some(b)) => {
                        incoming.insert(b, layer as u8, source_slot);
                        new.next();
                    }
                    _ => break,
                }
            }
        }
        graph.set_node(Arc::new(node));
    }

    fn rebuild_incoming(&mut self) {
        let incoming = &mut self.structural_lock.get_mut().incoming;
        incoming.clear();
        let graph = self.graph.get_mut();
        for node in graph.iter_nodes() {
            let source_slot = node.slot;
            for (layer, neighbors) in node.neighbors.iter().enumerate() {
                for &target_slot in neighbors {
                    incoming.insert(target_slot, layer as u8, source_slot);
                }
            }
        }
    }
}
