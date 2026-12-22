use half::bf16;
use parking_lot::{Mutex, RwLock};
use rand::{RngExt, SeedableRng, rngs::StdRng};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

mod graph;
mod persistence;
mod search;

pub use persistence::{FlushOutcome, HnswObject};
pub use search::SearchOptions;

use crate::{HnswConfig, HnswError};
use graph::{Graph, Node, Plan};
use persistence::Manifest;
use search::Workspace;

/// How many vectors an insert links. More than one, so that the vectors that
/// are waiting when the graph starts to exist, or after a restart, get linked
/// without a long pause.
const LINKS_PER_INSERT: usize = 2;

/// Concurrent, persistable HNSW index for approximate nearest-neighbor search.
///
/// Up to [`HnswConfig::graph_threshold`] vectors, a search compares the query
/// with every vector. Beyond it, vectors are linked into an HNSW graph (Malkov
/// & Yashunin, 2018), and a search compares the query with the vectors that
/// are not linked yet and searches the graph for the others.
///
/// # Concurrency
///
/// Writes are serialized internally. They look for links under a shared lock,
/// so searches run meanwhile, and only take it exclusively to store them.
/// The caller must not run [`Self::flush_with`] concurrently with writes or
/// with another flush.
pub struct HnswIndex {
    name: String,
    config: HnswConfig,
    /// Serializes writes. Always locked before `state`.
    writer: Mutex<Writer>,
    state: RwLock<State>,
    search_count: AtomicU64,
    flushing: AtomicBool,
}

struct Writer {
    random: StdRng,
    workspace: Workspace,
    plan: Plan,
}

struct State {
    graph: Graph,
    stats: HnswStats,
    /// What the stored index consists of, as of `saved_version`.
    manifest: Manifest,
    saved_version: u64,
    /// Stored objects to delete after the next flush (from older releases or
    /// discarded links).
    legacy: Vec<HnswObject>,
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

    /// Timestamp (unix ms) of the most recent successful flush.
    pub last_saved: u64,

    /// Monotonic index version. Incremented by every insert and removal.
    pub version: u64,

    /// Current number of vectors.
    pub num_elements: u64,

    /// Total search queries served.
    pub search_count: u64,

    /// Total successful inserts.
    pub insert_count: u64,

    /// Total successful removals.
    pub delete_count: u64,

    /// Highest layer currently present in the graph.
    pub max_layer: u8,
}

impl HnswIndex {
    /// Creates an empty index.
    ///
    /// # Errors
    /// Returns [`HnswError::Generic`] if the configuration is invalid.
    pub fn try_new(name: String, config: Option<HnswConfig>) -> Result<Self, HnswError> {
        Self::with_random(name, config, rand::make_rng())
    }

    /// Creates an empty index that builds the same graph from the same inserts
    /// on every run.
    ///
    /// # Errors
    /// Returns [`HnswError::Generic`] if the configuration is invalid.
    pub fn try_new_seeded(
        name: String,
        config: Option<HnswConfig>,
        seed: u64,
    ) -> Result<Self, HnswError> {
        Self::with_random(name, config, StdRng::seed_from_u64(seed))
    }

    fn with_random(
        name: String,
        config: Option<HnswConfig>,
        random: StdRng,
    ) -> Result<Self, HnswError> {
        let config = config.unwrap_or_default();
        config.validate(&name)?;
        let state = State {
            graph: Graph::new(&config, graph::segment_slots(config.dimension)),
            stats: HnswStats {
                version: 1,
                ..Default::default()
            },
            manifest: Manifest::default(),
            saved_version: 0,
            legacy: Vec::new(),
        };
        Ok(Self {
            name,
            config,
            writer: Mutex::new(Writer {
                random,
                workspace: Workspace::default(),
                plan: Plan::default(),
            }),
            state: RwLock::new(state),
            search_count: AtomicU64::new(0),
            flushing: AtomicBool::new(false),
        })
    }

    /// Returns the number of vectors in the index.
    pub fn len(&self) -> usize {
        self.state.read().graph.slots.len()
    }

    /// Returns whether the index contains no vectors.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns the index name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the dimensionality of the vectors.
    pub fn dimension(&self) -> usize {
        self.config.dimension
    }

    /// Returns a snapshot of the index metadata.
    pub fn metadata(&self) -> HnswMetadata {
        HnswMetadata {
            name: self.name.clone(),
            config: self.config.clone(),
            stats: self.stats(),
        }
    }

    /// Returns a snapshot of the statistics.
    pub fn stats(&self) -> HnswStats {
        self.stats_of(&self.state.read())
    }

    fn stats_of(&self, state: &State) -> HnswStats {
        HnswStats {
            num_elements: state.graph.slots.len() as u64,
            max_layer: state.graph.upper.len() as u8,
            search_count: self.search_count.load(Ordering::Relaxed),
            ..state.stats.clone()
        }
    }

    /// Returns the ids of all vectors in ascending order.
    pub fn node_ids(&self) -> Vec<u64> {
        let mut ids: Vec<u64> = self.state.read().graph.slots.keys().copied().collect();
        ids.sort_unstable();
        ids
    }

    /// Returns the stored vector for `id`.
    pub fn get_vector(&self, id: u64) -> Option<Vec<bf16>> {
        let state = self.state.read();
        let slot = state.graph.slots.get(&id)?;
        Some(state.graph.vector(*slot).to_vec())
    }

    /// Inserts a vector.
    ///
    /// # Errors
    /// * [`HnswError::DimensionMismatch`] if `vector.len() != config.dimension`.
    /// * [`HnswError::Generic`] for non-finite values or a norm above 9.2e18.
    /// * [`HnswError::AlreadyExists`] if `id` is already present.
    pub fn insert(&self, id: u64, vector: Vec<bf16>, now_ms: u64) -> Result<(), HnswError> {
        let scale = self.check_vector(&vector)?;
        let mut writer = self.writer.lock();
        {
            let mut state = self.state.write();
            if state.graph.slots.contains_key(&id) {
                return Err(HnswError::AlreadyExists {
                    name: self.name.clone(),
                    id,
                });
            }
            state.stats.version += 1;
            state.stats.insert_count += 1;
            state.stats.last_inserted = now_ms;
            let stamp = state.stats.version;
            state.graph.insert(Node { id, stamp, scale }, &vector);
        }
        for _ in 0..LINKS_PER_INSERT {
            self.link_next(&mut writer);
        }
        Ok(())
    }

    /// Inserts a vector with f32 values, converted to bf16 for storage.
    ///
    /// # Errors
    /// See [`Self::insert`].
    pub fn insert_f32(&self, id: u64, vector: Vec<f32>, now_ms: u64) -> Result<(), HnswError> {
        self.insert(id, vector.into_iter().map(bf16::from_f32).collect(), now_ms)
    }

    /// Links one of the waiting vectors, if there is a graph or enough vectors
    /// for one.
    fn link_next(&self, writer: &mut Writer) {
        let (slot, level) = {
            let state = self.state.read();
            let graph = &state.graph;
            let Some(slot) = graph.unlinked.first().copied() else {
                return;
            };
            if graph.entry.is_none() && graph.slots.len() <= self.config.graph_threshold {
                return;
            }
            let level = writer.draw_level(&self.config, graph.upper.len());
            let (workspace, plan) = (&mut writer.workspace, &mut writer.plan);
            graph.plan_link(&self.config, slot, level, workspace, plan);
            (slot, level)
        };
        self.state.write().graph.link(slot, level, &writer.plan);
    }

    /// Removes the vector for `id`. Returns whether there was one.
    ///
    /// No search returns it from here on. Linked vectors stay in memory until
    /// enough of them are removed to update the graph for all of them at once.
    /// The next flush removes the vector from storage.
    pub fn remove(&self, id: u64, now_ms: u64) -> bool {
        let mut writer = self.writer.lock();
        let needs_sweep = {
            let mut state = self.state.write();
            let version = state.stats.version + 1;
            if !state.graph.remove(id, version) {
                return false;
            }
            state.stats.version = version;
            state.stats.delete_count += 1;
            state.stats.last_deleted = now_ms;
            state.graph.needs_sweep()
        };
        if needs_sweep {
            self.sweep(&mut writer);
        }
        true
    }

    /// Takes removed vectors out of the graph, or drops it if few are left.
    fn sweep(&self, writer: &mut Writer) {
        {
            let state = self.state.read();
            // Half the threshold, so that the graph does not come and go.
            if state.graph.slots.len() > self.config.graph_threshold / 2 {
                state.graph.plan_sweep(&self.config, &mut writer.plan);
                drop(state);
                self.state.write().graph.sweep(&writer.plan);
                return;
            }
        }
        self.state.write().graph.unlink_all();
    }

    /// Validates a vector and returns its scale, see `DistanceMetric::scale`.
    fn check_vector<A: crate::distance::Element>(&self, vector: &[A]) -> Result<f32, HnswError> {
        if vector.len() != self.config.dimension {
            return Err(HnswError::DimensionMismatch {
                name: self.name.clone(),
                expected: self.config.dimension,
                got: vector.len(),
            });
        }
        self.config.distance_metric.scale(vector, &self.name)
    }

    fn error(&self, source: impl Into<crate::BoxError>) -> HnswError {
        HnswError::Generic {
            name: self.name.clone(),
            source: source.into(),
        }
    }
}

impl Writer {
    /// Draws the highest layer of a new node, so that every layer has about
    /// `1 / max_connections` of the nodes of the one below.
    fn draw_level(&mut self, config: &HnswConfig, top: usize) -> usize {
        let scale = config.scale_factor.unwrap_or(1.0) / (config.max_connections as f64).ln();
        let uniform: f64 = self.random.random();
        let level = -(1.0 - uniform).ln() * scale;
        (level as usize)
            .min(top + 1)
            .min(config.max_layers as usize - 1)
    }
}

#[cfg(test)]
mod tests;
