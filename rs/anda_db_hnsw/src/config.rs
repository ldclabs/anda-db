use crate::{DistanceMetric, HnswError};
use serde::{Deserialize, Serialize};

/// Tunable HNSW parameters. Defaults are suitable for 384–768-dim sentence
/// embeddings; see the crate-level docs for guidance on tuning.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HnswConfig {
    /// Required vector dimensionality. Every `insert` / `search` validates this.
    pub dimension: usize,

    /// Maximum number of layers, from 1 to 64. Default `16`.
    pub max_layers: u8,

    /// Maximum connections per node (M). Layer 0 uses `2 * M` by convention.
    /// Default `32`.
    pub max_connections: u8,

    /// Candidate-list breadth during construction (`efConstruction`).
    /// Higher = better graph quality, slower inserts. Default `200`.
    pub ef_construction: usize,

    /// Candidate-list breadth during search (`efSearch`), raised to `top_k`
    /// when that is larger. Default `50`.
    pub ef_search: usize,

    /// Distance metric used for similarity. Default [`DistanceMetric::Euclidean`].
    pub distance_metric: DistanceMetric,

    /// Scale factor applied to the exponential layer distribution. `> 1.0`
    /// makes upper layers denser; `< 1.0` makes them sparser. Default `1.0`.
    pub scale_factor: Option<f64>,

    /// Neighbor selection strategy. Default [`SelectNeighborsStrategy::Heuristic`].
    pub select_neighbors_strategy: SelectNeighborsStrategy,

    /// Number of vectors up to which there is no graph and a search compares
    /// the query with every vector. That is exact, makes inserts far cheaper,
    /// and is not slower than the graph at this size. `0` always uses the
    /// graph. Default `10_000`.
    #[serde(default = "default_graph_threshold")]
    pub graph_threshold: usize,
}

fn default_graph_threshold() -> usize {
    10_000
}

impl HnswConfig {
    /// Minimum useful value for `max_layers`.
    pub const MIN_MAX_LAYERS: u8 = 1;

    /// Minimum useful value for `max_connections`.
    pub const MIN_MAX_CONNECTIONS: u8 = 2;

    /// Maximum vector dimensionality accepted by public configuration.
    pub const MAX_DIMENSION: usize = 16_384;

    /// Maximum layer count accepted by public configuration.
    pub const MAX_MAX_LAYERS: u8 = 64;

    /// Maximum neighbor connections accepted by public configuration.
    pub const MAX_MAX_CONNECTIONS: u8 = 128;

    /// Maximum construction candidate-list breadth.
    pub const MAX_EF_CONSTRUCTION: usize = 4_096;

    /// Maximum search candidate-list breadth.
    pub const MAX_EF_SEARCH: usize = 4_096;

    /// Target out-degree at a layer. Layer zero uses twice M.
    pub(crate) fn layer_capacity(&self, layer: usize) -> usize {
        self.max_connections as usize * if layer == 0 { 2 } else { 1 }
    }

    /// Hard out-degree bound, including the amortized pruning allowance.
    pub(crate) fn layer_limit(&self, layer: usize) -> usize {
        let capacity = self.layer_capacity(layer);
        capacity + capacity / 5
    }

    /// Checks every parameter against its accepted range.
    ///
    /// # Errors
    /// Returns [`HnswError::Generic`] naming the first invalid parameter.
    pub fn validate(&self, name: &str) -> Result<(), HnswError> {
        for (parameter, value, min, max) in [
            ("dimension", self.dimension, 1, Self::MAX_DIMENSION),
            (
                "max_layers",
                self.max_layers as usize,
                Self::MIN_MAX_LAYERS as usize,
                Self::MAX_MAX_LAYERS as usize,
            ),
            (
                "max_connections",
                self.max_connections as usize,
                Self::MIN_MAX_CONNECTIONS as usize,
                Self::MAX_MAX_CONNECTIONS as usize,
            ),
            (
                "ef_construction",
                self.ef_construction,
                1,
                Self::MAX_EF_CONSTRUCTION,
            ),
            ("ef_search", self.ef_search, 1, Self::MAX_EF_SEARCH),
        ] {
            if !(min..=max).contains(&value) {
                return Err(HnswError::Generic {
                    name: name.to_string(),
                    source: format!(
                        "Invalid config: {parameter} must be from {min} to {max}, got {value}"
                    )
                    .into(),
                });
            }
        }
        if self
            .scale_factor
            .is_some_and(|scale| !scale.is_finite() || scale <= 0.0)
        {
            return Err(HnswError::Generic {
                name: name.to_string(),
                source: "Invalid config: scale_factor must be finite and greater than 0".into(),
            });
        }
        Ok(())
    }
}

impl Default for HnswConfig {
    fn default() -> Self {
        Self {
            dimension: 512,
            max_layers: 16,
            max_connections: 32,
            ef_construction: 200,
            ef_search: 50,
            distance_metric: DistanceMetric::Euclidean,
            scale_factor: None,
            select_neighbors_strategy: SelectNeighborsStrategy::Heuristic,
            graph_threshold: default_graph_threshold(),
        }
    }
}

/// Neighbor selection strategies used both during graph construction and when
/// pruning over-connected nodes.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum SelectNeighborsStrategy {
    /// Greedy top-k by distance. Fastest to build; lower recall on hard data.
    Simple,

    /// Algorithm 4 from the HNSW paper with `keepPrunedConnections`: keeps a
    /// candidate only if it is closer to the query than to every neighbor
    /// already selected, then backfills with the closest pruned candidates.
    /// Identical candidate vectors are deferred to backfill so distinct
    /// directions can survive pruning even in duplicate-heavy data.
    /// Better recall than [`SelectNeighborsStrategy::Simple`], especially on
    /// clustered data.
    Heuristic,
}
