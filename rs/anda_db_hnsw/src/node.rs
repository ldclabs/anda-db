use half::bf16;
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use std::sync::Arc;

/// The stored form of a vector: a CBOR byte string of little-endian bf16
/// values, copied as a whole instead of being encoded one component at a time.
///
/// Nodes written by older releases hold an array of bit patterns, which stays
/// readable. Human-readable formats have no byte strings and keep the array.
mod packed {
    use half::bf16;
    use serde::{Deserializer, Serialize, Serializer, de};
    use std::fmt;

    pub fn serialize<S: Serializer>(vector: &[bf16], serializer: S) -> Result<S::Ok, S::Error> {
        if serializer.is_human_readable() {
            return vector.serialize(serializer);
        }
        let mut bytes = vec![0; vector.len() * 2];
        for (bytes, value) in bytes.as_chunks_mut().0.iter_mut().zip(vector) {
            *bytes = value.to_le_bytes();
        }
        serializer.serialize_bytes(&bytes)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(input: D) -> Result<Vec<bf16>, D::Error> {
        input.deserialize_any(Vector)
    }

    struct Vector;

    impl<'de> de::Visitor<'de> for Vector {
        type Value = Vec<bf16>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a byte string or an array of bf16 values")
        }

        fn visit_bytes<E: de::Error>(self, bytes: &[u8]) -> Result<Self::Value, E> {
            let (values, rest) = bytes.as_chunks();
            if !rest.is_empty() {
                return Err(E::invalid_length(bytes.len(), &self));
            }
            Ok(values.iter().map(|v| bf16::from_le_bytes(*v)).collect())
        }

        fn visit_seq<A: de::SeqAccess<'de>>(self, mut access: A) -> Result<Self::Value, A::Error> {
            let mut vector = Vec::with_capacity(access.size_hint().unwrap_or(0).min(4096));
            while let Some(value) = access.next_element()? {
                vector.push(value);
            }
            Ok(vector)
        }
    }
}

/// One node of the HNSW graph.
///
/// A node records its highest layer, its stored vector and, for every layer
/// from 0 up to [`HnswNode::layer`], the list of outgoing edges `(id, dist)`.
/// Distances are cached in `bf16` purely to shrink the persisted form; all
/// computation is in `f32`.
///
/// Serde field renames keep the on-disk CBOR compact. The vector is a byte
/// string of little-endian values there, or an array of integers in nodes
/// written by older releases; both are readable.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct HnswNode {
    /// Unique node identifier, assigned by the caller.
    #[serde(rename = "i")]
    pub id: u64,

    /// Highest layer index at which this node is present.
    #[serde(rename = "l")]
    pub layer: u8,

    /// Stored vector in `bf16` format.
    #[serde(rename = "vec", with = "packed")]
    pub vector: Vec<bf16>,

    /// Adjacency lists indexed by layer (`neighbors[l]` = edges at layer `l`).
    #[serde(rename = "n")]
    pub neighbors: Vec<SmallVec<[(u64, bf16); 64]>>,

    /// Mutation counter for one node instance. An ID can be removed and reused,
    /// so this is not an incarnation identifier. Index persistence additionally
    /// uses immutable snapshot identity and pass generations.
    #[serde(rename = "v")]
    pub version: u64,
}

/// Serializes a public node to CBOR for inspection/tooling.
/// For complete index persistence, use [`crate::HnswIndex::flush_with_options`],
/// which also records pass generations and acknowledges immutable snapshots.
///
/// # Panics
///
/// Panics if CBOR encoding fails. Encoding into a `Vec` cannot fail for any
/// well-formed [`HnswNode`] (plain integers, `bf16` vectors and adjacency
/// lists), so this is unreachable in practice; the signature stays infallible
/// for backward compatibility.
pub fn serialize_node(node: &HnswNode) -> Vec<u8> {
    let mut buf = Vec::new();
    cbor2::to_vec_into(node, &mut buf).expect("Failed to serialize node");
    buf
}

/// Immutable runtime node. Public/wire nodes retain the original `(u64, bf16)`
/// representation; runtime adjacency stores dense `u32` slot indices (4 bytes
/// per edge vs 16 bytes padded for `(u64, bf16)`), recomputing `bf16` edge
/// distances only when serializing or materializing [`HnswNode`].
#[derive(Debug)]
pub(crate) struct GraphNode {
    pub id: u64,
    pub slot: u32,
    pub layer: u8,
    pub vector: Arc<[bf16]>,
    pub norm: f64,
    pub neighbors: Vec<Vec<u32>>,
    pub version: u64,
}

impl GraphNode {
    pub fn new(id: u64, slot: u32, layer: u8, vector: Vec<bf16>, neighbors: Vec<Vec<u32>>) -> Self {
        let norm = crate::distance::norm(&vector);
        Self {
            id,
            slot,
            layer,
            vector: vector.into(),
            norm,
            neighbors,
            version: 1,
        }
    }

    pub fn to_public(&self, wire_neighbors: Vec<Vec<(u64, bf16)>>) -> HnswNode {
        HnswNode {
            id: self.id,
            layer: self.layer,
            vector: self.vector.to_vec(),
            neighbors: wire_neighbors
                .into_iter()
                .map(|layer| layer.into_iter().collect())
                .collect(),
            version: self.version,
        }
    }

    fn wire<'a>(&'a self, wire_neighbors: &'a [Vec<(u64, bf16)>], generation: u64) -> NodeRef<'a> {
        NodeRef {
            i: self.id,
            l: self.layer,
            vec: &self.vector,
            n: wire_neighbors,
            v: self.version,
            g: generation,
        }
    }

    pub fn encoded_size(
        &self,
        wire_neighbors: &[Vec<(u64, bf16)>],
        generation: u64,
    ) -> Result<usize, crate::HnswError> {
        cbor2::serialized_size(&self.wire(wire_neighbors, generation))
            .map_err(|source| crate::HnswError::Serialization {
                name: "node".into(),
                source: source.into(),
            })
            .and_then(|size| {
                usize::try_from(size).map_err(|source| crate::HnswError::Serialization {
                    name: "node".into(),
                    source: source.into(),
                })
            })
    }

    /// Upper bound without computing a distance or expanding slot adjacency.
    pub fn encoded_size_bound(&self, generation: u64) -> Result<usize, crate::HnswError> {
        let empty = NodeRef {
            vec: &[],
            ..self.wire(&[], generation)
        };
        let base =
            cbor2::serialized_size(&empty).map_err(|source| crate::HnswError::Serialization {
                name: "node".into(),
                source: source.into(),
            })? as usize;
        // The headers of the vector and of the layer list can each grow by at
        // most 8 bytes. A vector component takes 2 bytes, and each edge is a
        // pair of a u64 and a u16.
        let base = (base + 16).saturating_add(self.vector.len().saturating_mul(2));
        Ok(self.neighbors.iter().fold(base, |size, layer| {
            size.saturating_add(9)
                .saturating_add(layer.len().saturating_mul(1 + 9 + 3))
        }))
    }

    pub fn encode(
        &self,
        wire_neighbors: &[Vec<(u64, bf16)>],
        generation: u64,
    ) -> Result<Vec<u8>, crate::HnswError> {
        self.encode_sized(
            wire_neighbors,
            generation,
            self.encoded_size(wire_neighbors, generation)?,
        )
    }

    pub fn encode_sized(
        &self,
        wire_neighbors: &[Vec<(u64, bf16)>],
        generation: u64,
        size: usize,
    ) -> Result<Vec<u8>, crate::HnswError> {
        let mut bytes = Vec::with_capacity(size);
        cbor2::to_vec_into(&self.wire(wire_neighbors, generation), &mut bytes).map_err(
            |source| crate::HnswError::Serialization {
                name: "node".into(),
                source: source.into(),
            },
        )?;
        Ok(bytes)
    }
}

/// Direct wire decoding avoids Serde flatten's intermediate value tree and
/// decodes adjacency straight into its compact runtime representation.
#[derive(Deserialize)]
pub(crate) struct PersistedNode {
    #[serde(rename = "i")]
    pub id: u64,
    #[serde(rename = "l")]
    pub layer: u8,
    #[serde(rename = "vec", with = "packed")]
    pub vector: Vec<bf16>,
    #[serde(rename = "n")]
    pub neighbors: Vec<Vec<(u64, bf16)>>,
    #[serde(rename = "v")]
    pub version: u64,
    #[serde(default, rename = "g")]
    pub generation: u64,
}

#[derive(Serialize)]
struct NodeRef<'a> {
    i: u64,
    l: u8,
    #[serde(serialize_with = "packed::serialize")]
    vec: &'a [bf16],
    n: &'a [Vec<(u64, bf16)>],
    v: u64,
    g: u64,
}

impl Clone for GraphNode {
    fn clone(&self) -> Self {
        Self {
            id: self.id,
            slot: self.slot,
            layer: self.layer,
            vector: self.vector.clone(),
            norm: self.norm,
            version: self.version,
            // Copy exact length instead of propagating excess historical capacity.
            neighbors: self.neighbors.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Flushing checks its byte budget against the bound first.
    #[test]
    fn size_bound_covers_the_encoded_node() {
        for dimension in [1, 11, 12, 127, 128, 32_767, 32_768] {
            for edges in [0, 1, 23, 24, 300] {
                let vector = vec![bf16::from_f32(-1.5); dimension];
                let neighbors = vec![(0..edges).collect(), vec![]];
                let node = GraphNode::new(u64::MAX, 0, 1, vector, neighbors);
                let wire = [vec![(u64::MAX, bf16::MAX); edges as usize], vec![]];
                let size = node.encoded_size(&wire, u64::MAX).unwrap();
                assert_eq!(node.encode(&wire, u64::MAX).unwrap().len(), size);
                let bound = node.encoded_size_bound(u64::MAX).unwrap();
                assert!(size <= bound, "{dimension}/{edges}: {size} > {bound}");
            }
        }
    }
}
