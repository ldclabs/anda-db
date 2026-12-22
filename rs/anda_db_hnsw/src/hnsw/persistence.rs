use super::{
    HnswIndex, HnswMetadata,
    graph::{Graph, Node},
};
use crate::{BoxError, HnswError};
use croaring::{Portable, Treemap};
use futures::stream::{self, FuturesUnordered, StreamExt};
use half::bf16;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    future::Future,
    io::Read,
    sync::atomic::{AtomicBool, Ordering},
};

/// Slots per links object.
const PART_SLOTS: u32 = 16_384;

/// The links are stored again once this fraction of them changed, but not for
/// fewer changes than [`MIN_LINK_CHANGES`].
const LINK_CHANGES_FRACTION: usize = 16;
const MIN_LINK_CHANGES: usize = 256;

/// Names one stored object of an index, besides its metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HnswObject {
    /// The vectors of a segment.
    Vectors { segment: u32, generation: u64 },
    /// A part of the links between the vectors.
    Links { part: u32, generation: u64 },
    /// The id set of an index written before 0.15. Never written.
    LegacyIds,
    /// A vector of an index written before 0.15. Never written.
    LegacyNode { id: u64 },
}

/// Result of [`HnswIndex::flush_with`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FlushOutcome {
    /// Whether there was something to write.
    pub saved: bool,
    /// Objects that the stored index does not use any more. The caller deletes
    /// them; failing to only wastes space.
    pub obsolete: Vec<HnswObject>,
}

/// The objects a stored index consists of.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub(super) struct Manifest {
    /// Generation by segment, without the segments that have no live vector.
    segments: BTreeMap<u32, u64>,
    links: Option<Links>,
}

/// The stored links are allowed to be older than the vectors. They are valid
/// for the vectors that already existed at version `generation`; loading
/// treats the others as unlinked.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
struct Links {
    generation: u64,
    parts: u32,
}

impl Manifest {
    fn objects(&self) -> impl Iterator<Item = HnswObject> {
        let vectors = self.segments.iter().map(|(segment, generation)| {
            let (segment, generation) = (*segment, *generation);
            HnswObject::Vectors {
                segment,
                generation,
            }
        });
        vectors.chain(self.links.iter().flat_map(|links| {
            let generation = links.generation;
            (0..links.parts).map(move |part| HnswObject::Links { part, generation })
        }))
    }

    fn contains(&self, object: &HnswObject) -> bool {
        match object {
            HnswObject::Vectors {
                segment,
                generation,
            } => self.segments.get(segment) == Some(generation),
            HnswObject::Links { part, generation } => self
                .links
                .is_some_and(|links| links.generation == *generation && *part < links.parts),
            HnswObject::LegacyIds | HnswObject::LegacyNode { .. } => false,
        }
    }
}

#[derive(Serialize)]
struct Root<'a> {
    metadata: &'a HnswMetadata,
    segment_slots: usize,
    manifest: &'a Manifest,
}

#[derive(Deserialize)]
struct RootForLoad {
    metadata: HnswMetadata,
    /// The fields below are missing in metadata written before 0.15.
    #[serde(default)]
    segment_slots: usize,
    manifest: Option<Manifest>,
    /// Only written before 0.15.
    #[serde(default)]
    removed_nodes: Vec<u64>,
}

/// Columns of the live vectors of a segment, in ascending slot order.
#[derive(Default, Serialize, Deserialize)]
struct VectorsObject {
    /// Slot within the segment.
    offsets: Vec<u32>,
    ids: Vec<u64>,
    stamps: Vec<u64>,
    #[serde(with = "packed")]
    vectors: Vec<bf16>,
}

/// Slot, then for each layer the neighbors in ascending order, each as the
/// difference to the one before.
type NodeLinks = (u32, Vec<Vec<u32>>);

/// A node written before 0.15. Its old graph links are ignored.
#[derive(Deserialize)]
struct LegacyNode {
    #[serde(rename = "i")]
    id: u64,
    #[serde(rename = "vec", with = "packed")]
    vector: Vec<bf16>,
}

/// Vectors as a CBOR byte string of little-endian values, copied as a whole
/// instead of being encoded one component at a time.
mod packed {
    use half::bf16;
    use serde::{Deserializer, Serializer, de};
    use std::fmt;

    pub fn serialize<S: Serializer>(vector: &[bf16], serializer: S) -> Result<S::Ok, S::Error> {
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

        /// The form of releases before 0.15.
        fn visit_seq<A: de::SeqAccess<'de>>(self, mut access: A) -> Result<Self::Value, A::Error> {
            let mut vector = Vec::with_capacity(access.size_hint().unwrap_or(0).min(4096));
            while let Some(value) = access.next_element()? {
                vector.push(value);
            }
            Ok(vector)
        }
    }
}

impl HnswIndex {
    /// Default number of objects to read or write at a time.
    pub const DEFAULT_CONCURRENCY: usize = 8;

    /// Loads a complete index.
    ///
    /// An index written before 0.15, which had one object per vector, is
    /// converted in memory; the next [`flush_with`] replaces its objects.
    /// Releases before 0.15 cannot read an index written by this one.
    ///
    /// # Arguments
    ///
    /// * `metadata` — reader positioned at the start of the metadata blob.
    /// * `concurrency` — how many objects to fetch at a time (`1..=64`).
    /// * `f` — fetches one [`HnswObject`], `None` if it does not exist.
    ///
    /// # Errors
    ///
    /// Fails if `f` does, or if the metadata or an object with vectors is
    /// missing or invalid. Links are not essential: if they cannot be decoded,
    /// the vectors are linked again as new ones are inserted.
    ///
    /// [`flush_with`]: Self::flush_with
    pub async fn load_all<R: Read, F, Fut>(
        metadata: R,
        concurrency: usize,
        f: F,
    ) -> Result<Self, HnswError>
    where
        F: Fn(HnswObject) -> Fut,
        Fut: Future<Output = Result<Option<Vec<u8>>, BoxError>>,
    {
        let root: RootForLoad =
            cbor2::from_reader(metadata).map_err(|err| HnswError::Serialization {
                name: "unknown".to_string(),
                source: err.into(),
            })?;
        let HnswMetadata {
            name,
            config,
            stats,
        } = root.metadata;
        let mut index = Self::try_new(name, Some(config))?;
        index.search_count = stats.search_count.into();
        let concurrency = concurrency.clamp(1, 64);
        let state = index.state.get_mut();
        state.saved_version = stats.version;
        state.stats = stats;
        match root.manifest {
            Some(manifest) => {
                if !root.segment_slots.is_power_of_two() || root.segment_slots > 1 << 16 {
                    return Err(index.error("invalid stored segment size"));
                }
                if manifest
                    .segments
                    .values()
                    .any(|&generation| generation > state.saved_version)
                {
                    return Err(index.error("segment is newer than the committed index"));
                }
                index
                    .load_objects(root.segment_slots, manifest, concurrency, f)
                    .await?;
            }
            None if root.segment_slots != 0 => return Err(index.error("missing segment manifest")),
            None => {
                index
                    .load_legacy(root.removed_nodes, concurrency, f)
                    .await?
            }
        }
        Ok(index)
    }

    async fn load_objects<F, Fut>(
        &mut self,
        segment_slots: usize,
        mut manifest: Manifest,
        concurrency: usize,
        f: F,
    ) -> Result<(), HnswError>
    where
        F: Fn(HnswObject) -> Fut,
        Fut: Future<Output = Result<Option<Vec<u8>>, BoxError>>,
    {
        let mut graph = Graph::new(&self.config, segment_slots);
        let mut nodes = Vec::new();
        let mut links_error = None;
        let mut present_links = Vec::new();
        let f = &f;
        let mut objects = stream::iter(manifest.objects().collect::<Vec<_>>())
            .map(|object| async move { (object, f(object).await) })
            .buffered(concurrency);
        while let Some((object, data)) = objects.next().await {
            let data = data.map_err(|err| self.error(err))?;
            if matches!(object, HnswObject::Links { .. }) && data.is_some() {
                present_links.push(object);
            }
            let decoded = match (object, data) {
                (_, None) => Err("it does not exist".into()),
                (
                    HnswObject::Vectors {
                        segment,
                        generation,
                    },
                    Some(data),
                ) => restore_vectors(&mut graph, segment, generation, &data),
                (_, Some(data)) => decode_links(&data).map(|links| nodes.extend(links)),
            };
            match (object, decoded) {
                (_, Ok(())) => {}
                (HnswObject::Links { .. }, Err(err)) => links_error = Some((object, err)),
                (_, Err(err)) => {
                    return Err(HnswError::Serialization {
                        name: self.name.clone(),
                        source: format!("{object:?}: {err}").into(),
                    });
                }
            }
        }
        drop(objects);
        if graph.slots.len() as u64 != self.state.get_mut().stats.num_elements {
            return Err(self.error("stored vector count differs from the committed index"));
        }
        if let Some((object, err)) = links_error {
            log::warn!(index = self.name.as_str();
                "HNSW links cannot be read and will be built again, {object:?}: {err}");
            nodes.clear();
        }
        let version = manifest.links.map_or(0, |links| links.generation);
        graph.restore_links(&self.config, &nodes, version);
        let state = self.state.get_mut();
        if manifest.links.is_some() && graph.entry.is_none() {
            manifest.links = None;
            state.legacy.extend(present_links);
            // Publish the repaired manifest even if there are no more writes.
            state.stats.version += 1;
        }
        state.graph = graph;
        state.manifest = manifest;
        Ok(())
    }

    async fn load_legacy<F, Fut>(
        &mut self,
        removed: Vec<u64>,
        concurrency: usize,
        f: F,
    ) -> Result<(), HnswError>
    where
        F: Fn(HnswObject) -> Fut,
        Fut: Future<Output = Result<Option<Vec<u8>>, BoxError>>,
    {
        let ids = f(HnswObject::LegacyIds)
            .await
            .map_err(|err| self.error(err))?
            .ok_or_else(|| self.error("the id set does not exist"))?;
        let ids = cbor2::from_slice::<Vec<u8>>(&ids)
            .ok()
            .and_then(|ids| Treemap::try_deserialize::<Portable>(&ids))
            .ok_or_else(|| self.error("invalid id set"))?;

        let state = self.state.get_mut();
        state.stats.version += 1;
        state.legacy = ids
            .iter()
            .chain(removed)
            .map(|id| HnswObject::LegacyNode { id })
            .chain([HnswObject::LegacyIds])
            .collect();
        let stamp = state.stats.version;
        let f = &f;
        let mut nodes = stream::iter(ids.iter().collect::<Vec<_>>())
            .map(|id| async move { (id, f(HnswObject::LegacyNode { id }).await) })
            .buffered(concurrency);
        while let Some((id, data)) = nodes.next().await {
            // Those releases tolerated a missing object.
            let Some(data) = data.map_err(|err| self.error(err))? else {
                continue;
            };
            let node: LegacyNode =
                cbor2::from_slice(&data).map_err(|err| HnswError::Serialization {
                    name: self.name.clone(),
                    source: format!("node {id}: {err}").into(),
                })?;
            if node.id != id {
                return Err(self.error(format!("expected node {id}, found {}", node.id)));
            }
            match self.check_vector(&node.vector) {
                Ok(scale) => {
                    let graph = &mut self.state.get_mut().graph;
                    graph.insert(Node { id, stamp, scale }, &node.vector);
                }
                // Older releases allowed larger finite norms. Wrong dimensions
                // and non-finite components were never valid.
                Err(err @ HnswError::Generic { .. })
                    if node.vector.iter().all(|v| v.is_finite()) =>
                {
                    log::warn!("Skipped a stored HNSW vector, id {id}: {err}");
                }
                Err(err) => return Err(err),
            }
        }
        Ok(())
    }

    /// Returns whether there are changes to flush.
    pub fn has_pending_flush(&self) -> bool {
        let state = self.state.read();
        state.stats.version > state.saved_version
    }

    /// Persists the changes since the last flush: every segment with new or
    /// removed vectors, the links if enough of them changed, and then the
    /// metadata that references them.
    ///
    /// # Commit protocol
    ///
    /// Each object is new, because its name contains the `generation`, which is
    /// the index version. The metadata is written last, and that single write
    /// is the commit:
    ///
    /// * A crash or error **before** it leaves the index as it was stored; the
    ///   new objects are unused. A retry may write them again.
    /// * **After** it, the objects they replace are unused. They are returned
    ///   as [`FlushOutcome::obsolete`] for the caller to delete.
    ///
    /// The caller must not run a flush concurrently with writes or another
    /// flush. No lock is held while a callback runs.
    ///
    /// # Arguments
    ///
    /// * `now_ms` — wall-clock time stored in `stats.last_saved`.
    /// * `concurrency` — how many objects to write at a time (`1..=64`), which
    ///   is also how many encoded objects are in memory.
    /// * `metadata_f` — durably replaces the metadata blob; it must return
    ///   `Ok(())` only after the write is durable.
    /// * `f` — creates or overwrites one object.
    ///
    /// # Errors
    ///
    /// Fails if a callback does. If the metadata callback reports an uncertain
    /// outcome after writing, load the index again rather than assuming the
    /// commit did not happen.
    pub async fn flush_with<M, MFut, F, FFut>(
        &self,
        now_ms: u64,
        concurrency: usize,
        metadata_f: M,
        mut f: F,
    ) -> Result<FlushOutcome, HnswError>
    where
        M: FnOnce(Vec<u8>) -> MFut,
        MFut: Future<Output = Result<(), BoxError>>,
        F: FnMut(HnswObject, Vec<u8>) -> FFut,
        FFut: Future<Output = Result<(), BoxError>>,
    {
        let _guard = FlushGuard::acquire(&self.flushing)
            .ok_or_else(|| self.error("another flush is already in progress"))?;
        let Some(flush) = self.begin_flush(now_ms) else {
            return Ok(FlushOutcome::default());
        };
        let mut queue = flush.written.iter();
        let mut writes = FuturesUnordered::new();
        let mut failure = None;
        loop {
            while failure.is_none()
                && writes.len() < concurrency.clamp(1, 64)
                && let Some(object) = queue.next()
            {
                match self.encode(*object, flush.generation) {
                    Ok(data) => writes.push(f(*object, data)),
                    Err(err) => failure = Some(err),
                }
            }
            // After a failure, writes in progress still run to their end: an
            // abandoned one could land on top of a retry.
            match writes.next().await {
                Some(Ok(())) => {}
                Some(Err(err)) => failure = failure.or(Some(err)),
                None => break,
            }
        }
        if let Some(err) = failure {
            return Err(self.error(err));
        }
        if self.state.read().stats.version != flush.generation {
            return Err(
                self.error("the index changed during a flush; the caller must exclude writes")
            );
        }
        metadata_f(flush.metadata)
            .await
            .map_err(|err| self.error(err))?;

        let mut state = self.state.write();
        if state.manifest.links != flush.manifest.links {
            state.graph.changes = 0;
        }
        state.saved_version = flush.generation;
        state.stats.last_saved = flush.last_saved;
        let mut obsolete = std::mem::take(&mut state.legacy);
        let replaced = state.manifest.objects();
        obsolete.extend(replaced.filter(|object| !flush.manifest.contains(object)));
        state.manifest = flush.manifest;
        Ok(FlushOutcome {
            saved: true,
            obsolete,
        })
    }

    /// Decides what a flush writes.
    fn begin_flush(&self, now_ms: u64) -> Option<Flush> {
        let mut writer = self.writer.lock();
        let store_links = {
            let state = self.state.read();
            if state.stats.version <= state.saved_version {
                return None;
            }
            let graph = &state.graph;
            let limit = (graph.linked() / LINK_CHANGES_FRACTION).max(MIN_LINK_CHANGES);
            graph.entry.is_some() && (state.manifest.links.is_none() || graph.changes > limit)
        };
        if store_links {
            // Stored links do not refer to removed vectors.
            self.sweep(&mut writer);
        }

        let state = self.state.read();
        let graph = &state.graph;
        let generation = state.stats.version;
        let mut manifest = Manifest {
            segments: BTreeMap::new(),
            links: state.manifest.links.filter(|_| graph.entry.is_some()),
        };
        for (id, segment) in (0..).zip(&graph.segments) {
            if segment.nodes.iter().any(|node| node.stamp != 0) {
                let stored = state.manifest.segments.get(&id).copied();
                let unchanged = stored.filter(|_| segment.version <= state.saved_version);
                manifest
                    .segments
                    .insert(id, unchanged.unwrap_or(generation));
            }
        }
        if store_links && graph.entry.is_some() {
            manifest.links = Some(Links {
                generation,
                parts: graph.used().div_ceil(PART_SLOTS),
            });
        }

        let mut metadata = HnswMetadata {
            name: self.name.clone(),
            config: self.config.clone(),
            stats: self.stats_of(&state),
        };
        metadata.stats.last_saved = now_ms.max(metadata.stats.last_saved);
        let root = Root {
            metadata: &metadata,
            segment_slots: graph.segment_slots(),
            manifest: &manifest,
        };
        Some(Flush {
            generation,
            last_saved: metadata.stats.last_saved,
            metadata: to_vec(&root),
            written: manifest
                .objects()
                .filter(|object| match object {
                    HnswObject::Vectors { generation: g, .. }
                    | HnswObject::Links { generation: g, .. } => *g == generation,
                    _ => false,
                })
                .collect(),
            manifest,
        })
    }

    fn encode(&self, object: HnswObject, generation: u64) -> Result<Vec<u8>, BoxError> {
        let state = self.state.read();
        if state.stats.version != generation {
            return Err("the index changed during a flush; the caller must exclude writes".into());
        }
        Ok(match object {
            HnswObject::Vectors { segment, .. } => to_vec(&vectors_of(&state.graph, segment)),
            HnswObject::Links { part, .. } => to_vec(&links_of(&state.graph, part)),
            HnswObject::LegacyIds | HnswObject::LegacyNode { .. } => unreachable!("never written"),
        })
    }
}

struct FlushGuard<'a>(&'a AtomicBool);

impl<'a> FlushGuard<'a> {
    fn acquire(flushing: &'a AtomicBool) -> Option<Self> {
        flushing
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .ok()
            .map(|_| Self(flushing))
    }
}

impl Drop for FlushGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

struct Flush {
    generation: u64,
    last_saved: u64,
    metadata: Vec<u8>,
    manifest: Manifest,
    written: Vec<HnswObject>,
}

fn to_vec(value: &impl Serialize) -> Vec<u8> {
    let mut data = Vec::new();
    cbor2::to_vec_into(value, &mut data).expect("plain data always encodes");
    data
}

fn vectors_of(graph: &Graph, segment: u32) -> VectorsObject {
    let segment = &graph.segments[segment as usize];
    let mut object = VectorsObject::default();
    let vectors = segment.vectors.chunks_exact(graph.dimension);
    for ((offset, node), vector) in (0..).zip(&segment.nodes).zip(vectors) {
        if node.stamp != 0 {
            object.offsets.push(offset);
            object.ids.push(node.id);
            object.stamps.push(node.stamp);
            object.vectors.extend_from_slice(vector);
        }
    }
    object
}

fn restore_vectors(
    graph: &mut Graph,
    segment: u32,
    generation: u64,
    data: &[u8],
) -> Result<(), BoxError> {
    let object: VectorsObject = cbor2::from_slice(data)?;
    let count = object.offsets.len();
    let slots = graph.segment_slots();
    if count == 0
        || object.ids.len() != count
        || object.stamps.len() != count
        || object.vectors.len() != count * graph.dimension
        || object
            .offsets
            .last()
            .is_some_and(|last| *last as usize >= slots)
        || !object.offsets.is_sorted_by(|a, b| a < b)
        || object
            .stamps
            .iter()
            .any(|&stamp| stamp == 0 || stamp > generation)
    {
        return Err("inconsistent columns".into());
    }
    let first = u32::try_from(segment as usize * slots)?;
    let vectors = object.vectors.chunks_exact(graph.dimension);
    for (at, vector) in vectors.enumerate() {
        let node = Node {
            id: object.ids[at],
            stamp: object.stamps[at],
            scale: graph.metric.scale(vector, "stored")?,
        };
        graph.restore(first + object.offsets[at], node, vector)?;
    }
    Ok(())
}

fn links_of(graph: &Graph, part: u32) -> Vec<NodeLinks> {
    let end = (part + 1).saturating_mul(PART_SLOTS).min(graph.used());
    let linked = graph
        .live_slots_in(part * PART_SLOTS..end)
        .filter(|slot| graph.unlinked.binary_search(slot).is_err());
    linked
        .map(|slot| {
            let layers = 1 + graph
                .upper
                .iter()
                .take_while(|layer| layer.contains_key(&slot))
                .count();
            let differences = |layer| {
                let mut links = graph.links(layer, slot).to_vec();
                links.sort_unstable();
                for at in (1..links.len()).rev() {
                    links[at] -= links[at - 1];
                }
                links
            };
            (slot, (0..layers).map(differences).collect())
        })
        .collect()
}

fn decode_links(data: &[u8]) -> Result<Vec<NodeLinks>, BoxError> {
    let mut nodes: Vec<NodeLinks> = cbor2::from_slice(data)?;
    for (_, layers) in &mut nodes {
        for links in layers {
            for at in 1..links.len() {
                links[at] = links[at].saturating_add(links[at - 1]);
            }
        }
    }
    Ok(nodes)
}
