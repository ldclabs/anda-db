//! The vectors of an index and the links between them, without any locking.

use super::search::{Ranked, Workspace};
use crate::{DistanceMetric, HnswConfig, SelectNeighborsStrategy};
use half::bf16;
use rustc_hash::FxHashMap;
use std::{collections::BTreeSet, ops::Range};

/// Vector data per segment, which is also what one stored object holds.
const SEGMENT_BYTES: usize = 256 * 1024;
const MAX_SEGMENT_SLOTS: usize = 1024;

/// A sweep runs once this fraction of the linked vectors was removed.
const SWEEP_FRACTION: usize = 16;

/// Slots per segment, a power of two.
pub(super) fn segment_slots(dimension: usize) -> usize {
    let slots = (SEGMENT_BYTES / (2 * dimension)).clamp(1, MAX_SEGMENT_SLOTS);
    1 << slots.ilog2()
}

/// Every vector has a *slot*, its position in the memory of the index. Links
/// refer to slots.
///
/// A live vector is either part of the graph or listed in `unlinked`, and a
/// search compares the query with every unlinked vector. So a vector can be
/// found from the moment it is inserted, and linking it can wait.
pub(super) struct Graph {
    pub metric: DistanceMetric,
    pub dimension: usize,
    /// Base 2 logarithm of the slots per segment.
    shift: u32,
    /// Length of a row in [`Segment::links`].
    stride: usize,
    pub segments: Vec<Segment>,
    /// Slot by id of the live vectors.
    pub slots: FxHashMap<u64, u32>,
    /// Slots below [`Graph::used`] that a new vector may take. The lowest is
    /// taken first, so that new vectors change few segments.
    free: BTreeSet<u32>,
    /// Ascending.
    pub unlinked: Vec<u32>,
    /// Slots of removed vectors that are still part of the graph. Searches
    /// pass through them until a sweep takes them out.
    dead: Vec<u32>,
    /// Links by slot of layer 1 and up. The keys are the nodes of the layer.
    pub upper: Vec<FxHashMap<u32, Vec<u32>>>,
    /// A node of the highest layer, `None` without a graph.
    pub entry: Option<u32>,
    /// Vectors linked or unlinked since the links were last stored.
    pub changes: usize,
}

#[derive(Default)]
pub(super) struct Segment {
    pub nodes: Vec<Node>,
    pub vectors: Vec<bf16>,
    /// Links of layer 0, one row per slot: their number, then the links.
    /// Empty until the first vector of the segment is linked.
    links: Vec<u32>,
    /// Index version of the last change to `nodes` and `vectors`.
    pub version: u64,
}

#[derive(Clone, Copy, Default)]
pub(super) struct Node {
    pub id: u64,
    /// Index version at which the vector was inserted, `0` if the slot has no
    /// live vector. It tells the vectors that took the same slot, or that
    /// were inserted under the same id, from each other.
    pub stamp: u64,
    pub scale: f32,
}

/// A vector to compare others with.
pub(super) struct Query<'a> {
    pub values: &'a [f32],
    pub scale: f32,
}

/// New links for some nodes, prepared under a read lock.
#[derive(Default)]
pub(super) struct Plan {
    /// Layer, slot and the end of its links in `links`.
    lists: Vec<(usize, u32, usize)>,
    links: Vec<u32>,
}

impl Plan {
    fn clear(&mut self) {
        self.lists.clear();
        self.links.clear();
    }

    fn push(&mut self, layer: usize, slot: u32, links: impl IntoIterator<Item = u32>) {
        self.links.extend(links);
        self.lists.push((layer, slot, self.links.len()));
    }
}

impl Graph {
    pub fn new(config: &HnswConfig, segment_slots: usize) -> Self {
        Self {
            metric: config.distance_metric,
            dimension: config.dimension,
            shift: segment_slots.ilog2(),
            // Room for the count.
            stride: config.layer_limit(0) + 1,
            segments: Vec::new(),
            slots: FxHashMap::default(),
            free: BTreeSet::new(),
            unlinked: Vec::new(),
            dead: Vec::new(),
            upper: Vec::new(),
            entry: None,
            changes: 0,
        }
    }

    pub fn segment_slots(&self) -> usize {
        1 << self.shift
    }

    /// Number of live vectors in the graph.
    pub fn linked(&self) -> usize {
        self.slots.len() - self.unlinked.len()
    }

    /// Slots from here on were never used.
    pub fn used(&self) -> u32 {
        self.segments.last().map_or(0, |last| {
            let before = (self.segments.len() - 1) << self.shift;
            u32::try_from(before + last.nodes.len()).expect("fewer than 2^32 vectors")
        })
    }

    #[inline]
    fn locate(&self, slot: u32) -> (usize, usize) {
        (
            (slot >> self.shift) as usize,
            slot as usize & ((1 << self.shift) - 1),
        )
    }

    #[inline]
    pub fn node(&self, slot: u32) -> &Node {
        let (segment, offset) = self.locate(slot);
        &self.segments[segment].nodes[offset]
    }

    #[inline]
    pub fn is_live(&self, slot: u32) -> bool {
        self.node(slot).stamp != 0
    }

    pub fn live_slots(&self) -> impl Iterator<Item = u32> {
        self.live_slots_in(0..self.used())
    }

    pub fn live_slots_in(&self, slots: Range<u32>) -> impl Iterator<Item = u32> {
        slots.filter(|slot| {
            let (segment, offset) = self.locate(*slot);
            // Only the last segment is known to be filled up to its end.
            let node = self.segments[segment].nodes.get(offset);
            node.is_some_and(|node| node.stamp != 0)
        })
    }

    #[inline]
    pub fn vector(&self, slot: u32) -> &[bf16] {
        let (segment, offset) = self.locate(slot);
        let start = offset * self.dimension;
        &self.segments[segment].vectors[start..start + self.dimension]
    }

    #[inline]
    pub fn rank(&self, query: &Query<'_>, slot: u32) -> f32 {
        let scale = self.node(slot).scale;
        self.metric
            .rank(query.values, query.scale, self.vector(slot), scale)
    }

    fn rank_between(&self, a: u32, b: u32) -> f32 {
        self.metric.rank(
            self.vector(a),
            self.node(a).scale,
            self.vector(b),
            self.node(b).scale,
        )
    }

    /// Adds a vector that is not in the index, as an unlinked one.
    pub fn insert(&mut self, node: Node, vector: &[bf16]) {
        let slot = self.free.pop_first().unwrap_or_else(|| self.used());
        self.place(slot, node, vector);
        let (segment, _) = self.locate(slot);
        self.segments[segment].version = node.stamp;
        let at = self.unlinked.partition_point(|other| *other < slot);
        self.unlinked.insert(at, slot);
    }

    fn place(&mut self, slot: u32, node: Node, vector: &[bf16]) {
        let (segment, offset) = self.locate(slot);
        if segment >= self.segments.len() {
            self.segments.resize_with(segment + 1, Segment::default);
        }
        let slots = self.segment_slots();
        let segment = &mut self.segments[segment];
        if offset >= segment.nodes.len() {
            // Reserved but untouched memory is not backed by pages yet.
            segment.nodes.reserve_exact(slots - segment.nodes.len());
            segment.nodes.resize(offset + 1, Node::default());
            let used = segment.vectors.len();
            segment.vectors.reserve_exact(slots * self.dimension - used);
            let length = (offset + 1) * self.dimension;
            segment.vectors.resize(length, bf16::ZERO);
        }
        segment.nodes[offset] = node;
        segment.vectors[offset * self.dimension..][..self.dimension].copy_from_slice(vector);
        self.slots.insert(node.id, slot);
    }

    /// Puts stored vectors back into their slots. [`Graph::restore_links`] has
    /// to follow once all of them are there.
    pub fn restore(&mut self, slot: u32, node: Node, vector: &[bf16]) -> Result<(), &'static str> {
        if self.slots.contains_key(&node.id) {
            return Err("a vector is stored twice");
        }
        self.place(slot, node, vector);
        Ok(())
    }

    /// Finishes loading. `nodes` are the stored links by slot and layer, from
    /// index version `version`; vectors that were removed or inserted since
    /// are ignored. Links are only checked as far as searches rely on it.
    pub fn restore_links(
        &mut self,
        config: &HnswConfig,
        nodes: &[(u32, Vec<Vec<u32>>)],
        version: u64,
    ) {
        let live: Vec<u32> = self.live_slots().collect();
        let mut linked = vec![false; self.used() as usize];
        for slot in &live {
            linked[*slot as usize] = self.node(*slot).stamp <= version;
            // Vectors already waiting at snapshot time have not changed.
            self.changes += usize::from(!linked[*slot as usize]);
        }
        let stored = nodes.len();
        let mut nodes: Vec<_> = nodes
            .iter()
            .filter(|(slot, layers)| {
                linked.get(*slot as usize) == Some(&true)
                    && (1..=config.max_layers as usize).contains(&layers.len())
            })
            .collect();
        nodes.sort_unstable_by_key(|(slot, _)| *slot);
        let dropped = stored - nodes.len();
        self.changes += dropped;
        linked.fill(false);
        for (slot, layers) in &nodes {
            linked[*slot as usize] = true;
            if self.upper.len() < layers.len() - 1 {
                self.upper.resize_with(layers.len() - 1, FxHashMap::default);
            }
            for layer in &mut self.upper[..layers.len() - 1] {
                layer.insert(*slot, Vec::new());
            }
        }
        for (slot, layers) in &nodes {
            for (layer, links) in layers.iter().enumerate() {
                let links: Vec<u32> = links
                    .iter()
                    .copied()
                    .filter(|link| {
                        link != slot
                            && linked.get(*link as usize) == Some(&true)
                            && (layer == 0 || self.upper[layer - 1].contains_key(link))
                    })
                    .take(config.layer_limit(layer))
                    .collect();
                self.set_links(layer, *slot, &links);
            }
        }
        let mut taken = live.iter().copied().peekable();
        self.free = (0..self.used())
            .filter(|slot| taken.next_if_eq(slot).is_none())
            .collect();
        self.unlinked = live;
        self.unlinked.retain(|slot| !linked[*slot as usize]);
        self.entry = self.find_entry();
        // Only a sweep could have repaired links missing from this snapshot.
        if dropped * SWEEP_FRACTION > self.linked()
            && let Some(entry) = self.entry
        {
            self.unlink_unreachable(entry, linked);
        }
    }

    /// A stale snapshot lacks the replacement links made by a sweep. Scan
    /// components cut off from the entry until they can be linked again.
    fn unlink_unreachable(&mut self, entry: u32, mut unseen: Vec<bool>) {
        let mut pending = vec![entry];
        unseen[entry as usize] = false;
        while let Some(slot) = pending.pop() {
            for &next in self.links(0, slot) {
                if std::mem::take(&mut unseen[next as usize]) {
                    pending.push(next);
                }
            }
        }
        if !unseen.contains(&true) {
            return;
        }
        for (slot, &missing) in unseen.iter().enumerate() {
            if missing {
                self.set_links(0, slot as u32, &[]);
                self.unlinked.push(slot as u32);
                self.changes += 1;
            }
        }
        self.unlinked.sort_unstable();
        for layer in &mut self.upper {
            layer.retain(|&slot, links| {
                links.retain(|&next| !unseen[next as usize]);
                !unseen[slot as usize]
            });
        }
    }

    /// Any node of the highest layer. The choice is the same on every run.
    fn find_entry(&self) -> Option<u32> {
        match self.upper.last() {
            Some(layer) => layer.keys().min().copied(),
            None => self
                .live_slots()
                .find(|slot| self.unlinked.binary_search(slot).is_err()),
        }
    }

    /// Removes the vector of `id` at index version `version`.
    pub fn remove(&mut self, id: u64, version: u64) -> bool {
        let Some(slot) = self.slots.remove(&id) else {
            return false;
        };
        let (segment, offset) = self.locate(slot);
        let segment = &mut self.segments[segment];
        segment.nodes[offset].stamp = 0;
        segment.version = version;
        if let Ok(at) = self.unlinked.binary_search(&slot) {
            self.unlinked.remove(at);
            self.free.insert(slot);
        } else {
            self.dead.push(slot);
            self.changes += 1;
        }
        true
    }

    #[inline]
    pub fn links(&self, layer: usize, slot: u32) -> &[u32] {
        if layer > 0 {
            return self.upper[layer - 1].get(&slot).map_or(&[], Vec::as_slice);
        }
        let (segment, offset) = self.locate(slot);
        let start = offset * self.stride;
        match self.segments[segment].links.get(start) {
            Some(count) => &self.segments[segment].links[start + 1..][..*count as usize],
            None => &[],
        }
    }

    fn set_links(&mut self, layer: usize, slot: u32, links: &[u32]) {
        if layer > 0 {
            let list = self.upper[layer - 1].entry(slot).or_default();
            list.clear();
            list.extend_from_slice(links);
            return;
        }
        let (segment, offset) = self.locate(slot);
        let rows = &mut self.segments[segment].links;
        if rows.is_empty() {
            *rows = vec![0; self.stride << self.shift];
        }
        let row = &mut rows[offset * self.stride..][..self.stride];
        row[0] = links.len() as u32;
        row[1..=links.len()].copy_from_slice(links);
    }

    /// Greedy search from the entry point down to the closest node of
    /// `layer` + 1.
    pub fn descend(&self, query: &Query<'_>, entry: u32, layer: usize) -> u32 {
        let mut closest = entry;
        let mut rank = self.rank(query, entry);
        for layer in (layer + 1..=self.upper.len()).rev() {
            loop {
                let current = closest;
                for link in self.links(layer, current) {
                    let other = self.rank(query, *link);
                    if other < rank {
                        (closest, rank) = (*link, other);
                    }
                }
                if closest == current {
                    break;
                }
            }
        }
        closest
    }

    /// Beam search within a layer. Leaves the up to `ef` closest live vectors
    /// it finds in `workspace.found`, closest first.
    pub fn beam(
        &self,
        query: &Query<'_>,
        entry: u32,
        layer: usize,
        ef: usize,
        workspace: &mut Workspace,
    ) {
        workspace.start(self.used());
        let rank = self.rank(query, entry);
        workspace.visit(entry);
        workspace.offer(Ranked(rank, entry), ef, self.is_live(entry));
        while let Some(next) = workspace.next(ef) {
            for link in self.links(layer, next) {
                if workspace.visit(*link) {
                    let rank = self.rank(query, *link);
                    workspace.offer(Ranked(rank, *link), ef, self.is_live(*link));
                }
            }
        }
        workspace.finish();
    }

    /// Finds links for an unlinked vector, on layer 0 to `level`.
    pub fn plan_link(
        &self,
        config: &HnswConfig,
        slot: u32,
        level: usize,
        workspace: &mut Workspace,
        plan: &mut Plan,
    ) {
        plan.clear();
        let Some(entry) = self.entry else {
            (0..=level).for_each(|layer| plan.push(layer, slot, []));
            return;
        };
        let values: Vec<f32> = self.vector(slot).iter().map(|v| v.to_f32()).collect();
        let query = Query {
            values: &values,
            scale: self.node(slot).scale,
        };
        let shared = level.min(self.upper.len());
        let mut entry = self.descend(&query, entry, shared);
        let mut candidates = Vec::new();
        for layer in (0..=shared).rev() {
            self.beam(&query, entry, layer, config.ef_construction, workspace);
            let capacity = config.layer_capacity(layer);
            let mut neighbors = std::mem::take(&mut workspace.found);
            entry = neighbors.first().map_or(entry, |closest| closest.1);
            self.select(config, &mut neighbors, capacity);
            plan.push(layer, slot, neighbors.iter().map(|neighbor| neighbor.1));

            for Ranked(rank, neighbor) in &neighbors {
                let links = self.links(layer, *neighbor);
                if links.len() < config.layer_limit(layer) {
                    plan.push(layer, *neighbor, links.iter().copied().chain([slot]));
                    continue;
                }
                candidates.clear();
                candidates.push(Ranked(*rank, slot));
                let live = links.iter().filter(|link| self.is_live(**link));
                candidates.extend(live.map(|l| Ranked(self.rank_between(*neighbor, *l), *l)));
                candidates.sort_unstable();
                self.select(config, &mut candidates, capacity);
                plan.push(layer, *neighbor, candidates.iter().map(|link| link.1));
            }
            workspace.found = neighbors;
        }
        (shared + 1..=level).for_each(|layer| plan.push(layer, slot, []));
    }

    /// Adds an unlinked vector to the graph as planned.
    pub fn link(&mut self, slot: u32, level: usize, plan: &Plan) {
        if self.entry.is_none() || level > self.upper.len() {
            self.entry = Some(slot);
        }
        if level > self.upper.len() {
            self.upper.resize_with(level, FxHashMap::default);
        }
        self.apply(plan);
        if let Ok(at) = self.unlinked.binary_search(&slot) {
            self.unlinked.remove(at);
        }
        self.changes += 1;
    }

    fn apply(&mut self, plan: &Plan) {
        let mut start = 0;
        for (layer, slot, end) in &plan.lists {
            self.set_links(*layer, *slot, &plan.links[start..*end]);
            start = *end;
        }
    }

    /// Reduces `candidates`, closest first, to at most `count` neighbors.
    fn select(&self, config: &HnswConfig, candidates: &mut Vec<Ranked<u32>>, count: usize) {
        if candidates.len() <= count {
            return;
        }
        if config.select_neighbors_strategy == SelectNeighborsStrategy::Heuristic {
            let mut selected: Vec<Ranked<u32>> = Vec::with_capacity(count);
            let mut passed_over = Vec::new();
            for candidate in candidates.iter() {
                if selected.len() == count {
                    break;
                }
                let redundant = selected.iter().any(|other| {
                    self.rank_between(candidate.1, other.1) < candidate.0
                        || self.vector(candidate.1) == self.vector(other.1)
                });
                if redundant {
                    passed_over.push(*candidate);
                } else {
                    selected.push(*candidate);
                }
            }
            selected.append(&mut passed_over);
            *candidates = selected;
        }
        candidates.truncate(count);
    }

    #[cfg(test)]
    pub fn dead_slots(&self) -> impl Iterator<Item = u32> {
        self.dead.iter().copied()
    }

    /// Whether enough vectors were removed to take them out of the graph.
    pub fn needs_sweep(&self) -> bool {
        self.dead.len() * SWEEP_FRACTION > self.linked()
    }

    /// Finds new links for the nodes that link to removed vectors. The
    /// neighbors of a removed vector stand in for it where fewer than half of
    /// the links would be left.
    pub fn plan_sweep(&self, config: &HnswConfig, plan: &mut Plan) {
        plan.clear();
        if self.dead.is_empty() {
            return;
        }
        let mut candidates = Vec::new();
        let mut sweep = |layer: usize, slot: u32| {
            let links = self.links(layer, slot);
            let live = || links.iter().copied().filter(|link| self.is_live(*link));
            let left = live().count();
            if left == links.len() {
                return;
            }
            let capacity = config.layer_capacity(layer);
            if left >= capacity / 2 {
                plan.push(layer, slot, live());
                return;
            }
            let mut others: Vec<u32> = links
                .iter()
                .filter(|link| !self.is_live(**link))
                .flat_map(|dead| self.links(layer, *dead).iter().copied())
                .filter(|link| *link != slot && self.is_live(*link))
                .chain(live())
                .collect();
            others.sort_unstable();
            others.dedup();
            candidates.clear();
            candidates.extend(
                others
                    .iter()
                    .map(|l| Ranked(self.rank_between(slot, *l), *l)),
            );
            candidates.sort_unstable();
            self.select(config, &mut candidates, capacity);
            plan.push(layer, slot, candidates.iter().map(|link| link.1));
        };
        self.live_slots().for_each(|slot| sweep(0, slot));
        for (layer, nodes) in self.upper.iter().enumerate() {
            let live = nodes.keys().filter(|slot| self.is_live(**slot));
            live.for_each(|slot| sweep(layer + 1, *slot));
        }
    }

    /// Takes the removed vectors out of the graph as planned.
    pub fn sweep(&mut self, plan: &Plan) {
        self.apply(plan);
        for slot in std::mem::take(&mut self.dead) {
            self.set_links(0, slot, &[]);
            for layer in &mut self.upper {
                layer.remove(&slot);
            }
            self.free.insert(slot);
        }
        while self.upper.pop_if(|layer| layer.is_empty()).is_some() {}
        if self.entry.is_some_and(|entry| !self.is_live(entry)) {
            self.entry = self.find_entry();
        }
    }

    /// Drops the graph, so that every vector is unlinked.
    pub fn unlink_all(&mut self) {
        self.changes += self.linked();
        self.free.extend(self.dead.drain(..));
        self.upper.clear();
        self.entry = None;
        for segment in &mut self.segments {
            segment.links = Vec::new();
        }
        self.unlinked = self.live_slots().collect();
    }
}
