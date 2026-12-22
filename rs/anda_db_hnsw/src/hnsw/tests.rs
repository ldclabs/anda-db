use super::*;
use crate::{BoxError, DistanceMetric, SelectNeighborsStrategy};
use cbor2::Value;
use std::{
    cell::RefCell,
    collections::{BTreeMap, HashMap, HashSet},
};

fn config(graph_threshold: usize) -> HnswConfig {
    HnswConfig {
        dimension: 2,
        max_connections: 4,
        ef_construction: 32,
        ef_search: 32,
        graph_threshold,
        ..Default::default()
    }
}

fn index_with(config: HnswConfig) -> HnswIndex {
    HnswIndex::try_new_seeded("test".into(), Some(config), 7).unwrap()
}

/// Index on a line, so that the neighbors of every point are obvious.
fn line(config: HnswConfig, count: u64) -> HnswIndex {
    let index = index_with(config);
    for id in 0..count {
        index.insert_f32(id, vec![id as f32, 0.0], 1).unwrap();
    }
    check(&index);
    index
}

fn ids(hits: &[(u64, f32)]) -> Vec<u64> {
    hits.iter().map(|hit| hit.0).collect()
}

/// Asserts everything the operations on a graph rely on.
fn check(index: &HnswIndex) {
    let state = index.state.read();
    let graph = &state.graph;
    let live: HashSet<u32> = graph.live_slots().collect();
    assert_eq!(live.len(), graph.slots.len());
    for (id, slot) in &graph.slots {
        assert!(live.contains(slot));
        assert_eq!(graph.node(*slot).id, *id);
        assert!(graph.node(*slot).stamp <= state.stats.version);
    }
    assert!(graph.unlinked.is_sorted_by(|a, b| a < b));
    assert!(graph.unlinked.iter().all(|slot| live.contains(slot)));

    let unlinked: HashSet<u32> = graph.unlinked.iter().copied().collect();
    let dead: HashSet<u32> = graph.dead_slots().collect();
    assert!(dead.is_disjoint(&live));
    let in_graph =
        |slot: &u32| dead.contains(slot) || live.contains(slot) && !unlinked.contains(slot);
    assert_eq!(
        graph.entry.is_none(),
        graph.linked() == 0 && dead.is_empty()
    );
    if let Some(entry) = &graph.entry {
        assert!(in_graph(entry));
        assert!(graph.upper.last().is_none_or(|top| top.contains_key(entry)));
    }
    assert!(graph.upper.last().is_none_or(|top| !top.is_empty()));
    for layer in 0..=graph.upper.len() {
        for slot in 0..graph.used() {
            let links = graph.links(layer, slot);
            assert!(links.len() <= index.config.layer_limit(layer));
            assert!(links.is_empty() || in_graph(&slot));
            let unique: HashSet<u32> = links.iter().copied().collect();
            assert_eq!(unique.len(), links.len(), "a link is listed twice");
            for link in links {
                assert!(*link != slot && in_graph(link));
                assert!(layer == 0 || graph.upper[layer - 1].contains_key(link));
            }
        }
    }
    for (below, above) in graph.upper.iter().zip(graph.upper.iter().skip(1)) {
        assert!(above.keys().all(|slot| below.contains_key(slot)));
    }
}

#[derive(Default, Clone)]
struct Store {
    metadata: Vec<u8>,
    objects: HashMap<HnswObject, Vec<u8>>,
}

impl Store {
    /// Flushes, and fails the write number `fail` after it took effect. The
    /// metadata is the last write.
    async fn flush_failing(
        &mut self,
        index: &HnswIndex,
        fail: Option<usize>,
    ) -> Result<FlushOutcome, HnswError> {
        let writes = RefCell::new(0);
        let write = || {
            let failed = fail == Some(*writes.borrow());
            *writes.borrow_mut() += 1;
            if failed {
                Err(BoxError::from("lost connection"))
            } else {
                Ok(())
            }
        };
        let objects = RefCell::new(&mut self.objects);
        let metadata = &mut self.metadata;
        let outcome = index
            .flush_with(
                5,
                4,
                async |data| {
                    *metadata = data;
                    write()
                },
                |object, data| {
                    objects.borrow_mut().insert(object, data);
                    std::future::ready(write())
                },
            )
            .await?;
        for object in &outcome.obsolete {
            assert!(self.objects.remove(object).is_some(), "{object:?}");
        }
        Ok(outcome)
    }

    async fn flush(&mut self, index: &HnswIndex) -> FlushOutcome {
        self.flush_failing(index, None).await.unwrap()
    }

    async fn load(&self) -> Result<HnswIndex, HnswError> {
        let index = HnswIndex::load_all(&self.metadata[..], 3, |object| {
            std::future::ready(Ok(self.objects.get(&object).cloned()))
        })
        .await?;
        check(&index);
        Ok(index)
    }

    fn links(&self) -> Vec<HnswObject> {
        let objects = self.objects.keys().copied();
        objects
            .filter(|object| matches!(object, HnswObject::Links { .. }))
            .collect()
    }
}

#[test]
fn invalid_configurations_are_rejected() {
    config(0).validate("test").unwrap();
    let invalid: [fn(&mut HnswConfig); 12] = [
        |config| config.dimension = 0,
        |config| config.dimension = HnswConfig::MAX_DIMENSION + 1,
        |config| config.max_layers = 0,
        |config| config.max_layers = HnswConfig::MAX_MAX_LAYERS + 1,
        |config| config.max_connections = 1,
        |config| config.max_connections = HnswConfig::MAX_MAX_CONNECTIONS + 1,
        |config| config.ef_construction = 0,
        |config| config.ef_construction = HnswConfig::MAX_EF_CONSTRUCTION + 1,
        |config| config.ef_search = 0,
        |config| config.ef_search = HnswConfig::MAX_EF_SEARCH + 1,
        |config| config.scale_factor = Some(0.0),
        |config| config.scale_factor = Some(f64::NAN),
    ];
    for change in invalid {
        let mut config = config(0);
        change(&mut config);
        let result = HnswIndex::try_new("test".into(), Some(config));
        assert!(matches!(result, Err(HnswError::Generic { .. })));
    }
}

/// Fields that an older release did not know, or that this one dropped.
#[test]
fn configurations_of_other_releases_are_readable() {
    let mut data = Vec::new();
    cbor2::to_writer(&HnswConfig::default(), &mut data).unwrap();
    let Value::Map(mut fields) = cbor2::from_slice(&data).unwrap() else {
        panic!("a configuration is a map");
    };
    fields.retain(|(key, _)| *key != "graph_threshold".into());
    fields.push(("reconnect_on_delete".into(), true.into()));
    let data = cbor2::to_vec(&Value::Map(fields)).unwrap();
    let config: HnswConfig = cbor2::from_slice(&data).unwrap();
    assert_eq!(config, HnswConfig::default());
}

#[test]
fn invalid_vectors_and_queries_are_rejected() {
    for threshold in [0, 100] {
        let index = line(config(threshold), 3);
        assert!(matches!(
            index.insert_f32(9, vec![1.0], 1),
            Err(HnswError::DimensionMismatch {
                expected: 2,
                got: 1,
                ..
            })
        ));
        for bad in [f32::NAN, f32::INFINITY, 1e30] {
            assert!(index.insert_f32(9, vec![bad, 0.0], 1).is_err());
            assert!(index.search_f32(&[bad, 0.0], 1).is_err());
            assert!(index.search_f32_in_ids(&[bad, 0.0], 1, &[1]).is_err());
        }
        assert!(matches!(
            index.insert_f32(1, vec![1.0, 1.0], 1),
            Err(HnswError::AlreadyExists { id: 1, .. })
        ));
        assert!(!index.remove(9, 1));
        assert_eq!(index.stats().insert_count, 3);
        assert_eq!(index.stats().version, 4);

        assert!(index.search_f32(&[0.0], 1).is_err());
        assert!(index.search_f32(&[0.0], 0).unwrap().is_empty());
        let limit = HnswConfig::MAX_EF_SEARCH;
        assert_eq!(index.search_f32(&[0.0, 0.0], limit).unwrap().len(), 3);
        assert!(index.search_f32(&[0.0, 0.0], limit + 1).is_err());
        for ef in [0, limit + 1] {
            let options = SearchOptions {
                ef_search: Some(ef),
            };
            let result = index.search_f32_with_options(&[0.0, 0.0], 1, options);
            assert!(result.is_err());
        }
        assert!(index.get_vector(9).is_none());
        let expected = [2.0, 0.0].map(bf16::from_f32).to_vec();
        assert_eq!(index.get_vector(2), Some(expected));
    }
}

#[test]
fn results_are_exact_distances_in_ascending_order() {
    for metric in [
        DistanceMetric::Euclidean,
        DistanceMetric::Cosine,
        DistanceMetric::InnerProduct,
        DistanceMetric::Manhattan,
    ] {
        for threshold in [0, 100] {
            let index = index_with(HnswConfig {
                distance_metric: metric,
                ..config(threshold)
            });
            for id in 1..=20u64 {
                let vector = vec![id as f32, 21.0 - id as f32];
                index.insert_f32(id, vector, id).unwrap();
            }
            let query = [3.0, 1.0];
            let hits = index.search_f32(&query, 20).unwrap();
            assert_eq!(hits.len(), 20);
            assert!(hits.is_sorted_by(|a, b| (a.1, a.0) < (b.1, b.0)));
            for (id, distance) in &hits {
                let vector = index.get_vector(*id).unwrap();
                assert_eq!(*distance, metric.compute_mixed(&query, &vector).unwrap());
            }
            let all: Vec<u64> = (0..30).collect();
            assert_eq!(index.search_f32_in_ids(&query, 20, &all).unwrap(), hits);
            let some = index.search_f32_in_ids(&query, 2, &[4, 40, 9, 17]).unwrap();
            let expected = hits.iter().filter(|hit| [4, 9, 17].contains(&hit.0));
            assert_eq!(some, expected.take(2).copied().collect::<Vec<_>>());
            let stored = query.map(bf16::from_f32);
            assert_eq!(index.search(&stored, 20).unwrap(), hits);
            assert_eq!(index.stats().search_count, 2);
        }
    }
}

#[test]
fn equal_distances_are_ordered_by_id_before_truncation() {
    for threshold in [0, 10] {
        let index = index_with(config(threshold));
        // The squared distances differ by one ULP, but both distances round to 1.
        index.insert_f32(9, vec![1.0, 0.0], 1).unwrap();
        index.insert_f32(3, vec![1.0, 0.00035], 1).unwrap();
        index.insert_f32(1, vec![1.0, 0.0], 1).unwrap();
        let query = [0.0, 0.0];
        let expected = [(1, 1.0), (3, 1.0)];
        assert_eq!(index.search_f32(&query, 1).unwrap(), expected[..1]);
        assert_eq!(index.search_f32(&query, 2).unwrap(), expected);
        assert_eq!(
            index.search_f32_in_ids(&query, 2, &[9, 3, 1]).unwrap(),
            expected
        );
    }
}

/// Candidates are turned down early, which must not change what is found among
/// distances that differ by the last bit or not at all.
#[test]
fn close_calls_are_decided_by_distance_and_id() {
    let mut random = StdRng::seed_from_u64(5);
    let index = index_with(config(1000));
    let query = [0.0, 0.0];
    let mut expected = Vec::new();
    for id in 0..400u64 {
        let id = id * 7919 % 400;
        let vector = [1.0, random.random_range(0..12) as f32 * 1e-4].map(bf16::from_f32);
        index.insert(id, vector.to_vec(), 1).unwrap();
        let distance = DistanceMetric::Euclidean.compute_mixed(&query, &vector);
        expected.push((id, distance.unwrap()));
    }
    expected.sort_by(|a, b| a.1.total_cmp(&b.1).then(a.0.cmp(&b.0)));
    assert!(expected[0].1 < expected[399].1);
    let all: Vec<u64> = (0..400).rev().collect();
    for top_k in [1, 2, 7, 50, 200, 399, 400] {
        let hits = &expected[..top_k];
        assert_eq!(index.search_f32(&query, top_k).unwrap(), hits);
        assert_eq!(index.search_f32_in_ids(&query, top_k, &all).unwrap(), hits);
    }
}

#[tokio::test]
async fn shrinking_to_the_threshold_restores_exact_search() {
    let index = line(
        HnswConfig {
            max_layers: 1,
            ..config(40)
        },
        80,
    );
    for id in 20..60 {
        assert!(index.remove(id, 2));
    }
    let mut store = Store::default();
    store.flush(&index).await;
    let loaded = store.load().await.unwrap();
    for index in [&index, &loaded] {
        assert_eq!(index.len(), 40);
        assert_eq!(index.search_f32(&[79.0, 0.0], 1).unwrap(), [(79, 0.0)]);

        // No search uses the graph now, so new vectors wait until one does.
        let linked = || index.state.read().graph.linked();
        assert_eq!(linked(), 40);
        assert!(index.remove(79, 3));
        index.insert_f32(100, vec![100.0, 0.0], 3).unwrap();
        assert_eq!(linked(), 39);
        assert_eq!(index.search_f32(&[100.0, 0.0], 1).unwrap(), [(100, 0.0)]);
        index.insert_f32(101, vec![101.0, 0.0], 3).unwrap();
        assert_eq!(linked(), 41);
        check(index);
    }
}

/// The graph appears above the threshold, takes over step by step, and goes
/// again when few vectors are left.
#[test]
fn graph_comes_and_goes_with_the_number_of_vectors() {
    let index = line(config(40), 40);
    let linked = |index: &HnswIndex| index.state.read().graph.linked();
    assert_eq!(linked(&index), 0);
    for id in 40..80 {
        index.insert_f32(id, vec![id as f32, 0.0], 1).unwrap();
        assert_eq!(linked(&index), (id as usize - 39) * 2);
        let hits = index.search_f32(&[id as f32, 0.0], 3).unwrap();
        assert_eq!(ids(&hits), [id, id - 1, id - 2]);
        check(&index);
    }
    assert_eq!(linked(&index), 80);
    index.insert_f32(80, vec![80.0, 0.0], 1).unwrap();
    assert_eq!(linked(&index), 81);

    for id in 0..81 {
        assert!(index.remove(id, 1));
        check(&index);
        if id < 78 {
            let hits = index.search_f32(&[0.0, 0.0], 3).unwrap();
            assert_eq!(ids(&hits), [id + 1, id + 2, id + 3]);
        }
    }
    assert!(index.is_empty());
    assert!(index.search_f32(&[0.0, 0.0], 3).unwrap().is_empty());
    let state = index.state.read();
    assert!(state.graph.entry.is_none());
    drop(state);
    index.insert_f32(1, vec![1.0, 0.0], 1).unwrap();
    assert_eq!(index.stats().num_elements, 1);
    check(&index);
}

/// Many copies of a vector must not crowd out the links to a different one.
#[test]
fn duplicate_vectors_do_not_isolate_a_distinct_one() {
    for metric in [DistanceMetric::Euclidean, DistanceMetric::Cosine] {
        let index = index_with(HnswConfig {
            distance_metric: metric,
            ..config(0)
        });
        for id in 0..60 {
            index.insert_f32(id, vec![1.0, 1.0], 1).unwrap();
        }
        index.insert_f32(60, vec![2.0, 1.0], 1).unwrap();
        for id in 61..120 {
            index.insert_f32(id, vec![1.0, 1.0], 1).unwrap();
        }
        check(&index);
        let hits = index.search_f32(&[2.0, 1.0], 1).unwrap();
        assert_eq!(ids(&hits), [60], "{metric:?}");
    }
}

#[test]
fn seeded_construction_is_reproducible() {
    let (a, b) = (line(config(0), 200), line(config(0), 200));
    let (a, b) = (a.state.read(), b.state.read());
    assert!(!a.graph.upper.is_empty());
    assert_eq!(a.graph.entry, b.graph.entry);
    assert_eq!(a.graph.upper, b.graph.upper);
    for slot in 0..200 {
        assert_eq!(a.graph.links(0, slot), b.graph.links(0, slot));
    }
}

/// Runs random writes, flushes, failed flushes and restarts next to a map.
#[tokio::test]
async fn random_operations_match_a_model() {
    let (mut found, mut wanted) = (0, 0);
    for seed in 0..12u64 {
        let mut random = StdRng::seed_from_u64(seed);
        let config = HnswConfig {
            max_connections: 6,
            select_neighbors_strategy: if seed % 4 == 3 {
                SelectNeighborsStrategy::Simple
            } else {
                SelectNeighborsStrategy::Heuristic
            },
            ..config([0, 30, 150][seed as usize % 3])
        };
        let mut index = index_with(config);
        let mut store = Store::default();
        store.flush(&index).await;
        let mut model: BTreeMap<u64, [f32; 2]> = BTreeMap::new();
        let mut stored = model.clone();
        for step in 0..700 {
            // Grows, then shrinks, then stays about the same.
            let insert = [0.85, 0.15, 0.5][step / 100 % 3];
            let id = random.random_range(0..400u64);
            match random.random::<f64>() {
                p if p < 0.03 => {
                    let fail = random.random_range(0..4);
                    let before = store.metadata.clone();
                    let failed = store.flush_failing(&index, Some(fail)).await.is_err();
                    if !failed || store.metadata != before {
                        stored = model.clone();
                    }
                    if failed && random.random() {
                        index = store.load().await.unwrap();
                        model = stored.clone();
                    }
                }
                p if p < 0.08 => {
                    store.flush(&index).await;
                    assert!(!index.has_pending_flush());
                    stored = model.clone();
                }
                p if p < 0.1 => {
                    index = store.load().await.unwrap();
                    model = stored.clone();
                }
                _ if random.random::<f64>() < insert => {
                    let vector = [random.random::<f32>(), random.random()]
                        .map(|v| bf16::from_f32(v * 100.0).to_f32());
                    index.remove(id, 1);
                    index.insert_f32(id, vector.to_vec(), 1).unwrap();
                    model.insert(id, vector);
                }
                _ => assert_eq!(index.remove(id, 1), model.remove(&id).is_some()),
            }
            if step % 10 != 0 {
                continue;
            }
            check(&index);
            assert_eq!(index.node_ids(), model.keys().copied().collect::<Vec<_>>());
            let query = [
                random.random::<f32>() * 100.0,
                random.random::<f32>() * 100.0,
            ];
            let distance = |v: &[f32; 2]| (v[0] - query[0]).hypot(v[1] - query[1]);
            let mut expected: Vec<f32> = model.values().map(distance).collect();
            expected.sort_unstable_by(f32::total_cmp);
            expected.truncate(5);
            let hits = index.search_f32(&query, 5).unwrap();
            assert_eq!(hits.len(), expected.len(), "seed {seed}, step {step}");
            for (id, got) in &hits {
                assert!((distance(&model[id]) - got).abs() < 1e-3);
            }
            wanted += hits.len();
            let limit = expected.last().map_or(0.0, |last| last + 1e-3);
            found += hits.iter().filter(|hit| hit.1 <= limit).count();
        }
    }
    // The graph is approximate, and random after a restart.
    assert!(found * 1000 >= wanted * 995, "found {found} of {wanted}");
}

#[tokio::test]
async fn flush_writes_only_what_changed() {
    let config = HnswConfig {
        dimension: 256,
        ..config(1000)
    };
    let vector = |id: u64| {
        let mut vector = vec![0.0; 256];
        vector[id as usize % 256] = 1.0 + id as f32;
        vector
    };
    let index = index_with(config);
    let slots = index.state.read().graph.segment_slots() as u64;
    assert_eq!(slots, 512);
    assert!(index.has_pending_flush());
    let mut store = Store::default();
    assert!(store.flush(&index).await.saved);
    assert!(store.objects.is_empty());
    assert!(!index.has_pending_flush());

    for id in 0..2 * slots {
        index.insert_f32(id, vector(id), 1).unwrap();
    }
    store.flush(&index).await;
    // Vectors are above the threshold by 24, of which each links two.
    assert_eq!(store.objects.len(), 3);
    assert_eq!(store.links().len(), 1);
    let saved = index.stats();
    assert_eq!(saved.last_saved, 5);

    // One more vector goes to a new segment, and the links can wait.
    index.insert_f32(5000, vector(0), 1).unwrap();
    let outcome = store.flush(&index).await;
    assert_eq!(outcome.obsolete, []);
    assert_eq!(store.objects.len(), 4);
    // A removal rewrites the segment, so that the vector is gone.
    let links = store.links();
    assert!(index.remove(3, 1));
    let outcome = store.flush(&index).await;
    assert!(matches!(
        outcome.obsolete[..],
        [HnswObject::Vectors { segment: 0, .. }]
    ));
    assert_eq!(store.links(), links);
    let unchanged = store.flush(&index).await;
    assert_eq!(unchanged, FlushOutcome::default());

    let loaded = store.load().await.unwrap();
    assert_eq!(loaded.node_ids(), index.node_ids());
    assert_eq!(loaded.stats(), index.stats());
    assert!(!loaded.has_pending_flush());
    // Only the vectors that the stored links are too old for wait again.
    let linked = loaded.state.read().graph.linked();
    assert!((40..=48).contains(&linked), "{linked}");
    for id in [0, 700, 5000] {
        let vector = index.get_vector(id).unwrap();
        assert_eq!(loaded.search(&vector, 1).unwrap()[0].1, 0.0);
    }

    // Vectors already waiting when the links were saved are not new changes.
    let mut restarted = store.clone();
    assert!(loaded.remove(900, 1));
    assert!(restarted.flush(&loaded).await.saved);
    assert_eq!(restarted.links(), links);

    // The links are stored again once enough of them changed.
    for id in 6000..6300 {
        index.insert_f32(id, vector(id), 1).unwrap();
    }
    let outcome = store.flush(&index).await;
    assert!(outcome.obsolete.contains(&links[0]));
    assert_eq!(store.links().len(), 1);
    assert_eq!(store.load().await.unwrap().state.read().graph.linked(), 649);

    // An empty index keeps nothing but its metadata.
    for id in index.node_ids() {
        index.remove(id, 1);
    }
    store.flush(&index).await;
    assert!(store.objects.is_empty());
    assert!(store.load().await.unwrap().is_empty());
}

#[tokio::test]
async fn failed_flush_can_be_retried_and_excludes_writes() {
    let index = line(config(0), 50);
    let mut store = Store::default();
    for fail in 0..3 {
        assert!(store.flush_failing(&index, Some(fail)).await.is_err());
        assert!(index.has_pending_flush());
    }
    store.flush(&index).await;
    assert_eq!(store.load().await.unwrap().node_ids(), index.node_ids());

    // A write during a flush is a mistake of the caller. The flush does not
    // commit a mix of two states, even when all objects were encoded upfront.
    for (threshold, concurrency) in [(0, 1), (0, HnswIndex::DEFAULT_CONCURRENCY), (1000, 1)] {
        let index = line(config(threshold), 50);
        let result = index
            .flush_with(
                1,
                concurrency,
                async |_| panic!("the flush must not commit"),
                async |_, _| {
                    let _ = index.insert_f32(100, vec![0.5, 0.0], 1);
                    Ok(())
                },
            )
            .await;
        assert!(result.is_err());
        assert!(index.has_pending_flush());
    }

    // A second concurrent flush fails without disturbing the active one.
    let index = line(config(0), 20);
    let result = index
        .flush_with(
            1,
            HnswIndex::DEFAULT_CONCURRENCY,
            async |_| Ok(()),
            async |_, _| {
                let nested = index
                    .flush_with(
                        1,
                        1,
                        async |_| panic!("nested flush must not commit"),
                        async |_, _| panic!("nested flush must not write"),
                    )
                    .await;
                assert!(nested.is_err());
                Ok(())
            },
        )
        .await;
    assert!(result.unwrap().saved);
    assert!(!index.has_pending_flush());
}

/// Links can be derived from the vectors, so losing them loses nothing.
#[tokio::test]
async fn unreadable_links_are_built_again() {
    let index = line(config(0), 60);
    let mut store = Store::default();
    store.flush(&index).await;
    let links = store.links()[0];
    for data in [None, Some(vec![0xff]), Some(vec![0x80])] {
        let mut store = store.clone();
        match data {
            Some(data) => store.objects.insert(links, data),
            None => store.objects.remove(&links),
        };
        let loaded = store.load().await.unwrap();
        assert_eq!(loaded.state.read().graph.linked(), 0);
        let hits = loaded.search_f32(&[30.2, 0.0], 3).unwrap();
        assert_eq!(ids(&hits), [30, 31, 29]);
        // Even without another insert a flush should retire the discarded snapshot.
        assert!(loaded.has_pending_flush());
        let mut repaired = store.clone();
        let without_inserts = repaired.load().await.unwrap();
        assert!(repaired.flush(&without_inserts).await.saved);
        assert!(repaired.links().is_empty());
        assert!(!repaired.load().await.unwrap().has_pending_flush());

        for id in 60..130 {
            loaded.insert_f32(id, vec![id as f32, 0.0], 1).unwrap();
        }
        assert_eq!(loaded.state.read().graph.linked(), 130);
        check(&loaded);
        // The next flush writes fresh links instead of keeping the broken reference.
        let outcome = store.flush(&loaded).await;
        assert!(outcome.saved);
        assert_eq!(store.links().len(), 1);
        assert_ne!(store.links()[0], links);
        let reloaded = store.load().await.unwrap();
        assert_eq!(reloaded.state.read().graph.linked(), 130);
    }
}

/// A sweep gives the survivors new links. A restart must not go back to links
/// from before it, in which they are cut off from each other.
#[tokio::test]
async fn stale_links_do_not_hide_survivors_after_reload() {
    let index = line(
        HnswConfig {
            max_layers: 1,
            ..config(0)
        },
        40,
    );
    let mut store = Store::default();
    store.flush(&index).await;
    for id in 1..39 {
        assert!(index.remove(id, 2));
    }
    let query = [39.0, 0.0];
    assert_eq!(index.search_f32(&query, 1).unwrap(), [(39, 0.0)]);
    store.flush(&index).await;
    let loaded = store.load().await.unwrap();
    assert_eq!(loaded.search_f32(&query, 1).unwrap(), [(39, 0.0)]);
    loaded.insert_f32(40, vec![40.0, 0.0], 3).unwrap();
    check(&loaded);
    assert_eq!(loaded.state.read().graph.linked(), 3);
}

#[tokio::test]
async fn deletions_across_restarts_eventually_rewrite_links() {
    let index = line(config(0), 400);
    let mut store = Store::default();
    store.flush(&index).await;
    let original_links = store.links()[0];

    for id in 0..20 {
        assert!(index.remove(id, 2));
    }
    store.flush(&index).await;
    assert_eq!(store.links(), [original_links]);

    let loaded = store.load().await.unwrap();
    for id in 20..30 {
        assert!(loaded.remove(id, 3));
    }
    let outcome = store.flush(&loaded).await;
    assert!(outcome.obsolete.contains(&original_links));
    assert_eq!(store.links().len(), 1);
    assert_ne!(store.links()[0], original_links);
    let reloaded = store.load().await.unwrap();
    assert_eq!(reloaded.len(), 370);
    assert_eq!(reloaded.state.read().graph.linked(), 370);
}

#[tokio::test]
async fn invalid_vectors_objects_are_errors() {
    let index = line(config(0), 20);
    let mut store = Store::default();
    store.flush(&index).await;
    let is_vectors = |object: &&HnswObject| matches!(object, HnswObject::Vectors { .. });
    let vectors = *store.objects.keys().find(is_vectors).unwrap();

    let mut missing = store.clone();
    missing.objects.remove(&vectors);
    assert!(missing.load().await.is_err());
    let mut metadata = store.clone();
    metadata.metadata.truncate(10);
    assert!(metadata.load().await.is_err());

    // A segment from an earlier flush can be well-formed but lack a vector.
    let mut stale = store.clone();
    index.insert_f32(20, vec![20.0, 0.0], 1).unwrap();
    stale.flush(&index).await;
    let latest = *stale.objects.keys().find(is_vectors).unwrap();
    stale
        .objects
        .insert(latest, store.objects[&vectors].clone());
    assert!(stale.load().await.is_err());

    let Value::Map(columns) = cbor2::from_slice(&store.objects[&vectors]).unwrap() else {
        panic!("an object with vectors is a map");
    };
    let int = |v: u64| Value::from(v);
    for (name, value) in [
        ("offsets", Value::Array((0..19).map(int).collect())),
        ("offsets", Value::Array((0..20).rev().map(int).collect())),
        ("offsets", Value::Array((5000..5020).map(int).collect())),
        ("ids", Value::Array(vec![int(1); 20])),
        ("ids", Value::Array(vec![])),
        ("stamps", Value::Array(vec![int(0); 20])),
        ("stamps", Value::Array(vec![int(index.stats().version); 20])),
        ("vectors", Value::Bytes(vec![0; 79])),
        ("vectors", Value::Bytes(vec![0; 78])),
        ("vectors", Value::Bytes(vec![0xff; 80])),
    ] {
        let mut columns = columns.clone();
        let column = columns.iter_mut().find(|(key, _)| *key == name.into());
        column.unwrap().1 = value;
        let mut store = store.clone();
        let data = cbor2::to_vec(&Value::Map(columns)).unwrap();
        store.objects.insert(vectors, data);
        let result = store.load().await;
        assert!(
            matches!(result, Err(HnswError::Serialization { .. })),
            "{name}"
        );
    }

    let failing = HnswIndex::load_all(&store.metadata[..], 1, async |_| {
        Err(BoxError::from("lost connection"))
    });
    assert!(failing.await.is_err());
}

/// Builds the objects of a release before 0.15. The fixtures of `anda_db` are
/// written by such releases.
fn legacy_store(vectors: &[(u64, Value)], removed: &[u64]) -> Store {
    let map = |fields: Vec<(&str, Value)>| {
        Value::Map(fields.into_iter().map(|(k, v)| (k.into(), v)).collect())
    };
    let metadata = line(config(20), 0).metadata();
    let metadata: Value = cbor2::from_slice(&cbor2::to_vec(&metadata).unwrap()).unwrap();
    let removed_nodes = removed.iter().map(|id| Value::from(*id)).collect();
    let root = map(vec![
        ("entry_point", Value::Array(vec![1u64.into(), 0u64.into()])),
        ("metadata", metadata),
        ("removed_nodes", Value::Array(removed_nodes)),
    ]);
    let ids: croaring::Treemap = vectors.iter().map(|(id, _)| *id).chain([999]).collect();
    let ids = Value::Bytes(ids.serialize::<croaring::Portable>());
    let mut store = Store {
        metadata: cbor2::to_vec(&root).unwrap(),
        ..Default::default()
    };
    let object = |object, value: &Value| (object, cbor2::to_vec(value).unwrap());
    store.objects.extend([object(HnswObject::LegacyIds, &ids)]);
    for (id, vector) in vectors {
        let node = map(vec![
            ("i", (*id).into()),
            ("l", 0u64.into()),
            ("vec", vector.clone()),
            ("n", Value::Array(vec![Value::Array(vec![])])),
            ("v", 1u64.into()),
            ("g", 1u64.into()),
        ]);
        let id = HnswObject::LegacyNode { id: *id };
        store.objects.extend([object(id, &node)]);
    }
    for id in removed {
        let id = HnswObject::LegacyNode { id: *id };
        store.objects.extend([object(id, &map(vec![]))]);
    }
    store
}

#[tokio::test]
async fn indexes_of_older_releases_are_converted() {
    // Vectors were arrays of bit patterns, and later byte strings.
    let vectors: Vec<(u64, Value)> = (1..=30u64)
        .map(|id| {
            let vector = [bf16::from_f32(id as f32), bf16::ONE];
            let vector = if id % 2 == 0 {
                Value::Array(vector.iter().map(|v| Value::from(v.to_bits())).collect())
            } else {
                Value::Bytes(vector.iter().flat_map(|v| v.to_le_bytes()).collect())
            };
            (id, vector)
        })
        .collect();
    let mut store = legacy_store(&vectors, &[77]);
    // Those releases tolerated that a vector is missing, here the one of 999.
    let index = store.load().await.unwrap();
    assert_eq!(index.node_ids(), (1..=30).collect::<Vec<_>>());
    let hits = index.search_f32(&[4.1, 1.0], 2).unwrap();
    assert_eq!(ids(&hits), [4, 5]);
    assert!(index.has_pending_flush());

    // The first flush replaces every object.
    store
        .objects
        .insert(HnswObject::LegacyNode { id: 999 }, Vec::new());
    let outcome = store.flush(&index).await;
    assert_eq!(outcome.obsolete.len(), 33);
    assert_eq!(store.objects.len(), 1);
    let loaded = store.load().await.unwrap();
    assert_eq!(loaded.node_ids(), index.node_ids());
    assert_eq!(loaded.search_f32(&[4.1, 1.0], 2).unwrap(), hits);
    assert!(!loaded.has_pending_flush());

    let empty = legacy_store(&[], &[]).load().await.unwrap();
    assert!(empty.is_empty() && empty.has_pending_flush());
    // A vector that is not valid any more is skipped, a broken object is not.
    let huge = Value::Bytes(
        [1e30, 0.0]
            .map(bf16::from_f32)
            .map(|v| v.to_le_bytes())
            .concat(),
    );
    let skipped = legacy_store(&[(1, huge)], &[]).load().await.unwrap();
    assert!(skipped.is_empty());
    let odd = Value::Bytes(vec![0; 3]);
    assert!(legacy_store(&[(1, odd)], &[]).load().await.is_err());
    let short = Value::Bytes(vec![0; 2]);
    assert!(legacy_store(&[(1, short)], &[]).load().await.is_err());
    let nonfinite = Value::Bytes(vec![0xff; 4]);
    assert!(legacy_store(&[(1, nonfinite)], &[]).load().await.is_err());
    let mut swapped = legacy_store(&vectors, &[]);
    let other = swapped.objects[&HnswObject::LegacyNode { id: 2 }].clone();
    swapped
        .objects
        .insert(HnswObject::LegacyNode { id: 1 }, other);
    assert!(swapped.load().await.is_err());
    store.objects.clear();
    let mut without_ids = legacy_store(&[], &[]);
    without_ids.objects.clear();
    assert!(without_ids.load().await.is_err());
}

/// Searches run while vectors are inserted, linked, removed and swept.
#[test]
fn searches_run_next_to_writes() {
    let index = line(config(0), 100);
    std::thread::scope(|scope| {
        let writers: Vec<_> = (1..=2u64)
            .map(|writer| {
                let index = &index;
                scope.spawn(move || {
                    for round in 0..300 {
                        let id = writer * 1000 + round;
                        let vector = vec![id as f32, 50.0];
                        index.insert_f32(id, vector, 1).unwrap();
                        if round % 3 > 0 {
                            assert!(index.remove(id - 1, 1));
                        }
                    }
                })
            })
            .collect();
        while !writers.iter().all(|writer| writer.is_finished()) {
            let hits = index.search_f32(&[42.2, 0.0], 3).unwrap();
            assert_eq!(ids(&hits), [42, 43, 41]);
        }
    });
    check(&index);
    assert_eq!(index.len(), 100 + 2 * 100);
}
