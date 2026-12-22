//! Quantified recall tests for the HNSW index.
//!
//! HNSW is an *approximate* nearest-neighbour structure: returning results is
//! not the same as returning good results, so correctness must be asserted
//! statistically. These tests build indexes over deterministic random
//! vectors, compute exact ground truth by brute force over the same
//! bf16-rounded data, and assert `recall@k` stays above a floor — before and
//! after deletions and a persistence round-trip. `graph_threshold` is 0
//! throughout: below the threshold a search is exact.
//!
//! A hit is counted with the standard epsilon tolerance used by
//! ann-benchmarks: a returned neighbour also counts if its true distance is
//! within a tiny factor of the k-th ground-truth distance, so exact ties at
//! the boundary (common with bf16 rounding) are not punished.

use anda_db_hnsw::{DistanceMetric, HnswConfig, HnswIndex, half::bf16};
use std::collections::{BTreeMap, HashMap};

/// Deterministic SplitMix64; keeps the test independent of `rand` versions.
struct SplitMix64(u64);

impl SplitMix64 {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E3779B97F4A7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D049BB133111EB);
        z ^ (z >> 31)
    }

    /// Uniform f32 in [0, 1).
    fn next_f32(&mut self) -> f32 {
        (self.next_u64() >> 40) as f32 / (1u64 << 24) as f32
    }

    /// A vector rounded through bf16, exactly as the index stores it.
    fn next_vector(&mut self, dim: usize) -> Vec<f32> {
        (0..dim)
            .map(|_| bf16::from_f32(self.next_f32()).to_f32())
            .collect()
    }
}

fn distance(metric: DistanceMetric, a: &[f32], b: &[f32]) -> f32 {
    match metric {
        DistanceMetric::Euclidean => a
            .iter()
            .zip(b)
            .map(|(x, y)| (x - y) * (x - y))
            .sum::<f32>()
            .sqrt(),
        DistanceMetric::Cosine => {
            let dot: f32 = a.iter().zip(b).map(|(x, y)| x * y).sum();
            let na: f32 = a.iter().map(|x| x * x).sum::<f32>().sqrt();
            let nb: f32 = b.iter().map(|x| x * x).sum::<f32>().sqrt();
            if na < f32::EPSILON || nb < f32::EPSILON {
                1.0
            } else {
                1.0 - dot / (na * nb)
            }
        }
        DistanceMetric::InnerProduct => -a.iter().zip(b).map(|(x, y)| x * y).sum::<f32>(),
        DistanceMetric::Manhattan => a.iter().zip(b).map(|(x, y)| (x - y).abs()).sum(),
    }
}

/// Exact k nearest neighbours by brute force; returns ids and the k-th distance.
fn ground_truth(
    metric: DistanceMetric,
    data: &BTreeMap<u64, Vec<f32>>,
    query: &[f32],
    k: usize,
) -> (Vec<u64>, f32) {
    let mut scored: Vec<(u64, f32)> = data
        .iter()
        .map(|(id, v)| (*id, distance(metric, query, v)))
        .collect();
    scored.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap().then(a.0.cmp(&b.0)));
    scored.truncate(k);
    let kth = scored.last().map(|(_, d)| *d).unwrap_or(0.0);
    (scored.into_iter().map(|(id, _)| id).collect(), kth)
}

/// recall@k of one result list, with epsilon tolerance for boundary ties.
fn recall_at_k(
    metric: DistanceMetric,
    data: &BTreeMap<u64, Vec<f32>>,
    query: &[f32],
    results: &[(u64, f32)],
    k: usize,
) -> f64 {
    let (truth, kth) = ground_truth(metric, data, query, k);
    let threshold = kth + kth.abs() * 0.001 + 1e-6;
    let hits = results
        .iter()
        .take(k)
        .filter(|(id, _)| {
            truth.contains(id)
                || data
                    .get(id)
                    .is_some_and(|v| distance(metric, query, v) <= threshold)
        })
        .count();
    hits as f64 / k as f64
}

struct Bench {
    index: HnswIndex,
    data: BTreeMap<u64, Vec<f32>>,
    queries: Vec<Vec<f32>>,
    metric: DistanceMetric,
    k: usize,
}

impl Bench {
    fn build(metric: DistanceMetric, n: usize, dim: usize, num_queries: usize, seed: u64) -> Self {
        Self::build_with(
            HnswConfig {
                dimension: dim,
                distance_metric: metric,
                graph_threshold: 0,
                ..Default::default()
            },
            n,
            num_queries,
            seed,
        )
    }

    fn build_with(config: HnswConfig, n: usize, num_queries: usize, seed: u64) -> Self {
        let dim = config.dimension;
        let metric = config.distance_metric;
        let index = HnswIndex::try_new_seeded("recall".to_string(), Some(config), seed)
            .expect("valid config");
        let mut rng = SplitMix64(seed);
        let mut data = BTreeMap::new();
        for id in 1..=(n as u64) {
            let v = rng.next_vector(dim);
            index.insert_f32(id, v.clone(), id).expect("insert failed");
            data.insert(id, v);
        }
        let queries = (0..num_queries).map(|_| rng.next_vector(dim)).collect();
        Bench {
            index,
            data,
            queries,
            metric,
            k: 10,
        }
    }

    /// Average and minimum recall@k over all queries.
    fn measure(&self, index: &HnswIndex) -> (f64, f64) {
        let mut total = 0.0;
        let mut min: f64 = 1.0;
        for query in &self.queries {
            let results = index.search_f32(query, self.k).expect("search failed");
            assert!(
                results.len() <= self.k,
                "search returned more than top_k results"
            );
            for (id, dist) in &results {
                assert!(dist.is_finite(), "non-finite distance for doc {id}");
                assert!(self.data.contains_key(id), "ghost doc {id} in results");
            }
            let r = recall_at_k(self.metric, &self.data, query, &results, self.k);
            total += r;
            min = min.min(r);
        }
        (total / self.queries.len() as f64, min)
    }
}

#[test]
fn euclidean_recall_at_10_meets_floor() {
    let bench = Bench::build(DistanceMetric::Euclidean, 1000, 32, 50, 42);
    let (avg, min) = bench.measure(&bench.index);
    println!("euclidean: avg recall@10 = {avg:.4}, min = {min:.4}");
    assert!(avg >= 0.95, "average recall@10 too low: {avg:.4}");
    assert!(min >= 0.60, "worst-case recall@10 too low: {min:.4}");
}

#[test]
fn cosine_recall_at_10_meets_floor() {
    let bench = Bench::build(DistanceMetric::Cosine, 800, 24, 40, 7);
    let (avg, min) = bench.measure(&bench.index);
    println!("cosine: avg recall@10 = {avg:.4}, min = {min:.4}");
    assert!(avg >= 0.95, "average recall@10 too low: {avg:.4}");
    assert!(min >= 0.60, "worst-case recall@10 too low: {min:.4}");
}

#[test]
fn inner_product_and_manhattan_recall_at_10_meet_floor() {
    for metric in [DistanceMetric::InnerProduct, DistanceMetric::Manhattan] {
        let bench = Bench::build(metric, 1000, 32, 50, 42);
        let (avg, min) = bench.measure(&bench.index);
        println!("{metric:?}: avg recall@10 = {avg:.4}, min = {min:.4}");
        assert!(
            avg >= 0.95,
            "{metric:?} average recall@10 too low: {avg:.4}"
        );
        assert!(
            min >= 0.60,
            "{metric:?} worst-case recall@10 too low: {min:.4}"
        );
    }
}

#[test]
fn negative_distance_boundary_ties_count_as_hits() {
    let data = BTreeMap::from([(1, vec![10.0]), (2, vec![10.0])]);
    assert_eq!(
        recall_at_k(
            DistanceMetric::InnerProduct,
            &data,
            &[1.0],
            &[(2, -10.0)],
            1
        ),
        1.0
    );
}

#[test]
fn clustered_signed_vectors_retain_recall_after_deletion() {
    for metric in [
        DistanceMetric::Euclidean,
        DistanceMetric::Cosine,
        DistanceMetric::InnerProduct,
        DistanceMetric::Manhattan,
    ] {
        let mut rng = SplitMix64(2026);
        let centers: Vec<Vec<f32>> = (0..8)
            .map(|_| (0..32).map(|_| rng.next_f32() * 2.0 - 1.0).collect())
            .collect();
        let index = HnswIndex::try_new_seeded(
            "clustered".into(),
            Some(HnswConfig {
                dimension: 32,
                distance_metric: metric,
                graph_threshold: 0,
                ..Default::default()
            }),
            42,
        )
        .unwrap();
        let mut data = BTreeMap::new();
        for id in 0..512 {
            let vector: Vec<_> = centers[id as usize % centers.len()]
                .iter()
                .map(|v| bf16::from_f32(v + (rng.next_f32() - 0.5) * 0.1).to_f32())
                .collect();
            index.insert_f32(id, vector.clone(), 0).unwrap();
            data.insert(id, vector);
        }
        let queries = (0..32)
            .map(|i| {
                centers[i % centers.len()]
                    .iter()
                    .map(|v| v + (rng.next_f32() - 0.5) * 0.1)
                    .collect()
            })
            .collect();
        let mut bench = Bench {
            index,
            data,
            queries,
            metric,
            k: 10,
        };
        for deleted in [false, true] {
            if deleted {
                for id in (0..512).step_by(5) {
                    assert!(bench.index.remove(id, 1));
                    bench.data.remove(&id);
                }
            }
            let (avg, min) = bench.measure(&bench.index);
            assert!(avg >= 0.95, "{metric:?}, deleted={deleted}: avg={avg}");
            assert!(min >= 0.60, "{metric:?}, deleted={deleted}: min={min}");
        }
    }
}

/// Deleting a fifth of the corpus must not poison the survivors' graph, and
/// removed ids must never come back from a search.
#[test]
fn recall_survives_deletions() {
    let mut bench = Bench::build(DistanceMetric::Euclidean, 1000, 32, 50, 99);

    let removed: Vec<u64> = (1..=1000u64).filter(|id| id % 5 == 0).collect();
    for id in &removed {
        assert!(
            bench.index.remove(*id, 2_000),
            "remove({id}) returned false"
        );
        bench.data.remove(id);
    }

    for query in &bench.queries {
        let results = bench
            .index
            .search_f32(query, bench.k)
            .expect("search failed");
        for (id, _) in &results {
            assert!(
                !removed.contains(id),
                "removed doc {id} still returned by search"
            );
        }
    }

    let (avg, min) = bench.measure(&bench.index);
    println!("after deletions: avg recall@10 = {avg:.4}, min = {min:.4}");
    assert!(
        avg >= 0.90,
        "average recall@10 after deletions too low: {avg:.4}"
    );
    assert!(
        min >= 0.50,
        "worst-case recall@10 after deletions too low: {min:.4}"
    );
}

/// Deleting most of the corpus in several waves must not collapse recall:
/// nodes that lose half of their links get new ones. Without that step,
/// connectivity (and recall) degrades with every wave of deletions.
#[test]
fn recall_survives_heavy_deletions() {
    // A deliberately sparse graph (small M / ef) so that lost connectivity
    // actually shows up as lost recall instead of being masked by the very
    // dense default configuration.
    let mut bench = Bench::build_with(
        HnswConfig {
            dimension: 32,
            distance_metric: DistanceMetric::Euclidean,
            max_connections: 6,
            ef_construction: 40,
            ef_search: 40,
            graph_threshold: 0,
            ..Default::default()
        },
        2000,
        50,
        4242,
    );

    let (avg_before, _) = bench.measure(&bench.index);
    println!("before deletions: avg recall@10 = {avg_before:.4}");

    // Wave 1: delete 50% of the corpus.
    for id in 1..=2000u64 {
        if id % 2 == 0 {
            assert!(bench.index.remove(id, 2_000), "remove({id}) returned false");
            bench.data.remove(&id);
        }
    }
    let (avg50, min50) = bench.measure(&bench.index);
    println!("after 50% deletions: avg recall@10 = {avg50:.4}, min = {min50:.4}");
    // Deleting half the corpus must not cost more than a few recall points;
    // without new links the drop here exceeds 0.10.
    assert!(
        avg50 >= avg_before - 0.06,
        "average recall@10 dropped too much after 50% deletions: before {avg_before:.4}, after {avg50:.4}"
    );
    assert!(
        min50 >= 0.50,
        "worst-case recall@10 after 50% deletions too low: {min50:.4}"
    );

    // Wave 2: delete down to 20% of the original corpus.
    for id in 1..=2000u64 {
        if id % 2 == 1 && id % 5 != 0 {
            assert!(bench.index.remove(id, 3_000), "remove({id}) returned false");
            bench.data.remove(&id);
        }
    }
    assert_eq!(bench.index.len(), bench.data.len());
    let (avg80, min80) = bench.measure(&bench.index);
    println!("after 80% deletions: avg recall@10 = {avg80:.4}, min = {min80:.4}");
    assert!(
        avg80 >= avg_before - 0.08,
        "average recall@10 dropped too much after 80% deletions: before {avg_before:.4}, after {avg80:.4}"
    );
    assert!(
        min80 >= 0.50,
        "worst-case recall@10 after 80% deletions too low: {min80:.4}"
    );
}

/// Repeatedly deleting and re-inserting nodes (including the entry point)
/// must leave the graph fully searchable with healthy recall.
#[test]
fn recall_survives_delete_reinsert_churn() {
    let mut bench = Bench::build(DistanceMetric::Euclidean, 600, 16, 30, 777);
    let mut rng = SplitMix64(0xC0FFEE);

    for round in 0..5u64 {
        // Delete a third of the corpus, always including the entry point.
        let victims: Vec<u64> = (1..=600u64).filter(|id| (id + round) % 3 == 0).collect();
        for id in &victims {
            assert!(
                bench.index.remove(*id, round),
                "remove({id}) returned false"
            );
            bench.data.remove(id);
        }
        // Re-insert fresh vectors under the same ids.
        for id in &victims {
            let v = rng.next_vector(16);
            bench
                .index
                .insert_f32(*id, v.clone(), round)
                .expect("re-insert failed");
            bench.data.insert(*id, v);
        }
    }

    let (avg, min) = bench.measure(&bench.index);
    println!("after churn: avg recall@10 = {avg:.4}, min = {min:.4}");
    assert!(
        avg >= 0.93,
        "average recall@10 after churn too low: {avg:.4}"
    );
    assert!(
        min >= 0.60,
        "worst-case recall@10 after churn too low: {min:.4}"
    );
}

/// A flush/load round-trip must preserve retrieval quality.
#[tokio::test]
async fn recall_survives_persistence_round_trip() {
    let bench = Bench::build(DistanceMetric::Euclidean, 600, 16, 30, 1234);
    let (avg_before, _) = bench.measure(&bench.index);

    let mut metadata = Vec::new();
    let mut objects = HashMap::new();
    let outcome = bench
        .index
        .flush_with(
            5_000,
            1,
            async |data| {
                metadata = data;
                Ok(())
            },
            |object, data| {
                objects.insert(object, data);
                std::future::ready(Ok(()))
            },
        )
        .await
        .expect("flush failed");
    assert!(outcome.saved);

    let reloaded = HnswIndex::load_all(&metadata[..], 4, |object| {
        std::future::ready(Ok(objects.get(&object).cloned()))
    })
    .await
    .expect("load_all failed");

    assert_eq!(reloaded.len(), bench.index.len());
    let (avg_after, min_after) = bench.measure(&reloaded);
    println!(
        "round-trip: avg before = {avg_before:.4}, after = {avg_after:.4}, min after = {min_after:.4}"
    );
    assert!(
        avg_after >= 0.95,
        "average recall@10 after reload too low: {avg_after:.4}"
    );
    assert!(
        (avg_before - avg_after).abs() <= 0.02,
        "reload changed retrieval quality: before {avg_before:.4}, after {avg_after:.4}"
    );
}
