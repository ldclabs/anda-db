# anda_db_hnsw

[![Crates.io](https://img.shields.io/crates/v/anda_db_hnsw.svg)](https://crates.io/crates/anda_db_hnsw)
[![Docs.rs](https://docs.rs/anda_db_hnsw/badge.svg)](https://docs.rs/anda_db_hnsw)

`anda_db_hnsw` is the approximate-nearest-neighbor vector index of
[AndaDB](https://github.com/ldclabs/anda-db). It scans small collections
exactly and searches larger ones through a Hierarchical Navigable Small World
(HNSW) graph, with `bf16` vector storage and incremental flushing.

## What this crate provides

- `HnswIndex` with `insert` / `insert_f32`, `remove`, `search` /
  `search_f32`, and `search_f32_in_ids` for search restricted to a candidate
  set.
- Distance metrics: `Euclidean` (the default), `Cosine`, `InnerProduct` and
  `Manhattan`, with vectorized distance kernels.
- `HnswConfig`: `dimension`, `distance_metric`, `graph_threshold`,
  `max_connections` (M), `ef_construction`, `ef_search`, `max_layers`,
  `scale_factor` and `select_neighbors_strategy` (`Heuristic` or `Simple`).
- Exact results up to `graph_threshold` vectors (10,000 by default). Above it,
  insertions link the vectors into a graph step by step.
- `bf16` vector storage for lower memory use; `f32` queries are not
  quantized.
- Searches that run next to a writer.
- Incremental persistence: vectors are stored in segments, and a flush writes
  only the segments that changed.

## Getting started

```toml
[dependencies]
anda_db_hnsw = "0.15"
```

```rust
use anda_db_hnsw::{DistanceMetric, HnswConfig, HnswIndex};

fn main() -> Result<(), anda_db_hnsw::HnswError> {
    let index = HnswIndex::try_new(
        "embeddings".into(),
        Some(HnswConfig {
            dimension: 3,
            distance_metric: DistanceMetric::Cosine,
            ..Default::default()
        }),
    )?;
    index.insert_f32(1, vec![0.9, 0.1, 0.0], 0)?;
    index.insert_f32(2, vec![0.1, 0.9, 0.0], 0)?;

    // (id, distance) pairs, nearest first.
    let hits = index.search_f32(&[0.8, 0.2, 0.0], 1)?;
    assert_eq!(hits[0].0, 1);
    Ok(())
}
```

Set `dimension` and `distance_metric` to match the embedding model: the
defaults are 512 dimensions and Euclidean distance, and every insert and
search checks the dimension.

This crate is normally used through `anda_db`, where an HNSW index backs a
`Vector` or `Option<Vector>` field; it can also be embedded on its own.

## Limits and persistence

- `HnswIndex::try_new` validates the configuration.
- `top_k` and the effective `ef_search` must not exceed 4,096; a larger
  request is an error rather than silent truncation. `SearchOptions` can
  override `ef_search` per query, which is raised to at least `top_k`.
- Vectors and queries need finite components and an L2 norm below about
  9.2e18.
- `flush_with` writes objects under new names and commits them with a single
  write of the metadata; `load_all` reads the last commit. The caller must not
  write to the index during a flush.
- Indexes of older releases are converted when they are loaded. Older releases
  cannot read the result.

## Validation and performance

```bash
cargo test -p anda_db_hnsw
CARGO_PROFILE_BENCH_OPT_LEVEL=3 cargo bench -p anda_db_hnsw --bench hnsw_index -- --run
```

The tests include recall floors. The benchmark is opt-in (`--run`); see the
[benchmark guide](benches/README.md) for parameters and output columns, and
[docs/anda_db_hnsw_benchmarks.md](../../docs/anda_db_hnsw_benchmarks.md) for
recorded results.

## Technical reference

- [docs/anda_db_hnsw.md](../../docs/anda_db_hnsw.md): algorithm, `bf16`
  storage, insertion pipeline and persistence artifacts
- [docs/anda_db.md](../../docs/anda_db.md): vector search in collections

## Related crates

- [`anda_db`](../anda_db): collection-level semantic retrieval
- [`anda_db_tfs`](../anda_db_tfs): lexical search fused with vector results

## License

MIT. See [LICENSE](../../LICENSE).
