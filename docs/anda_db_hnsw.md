# anda_db_hnsw — HNSW vector index

[中文版](anda_db_hnsw.zh.md)

`anda_db_hnsw` is the embeddable vector index used by AndaDB. It stores vectors
as bf16, scans small collections exactly, searches larger ones through an HNSW
graph, and persists itself through callbacks of the caller.

## Usage

```rust
use anda_db_hnsw::{HnswConfig, HnswIndex, SearchOptions};

let index = HnswIndex::try_new(
    "memory".into(),
    Some(HnswConfig { dimension: 384, ..Default::default() }),
)?;
index.insert_f32(1, vec![0.1; 384], 0)?;
index.insert_f32(2, vec![0.2; 384], 0)?;

let hits = index.search_f32_with_options(
    &[0.15; 384],
    10,
    SearchOptions { ef_search: Some(100) },
)?;
# Ok::<(), anda_db_hnsw::HnswError>(())
```

`try_new_seeded(name, config, seed)` assigns layers reproducibly, for tests and
benchmarks with the same insertion order and dependency versions. The seed is
not persisted.

## Configuration and queries

| Parameter | Default | Accepted range / meaning |
| --- | --- | --- |
| dimension | 512 | 1–16,384 |
| distance_metric | Euclidean | Euclidean, Cosine, InnerProduct, Manhattan |
| graph_threshold | 10,000 | Up to this many vectors, every search is an exact scan; 0 always uses the graph |
| max_connections | 32 | 2–128 links per node and layer (M); layer zero has 2×M |
| ef_construction | 200 | 1–4,096 |
| ef_search | 50 | 1–4,096; the actual beam is max(ef, top_k) |
| max_layers | 16 | 1–64 |
| scale_factor | None / 1.0 | Finite and positive |
| select_neighbors_strategy | Heuristic | Simple or Heuristic |

Invalid values are errors. A node may exceed its number of links by a fifth, so
that not every new link needs a selection.

`search_f32` does not quantize the query; `search` takes a bf16 query. Hits are
sorted by distance, then by document id. A search returns nothing for
`top_k == 0` and an error for more than 4,096, for a wrong dimension, and for a
vector that is out of range. A search through the graph is approximate, so it
can miss a neighbor.

`search_f32_in_ids` scores a set of ids chosen by the caller, such as the result
of a metadata filter. It is exact, skips unknown ids, and does not count as a
search in the statistics.

## Distances

| Metric | Distance |
| --- | --- |
| Euclidean | sqrt(sum((a − b)²)) |
| Cosine | 1 − cosine similarity, clamped to [0, 2] |
| InnerProduct | −dot(a, b) |
| Manhattan | sum(abs(a − b)) |

Smaller is better for all of them. Cosine is 1 when either norm is below
`f32::EPSILON`.

Vectors and queries need finite components and an L2 norm of at most about
9.2e18. This single check, made when a vector enters the index or a query
arrives, keeps every distance between two of them finite, so the kernels need no
checks of their own. Embeddings are nowhere near this limit.
`DistanceMetric::compute`, `compute_f32` and `compute_mixed` apply the same
check.

All metrics share one kernel, generic over the element types and over a vector
register: NEON on AArch64, AVX2 with FMA on x86-64 when the CPU has it, and
`[f32; 4]` elsewhere.

## Exact scan and graph

A vector is either linked into the graph or waits in a list of unlinked
vectors. A search scans the unlinked vectors and walks the graph, so it always
sees every vector.

- Up to `graph_threshold` vectors there is no graph. Inserting costs under a
  microsecond, and a scan of 10,000 vectors with 384 dimensions about 0.3 ms on
  an Apple M1 Pro. Results are exact.
- Above the threshold, each insertion links two of the waiting vectors. The
  graph therefore takes over gradually, without a pause to build it, and no
  vector waits once it has caught up.
- When half of the threshold or fewer vectors are left, the graph is dropped.

Removing a linked vector only marks it as dead. Searches still walk through it
and leave it out of their results. When dead nodes exceed a sixteenth of the
linked ones, one pass cuts all links to them, and gives nodes that are left
with less than half of their links new ones among the neighbors of their dead
neighbors. Recall survives long sequences of updates and removals; the tests in
`tests/recall.rs` state the bounds.

The heuristic selection uses identical vectors last, so many copies of one
vector do not push a different one out of the graph.

## Memory

Vectors live in segments: arrays for a power of two of vectors, 256 KiB at most
and up to 1,024 vectors. The links of layer zero are arrays of `u32` positions
in the same segments, allocated once the graph is used. A vector takes
2 bytes per dimension plus about 60 bytes, and with the default M another
320 bytes in the graph.

## Concurrency

Writers take turns. A writer plans the links of a new vector while searches
continue, and holds the lock that excludes them only to store the result.
Searches run in parallel.

A flush must not run next to a write or another flush; `flush_with` then fails
without committing, and the changes stay pending. A `Collection` of AndaDB
already guarantees that.

## Persistence

```rust
use anda_db_hnsw::{BoxError, HnswIndex, HnswObject};

# async fn example(index: &HnswIndex) -> Result<(), BoxError> {
let outcome = index.flush_with(
    1234, // now, in milliseconds
    HnswIndex::DEFAULT_CONCURRENCY,
    async |metadata| {
        // Replace the metadata atomically. This commits the flush.
        # let _ = metadata;
        Ok(())
    },
    async |object, data| {
        // Store one object under a name made of all fields of `object`.
        # let _ = (object, data);
        Ok(())
    },
).await?;
for object in outcome.obsolete {
    // Nothing refers to this object any more: delete it.
    # let _: HnswObject = object;
}
# Ok(()) }
```

The metadata lists the objects that make up the index. An object is named by
its position and the generation that wrote it, and is never changed after a
commit:

| Object | Content |
| --- | --- |
| `Vectors { segment, generation }` | Ids and vectors of one segment |
| `Links { part, generation }` | Links of up to 16,384 positions |
| `LegacyIds`, `LegacyNode { id }` | Objects of releases before 0.15, only read |

A flush writes the segments that changed, then the metadata. New vectors share a
segment, while each changed or removed old vector can rewrite one of its own, of
256 KiB at most plus the ids. An interrupted
flush leaves the previous commit as it was, and at most some objects that
nothing refers to. The same index can repeat a failed flush.
`outcome.saved` tells whether there was anything to write.

Links can be computed from the vectors, so they are not written every time: a
flush stores all of them once more than a sixteenth of the linked nodes, and at
least 256, have changed. After loading, vectors that are newer than the stored
links count as unlinked: they are scanned, and linked by later insertions. No
search is worse for it, and loading never builds a graph.

`HnswIndex::load_all(metadata, concurrency, f)` reads the objects through `f`.
Missing or invalid vectors are an error. Missing or invalid links only cause a
warning, and are computed again over time.

The caller must be the only writer. Replacing the metadata conditionally, as
AndaDB does, turns a second writer into an error. The
[demo](../rs/anda_db_hnsw/examples/hnsw_demo.rs) shows this with
`object_store`.

### Indexes of older releases

Releases before 0.15 stored one object per vector and a separate set of ids.
Such an index is converted while it is loaded: the vectors are read, and the old
links are ignored. Above `graph_threshold`, searches scan all vectors at first,
and later insertions build the graph. The first flush replaces all old objects and reports them as
obsolete. Older releases cannot read the result.

Vectors beyond the range above are skipped with a warning, and so are ids
without an object, which older releases tolerated.

## Testing and benchmarks

```sh
cargo test -p anda_db_hnsw
cargo run -p anda_db_hnsw --example hnsw_demo
```

The unit tests compare random sequences of writes, flushes, failures and
restarts with a plain map, and check the graph after each step. `tests/recall.rs`
asserts recall floors for all metrics.

See the [benchmark guide](../rs/anda_db_hnsw/benches/README.md) for parameters
and recorded results.
