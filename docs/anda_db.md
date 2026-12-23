# AndaDB Technical Documentation

[中文版](anda_db.zh.md)

Version: 0.14.1

## Overview

AndaDB is the core embedded database crate in the AndaDB workspace. It is designed for AI-agent memory and knowledge workloads where application code needs to store structured documents, index them in multiple retrieval modes, and keep persistence logic local to the process instead of delegating it to an external database service.

At the crate level, AndaDB provides:

- A database object that manages collections and shared persistence
- Schema-aware collections for document CRUD
- Exact-match and range retrieval through B-Tree indexes
- Full-text retrieval through BM25 indexes
- Vector similarity retrieval through HNSW indexes
- Hybrid retrieval with reciprocal-rank-fusion reranking
- An object-store-backed persistence layer with optional compression and caching

The crate is intentionally small in surface area. Most user-facing work happens through these modules:

- `database`: database lifecycle and collection management
- `collection`: document operations, index management, search, and metadata
- `query`: hybrid search, filters, and reranking types
- `index`: index types and index hooks
- `schema`: re-exported type system from `anda_db_schema`
- `storage`: persistence, compression, object versions, and I/O stats
- `error`: the unified `DBError` type

## Design Goals

AndaDB is optimized for a specific class of systems rather than for general-purpose relational workloads.

Its main goals are:

- Durable long-term memory for AI agents
- Unified structured, lexical, and semantic retrieval
- Explicit schema validation at write time
- Embeddable deployment with no mandatory external database server
- Storage abstraction through `object_store`
- Predictable operational control for flushing, checkpoints, and read-only mode

In practice, the library behaves like a document database with specialized retrieval primitives for agent memory.

## Architecture

The `anda_db` crate sits on top of several lower-level workspace crates.

```text
Application
  -> anda_db::database::AndaDB
	 -> anda_db::collection::Collection
		-> anda_db::index::{BTree, BM25, Hnsw}
		-> anda_db::storage::Storage
		   -> object_store::ObjectStore

Supporting crates:
  - anda_db_schema: schema and field-value system
  - anda_db_btree: exact/range index engine
  - anda_db_tfs: BM25 text index engine
  - anda_db_hnsw: vector index engine
```

The core execution model is:

1. Validate incoming documents against a schema.
2. Derive index values for the document.
3. Update in-memory index state.
4. Persist the document to object storage.
5. Flush metadata and index files to make state durable.

The library also contains recovery-oriented logic for reopening collections, loading persisted indexes, and repairing some partially flushed states.

## Core Concepts

### Database

`AndaDB` is the top-level handle. A database owns:

- A database name
- A shared `object_store` backend
- A storage namespace rooted at the database name
- Database metadata
- A set of open collections

Important methods:

- `AndaDB::create`: create a new database and fail if metadata already exists
- `AndaDB::connect`: open an existing database or create a new one
- `AndaDB::open`: open an existing database and fail if it does not exist
- `create_collection`: create a new collection
- `open_collection`: open an existing collection
- `open_or_create_collection`: open if present, otherwise create
- `delete_collection`: remove a collection and its persisted data
- `flush`: flush open collections and database metadata
- `close`: switch the database to read-only mode and flush pending state

The database also exposes `extensions`, which are lightweight user-defined metadata entries persisted alongside database metadata.

### Collection

A collection is the main unit of application work. All documents in a collection share one schema.

A collection owns:

- The collection name
- The active schema
- The collection storage namespace
- Zero or more B-Tree, BM25, and HNSW indexes
- Collection statistics and metadata
- In-memory document-id tracking structures
- Tokenizer configuration for text indexing
- Optional custom `IndexHooks`

Important methods:

- `add` and `add_from`
- `reserve_id` and `add_with_id` (for a caller that must name a document before
  it writes it, or restore one its own journal recorded)
- `get` and `get_as`
- `update` (rejects `_id`: the id is the document's storage path and its key
  in every index)
- `remove` (a dead id — still registered, but its object is gone — is
  removed like any other, with its index postings swept by id)
- `search` and `search_as`
- `search_ids` and `query_ids` (smallest matching IDs, clamped to
  `MAX_SEARCH_LIMIT`)
- `query_last_ids` (largest matching IDs — newest-first cursor pagination)
- `query_all_ids` (unbounded; for in-process callers whose correctness
  depends on the complete result set)

Which end of the match set a bounded query keeps is decided by the method you
call, never by the filter's shape: `_id < cursor` alone and
`AND(user == u, _id < cursor)` page identically. Only `_id` filters and
complements scan the id set in the requested direction and stop after one
page; a range over a B-tree field visits every matching key, because key order
is not id order, and takes at most one page of ids from each.
- `create_btree_index`, `create_bm25_index`, `create_hnsw_index`
- `compact_btree_index`, `compact_bm25_index`
- `flush` and `close`

Collections also expose their own `extensions` map for storing small application-specific metadata.

`new_document()` supplies the internal ID placeholder: callers fill business
fields and pass the document to `add`. Updates compare normalized values; a
same-value update returns the document without changing mutation statistics or
writing data. Changed documents are encoded and size-checked before anything
else is written or an index is modified. A `PayloadTooLarge` rejection at this stage
leaves the collection active.

For a bounded AND of indexed equalities and ID predicates, the planner seeks
into the shortest matching posting using the ID bounds. When the ID filter is
an `Include` list shorter than that slice, the planner walks the list and
binary-searches the posting. Both directions stop when the page is full.

### Schema

The schema system comes from `anda_db_schema` and is re-exported through `anda_db::schema`.

There are two common ways to define schemas:

- Derive them from Rust types with `AndaDBSchema`
- Build them programmatically with schema builders and field entries

Typical field categories include:

- scalar values such as integers, floats, booleans, and text
- byte arrays
- vectors
- arrays and maps
- JSON-like values
- optional values

The collection validates documents against its schema before they are accepted.

Before a schema upgrade can retire a top-level field, every index referencing
that field must be removed. An invalid upgrade fails before storing the new
schema. Reopen under the old schema to remove the indexes, close, then upgrade.
This includes compound B-Tree and multi-field BM25 indexes.

### Document Identity

Document ids are unsigned 64-bit integers. `add` and `add_from` allocate ids automatically.
`reserve_id` sets the next id aside in memory. Keep the reservation until
`add_with_id` completes. Dropping an unused reservation leaves a gap on the live
handle. After a restart, an id that was never persisted can be allocated again.
Replay journaled ids before accepting new writes.

Each collection also maintains:

- `max_document_id`
- an ordered `BTreeSet` of ids for range traversal
- a bitmap (`croaring::Treemap`) for efficient membership and persistence

This combination supports fast containment checks, ordered scans, and durable recovery.

## Indexing Model

AndaDB supports three complementary index families. Creating a new index on an
existing collection backfills the index from the collection's current document
ids before the index is registered in collection metadata. If the backfill
fails, for example because a unique B-Tree index would conflict, the index is
not made visible and the temporary index metadata is cleaned up best-effort.

### B-Tree Indexes

B-Tree indexes are used for:

- exact match
- range queries
- unique constraints
- compound virtual-field indexes

They are the backbone of the `Filter::Field` query model and of direct id-range filtering.

Examples:

- filter by thread id
- filter by created_at range
- enforce uniqueness on external keys
- query a synthetic compound key built from multiple fields

For multi-field B-Tree indexes, the collection combines the indexed field values into a deterministic binary representation and stores it as a virtual field.

### BM25 Indexes

BM25 indexes support full-text retrieval over one or more fields.

Important properties:

- Collections can customize tokenization via `set_tokenizer`
- A BM25 index may span multiple fields
- Queries can run in standard or logical-search mode
- Results can be fused with vector results through RRF

The default BM25 path is collection-local. You create the index once and then use `Query.search.text` to retrieve documents.

### HNSW Indexes

HNSW indexes support approximate nearest-neighbor retrieval over vector fields.

Important properties:

- The indexed field must be `Vector` or `Option<Vector>`; missing/null optional
  values are skipped, and later updates can add or clear the vector
- Index construction is parameterized by `HnswConfig`
- Query vectors are supplied as `Vec<f32>`
- Search returns ranked document ids which can be fused with BM25 results
- Up to `HnswConfig::graph_threshold` vectors (10,000 by default) a search is
  an exact scan; above it, it is approximate and walks a graph
- Documents store a vector as a byte string of little-endian bf16 values;
  older ones hold an array of integers. Loading a document turns either form
  into a `Vector` before the index hooks see it.

This index family is the semantic-retrieval path for embeddings or representation vectors.

### Hybrid Retrieval and RRF

If both text and vector search are present in a `Query`, AndaDB executes both and combines their ranked id lists with `RRFReranker`.

The reranker:

- assigns each result list a reciprocal-rank score
- sums scores across lists
- sorts by descending combined score

This is a pragmatic hybrid-search strategy that keeps query semantics simple while still allowing multiple retrieval signals.

## Query Model

The query surface is intentionally compact.

### `Query`

`Query` contains:

- `search: Option<Search>`
- `filter: Option<Filter>`
- `limit: Option<usize>`

The practical execution order is:

1. Produce ranked candidates from text and or vector search
2. Apply filters
3. Enforce the final limit

### `Search`

`Search` contains:

- `text`: optional BM25 text query
- `vector`: optional HNSW query vector
- `bm25_params`: optional tuning for BM25 scoring
- `reranker`: optional custom RRF configuration
- `logical_search`: whether to enable logical search operators in BM25

### `Filter`

`Filter` supports recursive logic:

- `Field((index_name, range_query))`
- `Or(Vec<Box<Filter>>)`
- `And(Vec<Box<Filter>>)`
- `Not(Box<Filter>)`

This makes it possible to express compound constraints such as:

- vector search constrained to a thread id
- full-text retrieval constrained to a time window
- id-range scans excluding known records

### Limits and Candidate Expansion

Internally, hybrid search may fetch more than the final limit before filtering so that ranking and filtering still produce useful final results. The public limit remains the final output contract.

`search_with_options` and `search_ids_with_options` accept `query::SearchOptions`
without changing the existing Query/Search wire format. Defaults are 10x
oversampling, a 4096-candidate cap, exact scoring for selective subsets of at
most 4096 ids, and adaptive expansion when post-filtering leaves too few hits.
Subset BM25 keeps global term statistics; subset vectors use exact distances.
Fusion then ranks within the selected subset. To retain global-ranking-first
behavior, set `prefilter_limit: 0`; disable expansion with `adaptive: false`.
Exact subset vector scoring does not increment graph-walk statistics.

OR pages retain only the requested end of each branch's union. AND evaluates
cheap selective operands first, and candidate-relative NOT stays within that
scope. Composite primary-key ranges test the predicate while walking ordered
ids instead of materializing full intersections or complements. General broad
non-primary-key intersections can still require O(number of matches) working
memory; the final result limit is not a universal memory limit for every plan.

## Storage Layer

The storage module implements persistence on top of `object_store`.

### Storage Backend Portability

One of AndaDB's most important design choices is that it does not bind persistence to a single local disk implementation. Instead, it builds on the `object_store::ObjectStore` trait, which provides a uniform async API for object storage services and local environments.

This means the same AndaDB application can be wired to different storage backends with minimal changes in database code. Depending on which `object_store` feature flags are enabled by the embedding application, the storage layer can target:

- in-memory storage for tests and ephemeral runs
- local filesystem storage for embedded deployments
- Amazon S3
- Google Cloud Storage
- Azure Blob Storage
- HTTP/WebDAV-compatible object storage

This portability matters for AI memory systems because it lets the same collection, indexing, and flush logic move across local development, self-hosted environments, and cloud object storage without redesigning the database layer.

For local files, `object_store` 0.14 does not implement `PutMode::Update`.
Wrap `LocalFileSystem` in `anda_object_store::MetaStoreBuilder` to provide the
conditional-write semantics AndaDB needs. The quick start and bundled example
use this adapter.

It is also important that `object_store` models object-store semantics rather than POSIX filesystem semantics. In practice, this gives AndaDB a better foundation for durable metadata and index persistence, because the underlying abstraction supports capabilities such as conditional reads and writes, multipart upload, bulk deletion, and buffered adapters that map directly onto modern cloud storage systems.

In other words, AndaDB is not merely using `object_store` as a convenience wrapper. It is using it as the portability and durability boundary for the whole persistence layer. The exact backend is a deployment choice; the database logic above it remains the same.

### Storage Namespacing

The database and each collection use distinct storage prefixes.

Within a collection, persisted objects include:

- collection metadata
- document-id bitmap
- document bodies
- B-Tree metadata and buckets
- BM25 metadata and buckets
- HNSW metadata, vector segments, and graph links
- one small record per document updated or removed since the last flush
- storage metadata with the storage configuration and I/O statistics

### Object Sizes

Every object is written and read as a whole. `StorageConfig.max_small_object_size`
limits documents and other objects written by `put` or `put_bytes`, before
compression. Store large application data in the object store directly.

`Storage::fetch_bytes` can read objects written by the former `stream_writer`.
Both the stored bytes and the decompressed result must fit within
`max(256 MiB, 16 × max_small_object_size)`. This covers the old default stream
limit. For larger custom streams, read the object directly from the backend.

Internal index buckets/manifests, HNSW objects and the collection ID bitmap use
an independent `max(256 MiB, max_small_object_size)` encoded/plaintext budget,
shared by their read and write paths. A repeated B-Tree key can therefore grow
beyond one document's admission limit. Its posting is still stored whole, so its
rewrite cost grows with the corpus and the internal budget remains finite. BM25
buckets do not grow that way: they hold a bounded number of documents.

### Compression

Storage can compress payloads with zstd.

Important details:

- compression is optional and controlled by `StorageConfig.compress_level`
- compression is skipped if it does not reduce size
- decompression is guarded by a maximum-size policy to reduce decompression-bomb risk

### Caching

Small objects may be cached in-memory using `moka`.

The cache is intended for:

- frequently read metadata objects
- small document reads
- repeated access patterns in agent loops

A document enters the cache when it is read and when it is added or updated, so
reading or updating it again needs no request.

Cache size can be configured by entry count (`cache_max_capacity`) or explicitly
by bytes (`cache_max_bytes`). For new deployments, prefer an explicit byte
budget, for example `StorageConfig::default().with_cache_max_bytes(64 * 1024 *
1024)`. Persisted entry-count configurations keep their historical semantics.
Cache coherence uses 4096 fixed generation stripes (32 KiB per Storage):
unrelated-path collisions can cause a cache miss but cannot serve stale data.

### Versioned Updates

The storage layer tracks `ObjectVersion` values built from object-store metadata such as ETag and version id.

These versions are used for conditional updates so the library can:

- avoid silent clobbering of newer state
- detect precondition failures
- coordinate metadata and index flushes safely

Large owned compression/decompression buffers (at least 256 KiB) run in a
bounded blocking pool; no collection mutation is detached from its lease.

## Flush, Durability, and Recovery

Persistence in AndaDB is incremental rather than transactional in the relational-database sense.

### What `flush` Does

At collection level, `flush` persists:

- dirty index state and, at the same time, the document-id bitmap if it changed
- then the updated collection metadata, which carries the checkpoint

The collection metadata is the commit point: it is written once everything the
checkpoint covers is durable. Afterwards the records of updated and removed
documents are deleted. Storage statistics are written by `close`, not by every
flush; after a crash they continue from the previous clean shutdown.

At database level, `flush`:

- flushes all open collections
- persists database metadata

### `close` Semantics

`close` places the database or collection into read-only mode and then flushes pending changes. This is the expected end-of-life operation for a process that owns mutable state. It also gives back document ids that were reserved but not used, so the next open has nothing to look for.

### Auto Flush

The database provides `auto_flush(cancel_token, interval)` for background periodic flushing. This is useful in agent runtimes that want bounded persistence lag without flushing after every single write.

### Recovery Strategy

On reopening a collection, the library:

- loads collection metadata
- loads the persisted document-id bitmap
- loads persisted indexes
- lets the open callback install deterministic hooks and the original tokenizer;
  its first query, mutation or index creation completes recovery before running
- re-indexes the documents that were updated since the last checkpoint, and
  completes removals
- runs a repair scan over the exact id window bounded by the persisted
  checkpoint and the allocation watermark, recovering documents that were
  written but not fully reflected in index persistence

This recovery path is one of the key reasons the crate is well suited to long-running agent memory processes.

### Consistency Contract: Single Writer, Poison on Cancellation

AndaDB's durability design rests on three explicit rules:

1. **Single writer per database.** Only one live process may mutate a given
   database prefix. `DBConfig::lock` is an application-level password, not an
   OS-level fence; a last line of defense is a conditional PUT on collection
   and index metadata objects — a `Precondition` conflict means a second writer and is
   never reconciled in place.
2. **Cancellation is a crash.** Mutating futures (`add`, `update`, `remove`,
   `flush`, `close`, extension writes, compactions) must be polled to
   completion. If one is dropped mid-operation — or a storage write fails
   with an unknown outcome — the collection handle becomes **poisoned**:
   further mutations return an error naming the state. Reads on a poisoned or
   retired handle remain best-effort observations of that generation and may
   lag storage. Reopen before relying on a recovered view.
3. **Recovery happens only on reopen.** Re-opening the collection (for
   example via `AndaDB::open_collection`, which transparently discards a
   poisoned handle and loads a fresh generation) repairs the recorded
   documents and runs the repair scan, converging in-memory state with storage
   as the single source of truth.

In practice, poisoning is rare: the built-in drivers (`auto_flush`, the HTTP
servers) never cancel mutating futures. Avoid wrapping AndaDB mutations in
`tokio::select!`/`timeout` unless you are prepared to reopen the collection
afterwards.

### Allocation Watermark

`add` does not write a per-mutation durable record. Instead the collection
maintains a durable **allocation watermark** (`alloc_watermark.cbor`,
published in strides of 64 allocations): every document id is covered by the
watermark before its object may be written, so the reopen repair scan can
enumerate exactly the ids that may need recovery — no probabilistic scan
heuristics, and only one extra small PUT per 64 adds. Updates and removes
still write a durable record, because a scan cannot cheaply detect changed or
deleted content. The record is one small object that holds the document id. It
is written before the first change of an indexed field, or the removal, and
covers every further change of the same document until the next flush deletes
it. Recovery purges the recorded ids from all indexes and indexes the documents
again as they are stored.

An `add` indexes its document before writing it. Queries and searches leave out
documents whose `add` has not finished.

Unique-key writes reserve both their old and new native index keys until the
document PUT/DELETE and any rollback finish. Locks are acquired in stable
stripe order; unrelated keys can still commit concurrently. Recovery fails on
unique conflicts instead of silently omitting index entries.

Recovery reads and record deletion use bounded I/O concurrency (default 8,
configurable per handle with `set_io_concurrency(1..=64)`). A transient read
failure aborts recovery without advancing the checkpoint. `recovery_issues()`
reports corrupt or schema-invalid document objects skipped by that handle.
Maintenance `reconcile_storage` performs a full scan under an exclusive lease.

Recovery fetches different documents concurrently and applies their repairs in
order. The ordered ID set and roaring bitmap
share one lock and a membership dirty flag: update/extension-only checkpoints
do not rewrite `ids.cbor`. The flag clears only after a successful bitmap PUT.

Metadata-only extension writes may publish removal of an index reference, but
never publish a newly staged index. Full checkpointing persists index data
before registering it. An unknown metadata PUT outcome poisons the handle so
reopening refreshes its CAS token.

Creating and deleting a collection survives a crash as well. The database
metadata records the name as pending (`DBMetadata::pending_collections`) before
the first object is written, or together with the unregistration that precedes a
deletion. The database exposes the new collection only after the collection and
its registration are durable. A retry of a pending name clears the leftovers
first. For any other unregistered name, even a single remaining document
without `meta.cbor` causes creation to fail with `AlreadyExists`. Use
`delete_collection` to remove those objects explicitly.

Opening a relocated database adopts the requested prefix for database and
collection paths; the persisted old database name cannot redirect operations.

## Read-Only Mode and Safety Controls

Both the database and collections can be switched into read-only mode.

This is useful for:

- controlled shutdown
- maintenance windows
- serving queries from a stable snapshot in-process

Read-only stops document and index state from being persisted:
`Collection::flush` returns `Ok(false)` without writing while the collection
or its database is read-only, rather than failing on every interval of
`AndaDB::flush` and the auto-flush loop. `close` still flushes pending state,
and `AndaDB::flush` still persists database metadata that changed, so a
`set_extension` on a read-only database is written on the next flush.

Database-level configuration also supports an optional opaque lock value. This lets applications enforce that only processes with the expected lock material may open a database for mutation.

## Metadata and Extensions

Both databases and collections support user-defined lightweight extensions.

These are appropriate for:

- application version markers
- ingestion cursors
- sync checkpoints
- small runtime hints
- policy flags

They are not appropriate for large payloads because they live in frequently read metadata objects.

## Error Model

The crate exposes a unified `DBError` enum.

Major categories include:

- generic errors
- schema errors
- storage errors
- index errors
- not found and already exists conditions
- precondition failures
- serialization failures
- payload-too-large errors

The error model intentionally preserves enough structure for callers to distinguish:

- logical application problems such as missing collections
- concurrency and conditional-write problems
- persistence failures from the underlying object store
- validation failures from schemas and indexes

## Example Workflow

This is the common end-to-end flow for an application using `anda_db`.

```rust
use anda_db::{
	database::{AndaDB, DBConfig},
	collection::CollectionConfig,
	index::HnswConfig,
	query::{Filter, Query, RangeQuery, Search},
	schema::{AndaDBSchema, Fv, vector_from_f32},
	storage::StorageConfig,
};
use anda_object_store::MetaStoreBuilder;
use object_store::local::LocalFileSystem;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Debug, Clone, Serialize, Deserialize, AndaDBSchema)]
struct Memory {
	_id: u64,
	created_at: u64,
	topic: String,
	body: String,
	embedding: anda_db::schema::Vector,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
	std::fs::create_dir_all("./data")?;
	let store = Arc::new(
	    MetaStoreBuilder::new(
	        LocalFileSystem::new_with_prefix("./data")?.with_fsync(true),
	        10000,
	    ).build(),
	);
	let db = AndaDB::connect(
		store,
		DBConfig {
			name: "agent_memory".into(),
			description: "Long-term agent memory".into(),
			storage: StorageConfig::default(),
			lock: None,
		},
	)
	.await?;

	let schema = Memory::schema()?;
	let memories = db
		.open_or_create_collection(
			schema,
			CollectionConfig {
				name: "memories".into(),
				description: "Semantic and lexical memory store".into(),
			},
			async |c| {
				c.create_btree_index_nx(&["created_at"]).await?;
				c.create_bm25_index_nx(&["topic", "body"]).await?;
				c.create_hnsw_index_nx(
					"embedding",
					HnswConfig {
						dimension: 4,
						..Default::default()
					},
				)
				.await?;
				Ok(())
			},
		)
		.await?;

	let memory = Memory {
		_id: 0,
		created_at: 1_713_000_000,
		topic: "rust".into(),
		body: "Rust makes long-running agent services safer.".into(),
		embedding: vector_from_f32(vec![0.1, 0.2, 0.3, 0.4]),
	};

	let id = memories.add_from(&memory).await?;

	let results: Vec<Memory> = memories
		.search_as(Query {
			search: Some(Search {
				text: Some("rust agent safety".into()),
				vector: Some(vec![0.1, 0.2, 0.3, 0.4]),
				..Default::default()
			}),
			filter: Some(Filter::Field((
				"created_at".into(),
				RangeQuery::Ge(Fv::U64(1_700_000_000)),
			))),
			limit: Some(10),
		})
		.await?;

	assert!(!results.is_empty());
	let _ = id;
	db.close().await?;
	Ok(())
}
```

## Operational Guidance

### Choose Indexes Deliberately

Use B-Tree indexes for fields you filter on frequently. Use BM25 only for fields whose textual content should participate in retrieval. Use HNSW only for vector fields with stable dimensionality.

### Keep Extensions Small

Database and collection extensions should stay lightweight because they are persisted in hot metadata objects. A value that would push that object past `max_small_object_size` is rejected up front (`save_extension` returns `PayloadTooLarge`; `set_extension` drops it with a warning) instead of failing every later flush.

### Flush on a Policy, Not by Accident

For write-heavy agent systems, choose either:

- periodic `auto_flush`
- explicit flushes after ingestion batches
- explicit close on shutdown

Relying only on process exit is not a good persistence policy.

### Prefer Schema-Derived Models

When the application already has Rust structs for memories or knowledge objects, deriving `AndaDBSchema` reduces schema drift and keeps serialization aligned with storage.

### Tune Storage for Payload Shape

If documents and index objects are mostly small, caching and small-object writes are effective defaults. If payloads are large, revisit compression and chunk sizing in `StorageConfig`.

Production Collection code is split under `src/collection/` into lifecycle,
persistence, recovery, index operations, CRUD, query execution and extensions.
The public `collection::Collection` path is unchanged. Typed reverse-order undo
records centralize rollback; all index wrappers share object loading,
conditional metadata commit and obsolete-object retirement.

## Module Reference

### `database`

Defines:

- `AndaDB`
- `DBConfig`
- `DBMetadata`

Responsibilities:

- open, create, connect, and close the database
- own shared storage and open collections
- coordinate collection creation and deletion
- expose database metadata and extensions

### `collection`

Defines:

- `Collection`
- `CollectionConfig`
- `CollectionMetadata`
- `CollectionStats`

Responsibilities:

- validate, insert, update, remove, and read documents
- create and manage indexes
- execute filtering and hybrid retrieval
- expose collection stats, metadata, and extensions

### `query`

Defines:

- `Query`
- `Search`
- `Filter`
- `RRFReranker`
- re-exported `RangeQuery`

Responsibilities:

- describe retrieval intent independently of storage mechanics
- support hybrid retrieval and recursive filter composition

### `index`

Defines the index façade over the underlying workspace engines and includes `IndexHooks` for custom index-value extraction.

### `storage`

Defines:

- `Storage`
- `StorageConfig`
- `StorageMetadata`
- `StorageStats`
- `ObjectVersion`

Responsibilities:

- encode and decode persisted objects
- manage object versions and conditional writes
- expose cached reads and write helpers
- track storage-level metrics and checkpoints

### `schema`

Re-exports the type system from `anda_db_schema`, including:

- field types and field values
- schema builders and validation
- derived schema support
- document conversion helpers

## Relationship to Other Workspace Crates

The `anda_db` crate is the embedded core. Other crates in the workspace build on top of it:

- `anda_db_server` exposes HTTP RPC
- `anda_db_shard_proxy` adds sharded and multi-tenant routing
- `anda_cognitive_nexus` builds higher-level knowledge workflows
- `anda_kip` defines the protocol layer used by adjacent components

If you only need an in-process memory database in Rust, `anda_db` is the direct entry point.

## Summary

AndaDB is best understood as a schema-aware, embeddable, multi-index document store specialized for AI memory systems. Its strength is not only that it stores data, but that it keeps lexical, structural, and semantic retrieval close to the write path while remaining deployable as a normal Rust library.

For agent builders, that combination is the core value proposition: one collection model, one persistence layer, and multiple retrieval paths that can be fused into a single memory access pattern.


Equality postings keep IDs in ascending order. Readers share an immutable
snapshot for postings longer than 32 IDs. A writer copies the posting only
when a reader still holds the snapshot. `query_ids_with_stats`
reports posting visits, membership probes, snapshot cardinality and intermediate
IDs. Broad owned-handle scans can use the bounded query worker pool. Custom
B-tree hooks that read additional columns must override
`IndexHooks::btree_index_depends_on` so updates refresh their derived keys.
See [million-row measurements](query-performance-million.zh.md).
