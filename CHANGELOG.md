# Changelog

All notable changes to this workspace are documented in this file.

## [anda_cognitive_nexus 0.18.1 / anda_kip 0.17.1 / kip-do 0.16.1 / anda_db 0.15.1] — 2027-01-02

Patch and dependency upgrade release adding `KIP-CognitiveMemory` computed views
and native prospective trials in `anda_cognitive_nexus`, defaulting unannotated
Evidence citation roles to `"support"` across both KIP engines, and upgrading
`frostem`, `jsonschema`, and `mimalloc`. No storage-format or bundled Schema
Package changes.

| Package                       | Version |
| ----------------------------- | ------- |
| `anda_cognitive_nexus`        | 0.18.1  |
| `anda_kip`                    | 0.17.1  |
| `@ldclabs/kip-do`             | 0.16.1  |
| `anda_cognitive_nexus_server` | 0.16.1  |
| `anda_db`, `anda_db_tfs`      | 0.15.1  |
| `anda_db_server`              | 0.15.1  |
| `anda_db_shard_proxy`         | 0.14.3  |

`anda_db_schema`, `anda_db_derive`, `anda_db_btree`, `anda_db_hnsw`,
`anda_object_store`, `anda_kip_wasm`, `anda_db_utils`, and `cf-tokenizer` are
unaffected and keep their versions.

### Both KIP engines

- Unannotated `("evidence", :e)` citations on Assertions default `role` to
  `"support"` to match `urn:kip:2.0:schema:element` and `ASSERT` sugar (§55.1).
  `@ldclabs/kip-do` (`0.16.1`) also defaults legacy rows missing `role` to
  `"support"` on read.

### `anda_cognitive_nexus` (0.18.1)

- Compute read-only `GradingState` and Profile lineage fields (`derived_from`,
  `compiled_from`, `compiled_by`, `consolidated_to`) with `AS OF` coordinate
  handling, visibility filtering, unbound `STRUCTURAL` matching, and stripping
  on Capsule export; advertise `KIP-CognitiveMemory` and `prospective_trials`
  in `DESCRIBE CAPABILITIES`.
- Implement native `baseline_mode: "prospective"` trial enrollment,
  switched-arm and paired-unit guards, backdated post-outcome assignment
  rejection, cohort completeness checks, `ProcedureAssessment` applicability
  and referential validation, and immutability enforcement for committed
  learning facets (`DecisionRecord`, `AttemptRecord`, `OutcomeRecord`,
  `TrialRecord`, `EvaluationRecord`, `ProcedureAssessment`).
- Normalize bare Element ID strings in `asserted_by` to `{id}` before
  merge-survivor canonicalization so canonical actor references are preserved.
- Upgraded `jsonschema` 0.66 → 0.68 and raised internal requirements to
  `anda_kip` 0.17.1, `anda_db` 0.15.1, and `anda_db_tfs` 0.15.1.

### `anda_kip` (0.17.1)

- Upgraded optional `jsonschema` (`schema-validation` feature) 0.66 → 0.68.
  `anda_kip::memory::schema_validator` returns `jsonschema::Validator`, so
  callers naming that type directly and `anda_cognitive_nexus` 0.18.1 require
  `anda_kip` 0.17.1; publish `anda_kip` before `anda_cognitive_nexus`.

### `anda_db_tfs` and `anda_db` (0.15.1)

- `anda_db_tfs` (0.15.1): upgraded `frostem` `~3.20261220` → `~3.20261223`.
  English stemmer token digests are unchanged, so existing BM25 indexes remain
  compatible without rebuild.
- `anda_db` (0.15.1): raised `anda_db_tfs` requirement to `0.15.1`; publish
  `anda_db_tfs` before `anda_db`.

### Servers and proxy

- `anda_cognitive_nexus_server` (0.16.1), `anda_db_server` (0.15.1), and
  `anda_db_shard_proxy` (0.14.3): upgraded `mimalloc` 0.1.52 → 3.7.3, updated
  internal server crate requirements, and refreshed the tracked
  `anda_cognitive_nexus_server/Cargo.lock`.

## [anda_kip 0.17.0 / anda_cognitive_nexus 0.18.0 / kip-do 0.16.0] — 2026-12-30

Both KIP engines follow KIP `3907db7`: preferences partitioned by kind, belief
slots that answer with values, `Operation.ast`, structured CONTROL operations,
selection-dependency and temporal-boundary evaluation (`DependencyBasis.queries`
and `next_invalid_at`), full Cognitive Capsule import in `@ldclabs/kip-do`, and
all 505 engine conformance cases passing with zero skips in both engines.
Storage formats are unchanged.

| Package                                      | Version |
| -------------------------------------------- | ------- |
| `anda_kip`                                   | 0.17.0  |
| `anda_cognitive_nexus`                       | 0.18.0  |
| `anda_cognitive_nexus_server`                | 0.16.0  |
| `@ldclabs/kip-do` (with `kip-lang` `^2.6.0`) | 0.16.0  |
| `anda_kip_wasm` (parser test oracle)         | 0.15.0  |

### Upgrading

1. The first open installs the new revisions of the bundled packages
   (`cognitive-memory@2.0.0` is now `sha256:d28de430…`). Do not reopen the store
   with an older engine afterwards.
2. **`accepted_values` holds values.** A `BELIEF SLOT` used to list Proposition
   ids. It now lists the accepted objects as KQL returns them: a literal, or
   `{id}` for a Concept. Proposition ids are in `candidate_projections`.
3. **Imported claims need `include_imported: true`.** The baseline (version 4)
   and structural (version 2) policies leave out `mode: "imported"`, as
   `kip:memory-default` already did (§49). Claims migrated from KIP 1.x have that
   mode. A Space created by an older engine keeps the baseline recorded with it
   until the host publishes another with `set_projection_policy`.
4. **`prefers` partitions by kind.** Two preferences compete only within one
   Concept Type and, where that type makes `attributes.kind` immutable, one kind.
5. Rust hosts matching on `Command` add an arm for `Command::Control`, and code
   building `WhereClause::BeliefSlot` adds `partition`. Matches on
   `memory::binding::Operation` add `Stage` and `Status`, and a
   `MemorySessionSnapshot` literal adds `open_captures`.

### Both engines

- `functional_by: "object_kind"` (§20.15), the standard `Choice` type, and the
  third argument of `BELIEF SLOT`, which narrows the answer to one partition. An
  editable `kind` never partitions.
- `kip:memory-default` resolves a conflict by elimination: each rule drops the
  candidates another one prevails over, and the rest go to the next rule. A
  conflict between two scoped claims no longer revives an unscoped default.
  Candidates that name the same value through merged Concepts compete as one, and
  `accepted_values` lists that value once.
- `include_imported`, and `basis.include`, which names the `include_*` options a
  read turned on. They no longer rename the policy to `…+custom`. A derivation
  formed with an option on is `needs_review` for a read without it, and a
  dispatch is checked with the options its decision named.
- A slot whose only candidates are rejected is `uncertain`, in the slot and in
  a candidate's `slot_status`.
- `Operation.ast` (§73.2, capability `exec_ast`): refused as its text would be
  when no text could have produced it. A resend under one idempotency key may
  use either form.
- `language: "CONTROL"` (capability `control_operations`): `repair_recording`,
  `read_exposures`, `promote_draft` and `set_quarantine`, with authorization,
  replay, preconditions and `governance` Receipts. `erasure_plan` and dry runs
  fail `UnsupportedCapability`.
- The exposure log takes `after_seq`, and its page limit is 1024.
- `DependencyBasis.queries` and `next_invalid_at` (§57.7): derived elements
  evaluate selection/absence query dependencies and upcoming temporal validity
  boundaries at read time.
- Both `anda_cognitive_nexus` and `@ldclabs/kip-do` pass all 505 cases across
  the 32-fixture KIP 2.0 engine conformance suite (`host-boundaries.json`
  included) with zero skips.
- An imported element's `_system.origin` names the importing Principal and the
  `import_id`, and later writes to it keep the `import_id`. Importing a claim, or
  releasing it from quarantine, gives no right to retract or supersede it as its
  author.
- An element keeps its author through later writes by other Principals. Updating,
  relabelling or releasing somebody else's claim used to make the updater its
  author, who could then retract, supersede or repair it, and changed who counts
  as the observer of a graded outcome. `_system.origin` still names the latest
  writer. An element another Principal had already updated before the upgrade
  stays attributed to that Principal.
- Releasing a merged Concept from quarantine leaves it `merged`.
- Capsules carry superseded Assertions, corrected Evidence and merged Concepts,
  which used to be listed as `unavailable`; import accepts both the `{id}` form
  they are now written in and a bare id, and restores the merge. They also carry
  elements written by a session without a client name (their channel reads
  `unspecified`), and a Literal such as `"A-12"` stays a Literal on import.

### `anda_cognitive_nexus`

- `PREVIEW IMPORT CAPSULE … INTO` another Space needs `read` there; without it the
  Space answers as if it did not exist.
- A `closed` or `referential` Capsule includes the survivor of a merged Concept
  and the other side of a supersession, so it can be imported.
- Capsules carry Propositions whose object is a Literal, written as a JSON scalar.
- A record left out of a Capsule for lack of permission is listed as `redacted`,
  not `unavailable`.
- A dependency query that fails is charged to the read's budget.

### `anda_kip`

- `ControlOperation`, `DraftSymbolKind`, `MAX_CONTROL_EXPOSURES`,
  `Operation::control`, `ProjectionBasis::include` and `memory::EXEC_AST_SCHEMA`.
- AST types refuse unknown members, so a misspelled member of a supplied `ast`
  fails instead of being ignored.
- Memory Interface binding (`anda_kip::memory::binding`): `recall` with
  `mode: "resume"` accepts requests that omit both `query` and `target_ref` for
  deterministic, model-free scoped resume briefings (`KIP2-MIF-022`).
- The binding also covers the host operations `stage` and `status`
  (`StageInput`, `StatusInput` and their results). `MemorySession` builds
  `stage`, `status`, `observe`, `revise`, `feedback` and `forget` requests, and
  keeps the capture time of an unanswered inline capture across restarts, so a
  retry sends the same one.

### `anda_cognitive_nexus_server`

- A CONTROL write whose response is lost to a timeout answers `outcome_unknown`,
  like a KML write.

### `@ldclabs/kip-do`

- `executeKip` and `executeKipBatch` take `{ ast }` and `{ control }` in place of
  text. A request operation carrying none or several of `command`, `ast` and
  `control` is now `InvalidRequestEnvelope`, and a declared `language` that
  disagrees with the command is `LanguageMismatch`, as in the Rust engine.
- Capsule import (`capsule_import`): the host methods `importCapsule` and
  `importCapsuleMapped`, and the `PREVIEW IMPORT CAPSULE` statement.
- Requires `@ldclabs/kip-lang` 2.6.0 and `ajv` 8.21.0.

## [anda_db 0.15.0 / anda_kip 0.16.3 / anda_cognitive_nexus 0.17.0] — 2026-12-23

A performance and simplification release of the whole storage stack, with
**new storage formats**. It reads everything older releases wrote, but older
releases cannot read what it writes. The KIP protocol version and the bundled
Schema Packages are unchanged.

| Package                                                                              | Version |
| ------------------------------------------------------------------------------------ | ------- |
| `anda_db`, `anda_db_schema`, `anda_db_derive`                                        | 0.15.0  |
| `anda_db_btree`, `anda_db_tfs`, `anda_db_hnsw`, `anda_object_store`                  | 0.15.0  |
| `anda_db_server`, `anda_cognitive_nexus_server`                                      | 0.15.0  |
| `anda_cognitive_nexus`                                                               | 0.17.0  |
| `anda_kip`                                                                           | 0.16.3  |
| `anda_kip_wasm` (parser test oracle, rebuilt from the new parsers)                   | 0.14.3  |

`@ldclabs/kip-do`, `anda_db_utils`, `anda_db_shard_proxy` and `cf-tokenizer` have
no functional changes and keep their versions.
**The Python binding `anda_cognitive_nexus_py` is removed**; 0.14.1 was its last
version.

### Upgrading

1. Update the `anda_db*` crates and `anda_object_store` together to `0.15`, and
   `anda_cognitive_nexus` to `0.17`. `anda_kip` stays compatible with 0.16.2.
2. **Back up first; there is no way back after the first write.** Stop older
   releases before opening a store with this one, and do not open it with them
   again:
   - Through `MetaStore` or `EncryptedStore`, an older release reports "invalid
     generation identifier".
   - Otherwise it fails to open a collection with a BM25 or HNSW index. Without
     one, `get` fails and `search` skips documents with a `Vector` field.
   - After an unclean shutdown it cannot use the records of unfinished updates
     and removals either.
3. No migration step is needed. BM25 and HNSW indexes are converted when a
   collection is opened and replaced by its first flush; documents and other
   objects change form when they are next written. The first open of a Nexus
   store also builds indexes on the claims of an actor and on corrected Evidence.
4. Adapt callers to the smaller APIs listed below. The most likely ones:
   - `AndaDB::flush_metadata()` takes no argument.
   - `Hnsw::search` is gone; use `try_search`.
   - `get_btree_index`, `get_bm25_index` and `get_hnsw_index` return the index
     types themselves instead of views.
   - The `anda_db_tfs` features `tantivy` and `tantivy-jieba` are gone; use
     `jieba` or `full`.
5. Nexus hosts should flush periodically, for example with `AndaDB::auto_flush`,
   because a commit no longer does. A Principal's own approval no longer counts
   unless it says `allow_self_approval`.
6. Python applications that embedded `anda_cognitive_nexus_py` can call
   `anda_cognitive_nexus_server` over HTTP/JSON-RPC instead.
7. Optional, once per store: `Collection::compact_btree_index` repacks a
   fragmented B-tree index, and `find <root>/gen -type d -empty -delete`, run
   while the store is closed, removes directories older versions left behind.

The 0.8, 0.11, 0.13 and 0.14 format fixtures are still read, and `v0_15` is added
beside them.

### Removed

- `anda_cognitive_nexus_py`, the Python binding, with its `py/` project, the
  `make test-py` target and the `release-py` build profile.

### `anda_db`

- `anda_db`: `Hnsw::search`, which returned nothing on an error, is gone; use
  `try_search`.
- `anda_db`: a crash while a collection is created or deleted no longer blocks
  its name. Most interruptions used to make every later open fail with
  `AlreadyExists`, and one let the next collection of that name find deleted
  documents again. Unfinished names are recorded in
  `DBMetadata::pending_collections` and cleared by the next creation. Objects of
  any other unregistered collection are still never deleted implicitly.
- `anda_db`: queries and searches leave out documents whose `add` has not
  finished. They used to return an id that `get` reported as missing.
- `anda_db`: fewer requests and round trips. Measured with 20 ms per request,
  1,000 documents, three B-tree indexes and one BM25 index:
  - open after a clean shutdown: 54 to 14 reads, 287 to 136 ms
  - flush after one add: 131 to 66 ms; after a change of an unindexed field:
    43 to 22 ms
  - read a document that was just written: 21 to 0 ms, because written documents
    enter the cache
  - update a document again: 44 to 22 ms for an unindexed field, 66 to 21 ms for
    an indexed one
  - the first `add` after a clean shutdown takes one more request, 24 to 44 ms,
    because `close` gives back reserved document ids
- `anda_db`: **an older release must not open a store this one was not shut down
  cleanly on.** The record of an updated or removed document holds only its id,
  is named after it, and is written once per document between two flushes. The
  checkpoint moved into the collection metadata (`CollectionStats::check_point`).
  Records of older releases are still understood.
- `anda_db`: storage statistics are saved by `close` and no longer by every
  flush. `AndaDB::flush_metadata` lost its argument.
- `anda_db`: combined filters are evaluated on bitmaps. For 60,000 documents and
  all matching ids: two equalities 500 to 265 µs, an equality and half of a range
  1,409 to 800 µs, an equality and a `Not` 1,308 to 388 µs, an `Or` of two
  equalities 1,367 to 296 µs. An equality with a range of 600 ids takes about
  10 µs more, 33 to 42 µs. Pages of equality filters are unchanged.
- `anda_db`: a smaller API. `Collection::get_btree_index`, `get_bm25_index` and
  `get_hnsw_index` return `&BTree`, `&BM25` and `&Hnsw`, whose methods that change
  an index are private now; `BTreeIndexView`, `BM25IndexView` and `HnswIndexView`
  are gone. So are the unused streaming functions of `Storage` (`stream_reader`,
  `stream_writer`, their `_with_limit` variants, `to_writer`, `SingleWriter`,
  `DEFAULT_STREAM_LIMIT`) and the `async-compression` dependency. Use
  `fetch_bytes` for legacy streams up to `max(256 MiB, 16 × max_small_object_size)`
  in both stored and decompressed form.
  `StorageConfig::object_chunk_size` has no effect any more.
- `anda_db`, `anda_db_schema`: collection reads decode a field declared as
  `Vector` straight into one (`DocumentOwned::from_stored`) instead of building
  a value per component first. With the packed form, decoding and validating
  a 1536-dimension document measured 0.26 µs instead of 23 µs at
  `opt-level = 3`, and 0.84 µs instead of 29 µs at `"z"`. Older documents take
  4.8 µs and 13 µs.
- `anda_db`: a page of an AND of indexed equalities and an `_id` list walks the
  list and looks each id up in the posting when the list is the shorter of the
  two, instead of scanning the posting between the smallest and largest listed
  id. `QueryStats` counts these lookups as `membership_probes`.
- `anda_db`: `Collection::reserve_id` sets the next document id aside without
  writing anything, and `Collection::add_with_id` stores a document under it, for
  callers whose documents refer to each other. Keep the returned `ReservedId`
  until the document is written. Recovery finds such a document whatever was
  checkpointed in between.

### `anda_db_schema` and `anda_db_derive`

- `anda_db_schema`: a `Vector` field of a `Document` is stored as a byte string
  of little-endian bf16 values instead of an array of integers. Existing
  documents need no migration and change form when they are next written. JSON
  output and vectors nested in maps or arrays are unchanged.
  A 1536-dimension document takes 3082 bytes instead of 4618, or 2470 instead
  of 2934 after the default compression.
- `anda_db_schema`: writing cbor2 `Tag`, `Simple` or `RawValue` markers through
  a typed or `Json` field either stores what they stand for or fails, as the
  CBOR route does. Some of these writes used to store the marker's internal
  name as data.
- `anda_db_schema`: an integer inside a stored `Json` value now deserializes
  into an `f32` or `f64` target, like an integer in a float field does.
- `anda_db_schema`: field names and map keys quoted in error messages are
  truncated like values already were, and out-of-range integers are printed as
  they are. The wording of several errors changed.
- `anda_db_derive`: `char` fields and map keys are inferred as `Text`, which is
  how serde writes them; `#[field_type = "char"]` is accepted as well.
- `anda_db_schema`, `anda_db_derive`: typed, untyped and `Json` serialization
  share one implementation, checked against the CBOR route by
  `tests/serde_equivalence.rs`. Converting `Json`, untyped and small struct or
  enum values measured up to about 20% slower (at most 2.6 µs per value in the
  benchmark); typed writes are unchanged and vectors are faster at `"z"`.

### `anda_db_btree`

- `anda_db_btree`: a posting that outgrows its full bucket moves to the current
  bucket while that has room, instead of always opening a new one. Indexes past
  `bucket_overload_size` used to scatter into thousands of small objects: with
  20,000 keys and 400,000 documents, 14,645 buckets for 2.5 MB are now 4. Run
  `Collection::compact_btree_index` once to repack an index that is already
  fragmented.
- `anda_db_btree`: ids of a posting are kept in ascending order. After a
  deletion, every write to a posting used to make the next `ordered_ids` (an
  `Eq` filter) copy and sort it again: 11 ms for 1,000,000 ids, now O(1). Such
  postings also take 8 bytes per id instead of 30 to 44. Removing an id costs
  about 0.1 ms in the middle of 1,000,000. Postings of older releases are sorted
  while loading. `ordered_ids` returns `Arc<Vec<_>>`; `cached_ordered_ids` is
  gone from `BTreeIndex` and from `BTree` in `anda_db`, and so is
  `QueryStats::bitmap_ids`, because opening a posting no longer has a cold path
  to plan around.
- `anda_db_btree`: the hash map, the ordered key set and the buckets share one
  entry per key, so range scans no longer look every key up by hash, and keys
  are hashed with Fx instead of SipHash. Measured on 1,000,000 keys, first for
  `u64` and then for `String` keys at `opt-level = "z"`:
  - full scan per key: 190 to 17 ns, 375 to 58 ns
  - page of 100 keys: 27 to 6 µs, 39 to 8 µs
  - point lookup: 197 to 158 ns, 523 to 261 ns
  - insert: 640 to 350 ns, 1.9 to 1.5 µs
  - load: 550 to 369 ms, 1.28 to 0.94 s
  - memory per key: 166 to 123 bytes, 202 to 156 bytes
- `anda_db_btree`: mutations run one at a time under a single writer lock;
  queries never wait for it as a whole. Running them concurrently was already
  slower than one thread, and needed rechecks for every interleaving.
  `insert_array` now inserts all values or none, where a serialization failure
  or a concurrent uniqueness conflict used to leave a prefix behind.
  `batch_update` holds the lock across its insertion and removal, so a purge of
  the same document can no longer run in between and drop both the old and the
  new value.
- `anda_db_btree`: added `BTreeIndex::purge_ids`, which removes documents with
  unknown field values in one pass; `BTree::purge_ids` in `anda_db` uses it.

### `anda_db_tfs`

- `anda_db_tfs`: a bucket now holds the complete index of *some documents*
  instead of the complete postings of some tokens. Adding, updating or removing
  a document rewrites one or two buckets of bounded size; it used to rewrite
  nearly the whole index, and frequent words made a bucket grow without limit.
  Existing indexes are converted when they are opened, and replaced by the
  first flush. Scores are unchanged. Measured at `opt-level = 3` with a 1 MiB
  bucket limit, first for 98,000 English and then for 50,000 Chinese
  paragraphs:
  - flush after adding one document: 115 to 5 ms, 165 to 5 ms
  - written by it, compressed: 7.2 to 0.56 MB, 9.7 to 0.59 MB
  - load: 85 to 25 ms, 119 to 37 ms; the one-time conversion takes 0.11 and 0.17 s
  - whole index, compressed: 7.2 to 3.7 MB, 9.7 to 6.0 MB
  - memory: 62 to 40 MB, 98 to 64 MB
  - search for several common words: 2.3 to 0.37 ms, 0.87 to 0.22 ms
  - search for one rare word: 1.4 to 5 µs, 2.6 to 3.8 µs, because every
    bucket is looked at
  - remove by text: 107 to 16 µs, 290 to 45 µs
- `anda_db_tfs`: `NOT` operands work on an index of any size. A complement of
  the whole index used to fail above 10,000 documents.
- `anda_db_tfs`: fixed boolean queries whose operators touch a parenthesis:
  `alpha AND NOT(beta)` returned the documents *with* `beta`, because the
  operators were only recognized between two spaces. `AND`, `OR` and `NOT` are
  now whole words next to spaces or parentheses. Any number of surplus `)` is
  ignored, and an operator without operands is an ordinary word.
- `anda_db_tfs`: no longer depends on `tantivy`, which removes 56 crates from
  the lock file. The built-in tokenizers produce the same tokens, offsets and
  positions as before, compared over 48 MB of text including every Unicode
  character. Tokenizers and filters of the `tantivy` crate still work with
  `TokenizerChain`. The features `tantivy` and `tantivy-jieba` are gone;
  `default_tokenizer` is always available, and `jieba` or `full` enable
  `jieba_tokenizer`.
- `anda_db_tfs`: uses `frostem` 3 and `jieba-rs` 0.12, which segments Chinese
  about 15% faster and keeps its dictionary in 20 MB instead of 34 MB. Indexes
  need no rebuild. English stems are unchanged for 236,000 dictionary words, and
  so are the segments of the text above and of all 349,000 Jieba dictionary
  words. `jieba-rs` now guesses unknown words with `f32` instead of `f64`
  probabilities, so a run of characters with two equally likely splits can come
  out differently: about 1 in 100,000 runs of random characters, and 3 in 100
  runs that only repeat two characters at random.
- `anda_db_tfs`: a smaller API.
  - `BM25Index::load_all(tokenizer, metadata, concurrency, f)` is the only way
    to load and is strict. `load_all_strict`, `load_all_strict_concurrent`,
    `load_metadata`, `load_buckets`, `load_buckets_strict`, `is_fully_loaded`
    and partially loaded indexes are gone.
  - `flush_with` takes the number of concurrent writes and replaces
    `flush_concurrent_with`; there is no separate limit on bytes in flight.
  - `has_pending_flush` replaces `has_dirty_buckets` and
    `has_pending_metadata_flush`.
  - Removed: `search_scoped_by` (use `prepare_scope` and
    `search_prepared_by`), `flat_full_text_search`, `detect_script`, `Script`,
    `JiebaMergeFilter` and `BM25Error::NotFound`, which was never returned.

### `anda_db_hnsw`

- `anda_db_hnsw`: rewritten, with a new storage format. Vectors are kept and
  stored in segments of up to 1,024 instead of one object each, so a flush
  writes the segments that changed instead of every node whose links did. The
  links are stored apart, and only once a sixteenth of them changed. Existing
  indexes are converted when they are opened, and replaced by the first flush.
  Measured with 384 dimensions and cosine distance on a busy Apple M1 Pro, as
  old to new, at `opt-level = 3`:
  - insert one of 10,000 vectors: 898 to 0.4 µs; 840 to 514 µs into a graph of
    12,000
  - search for 10 of 10,000 vectors: 342 to 309 µs, recall 0.993 to 1; 338 to
    227 µs in a graph of 12,000, recall 0.990 to 0.991
  - objects written after inserting 1, 10 and 100 vectors into 5,000: 65, 627
    and 3,692, now 1 each time, of up to 200 KB
  - flush of a database of 1,500 documents on a disk with fsync, after adding 1
    and 10: 1.4 and 10.8 s, now 0.1 s both times; without a vector index it
    takes 0.06 s
  - reopen a database of 3,000 documents: 183 to 9 ms
  - remove 1,000 of 5,000 vectors: 44 to 0.3 ms; 65 to 5 ms from a graph
- `anda_db_hnsw`: up to `HnswConfig::graph_threshold` vectors (10,000 by
  default), a search compares the query with every vector, and its results are
  exact. Above it, each insertion links two waiting vectors into the graph, so
  there is no pause to build it. Set it to 0 to always use the graph.
- `anda_db_hnsw`: removing a vector marks it, and one pass over the graph takes
  out all marked ones when they exceed a sixteenth of it. Nodes that lose more
  than half of their links always get new ones, which replaces the option
  `reconnect_on_delete`. Stored configurations with that field stay readable.
- `anda_db_hnsw`: vectors and queries need an L2 norm of at most 9.2e18, for
  every metric. `Cosine` had no such limit, and the others had a limit for
  stored vectors but not for queries. Stored vectors beyond it are skipped with
  a warning when an old index is converted.
- `anda_db_hnsw`: all metrics share one distance kernel for NEON, AVX2 and
  plain Rust, instead of 18 functions.
- `anda_db_hnsw`: a smaller API.
  - `HnswIndex::load_all(metadata, concurrency, f)` and
    `flush_with(now_ms, concurrency, metadata_f, f)` read and write
    `HnswObject`s, like the BM25 index. `flush_with` returns the replaced
    objects for the caller to delete, and must not run next to a write.
  - Removed: the other ways to flush and load, `purge_removed_nodes`,
    `RecoveryReport`, `HnswNode`, `get_node_with`, `LayerGen`,
    `SearchWorkspace`, `HnswIndex::new` (use `try_new`) and
    `HnswError::NotFound`. `get_vector` replaces `get_vector_with`.

### `anda_object_store` and the servers

- `anda_object_store`: an object of at most 16 KiB is stored inside its metadata
  document, so a put is one backend write instead of a payload write, a metadata
  write and a delete. `with_inline_limit` on both builders changes the limit, and
  `0` turns it off. Existing objects stay readable and change form when they are
  next written. Measured on a local disk at `opt-level = 3`, with other work
  running on the machine:
  - `MetaStore`, 1 KiB with fsync: create 28.8 to 13.1 ms, overwrite 25.1 to 12.2 ms
  - without fsync: create 504 to 229 µs, cold read 88 to 47 µs, cached read 40 to
    0.7 µs, delete 146 to 92 µs
  - `anda_db` with fsync: insert 30 to 12 ms per document, remove 30 to 14 ms,
    flush of 30 documents 780 to 306 ms
- `anda_object_store`: fixed a leak of empty directories on local file systems.
  Every key had its own directory under `gen/`, which outlived the key, and
  AndaDB creates and deletes a key per mutation: 500 updates of one document
  left 512 directories. Payloads are now sibling files. Directories of older
  versions stay; delete them while the store is closed with
  `find <root>/gen -type d -empty -delete`. Do not use the
  `with_automatic_cleanup` option of `LocalFileSystem` for this, because it makes
  concurrent writes fail.
- `anda_object_store`: `MetaStore` reports a payload that is shorter or longer
  than its metadata says. It used to return the damaged data without an error.
- `anda_object_store`: `collect_garbage` checks every payload object on its own
  and needs no memory budgets, so `max_metadata_entries` and `max_candidates` are
  gone from `GarbageCollectionOptions`. Small objects cost it nothing: 5,000 of
  them took 420 ms and now take less than 1 ms; 5,000 objects of 20 KB took 440 to
  620 ms and now take 170 to 220 ms.
- `anda_db_server`, `anda_cognitive_nexus_server`: collect garbage in the
  background after opening a local store, only under the databases they opened,
  because another process may be writing other databases in the same directory.
  Nothing in this workspace called it before, so payloads left by a crash were
  never reclaimed.
- `anda_object_store`: a read whose payload was replaced meanwhile takes the newer
  commit from the cache, and retries for as long as the key keeps changing
  instead of once.
- `anda_object_store`: `MetaStore` and `EncryptedStore` are aliases of one generic
  `Store`, and so are their uploaders. Removed:
  `EncryptedStoreBuilder::with_meta_cache` (use `with_meta_cache_bytes` and
  `with_meta_cache_ttl`) and the deprecated `with_conditional_put`.

### `anda_kip`

- `anda_kip`: rewritten parsers, without `nom`. The next keyword or character
  decides the rule, so nothing is tried and undone. Measured on an Apple M1 Pro
  at `opt-level = 3`, as old to new:
  - a 59-byte and a 306-byte `FIND`: 3.0 to 0.9 µs, 11.9 to 3.3 µs
  - a 475-byte `MUTATE`: 22.6 to 6.2 µs; one of 2,000 mutations: 4.3 to 0.9 ms
  - a 1,536-number array: 765 to 115 µs
- `anda_kip`: a syntax error is one line that says where the text went wrong,
  what the grammar expected there and what it found. Mistakes inside a `FILTER`,
  such as an unknown function, used to be reported at its opening parenthesis,
  and a missing keyword as `Tag`.
- `anda_kip`: commands nested up to the documented 64 levels parse on a 2 MiB
  thread stack in debug builds; 44 nested `WHERE` blocks used to overflow it.
- `anda_kip`: rejects two spellings the grammar and the TypeScript parser never
  had: a list or object that holds only a comma (`{,}`, `[,]`), and a space
  other than ASCII between `CREATE` and `EVIDENCE`, `ASSERTION` or `ACTIVITY`.
- `anda_kip`: `PreparedRequest::execute_readonly`, so that a host which inspects
  a request before running it on a read-only path parses it once.
- `anda_kip`: `execute_request` and its variants report the top-level response
  `context` when every operation that ran reported the same one. It was always
  missing.
- `anda_kip`: `memory::binding::Request::intent` applies the limits of
  `kip-memory.schema.json` to `request_id`, `space`, `budget` and repeated
  `requires`, which it used to accept unchecked.
- `anda_kip`: checking 20,000 `ingest.evidence` entries takes 1.7 ms instead of
  253 ms, and `canonical_json` of 1,000 records (164 KB) 0.44 ms instead of
  1.5 ms.
- `anda_kip`: a query may list more than 65,000 values, and `(…)` tuples nest as
  deep as any other bracket. A second set of limits, checked after parsing,
  used to refuse both. The parser still bounds input length, bracket nesting
  and the depth of `FILTER` operators across groups. A transported `ast` has
  a JSON nesting limit of 128.

### `anda_cognitive_nexus`

- `anda_cognitive_nexus`: a commit no longer flushes every collection. `anda_db`
  stores each row before a write returns, so the redo plan and the rows are
  enough; the host's periodic flush is a checkpoint that keeps the next open
  short. Creating a Concept in a Space of 4,000 elements took 59 writes and
  2.6 ms and now takes 6 writes and 0.13 ms (in memory; every write saved is a
  round trip on object storage). Opening a store takes about 25 ms more for
  every 1,000 commits made since the last flush, so a host that never flushed
  should start to, for example with `AndaDB::auto_flush`.
- `anda_cognitive_nexus`: a statement writes nothing before it commits. Element
  ids are reserved in memory instead of by inserting placeholder rows, so a
  rejected or previewed statement has nothing to clean up and `PREVIEW KML` no
  longer waits for, or stops, other Spaces. Placeholders an older release left
  are still removed when a store is opened. It needs `anda_db` 0.15,
  which adds `Collection::reserve_id`.
- `anda_cognitive_nexus`: a query with a `LIMIT` stops as soon as it has its rows,
  if its block starts from an element pattern without a fixed `id`, every later
  clause follows from what is already bound, and it has no `ORDER BY` or
  aggregate. Other queries are solved whole, as before. A join over a
  Space of 4,000 elements went from 47 to 0.2 ms, with `BELIEF` from 95 to 0.5 ms;
  at 32,000 elements they take 0.4 and 1.1 ms. Pages contain the same rows in
  the same order.
- `anda_cognitive_nexus`: decoded elements are shared by all queries, in a cache
  that uses up to half of the object cache budget on top of it. A full scan of a
  Space that fits is about five times as fast (`ORDER BY`: 8.5 to 1.8 ms for
  4,000 elements).
- `anda_cognitive_nexus`: `PURGE` finds what refers to an element through indexes.
  It read the whole Space, which took 240 ms for 16,000 elements and failed with
  `ResourceExhausted` above 100,000; it now takes 2 to 3 ms.
- `anda_cognitive_nexus`: `LIST SPACES` and `DESCRIBE SPACE` answer only about
  Spaces the caller may discover. They named every Space, with its description and
  owner, to anyone who could discover one.
- `anda_cognitive_nexus`: a Principal's own approval no longer counts towards the
  approvals its operation needs, unless the approval says `allow_self_approval`.
- `anda_cognitive_nexus`: removed functions nothing called: `Transaction::abort`
  (drop the transaction instead), `Transaction::authorize_new`,
  `Solutions::{join, left_join, anti_join}`, `Context::{active_concepts,
  match_element}`, `Store::elements_at`, `EffectiveAuthority::attribution_assurance`,
  `Permission::grantable_by_cognitive_content`, `Belief::policy_identity`,
  `contracts::validate_record` and `governance::store::audit_id`.

## [anda_db 0.14.6 / anda_db_schema 0.14.4 / anda_object_store 0.14.4 / anda_db_btree 0.14.4 / anda_db_tfs 0.14.4 / anda_db_hnsw 0.14.3] — 2026-12-14

Serialization performance release on `cbor2` 1.3; no storage-format or API
changes (`anda_cognitive_nexus_server` 0.14.4, `anda_db_server` 0.14.4).
The workspace now requires `cbor2` 1.3, and `anda_db` requires the new
`anda_db_schema`, `anda_db_btree`, `anda_db_tfs` and `anda_db_hnsw` patches.

- All crates: encoded into an existing `Vec<u8>` with `cbor2::to_vec_into`
  instead of `to_writer`, writing directly into the buffer and honoring its
  capacity hints rather than going through the `std::io::Write` adapter
  (B-Tree/BM25/HNSW buckets, nodes and metadata, collection metadata and IDs,
  sidecar metadata, schema CBOR fallbacks and server responses). Encoding a
  ~480 KB bucket measured about 1.9x faster.
- `anda_db` (0.14.6): composite B-Tree keys append each field with
  `cbor2::to_canonical_vec_into`, removing the per-field temporary buffer and
  copy of `to_canonical_writer` (about 1.7x faster for a three-field key).
- `anda_db`, `anda_db_btree`, `anda_db_tfs`, `anda_db_hnsw`,
  `anda_object_store`, `anda_db_server`: decoded in-memory payloads with
  `cbor2::from_slice` instead of `from_reader(&bytes[..])`, borrowing field
  names and using the slice fast paths. Trailing-byte handling is unchanged.
  Untagged byte strings now reach `Deserialize::deserialize_any` visitors
  through `visit_borrowed_bytes` (default: `visit_bytes`) rather than
  `visit_byte_buf`, matching the `anda_db_schema` 0.14.2 dispatch for Candid
  types such as `Nat`, `Int` and `Principal`.

## [anda_kip 0.16.2 / anda_cognitive_nexus 0.16.2 / anda_db 0.14.5 / anda_db_schema 0.14.3 / anda_object_store 0.14.3] — 2026-12-14

Dependency upgrade release; no storage-format changes
(`anda_cognitive_nexus_server` 0.14.3, `anda_db_server` 0.14.3).

- `anda_object_store` (0.14.3): HEAD results answered from the commit point
  now carry an empty `range` (`0..0`) to match their empty body; the object
  size stays in `meta.size`. `object_store` 0.14.3 made `GetResult::bytes`
  reject a body shorter than `range`, so calling `bytes()` on a HEAD result
  from `MetaStore` or `EncryptedStore` 0.14.2 failed with
  `expected N bytes, got 0`.

- `anda_kip` (0.16.2), `anda_cognitive_nexus` (0.16.2): upgraded `jsonschema`
  0.64 → 0.66. `anda_kip::schema_validator` returns `jsonschema::Validator`,
  so Nexus now requires `anda_kip` 0.16.2; publish `anda_kip` first.
- `anda_db_schema` (0.14.3), `anda_db` (0.14.5): upgraded `ic_auth_types`
  0.10 → 0.11. `anda_db_schema` re-exports `ByteArrayB64` / `ByteBufB64`, so
  callers that name these types through their own `ic_auth_types` dependency
  must move to 0.11 as well. `anda_db` and Nexus now require `anda_db_schema`
  0.14.3.

## [anda_db_schema 0.14.2] — 2026-12-07

Patch release fixing CBOR visitor dispatch in the direct `Document` /
`FieldValue` deserializer introduced in `anda_db_schema` 0.14.1.

- `anda_db_schema` (0.14.2): dispatched `FieldValue::Bytes` via
  `visitor.visit_bytes(&v)` in `FieldValueDeserializer::deserialize_any` and
  `deserialize_bytes` while keeping zero-copy `visitor.visit_byte_buf(v)` for
  `deserialize_byte_buf`, matching `cbor2::de::Deserializer`. This fixes
  `Failed to deserialize: Not called by Candid` failures (and prevents silently
  stripping a leading `0x02` byte) for types such as `ic_principal::Principal`
  and `candid` numeric/reference/IDL values that reserve `visit_byte_buf` for
  Candid's tagged wire framing.
- `anda_db_schema` (0.14.2): dispatched `deserialize_str` via
  `visitor.visit_str(&v)` on both `FieldValueDeserializer` and
  `JsonDeserializer` while preserving `visitor.visit_string(v)` for
  `deserialize_string`, with regression tests in `field::tests`.

## [anda_kip 0.16.1 / anda_cognitive_nexus 0.16.1 / @ldclabs/kip-do 0.15.1 / anda_db 0.14.4] — 2026-12-06

Format-compatible hardening, throughput, and memory-reduction release across
the Rust workspace, standalone services, and TypeScript engine (`anda_db_btree`
0.14.3, `anda_db_tfs` 0.14.3, `anda_db_hnsw` 0.14.2, `anda_object_store` 0.14.2,
`anda_db_schema` 0.14.1, `anda_kip_wasm` 0.14.2, `anda_cognitive_nexus_server`
0.14.2, `anda_db_server` 0.14.2, `anda_db_shard_proxy` 0.14.2, `cf-tokenizer`
1.0.1). Existing `0.14` stores and checked-in format fixtures remain readable
without migration.

- `anda_object_store` (0.14.2): fixed legacy GET preconditions so absent ETags
  no longer match `*`; avoided extra copies for single-segment `PutPayload`
  writes; enforced `WHOLE_READ_BYTES` before buffering encrypted downloads;
  detected stripped auth tags when `committed_at_ms` is present; compacted
  upload ciphertext tails only when at least 75% of the backing buffer is dead.
- `anda_db_schema` (0.14.1): added a direct `serde` serializer/deserializer for
  `Document` and `FieldValue` that skips intermediate `cbor2::Value` DOM trees
  while preserving CBOR major types, integer struct-key handling, fixed-length
  sequence checks, non-human-readable map keys, and automatic fallback for
  `@@`-prefixed `cbor2` marker types.
- `anda_db_btree` (0.14.3), `anda_db_tfs` (0.14.3): deduplicated stored keys
  and tokens behind `Arc` wrappers (`SharedKey` / `SharedToken`); omitted the
  per-posting position hash map for strictly monotonic B-Tree posting lists;
  added bounded concurrent bucket load and flush APIs; clamped
  `BM25Config::bucket_overload_size` to at least 64, added a legacy bucket ID
  cap and explicit `legacy_format` tracking, used saturating arithmetic, and
  collapsed scoped BM25 scoring to a single pass.
- `anda_db_hnsw` (0.14.2): removed `papaya` in favor of a compact `u32` slot
  graph, dense layer-0 reverse edges, and unified `structural_lock -> graph ->
  entry_point` lock ordering; added NEON and runtime-detected AVX2+FMA distance
  kernels with a zero-distance duplicate fast path; retained bounded
  generation-stamped visited scratch with a sparse overflow set above 1M slots;
  preserved document-ID tie-breaking; released the graph lock before
  `get_vector_with` callbacks; and computed per-node upper size bounds during
  flush preflight while resolving wire adjacency one upload at a time.
- `anda_db` (0.14.4): shared one object cache per database with per-handle
  ownership checks so reopened collections never serve stale bytes after an
  unacknowledged `PUT`; enforced hard cumulative byte bounds on streaming reads
  and CBOR encoding; fixed short-chunk zstd header sniffing and `BoundedReader`
  pointer invariants; reused thread-local zstd contexts; decoded concatenated
  data and skippable zstd frames under a single plaintext budget while
  rejecting trailing garbage and truncated follow-up frame headers consistently
  across `fetch_bytes` and `stream_reader`; switched document ID allocation to
  checked CAS; skipped full document clones, unique-key leases, and mutation
  intents when an update touches no indexed fields while preserving read-back
  legacy field values on indexed updates; and wired concurrent B-Tree/BM25 I/O.
- `anda_kip` (0.16.1), `anda_kip_wasm` (0.14.2): added ASCII keyword fast-path
  dispatch to `parse_kip` (preserving fallback error wording), zero-allocation
  AST number validation, stack-allocated nesting checks, and depth/node budgets
  (with iterative `contains_search` and `KipValue` walks) across transported
  ASTs including `WhereClause::Filter`; replaced intermediate `serde_json::json!`
  envelopes in `anda_kip_wasm` and rebuilt the vendored parser oracle and error
  registry.
- `anda_cognitive_nexus` (0.16.1), `@ldclabs/kip-do` (0.15.1): hardened the
  Rust `REGEX` cache (pattern byte limit, NFA/DFA size limits, out-of-lock
  compilation, bounded LRU); prepared column indices, folded constants, and
  precompiled constant regexes once per `apply_filter` with recursion depth
  guards; aligned KQL string ordering (`FILTER`, `ORDER BY`, `MIN`, `MAX`) to
  Unicode NFC (§9.6) in both engines; switched `Binding::eq` and `value_key` to
  zero-DOM iterative paths, boxed `Binding::Virtual`, deduplicated
  `elements_of` directly by `ElementId`, and indexed `left_join_bounded` /
  `anti_join` once; bounded the `Arc<SchemaEnvironment>` LRU cache (keeping
  owned snapshots on public `Store::schema_environment(_at)`), loaded
  projection policies lazily on query/META paths, cached `Arc<Element>` rows
  with `FxHashMap`, finished all sibling collection opens/reopens before
  returning errors (`futures::join!`), serialized writes per MemorySpace with
  LIFO `space_lock -> lock` ordering and post-space-lock recovery checks, and
  took exclusive Nexus access for `PREVIEW` (including `PREVIEW IMPORT CAPSULE`)
  and cross-Space catalog reads. Also includes the prior migration and lineage
  fixes: Concept-only 1.x imports record their frozen source snapshot,
  preference Insights preserve source claim retention/archival state, and
  predicate description search matches across package versions and draft
  promotions in both engines.
- Low-level internal modules (`anda_cognitive_nexus::kql` and `tx`): callers
  inspecting `Context.env`, `Transaction.env`, `Context::load`, or
  `Binding::Virtual` now receive `Arc<SchemaEnvironment>`,
  `Option<Arc<Element>>`, and `Binding::Virtual(Box<VirtualBinding>)`.
- Servers, proxy, and tokenizer: built `anda_cognitive_nexus_server` (0.14.2)
  with `--profile release-speed` in its Dockerfile, refreshed its tracked
  `Cargo.lock`, bounded `truncate_request` termination, reopened poisoned
  `kip_logs` handles, and used SHA3-256 + `black_box` constant-time key checks;
  added `--cache-max-bytes` (`CACHE_MAX_BYTES`, default 64 MiB) and fixed-width
  32-byte digest comparisons to `anda_db_server` (0.14.2); added
  `--shutdown-timeout-secs`, multi-header `X-Forwarded-For` merging, generic
  HTTP 500 error responses (logging raw `sqlx` errors server-side), and
  SHA3-256 constant-time key checks to `anda_db_shard_proxy` (0.14.2); and
  added explicit `opt-level = 3`, bounded `spawn_blocking` concurrency,
  `oneshot`-based `SIGINT`/`SIGTERM` drain shutdown, truncated error echo for
  unknown `mode`, and borrowed deduplication keys to `cf-tokenizer` (1.0.1).

## [anda_kip 0.16.0 / anda_cognitive_nexus 0.16.0 / @ldclabs/kip-do 0.15.0] — 2026-12-02

- Synced KIP 2.0 at `70ba8f8`, including the memory-level vocabulary, signature
  proof schemas, bundled package pins and the 467-case engine suite.
- Both engines search visible Proposition string objects and discoverable
  predicate descriptions. SQLite Capsule exports pin the Space's draft
  vocabulary. Existing stores rebuild the affected search index on open.
- Rust hosts constructing `MemoryBundle` literals can supply the new `symbols`
  field or use `..Default::default()`. The SDK's `schema_validator` now returns
  a `jsonschema` 0.64 validator. Upgrade the SDK and Nexus together.
- `kip-do` now uses `@ldclabs/kip-lang` 2.5 and the updated Cloudflare
  development tools. Query projections return Proposition literal objects
  as bare JSON values.
- New Rust 1.x imports cite a frozen source snapshot. Generic preference options
  produce an Insight with a migration warning when the memory profile is active.

## [anda_kip 0.15.0 / anda_cognitive_nexus 0.15.0 / anda_object_store 0.14.1] — 2026-11-19

- Replaced direct Chrono dependencies with Jiff. The public KIP timestamp
  parsers and Nexus time helpers now use `jiff::civil::DateTime` in UTC.
- KIP wire and stored timestamps use `YYYY-MM-DDTHH:mm:ss.SSSZ` across the
  full four-digit year range. Legacy migration converts numeric offsets to UTC.
- Object metadata and conditional requests use the `object_store` API types.

## [anda_kip 0.14.6 / anda_cognitive_nexus 0.14.6 / @ldclabs/kip-do 0.14.6] — 2026-11-18

- Rust Nexus propagates storage read failures to callers and keeps idempotent
  no-effect receipts out of transaction history.
- The TypeScript engine paginates history after applying visibility, honors
  history snapshots under current classification, and applies field masks to
  change details. Query sorting and `MIN`/`MAX` use Unicode code point order
  across both engines. Compound grouping keys break ties by their contents.
- Both engines bind page cursors to filters that reuse a page-size parameter
  or match fields named `limit` or `cursor`. In kip-do, restart page traversals
  begun before the upgrade. `CHANGES` continues from its sequence coordinate.
- The shard proxy (0.14.1) returns `404` when an assigned shard has no registered
  backend. Unassigned databases may still use the configured default backend.
- Both Rust HTTP servers report version 0.14.1. The Nexus server image uses the
  refreshed lockfile and a smaller Docker build context. The core server uses
  the updated AndaDB and index crates.
- The Python binding (0.14.1) converts JSON `null` to Python `None`, including
  in nested KIP results. The binding is slated for retirement. Its source and
  build instructions remain available. Python applications can use the Nexus
  HTTP API.
- Synced KIP 2.0 through `f63848e`. Rust hosts can pair
  `KIP_VOCABULARY_CARD` with the Recall or Formation card. The Recall card
  includes a paginated query for claims about an entity in either direction.
- Rust `MemorySession` checks the restored Space ID and scope against the
  wire limits and counts each distinct receipt once in a recall barrier.
- Both engines use the 434-case KIP suite. The harnesses check advertised
  capabilities and require a confirmed outcome for every operation in a
  successful batch. Seven write cases now check the per-operation status,
  including `no_effect` for idempotent merges, across both KML result layouts.
  The TypeScript engine uses `@ldclabs/kip-lang` 2.4.3.
- The WASM parser oracle (0.14.1) is built with the updated Rust SDK and drops
  its direct `getrandom` dependency.
- Updated the Rust workspace to `jsonschema` 0.61, `parking_lot` 0.13 and
  `tantivy` 0.27. The public `anda_kip::schema_validator` returns the
  `jsonschema` 0.61 `Validator`, so `anda_cognitive_nexus` requires `anda_kip`
  0.14.6. The dependency updates also ship in `anda_db` 0.14.3,
  `anda_db_btree` and `anda_db_tfs` 0.14.2, and `anda_db_hnsw` 0.14.1.

## [anda_kip 0.14.5 / anda_cognitive_nexus 0.14.5 / @ldclabs/kip-do 0.14.5] — 2026-10-26

`anda_kip` and `@ldclabs/kip-do` move to 0.14.5 together with
`anda_cognitive_nexus`. Do not reopen a store this release has opened with
0.14.4 or earlier: the older engine refuses the bundled package it finds.

### KIP draft synchronization (KIP `c4f3c17`)

- Sync the vendored specification, syntax card, companions and Profile with KIP
  `c4f3c17`, including the context-precedence clarification: specificity must
  decide the entire conflict set, while succession remains scoped per actor and
  context. The existing projection algorithm is unchanged.
- Refresh projection, cognitive-record, request and package validation schemas,
  the standard memory policy and the bundled packages. The memory package keeps
  `kip://profiles/cognitive-memory@2.0.0`; its current content digest is
  `sha256:6639aa468d8728a7adf42ae4a306394a06ed69906ee8e29c87c25c06a6a6dd9c`,
  and `kip://domains/general@1.0.0`, which pins it, is now
  `sha256:ef27799f…`.
- Refresh the shared engine-suite provenance and generated TypeScript contracts,
  profiles and fixtures.

### Fixes

- `anda_cognitive_nexus`, `@ldclabs/kip-do`: stores bootstrapped by 0.14.0–0.14.4
  keep opening. The draft revised `cognitive-memory@2.0.0` and `general@1.0.0`
  without a version bump, so every host start, which installs the bundle again,
  would fail with `DigestMismatch` as a same-version replacement, and the old
  bytes no longer match the schema digests they pin. Opening a Nexus now replaces
  exactly the revisions earlier releases bundled (`sha256:734aa0fd…` and
  `sha256:454f59b9…`) with this release's, whether or not the host installs the
  bundle; any other content under a bundled reference is still refused.
- `@ldclabs/kip-do`: `EvidenceCorrectionRequired` points to
  `TRANSITION :old TO "corrected" BY :new`, as the Rust engine and the error
  registry do, instead of a `CORRECT ... BY` statement KIP 2.0 does not have.

### Dependencies

- `anda_cognitive_nexus` requires `anda_kip` 0.14.5. Its bundled package pins
  the digests of the schemas only 0.14.5 vendors, and with an older `anda_kip`
  every Space with the package activated fails with `DigestMismatch`.

## [anda_kip 0.14.2] — 2026-10-09

### Fixes

- `anda_kip`: the bundled `execute_kip` and `execute_kip_readonly` tool
  definitions no longer use schema combinators. Their top-level `oneOf`
  (exactly one of `command` and `operations`) made Anthropic reject every
  request that offered the tool with a 400, so every Brain Formation, Recall and
  Maintenance pass on a Claude model failed. The rule now lives in the
  descriptions and in request parsing, which already enforced it, and each
  `operations` item is one schema of `"type": ["string", "object"]` instead of a
  `oneOf`. A test keeps both definitions free of `oneOf`, `anyOf` and `allOf`.

## [anda_kip 0.14.1 / anda_db 0.14.2 / anda_cognitive_nexus 0.14.4] — 2026-10-08

### Fixes

- `anda_db`, `anda_cognitive_nexus`: a debug build no longer needs about a
  megabyte of stack to open a Nexus or run one KIP command. A debug build keeps
  every awaited future in its caller's stack frame, and the heavy database,
  Nexus, transaction and Governance futures were inlined into one another, so
  each level of a call chain paid for all of them again. Opening a Nexus took
  about 0.9 MiB, a KIP write about 1 MiB, and a host that adds its own layers
  (an agent tool writing into a per-caller Space) overflowed the 2 MiB stack of
  a spawned thread. Those APIs now return their state machine boxed, which
  brings the same flows to 170–270 KiB; the whole Nexus test suite runs on
  384 KiB threads. Their signatures change from `async fn` to
  `fn … -> impl Future<Output = …> + Send` (without `+ Send` where a generic
  parameter decides it: an open callback, or the value `Collection::add_from`
  and `save_extension_from` borrow), so callers that `.await` them are
  unaffected. Helpers called once per row stay unboxed.
- `anda_db`: a storage handle keeps its 4096 cache-generation counters on the
  heap instead of building the 32 KiB array on the caller's stack.
- A new `stack_budget` test runs host flows on a 512 KiB thread, and
  `anda_db`'s `boxed_futures` test checks that its heavy futures stay boxed.

### Dependencies

- `zstd-safe` 8 (`anda_db`), `jsonschema` 0.58 (`anda_kip`,
  `anda_cognitive_nexus`) and `tantivy-jieba` 0.21 with `jieba-rs` 0.11
  (`anda_db_tfs`). `anda_kip::schema_validator` now returns a `jsonschema`
  0.58 `Validator`, so `anda_kip` moves to 0.14.1 and `anda_cognitive_nexus`,
  which keeps that `Validator`, requires it. Jieba's dictionary is unchanged
  and it segments as 0.10 did, so existing BM25 indexes stay valid.

## [anda_cognitive_nexus 0.14.3] — 2026-09-30

### Fixes

- `anda_cognitive_nexus`: the KIP 1.x migration no longer expires records
  1.x meant to keep. 1.x `expires_at` was a cleanup signal, and a
  statement-level `WITH METADATA` default stamped an Event's TTL onto every
  node the statement touched, including the Brain's own `$self`, its owner and
  the Domains its knowledge is filed under. 0.14.2 carried that stamp into
  `retention.expires_at`, so the retention sweep archives such a record on that
  date, and archived one already past at import. Records of the types 1.x never
  gave a TTL (`Person`, `Preference`, `Insight`, `Domain`, `$ConceptType`,
  `$PropositionType`) and claims between two of them now drop the stamp; Events
  and their links keep their expiry. A store migrated by 0.14.2 or earlier is
  repaired once on open: the stamped expiry is cleared unless retention changed
  since import, and a record archived at import or by a later sweep only
  because of it returns to ordinary recall through a new audited Governance
  move (`migration_restore`, journaled as `lifecycle` `archived` → `active`).
  A record archived for any other reason stays archived.

## [anda_cognitive_nexus 0.14.2] — 2026-09-26

### Fixes

- `anda_cognitive_nexus`: `CognitiveNexus::connect` no longer leaves the
  handles it opened to detect a KIP 1.x layout registered for `Store::open` to
  adopt. An adopted handle skipped the collection setup, so after every restart
  the Concept collection (and, in a migrated store, the Proposition one) ran
  without the engine's index hooks and Jieba tokenizer. In 0.14.1 this had two
  visible effects:
  - Rows written after a restart were missing from `query_keys`, so a KQL
    `FILTER` on `name`, `key` or `canonical_id` equality, and the reference
    narrowing that index serves, missed them (an owner-promoted draft type
    queried by name returned nothing).
  - A store written by 0.14.0 could not be opened: the probe kept its Concept
    collection at schema version 0, and `connect` failed with "collection is
    open with schema version 0, but version 1 was requested". The upgrade the
    0.14.1 notes describe happened only for hosts that call `Store::open`
    directly.

  The probe now installs the element tokenizer and index hooks before recovery
  replays anything, reuses a handle that is already open without closing it,
  and closes a 2.0 collection it loaded, so `Store::open` loads it with its full
  setup and schema upgrade. A migration stages a Proposition collection only
  when it holds the 1.x layout. Existing entries are not rebuilt: a row written
  after a restart under 0.14.1 stays out of `query_keys`, and a Concept written
  after a restart under 0.14.0 or 0.14.1 keeps default-tokenizer BM25 terms,
  until an update rewrites the columns those indexes derive from.

## [anda_db 0.14.1, anda_db_btree 0.14.1, anda_db_tfs 0.14.1, anda_cognitive_nexus 0.14.1] — 2026-09-26

This patch release bounds million-row queries and fixes several KQL and SEARCH
answers. The KIP protocol remains `2.0`; every other package, including the
Python binding and `@ldclabs/kip-do`, stays at 0.14.0. `anda_db` now requires
`anda_db_btree` and `anda_db_tfs` 0.14.1, and `anda_cognitive_nexus` requires
`anda_db` and `anda_db_tfs` 0.14.1, because each calls APIs added here.

Upgrade notes:

- The first open of an existing Nexus store upgrades the Concept, Proposition,
  Assertion and element-version collection schemas to version 1, and Evidence
  and Activity to version 2. It also builds the new `query_keys` and
  `lookup_key` indexes over existing rows. Let that open finish; do not cancel
  it.
- Do not reopen an upgraded store with 0.14.0. That version keeps the newer
  schema without maintaining the derived indexes, so rows it writes are
  missing from reverse `STRUCTURAL` and historical reads after returning to
  0.14.1.
- `ConceptRow`, `PropositionRow`, `AssertionRow`, `EvidenceRow` and
  `ActivityRow` gained an optional `query_keys` field, and `ElementVersionRow`
  gained `lookup_key`. Struct literals must add them or use
  `..Default::default()`.
- A custom `IndexHooks` implementation that derives a B-tree key from other
  columns must override the new `btree_index_depends_on`, or updates to those
  columns leave its index stale. The default keeps the previous behavior.

### Performance

- B-tree filters probe small candidate sets, stop on empty intersections, and
  reuse immutable ordered postings for equality/ID pages. Range estimates now
  guide selective hybrid search; adaptive BM25 reuses one bounded ranking.
  Collection IDs use the persisted bitmap directly instead of a second tree.
  `query_ids_with_stats` exposes filter work, and owned scan APIs use a bounded
  query worker pool.
- KQL resolves exact lineage keys before candidate collection, pushes existing
  element/reference bindings and safe adjacent scalar filters, and supports
  indexed pages and covering `COUNT` under unrestricted authority. NOT can
  stop after a complete terminal match; correlated blocks and belief frames
  reuse equivalent work. General sort uses a bounded prefix and aggregates
  avoid cloning complete rows or rendering Elements solely to count them.
- Nexus builds optional derived topology and historical version-locator
  indexes on open, including old rows. Version reads seek to the required
  version; snapshot reconstruction chooses a small version range or skips
  whole old-version chains. Index hooks declare physical-field dependencies
  so derived postings remain correct after updates and recovery.
- SEARCH selects only the needed top-k with the protocol's tie ordering.
  Bounded caches reuse corpus statistics and authorized search text, keyed by
  the Space's sequence, schema and authority state, so another Space's writes
  leave them intact; returned views are still loaded and redacted for the
  current read. A `PreparedScope` holds only membership and lengths as of its
  `version()`, without a copy of the scoped ids. Body prefetch is bounded and
  CPU-heavy ranking runs off the async executor. See the
  [million-row optimization report](docs/query-performance-million.zh.md).
- A paired [rerun](docs/benchmarks/anda_query_scale_2026-09-26-rerun/README.md)
  of the final follow-up against its predecessor shows no measurable change
  at 100,000 or 1,000,001 rows, with identical heap allocations and Nexus
  Concept GET counts.

### Fixed

- Historical KQL tuple patterns skip bound-endpoint index narrowing, which
  cannot use historical indexes. Resolving a merge class for each bound
  Concept otherwise repeatedly scanned all historical Concepts and could
  exhaust the 100,000-element budget with only one Proposition. Canonical
  endpoint matching and joins still enforce the bindings; current-state
  queries retain the index optimization.
- KQL `NOT` and `OPTIONAL` blocks no longer re-scan the Space for every outer
  row. A tuple pattern whose subject or object variable every earlier solution
  already bound narrows the Proposition index by those elements (large binding
  sets use bounded Include operands, merge classes included), and a `STRUCTURAL` pattern reads such a
  bound source the way it reads a fixed one. An anti-join such as
  `?c CONCEPT {} NOT { (?c, ?p, ?o) }` over a few thousand elements now examines
  about one candidate set per row instead of rows × all Propositions, and no
  longer fails `ResourceExhausted` at the 100,000-element budget. Answers are
  unchanged, except that a bound non-Concept source now reports its Profile
  structural fields, as a fixed source and kip-do already did.
- `SEARCH ... WITH TYPE` / `WITH PREDICATE` under a narrowed authority now
  reads a promoted draft lineage (§20.16) whole, as unrestricted callers and
  KQL type patterns do, instead of dropping elements still typed with the
  draft symbol.

## [0.14.0] — 2026-09-25

This release aligns every AndaDB Rust package, the Python binding and
`@ldclabs/kip-do` at **0.14.0**. It is breaking for KIP clients, for Spaces
activated under the earlier CognitiveMemory draft and for two storage-crate
APIs. The protocol version remains `2.0`, now following KIP `11a82ec`; the
bundled CognitiveMemory Schema Package is the rewritten `2.0.0` draft, and the
TypeScript parser dependency is `@ldclabs/kip-lang@^2.4.1`, resolved from npm.
The standalone
`cf-tokenizer` service keeps its independent `1.0.0` version and the private
fuzz harness keeps `0.0.0`.

### Upgrading

1. Update AndaDB Rust dependencies together to `0.14`, and `@ldclabs/kip-do`
   to `0.14.0`.
2. Spaces activated under the `cognitive-memory` 2.1.0 draft are not
   migrated; start a new Space. KIP 1.x stores still migrate through the
   [v1 migration guide](docs/kip-v1-migration.md); a 1.x `Preference` now
   stays an open type in the generated legacy package instead of being adopted.
3. Port KIP clients: `SEARCH COGNITION` becomes the KQL Search Pattern, ASSERT
   takes `context`, a projection and a `BELIEF SLOT` report their policy,
   `valid_at` and snapshot only in `basis` (read `?b.basis.policy.id`), and
   hosts that called `expire_lapsed_assertions` remove the call (`expired` is
   computed on read). A correction that supersedes across actors or context
   sets now fails `SupersessionMismatch`. Check `DESCRIBE CAPABILITIES`: both
   engines claim `KIP-Core` and advertise `draft_vocabulary`,
   `recording_repair` and `exposure_log`. A Brain that serves the Memory
   Interface declares it with `set_host_capabilities` /
   `setHostCapabilities`; a raw Nexus answers `memory_interface: false`.
4. Callers of `FieldType::normalize` / `prune_undeclared` (`anda_db_schema`)
   or `Pipe` / `CountingWriter` (`anda_db_utils`) remove them; see below.
5. 0.14 keeps reading the checked-in 0.8, 0.11 and 0.13 format fixtures, and
   the `v0_14` fixture is added beside them.

### KIP, Cognitive Nexus and kip-do (KIP `11a82ec`)

Tracks the KIP 2.0 memory-brain revision (KIP `ae924e9..11a82ec`). Breaking
for the parser, the executable AST and stored draft Spaces.

- **Breaking — draft Spaces:** the bundled package is the rewritten
  `kip://profiles/cognitive-memory@2.0.0`, content digest
  `sha256:734aa0fd93b6258d433a6f71915d9d5118552e2ea0458a3050d368dcfcc1d1b3`.
  The 2.0 draft rewrote 2.0.0 in place, so only the digest tells revisions
  apart. Spaces activated under the 2.1.0 draft are not migrated; start a new
  Space. The legacy 2.0.0 copy is removed. `kip://domains/general@1.0.0`
  (`sha256:454f59b9…`) is bundled as optional vocabulary (installed, not
  activated), and the `kip:memory-default` policy (`sha256:b70ae00c…`) and the
  standard strength policy `kip:strength-half-life-30d` (`sha256:a50a89b8…`)
  ship beside it.
- **Breaking — Profile content:** no `Preference` type and no `TrialState` /
  `DerivationState` facets. A Skill's lifecycle points at its records through
  `current_trial` / `current_evaluation`; `GradingState`, `effective_strength`
  and the `derived_from` / `compiled_from` / `compiled_by` / `consolidated_to`
  fields are computed members (§18.2) and every write to one fails
  `ConstraintViolation`. `effective_strength` is computed on every read from
  `memory_strength`, `last_metabolized_at` and a `strength_policy` pinned to
  `kip:strength-half-life-30d` (the read's own instant, never `FOR TIME`); any
  missing input or a digest mismatch reads `null`, and exports strip it. The 1.x migration keeps a 1.x `Preference` as an open
  type in its legacy package instead of adopting it.
- **Breaking — language:** `DEFINE PREDICATE` / `DEFINE CONCEPT TYPE` parse
  and lower to a standalone `Define` clause (rejected inside `MUTATE`); the KQL
  Search Pattern `?x SEARCH <KIND> <term> … LIMIT k` lowers to a `Search`
  where-clause (never inside `NOT`, never in a mutation or export selection);
  `SEARCH COGNITION` is removed; ASSERT takes `context`, and `context_refs` is
  immutable Assertion payload. The AST matches `@ldclabs/kip-lang` 2.4.1 and
  the WASM oracle is rebuilt. A fully written `DEFINE` body is checked at parse
  time (`anda_kip::check_draft_definition`, the same rules the engines apply
  after binding), and an ASSERT that cites evidence without `at` or `valid.from`
  draws a warning (kip-lang `KIP_2103`).
- **Breaking — SDK:** `ConformanceProfile` has the two §89 levels (`KIP-Core`,
  `KIP-CognitiveMemory`); the eight areas are `ConformanceArea` and
  `PROTOCOL_SURFACE` lists areas. `ValidTime` endpoints are `TimePoint`
  (instant or `{earliest, latest}` bound). `Projection` drops `temporal` and
  `policy` (the basis carries the policy, `valid_at` and the snapshot) and
  gains `leading` and `precedence`; a side's `score` and `score_semantics` are
  `null` under a structural policy, and `assertion_ids` / `root_groups` are
  always present. New `anda_kip::draft` module (`DRAFT_PACKAGE_REF`,
  `check_draft_definition`). New `SchemaSymbolConflict` error. `COGNITIVE_CONSISTENCY` is
  kept as the upstream redirect text; new `BRAIN_RUNTIME`,
  `VALIDATED_LEARNING` and `COMMON_SCHEMA` constants. Memory bundles are the
  three levels with `nexus_level`; `memory_interface` no longer implies
  `memory_basic`.
- **Behavior — world time (§25.2–§25.5):** a missing `from` reads as
  `{latest: asserted_at}`; `valid_time` endpoints may be time bounds and
  projection is three-valued (`uncertain` / `temporal_indeterminate`);
  temporal succession ends an actor's open value at its successor's start,
  per proposition and per functional (or `functional_by`) slot, with tied
  successors combined bound by bound; inferences without a written `from`
  never succeed one another. `expired` is computed and never stored: the
  `expire_lapsed_assertions` sweep is removed from both engines.
- **Behavior — projection:** `functional` without `complete` makes rival
  values a conflict set (`contested`), never opposition; `functional_by:
  "object_type"` partitions the slot by the object's Concept Type and is
  checked on install. `kip:memory-default` resolves conflicts by context
  specificity, first-person testimony and recency (`uncertain` + `outranked`,
  `precedence` disclosed). `uncertainty.reasons` carries machine codes only.
  The baseline (now version 3) weighs an unstated confidence by stance alone.
  A value-only correction may supersede an Assertion about another value of
  the same slot; supersession keeps the actor, the canonical context set and
  the slot (merge-resolved), or fails `SupersessionMismatch` (§14.2). A
  `BELIEF SLOT` has no `leading`, `contested`, `policy` or `temporal` member
  (each candidate carries its own `leading`, now decided by independent roots)
  and unions its candidates' uncertainty reasons; `temporal_indeterminate` is
  reported only when indeterminate material alone made a candidate uncertain.
  The engine-private `kip:policy:structural` runs the §21.10 baseline (no
  weights, no precedence) by name. Succession lines compare merge-resolved
  actors and contexts. `FIND … FOR TIME` reads time bounds the way projection
  does, and kip-do's `?a ACTIVITY {status: …}` matches the top-level status.
- **New — draft vocabulary (§20.16):** `DEFINE PREDICATE` / `DEFINE CONCEPT
  TYPE` add to the Space-local `kip://local/draft@0.0.0` under the new
  `propose_schema` permission, as their own governance transaction answering
  `{ref, schema_environment_version}` with a `schema` control change. The
  draft package is synthesized per Space from the Schema Lock (new `draft`
  member, absent until the first `DEFINE`), reported by `LIST SCHEMA PACKAGES`
  and `DESCRIBE PACKAGE` with a computed digest, and kept by every later
  activation. A name of the same kind anywhere in the lock, a reserved Core
  kind or an alias fails `SchemaSymbolConflict`. `promote_draft_symbol` /
  `promoteDraftSymbol` (`manage_schema`) record `lineage_maps` (`[{kind, from,
  to}]`, shown by `DESCRIBE SCHEMA ENVIRONMENT`), after which type and
  predicate matching read the draft and the target as one lineage, and so
  does identity: a tuple, a logical key or a `CLIENT KEY` retry written under
  the draft resolves to the element that exists (nothing is rekeyed), and
  `MERGE CONCEPT` and value corrections treat the two types or Predicates as
  one. Rust
  Capsule import maps source draft symbols through
  `Session::import_capsule_mapped` and refuses unmapped ones. Activating a
  Schema Lock now also publishes a `schema` control change.
- **Capabilities:** the §67.4 registry follows the Specification (29 names);
  `belief_slot`, `ingestion_context`, `dependency_validity` and
  `materialized_projection` are engine-local names. Both engines claim
  `KIP-Core` and advertise `draft_vocabulary`, `recording_repair` and
  `exposure_log`; `prospective_trials` answers `false`. Neither claims
  `KIP-CognitiveMemory`: the computed GradingState view and lineage fields
  (Profile §6.2, §7) are refused on write but not yet computed on read, and
  selection dependencies (`DependencyBasis.queries`, §57.7) are not evaluated.
  `recording` is a Change Envelope control kind. kip-do's `LIST SCHEMA PACKAGES` rows now match the Rust engine
  (`package_ref`, `package_id`, `version`, `status`, `name`, `description`,
  from the Schema Lock), and `DESCRIBE <symbol>` adds `local_name` and
  `package_ref`.
- **Conformance:** `fixtures/kip-conformance-2.0/` is now a byte copy of KIP's
  `conformance/engine-suite/` (`make sync-kip-conformance`), and both
  harnesses follow KIP's runner (captures, `result_contains`,
  `pending_engine`, SKIP for unexpected `UnsupportedCapability`, batch cases
  sent as one multi-operation request). Both engines pass all 431 cases of KIP
  `11a82ec`, including the `draft-vocabulary`, `supersession-scope` and
  `mnemonic-strength` fixtures and `ingest-batch`, the one still pending there.
- **Breaking — ingestion context (§71.1):** an `ingest` entry is one Evidence
  per request. Outside `atomic` mode every KML operation is its own
  transaction and minted the entry again, so a batch of two writes recorded
  one observation twice. A request that opens more than one write transaction
  (two or more KML operations other than a standalone `DEFINE`) is now refused
  with `InvalidRequestEnvelope` before any operation runs unless every entry
  carries `client_key`, through which each transaction resolves the same
  Evidence. An `ingest` block whose only KML operation is a standalone
  `DEFINE` is refused instead of being silently dropped. In Rust the rule is
  `Command::opens_write_transaction` (with `KmlStatement::is_standalone_define`),
  checked by `Request::validate` and `PreparedRequest`.
- **kip-do — atomic refusal code:** an `execution.mode: "atomic"` request is
  refused with `UnsupportedCapability`, as §75.3 and the Rust engine require
  (`atomic` is the `atomic_batch` capability), instead of `UnsupportedIsolation`.
  An isolation level the engine cannot provide still answers
  `UnsupportedIsolation`.
- **Storage:** new stores no longer index `assertions.valid_until` (existing
  indexes stay, unread); a Capsule import keeps time-bound `valid_time`
  endpoints instead of dropping them.
- **New — recording repair (§57.8):** `Session::repair_recording` /
  `repairRecording` takes the `RecordingRepair` record (source ref, digest and
  locator — a JSON Pointer or `bytes=<start>-<end>` over the inline payload —
  invalidated and replacement refs, reason, expected versions). The source
  digest is the one the Evidence was captured with or, for inline bytes minted
  without one (ingestion stores none), the canonical digest of those bytes. It needs the
  new `repair_recording` permission on each invalidated Assertion and reaches
  only the caller's own source-backed outputs; replacements must be the
  caller's existing Assertions citing the same source, with `asserted_at`
  preserving the original claim time no later than `observed_at`, taken from
  `observed_at`, or recovered from an exact timestamp selected by the source
  locator; an extraction error keeps the canonical actor after
  identity merges. One transaction appends a terminal `recording_repair` Activity
  (inputs: the source and the invalidated Assertions; `RecordingRepair`
  Facet) and a `recording` control change, and marks each invalidated
  Assertion in its protected governance block: a new version, payload and
  lifecycle untouched. Every Assertion view carries
  `_system.recording_validity` (`{status: valid | invalidated, repair_ref}`),
  repair references are null when the reader cannot discover the Activity;
  historical reads see the state at their snapshot, projection excludes an
  invalidated extraction (`recording_invalidated`) and dependent derivations
  read `needs_review`. A retried repair answers from the recorded Activity
  (`replayed: true`) without writing; author-created `recording_repair`
  Activities or `RecordingRepair` Facets fail `NotAuthorized`.
- **Fix — Activity views:** an Activity's view always carries `inputs` and
  `outputs`, empty or not, as the element schema requires. Both engines used
  to omit an empty list, so a Capsule export dropped every Activity without
  outputs (a `watch_fire`, a `commitment_review`, a `recording_repair`) as
  unavailable and its import then failed on the missing root.
- **New — exposure log (§66.8):** `Session::record_exposures` /
  `recordExposures` append `retrieved` / `used` entries (a `used` entry names
  its decision Activity) to a new `kip_exposures` collection/table outside the
  cognitive store: no Space sequence, no Change Envelope entry, no element.
  The Space, time and Principal are the engine's; the caller must be able to
  read each element. `read_exposures` / `readExposures` pages the log oldest
  first under `read_audit`, fetches bounded storage batches, and omits elements
  the reader may not discover without generating cursors for hidden tails.
  Each page also names `cursor`, the position after its last delivered entry
  (the given one when empty), so a reader keeps its place past a partial page.
  Purging an element removes its entries, and an ErasurePlan target with
  surface `exposure` is verified against them.
- **New — host capabilities (§67.4, Memory Interface §2):**
  `memory_interface`, `durable_brain_runtime` and `receiver_fencing` describe
  what a host serves around the Nexus, so a raw Nexus answers `false`.
  `CognitiveNexus::set_host_capabilities` / `setHostCapabilities` declares
  them, checked against this engine (every advertised level must run on a
  conformance level the engine claims, so only `memory_basic` is accepted
  today; `receiver_fencing` needs `durable_brain_runtime`). `DESCRIBE
  CAPABILITIES` then reports the descriptor as the registry value, `DESCRIBE
  PRIMER` carries it under `extensions.memory_interface`, and `requires`
  answers accordingly.
- **New — Memory Interface wire shapes (Rust SDK):** `anda_kip::memory::binding`
  types the requests, responses, receipts, progress, briefings, coverage and
  descriptor of `kip-memory.schema.json`, with `Request::intent`,
  `Descriptor::validate` / `check_requires`, `Progress::validate` /
  `satisfies` and `Coverage::new` enforcing the rules the schema cannot state
  alone. `MemorySession` is the Rust counterpart of kip-lang's: outstanding
  receipts stay barriers until a trusted recall accounts for them, and the
  attention cursor is kept across restarts. The optional `schema-validation`
  feature validates requests, responses and descriptors against the vendored
  schemas. New `REQUEST_SCHEMA` / `RESPONSE_SCHEMA` constants and
  `anda_kip::cognitive::{RecordingRepair, RecordingValidity, ExposureRecord}`.
- **Fixed — Search Pattern `MODE`:** `?x SEARCH … MODE "fuzzy" LIMIT k` is
  refused with `ConstraintViolation` at parse time in both engines, exactly as
  the META `SEARCH` form already was, wherever in the WHERE block it sits.
  Previously it parsed and failed at execution as `SearchModeUnsupported`.
- **Breaking — wire vocabularies are strings only (`anda_kip`):** the 25
  enums that still used a serde derive (`ExecutionMode`, `OnError`, the
  response statuses, `ChangeOp`, `CapsuleKind`, `ExternalRefKind`,
  `RepairReason`, `Exposure` and the Memory Interface enums) are declared with
  `wire_enum!`, so the externally-tagged form `{"sequence": null}` is refused
  and each gains `ALL` / `NAMES` / `from_wire` / `FromStr`. `Operation.language`
  accepts exactly `KQL`, `KML` or `META`; any other label is
  `InvalidRequestEnvelope` instead of a `LanguageMismatch`. `CommandType`
  converts from a `Command` through `From<&Command>`, and its `FromStr`
  refuses unknown labels.
- **Breaking — Capsule frame (`anda_kip`):** the members that were never
  serialized are removed — `CapsulePayload.extensions`,
  `CapsuleManifest.created_at` / `completeness`, `CapsuleSource.nexus_id` /
  `base_seq` / `target_seq` / `schema_environment_version` and
  `ExternalRef.reason` — as are the unused `BlobRef`, `CapsuleRefMap`,
  `ImportMode` and `IdentityResolution`. A `CapsuleSource` without a Space no
  longer serializes `"space_id": null`.
- **Changed — `anda_kip` API:** `FilterFunction::arity()` states each filter
  function's argument count, and the Rust engine checks calls against it;
  `ConformanceProfile::name` / `from_name` are removed in favour of `as_str` /
  `from_wire`; `memory_bundles()` returns a cached `&'static` map;
  `timestamp::parse_value` parses a JSON timestamp. `vendored_schemas()` is
  the closed schema catalog and, with `schema-validation`,
  `schema_validator()` compiles against it with the KIP timestamp formats —
  shared by the Memory Interface validators and the engine's Schema Package
  contracts.
- **Performance — `anda_kip`:** `parse_canonical_json` reads each number
  token once (a 1536-float embedding decodes ~4.5× faster); string literals
  are copied a run at a time instead of a character at a time (~11× on a
  250 KB literal); a request carrying a pre-parsed `ast` serializes it for its
  number check once instead of three times (about half the preparation time).
- **Fixed — kip-do `no_effect` on an identical resend:** `UPDATE` and
  `UPSERT` compared the row before and after in insertion order. A stored row
  decodes with canonical key order, so resending the same command with a
  nested object written in any other order committed again — a new version, a
  Space sequence and a change entry with an empty `touched`. The comparison is
  canonical now, as in the Rust engine.
- **Fixed — kip-do reads and sweeps:** an element reached by a scan hides the
  `input_references` spellings its reader may not see even when it is never
  reloaded (the filter runs when the element is admitted, not on each load).
  `sweepExpired` counts only Governance refusals and not-visible elements as
  `refused` and rethrows anything else instead of reporting a fault as a
  refusal.
- **Performance — kip-do:** a Nexus reuses a resolved Schema Environment for
  the same lock and installed artifacts (it was re-resolved on every command,
  about 1.5 ms, and the bundled artifacts are now checked once per isolate). A
  read computes an element's dependency validity once and finds its producers
  through `element_refs` instead of reading every Activity in the Space (20
  inferred Assertions over 4000 Activities took 1.5 s); a candidate scan a
  pattern repeats for every incoming solution runs once per read; the
  identity-review lookup runs per element only in a Space that has reviews.
  Construction skips the DDL when the stored schema fingerprint matches this
  build (about 25 statements instead of 123). A version row is encoded once;
  the full-text and reverse indexes are left alone when their inputs did not
  change; learning-record uniqueness looks up the values a transaction writes
  rather than reading every Activity and Evidence; `ORDER BY` reads each sort
  key once per row.
- **Changed — kip-do API:** `Session.metaPage(meta, params)` runs a parsed
  META command; `Store.put` takes the element as it was stored;
  `Store.installedPackages()` and `Store.activitiesWithOutput()` are added and
  `Store.packages()` / `Store.appendVersion()` removed; `KipReceipt` declares
  `request_digest`.
- **Fixed — kip-do Schema Environment ownership:** resolved environments own
  deep copies of their locks and package artifacts, and expose frozen locks,
  artifacts and symbol references. Editing a host's previously activated lock
  no longer changes cached queries without a schema commit. Clone an environment's
  lock with `structuredClone` before editing and activating a new version.
- **Fixed — Cognitive Nexus reference audit:** an element first reached while
  a read resolved a Proposition's endpoints (or a merge chain) and bound by a
  later pattern kept its `_system.input_references` unfiltered, so a narrowed
  reader could see an alias it may not read. Read-time attachments now run
  once per element per read, whichever path reached it, as in kip-do.
- **Fixed — both engines, reference audit size:** each element records one
  `input_references` entry per distinct `(supplied, resolved)` pair. Every
  clause that named a Concept used to add its binding to every element citing
  that Concept, so ten `ENSURE`s sharing a subject stored eleven entries on
  each Proposition instead of two.
- **Behavior change — Cognitive Nexus sequences:** a transaction takes its
  Space sequence at commit, and only when it changes something (§32.8,
  §69.3). A dry run, a refused statement and a no-op no longer advance
  `space_seq`, so another caller's preview cannot fail a
  `preconditions.space_seq` check. A no-op is journalled only under an
  idempotency key (or when it settles approvals or audit), at sequence 0 with
  an id `{space}#{snapshot}~{suffix}`; committed transactions keep
  `{space}#{seq}`, and a fresh no-op Receipt now matches its replay (no
  `committed_at`). A host control-plane edit through the unguarded
  `governance()` handle that races a write fails that write
  `SerializationConflict` instead of reusing its coordinate. kip-do already
  behaved this way.
- **Fixed — Cognitive Nexus transaction size:** the redo intent is stored as
  JSON text and every row a commit writes is checked against its collection's
  limits before anything durable happens. A statement or Capsule of about 400
  Concepts used to fail at commit with `InternalError` (retry class
  `OutcomeLookupRequired`) and leave every shell pending until the next
  `connect`; the ceiling is now what one journal entry holds (roughly 2 000
  changed elements), and anything larger fails `ResourceExhausted` cleanly.
- **Performance — SEARCH (both engines):** a caller whose authority reaches
  the whole Space unnarrowed is ranked from the persistent full-text index,
  with statistics computed over the Space's active corpus of the kind only —
  the same scores the authorized scan produces (§66.4) — and only the hits it
  returns are read. Narrowed callers keep the scan. Rust uses the new
  `BM25IndexView::search_scoped`; kip-do adds a `search_docs` length table
  (schema version 9, filled by a one-time rebuild).
- **Fixed — Evidence SEARCH (both engines):** the authorized scan and search
  snippets use only the visible inline payload, matching the persistent index.
  Payload mode and external content references no longer contribute terms or
  corpus statistics, so a result cap alone cannot change scores or threshold
  matches for callers that can read the same content.
- **Performance — Cognitive Nexus reads:** a KQL read no longer scans the
  version log for each audited reference or looks up identity reviews per
  element (a 40-Proposition tuple query made 160 version-log and 44 control
  queries; now none and at most three), resolves the projection policy once,
  and caches merge classes during a walk; traversals deduplicate with sets.
  `LIST DEPENDENTS` reads DependencyBasis pins once per read,
  `withdraw_identity` finds conflicting keys through their indexes and scans
  only versions since the decision, and `DESCRIBE SNAPSHOT AT TIME` reads the
  journal through a new `committed_at` index. A batch checks each operation's
  numbers without serializing every other operation again.
- **Performance — Cognitive Nexus learning records:** Activity and Evidence
  rows carry an indexed `record_keys` column (collection schema version 1,
  backfilled once on open). Attempt and observation uniqueness is a lookup of
  the values a transaction writes, and only an EvaluationRecord reads its
  trial's records; every Attempt or Outcome write used to read every Activity
  and Evidence in the Space.
- **Changed — Cognitive Nexus API:** `Store::commit_plan` takes the caller's
  redo-ownership flag, `Store::record_version` a `replay` flag, and
  `Store::put` absorbs `put_row`; `Store::activities_with_output`,
  `Store::identity_reviews`, `Store::advance_seq`, `WriteContext::tentative`
  and `EffectiveAuthority::searches_whole_space` are added; `ActivityRow` and
  `EvidenceRow` gain `record_keys`. kip-do replaces the unused `searchIndex`
  with `searchCorpus` / `termCounts` / `searchTokens` and adds
  `EffectiveAuthority.searchesWholeSpace`.

### Storage and index crates

`anda_db`, `anda_db_schema`, `anda_db_derive`, `anda_db_utils`,
`anda_db_btree`, `anda_db_hnsw`, `anda_db_tfs` and `anda_object_store`.

- anda_db_tfs: `BM25Index::search_scoped` scores a set of ids as a corpus of
  its own — document count, average length and document frequencies come from
  the set alone — so a document outside it cannot move a score inside it.
  anda_db exposes it as `BM25IndexView::search_scoped`.
- anda_object_store: a read that raced a delete of its key, or any failed
  metadata refresh, cleared the whole metadata cache. The deleted key is now
  evicted alone and other refresh errors leave the cache untouched. A metadata
  put or delete that fails after reaching the backend likewise evicts only its
  key; only a cancelled commit still clears the cache.
- **Behavior change (anda_object_store):** puts, copies and deletes of a key
  held in the metadata cache take its commit point from the cache instead of
  re-reading it from the backend (one metadata GET less per write). Every
  in-process commit updates the cache inside the same per-key section, so the
  entry is the committed truth under the existing single-writer contract; a
  separately built instance writing the same keys was already unsupported and
  is now also invisible to `PutMode::Update` checks until its entry expires.
- **Behavior change (anda_object_store):** HEAD requests (`get_opts` with
  `head` and no range) are answered from the commit point without a payload
  request, once the logical timestamp is known. They no longer detect a
  payload missing behind a valid commit point and return no backend
  attributes; pre-0.10 documents still consult the legacy payload.
- anda_object_store: payload generations are written, copied and uploaded with
  one overwrite request. The existence probe before each multipart upload,
  the eight-attempt collision retries and the HEAD before overwrite-mode
  fallbacks (every copy/rename on S3 without `copy_if_not_exists`) are gone;
  the 128-bit random generation ID makes a collision negligible.
- anda_object_store: encrypted reads of chunk-aligned spans up to 1 MiB use one
  body read and decrypt in place instead of streaming 8 KiB file blocks, and
  `get_ranges` decrypts uniquely owned responses without a copy. Local-disk
  reads of 64 KiB / 1 MiB go from 263 / 1,866 µs to 127 / 718 µs, a cached HEAD
  from 56 to 0.9 µs, and a local MetaStore put from 763 to 398 µs.
- anda_object_store: sealing certifies the new metadata, so a commit no longer
  authenticates its own document a second time; validation drops a redundant
  full CBOR size walk. The four read paths share one resolve-and-retry helper,
  the two `rename_opts` share one implementation, and `EncryptedStore` keeps
  its key and chunk policy in one place.

- anda_db_tfs: fix boolean queries that put a parenthesized group next to
  other words. `(a AND b) c` parsed as `a AND (b OR c)`, and in
  `x (a AND b)` the `AND` became a search word. A group is now one more
  implicit-OR operand: `x OR (a AND b)`.
- anda_db_tfs: scoring reads each posting once and takes DF from its length,
  instead of building an intermediate map and, for candidate-restricted
  scoring, re-deriving DF from every entry. Document lengths are hashed with
  FxHash instead of SipHash. In the crate benchmark (10,000 documents)
  `AND` search goes from 338 to 35 µs, scoring 100 candidates from 358 to
  41 µs, mixed `OR` from 372 to 66 µs and a common term from 622 to 372 µs;
  Chinese search over 1,000 documents from 180 to 122 µs. Prefiltered text
  search and `AND` queries in anda_db benefit directly.
- **Behavior change (anda_db_tfs):** a `NOT` next to a positive operand
  (`a AND NOT (b AND NOT c)`, or any `NOT` under `try_search_in_ids`) is taken
  relative to the documents already matched and no longer fails above 10,000
  documents; only complements of the whole index (`NOT a`, `a OR NOT b`) keep
  that limit. `NOT NOT x` is planned as `x` and now contributes `x`'s score.
  The boolean evaluator shrank to one set-matching routine.
- **Behavior change (anda_db_tfs):** `remove` given text that does not account
  for all of a document's posting entries (wrong text, changed tokenizer)
  sweeps the remaining entries by id, like `purge_ids`, instead of leaving
  stale entries that a later re-insert of the id would duplicate. Removal with
  the original text no longer scans every bucket.
- anda_db_tfs: flush leaves buckets without tokens, other than the tail, out
  of the manifest and reports their objects, including empty ones written by
  earlier releases, as obsolete. Loading no longer builds two temporary copies
  of the document-length table.

- anda_db_hnsw: distance kernels widen `bf16` to `f32` without the
  NaN-quieting branch in `half`, so the compiler can vectorize them. Each
  distance is 3.5–4× faster, and results are unchanged for the finite values
  the index accepts. Together with the changes below, index builds and queries
  are 2–3× faster with unchanged recall (see the crate benchmark README).
- anda_db_hnsw: search drops its per-query distance map (the per-layer visited
  set already computes each distance once), and the node map hashes ids with
  FxHash instead of SipHash. Inserts extend the pending dirty-node set instead
  of rebuilding it, which made bulk imports without flushes quadratic.
- anda_db_hnsw: new `HnswIndex::search_f32_in_ids(query, top_k, ids)` scores a
  caller-bounded id set exactly, using the same distances and query limits as
  graph search. Prefiltered vector search in anda_db now uses it, so cosine
  scores for prefiltered and graph results agree.

- **Breaking (anda_db_schema):** remove `FieldType::normalize` and
  `FieldType::prune_undeclared`. Nothing called them any more: reading a
  document (`Document::try_from_doc` / `set_doc`) already folds read-back
  shapes and drops removed nested keys in one pass.
- Type-mismatch errors embed at most 128 bytes of the offending value; a
  64 KiB `Bytes` value sent to a `Text` field used to produce a 131 KB
  message. Wrapped field errors no longer repeat `Invalid field value:`.
- Typed CBOR array extraction preallocates its output, roughly halving the
  cost of large `Array` fields in `Document::try_from`.
- **Breaking (anda_db_utils):** remove the unused `Pipe` trait and
  `CountingWriter`; use `cbor2::serialized_size` for encoded sizes.
  `UniqueVec`'s `From<Vec>`, `FromIterator` and `Deserialize` now share one
  construction path (`From<Vec>` is 15–44% faster in the crate benchmark).
- anda_db_derive: `FieldTyped` and `AndaDBSchema` share their per-field
  attribute handling; diagnostics are unchanged. Proc-macro dependencies
  are declared at the workspace level.
- Document that large binary fields should use `serde_bytes::ByteBuf` /
  `ByteBufB64`: a `Vec<u8>` serializes one integer per byte and is several
  hundred times slower to store.
- anda_db_btree: queries no longer bump a shared counter, which made
  concurrent point lookups slower than a single reader (8 threads: 19.7 →
  76.6 M ops/s). `BTreeStats::query_count` now keeps its loaded value; the
  field stays for older readers.
- anda_db_btree: loading builds the ordered key set once from the loaded
  postings (1M keys load about 27% faster).
- anda_db_btree: cancelled bucket loads also rebuild the ordered key set,
  keeping range queries consistent with point queries on the read-only
  partial index before retrying.
- anda_db_btree: flush leaves buckets without postings out of the manifest
  and reports their objects, including empty ones written by earlier
  releases, as obsolete, so emptied buckets are no longer fetched on every
  open.
- anda_db_btree: postings drop an update counter nothing read (8 bytes per
  key); the persisted triple writes `0` in its place, so the bucket format
  and older readers are unaffected. New `BTreeKey` trait names the shared
  `PK`/`FV` bounds.

- **Behavior change (anda_db):** extension writes are checked against the
  metadata object budget (`max_small_object_size`) before anything changes:
  `save_extension` returns `PayloadTooLarge` and the staging setters drop the
  value with a warning. An oversized database extension used to stay in
  memory and fail every later `flush` and `close`, and collection creation
  and deletion with them; on a collection it poisoned the handle at the next
  flush.
- anda_db: a database flush writes `storage_meta.cbor` only together with a
  changed `db_meta.cbor`, so an idle `auto_flush` tick, read-only or not, no
  longer issues a PUT.
- anda_db: a hybrid text+vector search whose vector matches no HNSW index
  logs a warning when it falls back to text-only results, and the
  `Search::vector` docs now describe that fallback instead of an error.
- anda_db: a `remove` that waited behind a concurrent remove of the same id
  returns `Ok(None)` instead of treating the id as dead, which wrote an extra
  intent and swept every index.
- anda_db: unbounded B-tree field scans (`query_all_ids`, `AND` operands,
  `NOT` sets, post-filters) collect into a sorted vector instead of a
  `BTreeSet`; `query_all_ids` over 100k matches goes from 12.8 to 0.26 ms.
- anda_db: dead-id purges sweep each B-tree through the new
  `BTree::purge_ids`, cloning only keys that reference a purged id. Dropping a
  collection or index directory uses the store's bulk `delete_stream`
  (batched requests on cloud backends).
- anda_db: prefix and storage deletion drain bulk-delete results before
  returning the first error, so successful deletions still invalidate cached
  objects and update delete counts after a partial failure.
- anda_db: update and remove intents serialize the borrowed documents (same
  bytes) instead of cloning them; indexes of one kind load concurrently on
  open; `reconcile_storage` and `Storage::list` fetch documents concurrently
  in order. New `Storage::max_small_object_size()`.
- anda_db: simplify id filtering, B-tree key conversions, database lifecycle
  checks and HNSW version bookkeeping; tests use
  `anda_object_store::FaultStore` instead of nine hand-written stores.

### Tooling

- `make lint` no longer runs `check-agents-doc`, and the `sync-agents-doc` /
  `check-agents-doc` targets are removed: `CLAUDE.md` is gone and `AGENTS.md`
  is the only agent-instruction file.
- `make sync-kip-conformance` / `make check-kip-conformance` copy and compare
  KIP's engine suite (`KIP_REPO`, default `../KIP`).

## [@ldclabs/kip-do 0.13.2] — 2026-09-22

- Bring kip-do host APIs into parity with Nexus changes from `de2433b` through
  `d9cdeb3`: atomic Watch fire/wake handoff, bounded fenced leases, continuations,
  snapshot discovery, revocable semantic evaluation pages, authenticated dispatch
  lookup and terminal reconciliation, contextual trust and audited calibration.
- Enforce full source visibility on protected attention reads, fixed silence
  deadlines, reserved fire identities and dispatch binding/observer prerequisites.
  Add SQLite rollback, restart, replay, authorization and cross-engine behavior
  regressions; retain host ownership of scheduling and external effects.
- Replay committed trust calibration and wake reconciliation results without
  requiring or consuming another approval. Recheck current authority and material
  visibility on retries; new writes still require their own approval.

## [anda_cognitive_nexus 0.13.4] — 2026-09-21

- Map legacy Commitment `completed` to native `fulfilled`. On migrated stores,
  repair the old blocked mapping once through version-guarded native writes,
  preserving original provenance, archived state and later attribute edits.

## [anda_cognitive_nexus 0.13.3, anda_db 0.13.2, anda_db_schema 0.13.1] — 2026-09-21

- Preserve already-stored wide fields when reading, recovering or rebuilding
  indexes; write-admission node/container limits no longer make older Brain
  conversation histories unreadable. Nesting safety and schema checks remain.
  Partial updates validate changed fields without rejecting unchanged legacy
  history. New inserts and replacements still enforce the original limits.

- Read all staged KIP 1.x rows through the unbounded native ID API; ordinary
  search limits no longer truncate migration verification, inventory or import
  at 1000 rows. Fetch staged objects with bounded concurrency while preserving
  strict source-copy verification and read failures.
- Bound migration batches to 16 source records so ordinary relationship
  imports fit the persisted transaction-plan node budget.
- Import legacy SleepTask execution states as blocked native tasks without
  inventing leases, retaining original statuses and results in LegacyRecord.
  Cover large imports, historical task states and restart idempotency.

## [anda_kip 0.13.1, @ldclabs/kip-do 0.13.1] — 2026-09-20

KIP remains `2.0` and the CognitiveMemory package remains `2.1.0`.
This release tightens timestamp input compatibility; update clients that sent
whole seconds or timezone offsets before adopting it.

- Sync KIP `dcde1de` (§6.5): both Nexus engines require canonical UTC
  millisecond timestamps (`YYYY-MM-DDTHH:mm:ss.SSSZ`). Clients must include
  `.000Z` for whole seconds; offsets, other fractional widths and invalid
  dates are rejected instead of normalized. Invalid strings report
  `ConstraintViolation`; non-string timestamps report `TypeMismatch`.
- Apply the contract to Core writes, time-valued queries, ingest, Profile and
  pinned JSON Schema fields, leases and Governance time bounds. Engine clocks
  truncate to milliseconds; commit order continues to use `space_seq`.
  Explicit KIP 1.x migration still converts legacy timestamp representations.
- Add 47 shared timestamp conformance cases, refresh the TypeScript static
  validators/corpus, and expose the Rust SDK's shared timestamp validator.
- Refresh the AndaDB skill against current APIs, split detailed guidance into
  focused references, and synchronize `CLAUDE.md` / `AGENTS.md` with the
  repository's lifecycle constraints, test commands and generated-file workflow.

## [anda_cognitive_nexus 0.13.2] — 2026-09-20

- Stop creating 13 unused B-Tree indexes on Core element collections. Keep
  sequence indexes on the transaction journal and element version log for
  change streams and historical reads.
- Make 17 optional-text indexes sparse by omitting empty-string sentinels.
  Install the same index hooks before index creation and mutation recovery on
  every open, preserving stored rows and KIP absence semantics.
- Use equality filters for singleton endpoint merge classes in KQL traversal
  and `BELIEF SLOT`, allowing the existing query planner to estimate their
  selectivity before intersecting Space and lifecycle filters.

## [anda_db 0.13.1, anda_db_btree 0.13.1] — 2026-09-20

- Replace bucket membership `UniqueVec` values with `FxHashSet`, eliminating
  one owned copy of each field value and making membership removal average
  constant time. Query ordering still comes from the global B-Tree key set.
- Box optional posting position maps so short postings reserve only a pointer
  for the map, while large postings retain fast membership checks and deletion.
- Remove the unused `anda_db_utils` dependency from `anda_db_btree` and document
  the memory/flush trade-off: hash-set traversal can increase flush CPU costs
  for large or sparse buckets despite reducing resident index memory.

## [anda_cognitive_nexus 0.13.1] — 2026-09-17

- Commit Watch firing, its reserved `watch_fire` Activity and a protected wake
  in one recoverable transaction. Retain exact replies for native arm/advance
  retries and freeze silence coverage at the deadline's native sequence.
- Add native wake leases, bounded atomic completion/continuations, cancellation,
  persistent operation receipts and fenced dispatch admission/reconciliation.
  These host APIs do not install a Brain scheduler or external executor.
- Protect Watch deadline/class updates and the `watch_fire:` Activity client-key
  namespace. Text/mixed callbacks now require a pinned host evaluator; selector
  and history errors cannot become complete silence coverage.
- Keep the R0 Watch-wake wire format; follow-up work uses an explicit separate
  continuation format. KIP remains 2.0 and CognitiveMemory remains 2.1.0; other
  workspace packages remain 0.13.0.
- Add bounded wake discovery, registered asynchronous resume verifiers and
  directly authenticated NotStarted lookup reconciliation for Brain's R2/R3
  host workflows; lookup completion never fabricates an Outcome.
- Add two-phase semantic Watch pages with frozen cutoffs, complete candidate
  judgments, current-basis validation and erasable material artifacts. Model
  calls run outside the native write lock.
- Add opt-in contextual trust and atomic calibration provenance/Governance
  audit, preserving raw Assertion confidence and historical trust projections.

## [0.13.0] — 2026-09-16

This release moves AndaDB from KIP 1.x to **KIP 2.0** and aligns every AndaDB
Rust package, the Python binding and `@ldclabs/kip-do` at **0.13.0**. It is a
breaking release: update clients, Schema Packages and host integration together.
The protocol version remains `2.0`; the bundled CognitiveMemory Schema Package
is `2.1.0`, and the TypeScript parser dependency is `@ldclabs/kip-lang@^2.3.1`.
These version numbers describe different contracts and are not package-release
versions.

### Breaking changes

- **KIP data model and API rewritten.** Concept, Proposition, Assertion,
  Evidence and Activity are separate Core kinds. A Proposition is a
  truth-neutral tuple; belief is projected from attributed Assertions under a
  policy. Immutable Schema Packages replace the authoritative schema graph.
  The v1 `ConceptNode`, `PropositionLink`, metadata bags, genesis UPSERT
  scripts and numeric `KIP_xxxx` errors are removed. Use the v2 KQL/KML/META
  parsers, named error registry and `Executor` APIs.
- **Request and response contracts replaced.** Requests use `operations[]`
  and explicit execution modes; responses use `status`, `results[]` and
  receipts. One `MUTATE` block is a transaction; a multi-operation batch is
  not implicitly atomic. Lifecycle mutations use `TRANSITION ... TO ...`.
  Read-only calls reject writes and ingestion. Adapt HTTP/JSON-RPC, Python
  and TypeScript consumers to the same v2 envelope.
- **Portable values and artifacts tightened.** Portable JSON numbers follow
  the safe-number contract; JSON/JCS canonicalization, pinned validation
  schemas and `kip-jcs-safe-v1` digests are checked consistently by both
  engines. Earlier draft artifacts with incompatible digest/numeric contracts
  require explicit migration. CognitiveMemory 2.1 adds validated record,
  dependency and runtime contracts; installing its vocabulary does not turn
  a raw Nexus into an Anda Brain host.
- **Public Rust APIs tightened.** `anda_kip` exposes validated parser entry
  points instead of internal grammar and validation helpers.
  `anda_db_tfs::PostingValue` uses a `Vec`, `QueryType::Or`/`And` hold
  `Vec<QueryType>`, token helpers use `FxHashMap`, and
  `may_materialize_not_complement` is removed. `index::extract_json_text`
  is removed from `anda_db`; missing HNSW fields now return `DBError::Schema`.
- **Schema and index validation strengthened.** Invalid declarations,
  malformed documents, unsafe vector values and incomplete writable index
  loads fail explicitly. HNSW rejects `top_k > 4096`; interrupted boolean
  flush callbacks no longer report success. Code relying on previously
  accepted invalid input must be updated.
- **CLI and fuzz target names use hyphens.** Run `kip-cli` (formerly
  `kip_cli`); fuzz targets are `fuzz-kip`, `fuzz-kql`, `fuzz-kml` and `fuzz-meta`.
  Server executables are `anda-db-server`, `anda-cognitive-nexus-server` and
  `anda-db-shard-proxy`; their Cargo package names retain underscores. Update
  scripts that invoke the old names; see the [fuzzing guide](rs/anda_kip/fuzz/README.md)
  for preserving existing seed corpora.
- **Rust minimum version is 1.95.** This matches the current dependency
  requirements (`croaring` 2.7 needs 1.95; `sqlx` 0.9 needs 1.94). The earlier
  1.88 declaration no longer described a buildable dependency set. Python
  remains on PyO3 0.20 and requires CPython 3.10–3.12.

### Added and changed

- **Two KIP 2.0 engines:** the Rust Cognitive Nexus and the SQLite-backed
  Durable Objects engine share conformance fixtures, capability/error
  registries and a differential WASM parser oracle. The HTTP server and
  Python binding expose the v2 runtime; the WASM crate remains a test oracle.
- **Cognitive runtime:** versioned projection/trust/evaluation control state,
  immutable artifacts, dependency revalidation, identity withdrawal,
  validated learning/replay records, fenced task leases, Watch progression,
  dispatch recovery and erasure-plan validation. Rust persists commit plans
  and control checkpoints for recovery. See the
  [host-contract guide](docs/anda-brain-nexus-contracts.zh.md).
- **Trusted simulation clocks** behind the Rust `simulation` feature support
  lifecycle and evaluation-cutoff experiments while authentication, leases,
  audit and transaction timestamps retain their real clocks.
- **History and interoperability:** Change Envelopes, independent version
  planes, read pins, `AS OF SEQ` history, conflict-complete/scoped belief
  projections, native Cognitive Capsules, Evidence payload purge and
  retention/lifecycle enforcement.
- **Core database and indexes:** bounded recovery I/O and streaming budgets,
  selective boolean/search execution, streamed B-Tree/BM25 persistence,
  shared HNSW vectors and reusable query workspaces, bounded concurrent HNSW
  uploads, and an optional `release-speed` build profile. Workload-specific
  benchmark reports document both improvements and costs.

### Fixed

- KQL scope for `NOT`/`OPTIONAL`/`UNION`, three-valued filters, solution
  deduplication, aggregates including `DISTINCT`, nested patterns and paths
  now agree across engines. Numeric mutations, frozen handles, merge
  identity, newly created Concept archival, authorization before search
  limiting and dry-run behavior follow the protocol contracts.
- Assertions without an explicit `at` now receive the real engine transaction
  time in both engines, as required by the ASSERT expansion. They can be
  exported and imported as complete Capsule records instead of being marked
  unavailable for a missing `asserted_at`.
- Ingestion refuses a reused key with different observation content or
  provenance, and deduplicates identical keys within a transaction.
  `ENSURE`/`ASSERT` reuse already-staged tuples. Reference audits are scoped
  to their writes, hidden references are filtered on reads, lease instants
  are normalized and Watch status transitions are guarded.
- Core database recovery reserves unique keys through commits, publishes
  index references after persistence, preserves checkpoints on transient
  read failures, restores tokenizers on reopen and normalizes compatible
  older-schema documents before indexing. Failed streaming writes cannot
  publish partial data; corrupt compressed objects are distinguished from
  transient storage errors. Query pagination selects the promised end of
  the document-ID range, and `_id` updates are rejected.
- Schema upgrades preserve allocation watermarks and retired nested-field
  paths, recover legacy history before writes and persist upgrades before
  open callbacks. CBOR/JSON coercion, F32 round trips, byte-map keys,
  duplicate-key/depth checks and derive diagnostics are corrected.
- B-Tree and BM25 recovery distinguish empty manifests from legacy layouts,
  reject incomplete writable loads and preserve dirty state until commit.
  Hot postings no longer create an unbounded chain of empty buckets;
  compaction commits rebuilt layouts even when bucket counts do not change.
  BM25 document stripes protect concurrent remove/reinsert operations and
  boolean scoring normalizes tokens consistently.
- HNSW repairs ID reuse, stale edges, numeric bounds, entry points, partial
  bootstrap and snapshot acknowledgements; read-only orphan cleanup waits
  for a writable flush. Object-store wrappers validate sidecar references,
  recover uncertain commits, bound resources and track multipart failures
  and retries without publishing incomplete objects.
- Release packaging uses schemas exported by `anda_kip` instead of reading
  sibling-crate files at compile time. SHA-256 digest formatting is compatible
  with `sha2` 0.11 while preserving its lowercase hexadecimal wire format.
  Server/proxy versions, current documentation, broken guide links and the
  Python bundled-profile assertion are synchronized with this release. Python
  Capsule fixtures now supply the required Evidence observation metadata. Added
  the `v0_13` persisted-format fixture while retaining older compatibility
  snapshots, and granted the Docker release workflow GHCR package-write
  permission. Python build instructions now state the workspace opt-in.

### Upgrading and release scope

1. Stop old writers, take a consistent object-store backup and rehearse the
   complete host startup on a copy. The Rust Nexus detects published v1
   collection layouts and stages original rows in `kip_legacy_v1` before
   replacing the old collections. Rollback requires restoring the backup;
   reopening migrated data with an old binary is not a rollback path.
2. Activate the host's Schema Packages to finish migration. The generated
   `kip://legacy/nexus@1.1.0` package and exact mappings are checkpointed for
   resumable loading. Compatible types, attribution, retention and lifecycle
   exclusions are preserved; unsupported or ambiguous source semantics stay
   in legacy records without acquiring invented Evidence or authority.
   Malformed IDs and dangling references can still block migration. See the
   [migration operations and limitations](docs/kip-v1-migration.md).
3. Update Rust dependencies together to `0.13`, port v1 queries/envelopes and
   Python calls, and review `DESCRIBE CAPABILITIES` on the chosen engine.
   Atomic multi-operation batches, semantic/historical KIP search, Capsule
   signatures/restore and Space-wide retention defaults remain unsupported.
   Core AndaDB HNSW/hybrid retrieval is separate from KIP's search capabilities.
4. The tag workflow publishes the ten public Rust libraries. The three
   server/proxy packages and `anda_kip_wasm` have `publish = false`; npm,
   Python wheels and Docker images use separate release steps. The standalone
   `cf-tokenizer` service keeps its independent `1.0.0` version, and the
   private fuzz harness keeps `0.0.0`.

### Pre-release development record

The dated notes below preserve the development history folded into 0.13.0,
including the initial KIP 2.0 rewrite. Version numbers, draft revisions and
capability limitations in those notes describe their original development
snapshots; the release summary above and current documentation describe the
shipped contracts.

### 2026-09-07 — Brain release migration and transaction identity

- Read the published v1 `a` / `m` property aliases and preserve source data in
  LegacyRecord. Normalize compatible Brain fields, validity, retention and
  mnemonic state; retain unproven runtime/learning content under Legacy types.
- Preserve known lifecycle exclusions. Same-actor/same-Proposition revisions
  replay in dependency order; ambiguous and cross-Proposition old corrections
  remain archived source history rather than current beliefs.
- Persist extraction checkpoints and the complete immutable migration Package
  plus mappings. Verify staged copies before removing remaining v1 collections;
  resume without reinterpreting partially installed vocabulary.
- Rust and TypeScript ingest reject a reused key with different observation
  content/provenance and deduplicate identical keys inside one transaction.
- ENSURE/ASSERT reuse a tuple already staged in their transaction, so recording
  several actors' claims about one Proposition does not cause a duplicate tuple
  conflict at commit.
- See [migration operations and limitations](docs/kip-v1-migration.md).

### The 2026-09-06 review of `anda_db`

`anda_db` (still 0.11.1; the version bump is left to the release — the
removed `index::extract_json_text` and the changed `create_hnsw_index` error
make it a minor one).

#### Fixed — `anda_db`

- **`query_ids` / `query_last_ids` on a bare B-tree field filter kept the
  wrong page.** The scan walked the key space and stopped after `limit`
  ids, so a bounded page held the ids under the smallest (or largest)
  *keys*, not the smallest or largest *ids*; a posting list is in insertion
  order, so even a single `Eq` key returned the oldest ids from
  `query_last_ids`. A B-tree field filter now visits every match and keeps
  the requested end in a bounded set, so the page is right for every filter
  shape while a bounded query still allocates `O(limit)` however many
  documents match. Only `_id` filters and complements stop the scan itself
  after one page.
- `update` rejects `_id` in the field map with `DBError::Schema`. It used to
  rewrite the id inside the stored object, leaving `get(id)` returning a
  document that claimed another id.
- `remove` of a dead id (still registered, object gone) sweeps the id out of
  every index instead of only dropping it from the id set, so `query_ids`
  stops returning it and a unique key stops rejecting new documents — the
  repair `reconcile_storage` already applied to the same state. That sweep
  costs `O(index size)` for the one call, which `remove`'s documentation now
  states, pointing bulk cleanups at `reconcile_storage` instead.
- `Collection::create` deletes both `meta.cbor` and `ids.cbor` when its final
  storage-metadata write fails, so the name is not blocked by
  `AlreadyExists` on every later create.
- `set_extension_from_with` (collection and database) logs a warning when
  the value fails to serialize instead of dropping it silently, matching
  `set_extension_from`.

#### Changed — `anda_db`

- `Collection::flush` returns `Ok(false)` while the collection or its
  database is read-only instead of failing with "Collection is read-only";
  `AndaDB::flush` and the auto-flush loop therefore stop logging an error on
  every interval after `set_read_only(true)`. `close` still flushes.
- `create_hnsw_index` on a missing field returns `DBError::Schema`, like the
  B-tree and BM25 constructors, instead of `NotFound`.
- `open_or_create_collection` / `open_collection` return `DBError::Schema`
  when the requested schema is newer than the one an already-open handle
  carries, instead of silently returning that handle. Close the collection
  first to upgrade it.
- `AndaDB::flush_metadata` writes `db_meta.cbor` only when the in-memory
  metadata changed since the last successful write. An update helper that
  inspects the metadata and decides to change nothing (a closure returning
  `None`, a removal of an absent key) does not count as a change.
- The reopen repair scan removes a document's postings before re-inserting
  them, as intent replay already did, so a crash between the ids flush and
  the storage checkpoint no longer logs one `AlreadyExists` warning per
  document per index.
- Routine successes (`close`, `auto_flush`, `create_collection`,
  `drop_data`, index compaction) log at `info` instead of `warn`.
- Removed the unused `index::extract_json_text`; the default
  `IndexHooks::bm25_index_value` already walks JSON values through the same
  guarded traversal.
- Every read and every query path answers from one sorted document-id set
  (`_id` filters and complement walks need ordered range and reverse scans),
  and the roaring form `ids.cbor` stores is maintained next to it rather
  than rebuilt at each checkpoint — rebuilding costs ~17ns per document,
  which on a 10M-document collection would be ~170ms per flush, under the
  exclusive operation gate, even for a one-document change. One pair of
  helpers updates both structures together, so a reader can no longer catch
  them disagreeing (`add` used to update them under separate locks), and a
  cardinality probe repairs the bitmap loudly if anything ever bypasses that
  pair.
- Internal: the id-set and complement walks share one helper, the
  cancel-guard boilerplate is a single `guarded` call, and the `BTree`
  wrapper dispatches through a macro instead of four-way matches.

### The 2026-09-06 review of `anda_db_btree`

`anda_db_btree` (still 0.11.1) and `anda_db` (still 0.11.1); the version
bumps are left to the release.

#### Fixed — `anda_db_btree`

- **A hot posting no longer spawns a bucket per append.** `insert` migrated
  an existing posting out of a full bucket even when that posting was the
  bucket's only occupant, so once a single posting outgrew
  `bucket_overload_size` every further append moved it into a fresh bucket
  and left an empty one behind (2000 appends produced 1968 buckets, each
  persisted as an empty object and kept in the manifest forever). A posting
  that fills a bucket by itself now grows in place; it still leaves a
  *shared* bucket once it outgrows it. `insert_array`, which never moved an
  existing posting and therefore let a hot posting drag its cold neighbours
  into every rewrite, applies the same rule.
- `RangeQuery`'s docs (and §6.3 of `docs/anda_db_btree.md`) still described
  `Lt` / `Le` as scanning downwards so that a limit kept the keys nearest the
  upper bound. The scan direction is the method's: `range_query_with` keeps
  the smallest matches, `range_query_rev_with` the largest.
- `load_buckets` logs a warning for every manifest-referenced bucket object
  the loader could not read. The placeholder for such a bucket is now
  registered by `load_metadata` for every manifest bucket, so a later flush
  carries the entry forward. Flushing an index whose buckets were never
  loaded (`load_metadata` without `load_buckets`) is refused instead of
  retiring every committed object; `compact_buckets` is a no-op on such an
  index.
- A pre-manifest `max_bucket_id` beyond `1 << 20` is rejected as corrupted
  metadata instead of being probed bucket by bucket.
- `flush` calls `Write::flush` on the metadata writer after `write_all`, so
  a buffered writer cannot hold the commit back.

#### Changed — `anda_db_btree`

- `compact_buckets` packs with best-fit-decreasing over a capacity index
  (`O(keys × log buckets)` instead of the first-fit `O(keys × buckets)`
  scan) and also splits a single bucket that outgrew the limit while holding
  several postings; a single bucket within its limit is left untouched.
- `has_dirty_buckets` checks an atomic hint before scanning the bucket map,
  so pollers pay for the scan only after a mutation dirtied a bucket.
- `remove_array` takes the btree write lock once per batch, through the same
  helper `remove` uses; the sole-occupant grow-in-place rule is one predicate
  both `insert` and `insert_array` call; `keys` and
  `prefix_query_with` (no more per-call `String` allocation) are single
  range expressions; the range walk is a helper instead of a macro; the two
  identical "detach the superseded posting" blocks in `load_buckets` are one
  function; bucket size arithmetic saturates everywhere the comments said it
  did.
- `dashmap`'s `serde` feature is a dev-dependency (only the test-only bucket
  serializer used it); the README's dependency snippet says `0.11`.

#### Fixed — `anda_db`

- **`BTree::compact` committed nothing when compaction split a bucket.** The
  wrapper treated any non-decreasing bucket count as "compaction did
  nothing", but `compact_buckets` now repacks in either direction, so a split
  (1 bucket becomes N) returned `Ok(())` with the rebuilt layout, every dirty
  mark and the bumped version left uncommitted. It commits whenever the count
  changed.

### The 2026-09-05 review of `anda_db_schema` and `anda_db_derive`

`anda_db_schema` and `anda_db_derive` (both still 0.11.0; the version bump
is left to the release).

#### Fixed — `anda_db_schema`

- **Schema-history recovery preserves an existing allocation watermark.** A
  scan used to raise a trustworthy `next_idx` to every undeclared index it
  encountered. After an interrupted open callback, that reassigned the new
  field on retry and silently treated its stored value as retired. Only legacy
  schemas with no watermark now infer one from raw values. The core collection
  also excludes undecodable, reserved-ID and path/sequence-mismatched mutation
  intents from recovery, and durably stores an upgraded schema before the open
  callback can write documents with its new indexes.
- The allocation-saving Vector array path falls back to the established CBOR
  coercion for noncanonical elements, so wrappers such as `Json(Number(1))`
  retain their previous behavior while plain integer arrays stay on the fast
  path.
- JSON conversion rejects tagged CBOR values instead of silently discarding
  the tag and accepting the enclosed value with different semantics.
- **`Vec<u8>` / `[u8; N]` map keys.** The derive inferred
  `BTreeMap<Vec<u8>, T>` as `Map<Bytes, T>`, but serde writes such keys as
  CBOR integer arrays and `FieldKey`'s `TryFrom<cbor2::Value>` accepted only
  byte strings, so `Document::try_from` failed with `invalid map key`. The
  conversion now accepts an array of `0..=255` — the shape
  `FieldValue::bytes_from` already took for values — and the derive infers
  `[u8; N]` keys as bytes too.
- **Integers for float fields.** `F64` / `F32` fields rejected an integer
  (`expected F64, got 1`). JSON has one number type — `JSON.stringify(1.0)`
  is `1` — so every JavaScript client tripped over it on `coerce`,
  `set_field` and `Document::try_from(&json)`. `f64_from` / `f32_from`,
  `validate`, `normalize` and the `TryFrom<FieldValue>` impls for `f64` /
  `f32` accept `I64` / `U64` now. `F64` takes any integer, converting the way
  serde does (`as f64`, exact up to 2^53); `F32` takes only the integers an
  `f32` holds exactly, because it already rejects the `F64` spelling of a
  value no `f32` can hold — otherwise `16777217` would be silently rounded
  while `16777217.0` errored, the choice between them being `JSON.stringify`'s.
- **Legacy lineages and the allocation watermark.** A schema persisted by
  0.10 (no `next_idx` on disk) whose highest-idx field had been removed under
  that version made every older document unreadable in 0.11: the stale values
  sat at `max(idx) + 1`, exactly where the watermark fallback ends, and were
  rejected as "foreign or corrupt data". Such a schema is now a *legacy
  lineage* (`Schema::has_allocation_watermark()` is `false`): undeclared
  indexes are dropped on read as before 0.11, and the status is kept through
  `upgrade_with` and re-serialization because the lineage's history cannot be
  reconstructed. Lineages created by 0.11 keep the strict check.

  Only the *leniency* is legacy. The watermark itself is persisted and
  advances for such a lineage too (a new `legacy` flag on the wire carries
  the status, so `next_idx` no longer doubles as the marker): removing a
  legacy lineage's highest field would otherwise let the next upgrade hand
  that index to a new field and read the removed field's stale bytes as the
  new field's value.
- `Document::set_field` runs `FieldEntry::coerce` — the CBOR coercion
  `Document::try_from` applies — instead of `normalize` + `validate`, so a
  field accepts the same shapes on create and on update (`Collection::update`
  used to reject the `[1, 2, 3]` a `Bytes` field had accepted on add). One
  shape stops being accepted: a `Bytes` / `Vector` value on a `Json` field,
  which the create path always rejected.

#### Changed — `anda_db_schema`

- `FieldType::validate_declaration` (new) rejects `Option<Option<T>>`, a
  `Map` that mixes a wildcard key with other keys, and nesting beyond
  `MAX_CONVERSION_DEPTH`. `FieldEntry::new` and `Schema` deserialization run
  it, and `SchemaError::FieldType` — never constructed before — carries the
  result. Deserialization *repairs* a nested `Option` instead of rejecting
  it: the derive used to infer `Option<Option<T>>`, the two shapes are
  indistinguishable once serialized, and failing the load would leave every
  document of that collection unreachable.
- `FieldType::is_compatible_upgrade_of`, hence `Schema::upgrade_with`,
  accepts `T` → `Option<T>` at the top level and inside composites: stored
  values are non-null and still validate. The reverse stays incompatible.
- `Schema` equality compares the declaration (fields and version), not the
  allocation watermark, so a legacy schema loaded from disk equals the same
  schema built from code.
- `FieldType::normalize` rebuilds a `Json` field's payload directly from the
  read-back `Map` / `Array` / primitive shape instead of cloning it and
  round-tripping through CBOR and serde.
- `FieldKey::is_wildcard()` (new) recognises the wildcard sentinels;
  `as_wildcard_map` matches the single entry's key with it instead of doing
  three lookups. The `TEXT_WILDCARD_KEY` / `BYTES_WILDCARD_KEY` /
  `I64_WILDCARD_KEY` statics stay.
- `SchemaBuilder::build` drops a field-count check `add_field` already
  makes; it keeps its `Result` signature.

#### Changed — `anda_db_derive`

- Inference covers tuples of two or more elements (`(A, B)` → the tuple-like
  `Array([A, B])`), `VecDeque` / `LinkedList` / `BinaryHeap`, and `[u8; N]`
  map keys; it rejects `Option<Option<T>>`, `u128` / `i128` and one-element
  tuples with targeted errors instead of an E0599 on the derive. `(T,)` has
  no `FieldType`: `Array` with a single inner type is a homogeneous array of
  any length, so it would drop the arity the Rust type guarantees.
- The `#[field_type]` DSL accepts the Rust spellings (`String`, `str`, `u64`,
  `i32`, `f64`, `bool`, …) as synonyms of the `FieldType` names for value
  types, and rejects `Option<Option<T>>`. Map *keys* keep their narrower set
  (`String` / `Text` / `Bytes` / `I64` plus `i8` … `isize`), the only key
  variants `FieldKey` has.

### `anda_db_tfs` review: leaner postings, one `NOT` guard, no dead migration

`anda_db_tfs` needs a minor bump at release (its public surface changes);
`anda_db` only consumes it through unchanged signatures.

#### Changed (breaking) — `anda_db_tfs`

- `PostingValue` is `(u32, Vec<(u64, usize)>)`: the posting list was a
  `UniqueVec` keyed by the whole `(doc, tf)` pair, which enforced nothing
  the scorer relied on (a document could still appear twice with different
  frequencies) while storing every entry twice. Same CBOR encoding on disk.
- `QueryType::Or` / `QueryType::And` hold `Vec<QueryType>`; the `Box` per
  element was redundant.
- `QueryType::may_materialize_not_complement` is gone. The `NOT` complement
  guard now lives in the executor, at the point where the complement would be
  built, instead of in a predicate that had to mirror the executor's
  branching. `try_search_advanced` reports the same condition as before; an
  `AND` that short-circuits to empty before reaching the `NOT` is no longer
  rejected.
- `collect_tokens` / `flat_full_text_search` return `FxHashMap` (and take it
  for `inclusive`) — the hot path was hashing with SipHash.
- `BM25Index<T>` no longer spells `+ Clone`; `Tokenizer` already implies it.

#### Fixed — `anda_db_tfs`

- `insert` re-reads which bucket owns an existing token instead of trusting
  the id read before the bucket lock: a concurrent insert migrating the same
  token could otherwise list it in two buckets and skew both buckets'
  accounting. Existing tokens are now only charged, never re-placed; the
  "remove from the old bucket" branch of the migration was unreachable
  outside that race and is gone, as is the spurious dirty mark on a full
  bucket that ended up receiving nothing.
- A bucket's `size` estimate and `doc_ids` hint are made exact by every
  flush (from the serialized payload) and the estimate now includes the
  per-document token counts the object carries — it excluded them before,
  while a reload counted them, so the same bucket looked half as full before
  a restart as after it.
- `load_metadata` seeds a placeholder for every bucket in the manifest, so a
  flush of a metadata-only shell carries the committed manifest forward
  instead of reporting every durable bucket obsolete. The shell is now also
  defended where those placeholders are *not* the committed content:
  `compact_buckets` is a no-op on it (it rebuilds the bucket map from
  `postings`, which the shell never loaded, and would clear every
  placeholder), and `flush_with` refuses a flush with a dirty bucket (a
  mutation there would write a bucket object holding only that mutation over
  one whose content is not in memory). A clean metadata commit still works.
  This mirrors `anda_db_btree`.
- `NOT NOT a` parses as `Not(Not(a))`; it used to become `Not(Or(not, a))`
  and exclude documents containing the word "not". The nesting budget bounds
  a `NOT` flood the way it bounds parentheses.
- `remove` drops a document's entries from a posting in one `retain` pass
  instead of rescanning the list per removed entry.
- `BM25Error`'s `Display` prints the source error's `Display`, not its
  `Debug`; `TokenizeFailed` carries at most 256 bytes of the document text.

#### Changed — `anda_db_tfs`

- `search_advanced("quick fox")` scores an `OR` made only of words in one
  pass, exactly like `search("quick fox")`: one tokenizer clone and one score
  map instead of one of each per word. A word repeated in the query is scored
  once (it was summed per occurrence).
- The Jieba merge filter moves token text out of the inner streams instead
  of cloning it. Nothing outside the merge loop can observe the emptied
  token: a `TokenStream` is consumed in a single forward pass.
- Dropping `UniqueVec` also drops the one case it de-duplicated: a `remove`
  with non-original text followed by a re-insert of the same id now appends
  a duplicate entry every round, and a reload prunes only entries whose
  document is gone. De-duplicating would put a scan linear in the posting
  length on the `insert` hot path; `purge_ids` needs no text and is the
  supported way to erase a document whose text the caller lost.
- Documented the one design limit the review found and did not change: the
  bucket size limit applies only when a token is placed, so the buckets that
  hold very frequent terms grow with the corpus and are rewritten whole by
  every flush touching them. Stop-word filtering in the tokenizer chain is
  the remedy. `docs/anda_db_tfs.md` also stops describing `insert_array` /
  `remove_array` (never existed) and no longer claims `compact_buckets`
  prunes stale postings (a reload does).

### `anda_kip` narrows what it exports

#### Changed (breaking) — `anda_kip`

The public surface goes from 277 items to 217. `lib.rs` still re-exports
every module wholesale; what changed is that the items no consumer could
sensibly depend on are `pub(crate)` now, and `tests/surface.rs` pins the
result. Gone from the surface:

- the nom combinators and grammar pieces under `parser::common` and
  `parser::json` (`word`, `ws`, `braced`, `object_matcher`, `term`,
  `filter_expression`, … — 45 items) and `Flavor`;
- the raw single-surface sub-parsers (`parse_kql_query`,
  `parse_kml_statement`, `parse_meta_command`, `as_of_clause`), which parsed
  without the validation gate the four public entry points apply — a caller
  reaching for them got a more lenient parser than `parse_kql` / `parse_kml`
  / `parse_meta`;
- the validation gates themselves (`validate_command`, `validate_plan`,
  `validate_exact_patterns`), reachable for a transported `ast` through
  `Operation::parse`, and the semantic check gates
  (`semantics::check_kql` / `check_kml` / `check_meta`; the unused
  `semantics::check` is deleted) — `semantics::analyze` stays, as the
  diagnostic API;
- `format_nom_error`, `PROTECTED_FIELDS` and `is_protected_field`.

Every item the two engines, the HTTP server, the Python binding, the WASM
oracle and the five sibling repositories that depend on this crate use is
still public, and so are the wire types, the §20.13 registries, the parser
limits, the bundled prompts and the Capsule model.

### The 2026-09-05 review, second half: the shapes the code repeated

No behaviour changes. Each item states once what the code had been saying
two or three times, and pins what it exposes.

#### Changed — `anda_cognitive_nexus`

- **One lifecycle move per state.** `TRANSITION` ran through a 234-line
  `move_element` whose `superseded` and `corrected` arms were the same
  algorithm with different row types. It is now `shelve`, `retract`,
  `supersede`, `correct` and `move_activity` over a `LifecycleMove` input;
  the two revisions share `revision_target` / `link_revision`, generic over
  a `Revisable` row. The refusals and their messages are unchanged.
- **One row accessor.** `assertion_mut` / `evidence_mut` / `activity_mut`
  are `row_mut::<R>()` over an `ElementRow` trait.
- **One row builder per record kind.** `create_record` settles the clause
  once into a `Draft` and hands it to `evidence_row`, `assertion_row` or
  `activity_row`, instead of a 140-line `match` inside one function.
- **Two lanes in `Session::execute`.** KQL and META ran the same
  lock → authority → gate → run → settle sequence in two copies beside the
  KML copy; they are `run_read` over a `Read` enum now, with `run_write`
  keeping the replay and poison handling only a write needs. The
  operation's coordinates travel as one `Call`.
- **No `#[allow(clippy::too_many_arguments)]` left**: `select::targets`
  takes a `Selection`, the governed element operations take a `Governed`
  context and a `Change`, and `replay` takes the `Call`.
- **The `unsupported` prose is data.** `DESCRIBE CAPABILITIES` reads it from
  `src/meta/unsupported.json` (14 entries) instead of a page of string
  literals; the drift tests against `UNSUPPORTED_NAMES` are unchanged.
  `meta/mod.rs` is 106 lines shorter.

#### Changed — `anda_kip`

- `variable_led_clause` reads the four `?v KIND {...}` patterns from one
  keyword table instead of four copies of the same branch.
- `ASSERT` desugaring reads its members once into `AssertMembers`, which
  builds the `SET FIELDS` and the Evidence edges; the same three clauses come
  out, and the parser oracle's 1062 commands and the `kip_lang_ast` parity
  fixture agree.
- **The public surface is pinned.** `lib.rs` glob-re-exports nine modules, so
  every top-level `pub` item is API; `tests/surface.rs` lists them from the
  sources and compares with `tests/fixtures/public_surface.txt` (277 items).
  Changing the surface means changing the snapshot on purpose
  (`UPDATE_SURFACE=1 cargo test -p anda_kip --test surface`). Narrowing the
  surface remains a separate, breaking decision.

#### Changed — `@ldclabs/kip-do`

- **The envelope check is a pure function.** `checkEnvelope` (300 lines
  inside the Durable Object class) is `src/request.ts`, over the envelope and
  the Space it names, with its own tests in `test/request.test.ts`; the
  Durable Object calls it. It now also holds `compatibility_profile` to a
  non-empty string, as `anda_kip::Request::validate` does.
- `createRecord` settles the clause once into a `Draft` and builds the row
  in `evidenceRow`, `assertionRow` or `activityRow`, mirroring the reference
  engine.

### The 2026-09-05 review: a lighter Specification, and four gaps nobody had declared

The 2.0 draft moved with `ldclabs/KIP` — the profile list, the VERIFY targets,
the Literal model, the permission tiers and the conformance harness were all
simplified upstream — and the two engines close the four Specification gaps a
line-by-line review found that neither `DESCRIBE CAPABILITIES` admitted to.

#### Changed (breaking) — the Specification

- **Nine conformance profiles (§89).** `KIP-Capsule`, `KIP-Historical`,
  `KIP-High-Assurance` and `KIP-1-Migration` are no longer profiles; what they
  covered is advertised through the §67.4 registry, which gains
  `atomic_batch` (§75.3) and `kip1_migration` (§103). `ConformanceProfile` in
  `anda_kip` loses the four variants. Both engines now claim
  `KIP-Transactions`: §94 means one statement or one MUTATE block, and the
  batch form is `atomic_batch`, answered `false` by both.
- **`VERIFY` takes `CAPSULE`, `SCHEMA PACKAGE` or `RECEIPT` (§69.1).**
  `VerifyTarget::Blob` and `::Checkpoint` are gone from the AST and the parser;
  `VERIFY BLOB` is now a syntax error rather than `UnsupportedCapability`.
  `@ldclabs/kip-lang` 2.3.0 follows upstream; until it is published, the
  TypeScript parser still accepts the two spellings and `ts/kip-do` refuses
  them at execution.
- **`VERIFY RECEIPT` and `VERIFY SCHEMA PACKAGE` are implemented** on both
  engines instead of refused. A Receipt is checked against the digest §33.2
  sealed it with and, where it names a transaction this Space committed and the
  caller may `read_history`, against the Commit Record field by field. A
  package is checked against its declared `integrity.content_digest` (§20.11,
  sha256 over the canonical JSON of every top-level field except `integrity`)
  and against the artifact installed under the same reference. Neither engine
  checks signatures, and both say so in the report.

#### Changed (breaking) — the engines

- **An idempotency key belongs to the Principal that used it (§34.2).** Both
  engines journalled the client's key bare, scoped to the Space alone, so a
  second Principal reusing the string was answered with the first one's Receipt
  — or told the first one's `tx_id` through `IdempotencyConflict`. The journal
  key is now scoped to the operation class and the Principal; `DESCRIBE
  TRANSACTION BY IDEMPOTENCY KEY` and replay look it up the same way. Journals
  written before this change stay replayable, by the Principal that wrote
  them and by nobody else.
- **A page cursor continues only the traversal that issued it (§44.8,
  §88.4).** The token carries a digest of the lowered query with its `cursor`
  and `limit` slots blanked, plus the parameters those slots did not consume;
  a cursor handed to a different query fails `CursorMismatch` instead of
  silently answering with the other query's page. The same query paged with
  another `LIMIT` still continues. Cursor tokens change shape; a token issued
  before this change is refused as malformed.
- **A `critical` request extension the engine cannot honor fails the request
  (`UnsupportedCapability`)** on both engines, as the request schema requires.
  Neither engine implements any request extension, so every critical one
  fails; a non-critical one is carried past. `anda_kip` already computed
  `Request::critical_extensions`; nobody was asking it.
- **Quarantine holds only an active element (§31.6).** Both engines model the
  hold as engine state, and releasing it returned the element to `active`
  regardless of what it had been — an archived element quarantined and
  released came back into ordinary recall. Placing a hold on anything but an
  active element now fails `InvalidLifecycleTransition`.

#### Added

- **Search hits carry a `snippet` (§66.4)**: the indexed text of the redacted
  view, windowed around the term, the same character-based algorithm on both
  engines. `element` stays beside it.
- Two cross-engine fixture cases pin the critical-extension rule
  (`request-envelope.json`, 264 → 266 cases); the other four fixes are pinned
  by engine tests on each side, because the fixture harness runs as one
  Principal and cannot place a hold or forge a cursor.
- `kip-do` answers `DESCRIBE COMPATIBILITY` with a reason that names
  `kip1_migration`; the capability is `false` there and `true` on the
  reference engine.


### The Python binding reaches the runtime surface it was declaring

`anda_cognitive_nexus_py` executed KIP 2.0 through a single-command entry
point: one command, a `dry_run` flag and parameters. Everything else §71 puts
in the envelope was unreachable from Python — which meant a Python host was
answering `DESCRIBE CAPABILITIES` with promises it could not keep. It reported
`readonly_endpoint: true` with no read-only path a caller could take,
`per_operation_receipts: true` from a surface that never ran more than one
operation, and it accepted no `space` at all while §5.5 says a MemorySpace is
named rather than inferred. §99 asks a KIP-Runtime implementation for the
request/response envelope and Space resolution as *baseline*, not as the
extended surface.

The engine behind the binding already implemented all of it. Nothing here is
new engine behaviour; it is the binding no longer standing between a caller
and the protocol.

#### Added — `anda_kip::execute_request_readonly` (§76)

The envelope counterpart of `execute_readonly`, so a read-only endpoint that
takes whole envelopes does not have to re-implement the admission rule. Every
operation is classified before any of them runs, and one state-changing
operation fails the request instead of running — the reads beside it are not
served either, so a caller cannot mistake a half-served request for a served
one. The rule is decided on the parsed command in both entry points, which now
share one `admits_readonly`; a `language` label still cannot downgrade a write
(§73.1, §88.3).

`execute_request` now parses each operation once, up front, instead of once
inside its loop: the gate and the executor must classify the same way, and two
parses are two chances to disagree.

#### Added — the Python surface (`anda_cognitive_nexus_py`)

- **`execute_request(envelope)` / `execute_request_readonly(envelope)`** take
  the §71 envelope as a dict and return the §81 response — the shape the HTTP
  server speaks. That reaches, in one addition: `space` (§5.5), several
  `operations` under `execution.mode` `independent` or `sequence` with `op_id`
  correlation and per-operation Receipts (§75), `idempotency_key` (§34),
  `preconditions` (§35.4), `requires` (§67), `ingest` — Evidence minted from
  the transport envelope instead of re-typed inside model-written KML (§71.1,
  §88.12) — `request_id` (§72.1) and `options.deadline_ms` (§80.1).
  A malformed envelope is *answered* with `InvalidRequestEnvelope`, not raised:
  one recovery path, not two.
  Unlike `execute_kip` these return the bare envelope with no `"type"` beside
  it — a request whose operations are a read and a write has no single
  language.
- **`execute_kip_readonly(command, parameters)`** is the single-command
  read-only path, with parameters bound structurally (§74).
- **`import_capsule(capsule, space_id, isolate)`** (§39, §41). Import is
  deliberately not a KIP command — KML has no import clause and META is
  read-only — so before this a Python host could `EXPORT CAPSULE` and had no
  way to accept one. `isolate=True` imports into quarantine (§39.2).
- **`install_schema_packages(artifacts, space_id)`** (§20.10). Package
  installation and activation are protected Schema operations rather than KML,
  so this was the other thing only a host could do and Python could not. The
  lock names exactly the packages given, and re-activating an unchanged lock
  mints no new environment version (§20.8).
- **`AndaDbConfig.schema_packages`** picks the bootstrap ontology. A host with
  its own packages previously had to let the bundled profile activate and then
  replace it, walking the Schema Environment version forward on every restart
  and invalidating every client pinning the old one.
- **`kip_version()` / `KIP_VERSION` / `COGNITIVE_MEMORY_PROFILE`** replace the
  `sum_as_string` demo function, which was the module's only documented
  "quick check" and taught a reader nothing about KIP.

#### Changed — breaking (`anda_cognitive_nexus_py` 0.6.0)

- `sum_as_string` is removed.
- `AndaDbConfig.__init__` takes a sixth optional argument, `schema_packages`.
  Existing positional calls are unaffected.
- `pyproject.toml` declares `requires-python = ">=3.8,<3.13"`. The bindings are
  built on `pyo3` 0.20 — the last line `pyo3-asyncio` supports — which refuses
  interpreters newer than 3.12; without the bound, pip resolved the sdist on
  3.13+ and the build failed inside a Rust build script instead of at
  resolution. The repository URL in the same file pointed at a repository name
  that does not exist (`anda_db`).

### Conformance pass: the gaps the 2026-09-03 review found

A review of the three KIP 2.0 libraries against `793af73` closed the
undeclared cross-engine divergences and three unimplemented MUSTs. Both
engines run the shared fixtures, so every item below is pinned by one.

#### Added — the shared capability vocabulary (`anda_kip`, both engines)

- **`rs/anda_kip/capabilities.json`** is now the one list of §67.4 registry
  names and of the engine-local names every engine here answers.
  `anda_kip::capability_registry_names()` / `capability_engine_names()` read
  it; `ts/kip-do` generates `src/meta/capability-names.generated.ts` from the
  same file (`pnpm run codegen:capabilities`). Each engine still decides
  *whether* it supports a name, and still writes its own `unsupported` prose —
  two engines lack a capability for different reasons.
  The drift this closes was live: `transition`, `version_planes`,
  `snapshot_at_time`, `per_operation_receipts`, `canonical_matching` and
  `symbol_lineage` were answered by `ts/kip-do` alone, so a `requires` block
  naming one was refused by `anda_cognitive_nexus` — which implements all six.
- **`readonly_endpoint`** (§76) is declared by both. `ts/kip-do` gained the
  path: `POST /readonly` refuses a mutation with `ReadonlyViolation`, on
  parsed semantics rather than on a declared label, matching
  `anda_kip::execute_readonly`.

#### Fixed — protocol MUSTs

- **`IdempotencyConflict` (§34.4).** Both engines journalled an empty
  `request_digest` and replayed under a key without looking at it, so the same
  key on *different* work silently returned the first transaction's receipt
  and left the second's work undone. The digest — sha3-256 over the lowered
  statement and its parameters, in both engines — is now computed at commit,
  compared on replay, and reported on the Receipt (§33.2).
- **Core symbol shadowing (§20.13).** Installing a Schema Package that defines
  a Concept type, Facet or Enum named after a Core element kind, or a
  structural field named after a reserved Core one *on the kind that owns it*,
  is now `ConstraintViolation`. A source that constrains nothing admits every
  kind and is refused too; a Concept-sourced `evidence` is not, because a
  Concept owns no Core structural field and the two planes stay apart.
- **`ClientKeyConflict` (§52.1).** A `CLIENT KEY` naming an existing element
  no longer reuses it unconditionally. The built element is compared with the
  stored one over the members a creation fixes — plus, while nothing has
  edited the element since, the mutable ones the creation declared — and a
  mismatch is `ClientKeyConflict` rather than a silent reuse.
- **`UnsupportedIsolation` (§32.2)** in `anda_cognitive_nexus`: an
  `execution.isolation` other than `serializable` was echoed back and ignored.

#### Fixed — cross-engine divergence

- **A `WHERE` on a directly named mutation target is a guard**, in both
  engines. `ts/kip-do` refused the shape as `InvalidSyntax`; the KML grammar
  admits it and `anda_cognitive_nexus` executes it, so a statement that ran on
  one engine was a syntax error on the other. A guard that finds nothing makes
  the statement do nothing, as it already did for `MERGE CONCEPT`.
- **`governance` as a written field** is `ProtectedGovernanceField` in both,
  not `ProtectedSystemField` in one; `anda_cognitive_nexus` refuses `_system`,
  `space_id` and `space_seq` as `ProtectedSystemField` and a name-only
  `UPSERT ... MATCH` as `NameIdentityForbidden`, the codes `ts/kip-do`
  already used, rather than as `TypeMismatch` / `IdentitySelectorRequired`.
  Both are reachable through the typed API and the `ast` operation form; the
  text parser still refuses them earlier, as `InvalidSyntax`.
- **`ts/kip-do` sorts by code point**, not by locale, where
  `anda_cognitive_nexus` sorts by bytes: a Capsule's `external_refs` (which
  the digest covers) and the `LIST TYPES` / `PREDICATES` / `FACETS` /
  `STRUCTURAL FIELDS` answers.

#### Added — `KIP-KQL` (§96), claimed by both engines

- **Grouped aggregation** (§44.6). Grouping is implicit: the non-aggregated
  projected expressions are the key, so `FIND(?c.name, COUNT(?a))` is one row
  per group where it used to be `UnsupportedCapability`, and a `FIND` of
  aggregates alone stays one global group. `ORDER BY COUNT(?a)` orders the
  groups, and may name an aggregate the caller did not project; a sort key
  that varies *inside* a group is `ConstraintViolation` rather than resolved
  to whichever row came first. `LIMIT` and the page cursor apply to groups.
- With it, §96's own list is complete in both engines, so both declare
  `KIP-KQL`. `nested_proposition_endpoint`, `hop_quantifiers` and the
  projection ledger are outside that list and stay in `unsupported`.

#### Fixed — the Change Envelope against its own schema

`schemas/kip-change-envelope.schema.json` is `additionalProperties: false`,
and both engines emitted `snapshot_seq` and `status` beside the members §36.1
defines — so every `CHANGES` and `HISTORY` answer failed the normative schema.
They now ride in the namespaced extension `anda/transition`
(`anda_kip::CHANGE_TRANSITION_EXTENSION`), and the envelope carries `kip` and
envelope-level `extensions`, which the Rust type had no fields for.
`rs/anda_kip/tests/wire_schema.rs` validates the envelope in both directions
now, as it already did for the request and the response.

`DESCRIBE TRANSACTION` keeps `status` and `snapshot_seq` at the top level: it
describes a transaction rather than streaming one, and §80.4's "did my write
land" should not be answered from inside an extension. Both engines answer the
same shape now — `ts/kip-do` was returning its raw storage row, whose `seq`,
`space` and `idempotency_key` are not envelope members at all.

#### Fixed — an unregistered Activity status

`CREATE ACTIVITY … SET FIELDS {status: "banana"}` parsed and stored in both
engines. §16's status registry is Core's, so it is checked at execution, where
a `:parameter` status is bound.

#### Fixed — self-description

- `anda_cognitive_nexus` documents `artifact_store` and `deadlines` in
  `unsupported`, where it had names with no entry; both engines now test that
  direction as well as the other.
- Its `unregistered_permissions` entry says what `approve` is, and counts the
  four names it lists.
- `§240.18` in the generated profile header is `§20.12`, in the generator. A
  test now scans every Rust and TypeScript source for a `§` citation past the
  Specification's last section, which is the half of that problem a machine can
  be sure about; an in-range citation pointing at the wrong section reads
  exactly like a right one, and a script that rewrote those would produce
  confidently wrong references.

#### Added — the §27 invariant coverage matrix

A shared fixture case may now declare the normative vectors it pins
(`"vectors": ["CORE-001"]`), and `cargo test -p anda_cognitive_nexus --test
coverage -- --nocapture` prints §102's 38 invariants against them. The registry
is blunt — *a Core invariant without a vector does not exist* — and nothing in
this repository had ever said which of its 258 cases pin which of the 83
vectors that carry an invariant. 20 of 38 are declared covered today; the test
refuses a vector name the vendored registry does not know, and holds a floor so
the number cannot quietly fall.

The 331-vector normative suite itself is still not run: it ships as prose plus
state fixtures and a harness contract (conformance §5), and running it needs an
out-of-band `seed_fixture` / `set_governance_fixture` path neither engine has.
The matrix is what makes the size of that gap visible instead of unstated.

#### Fixed — §53.4, conflicting mutation specifications

`MUTATE { UPDATE :X SET FIELDS {name:"A"}  UPDATE :X SET FIELDS {name:"B"} }`
was last-write-wins by clause order in both engines — the hidden behaviour
§53.4 names. `DuplicateMutationTarget` was registered and never thrown; a plan
that gives one path two different final values is now refused, plan-wide, the
way conflicting ordered structural positions already were. Two clauses writing
the *same* value still agree, and two clauses writing different paths of one
target still both apply.

#### Fixed — toolchain

- `pnpm-workspace.yaml`'s `minimumReleaseAgeExclude` entries were
  `name@version`; pnpm matches package *names*, so the exclusion did nothing
  and `make test-ts` failed at the install gate on pnpm 11 while CI, pinned to
  pnpm 10, did not apply the policy at all. Name only now, and CI moves to
  pnpm 11 so both halves run the same check.

#### Removed

- Three unused `ts/kip-do` exports (`emptySolution`, `extendAll`, `kindTag`,
  and the `SYMBOL_KINDS` list nothing named); `BELIEF_STATUSES` is now read
  where `DESCRIBE CAPABILITIES` used to spell the five statuses by hand.


#### Changed — `anda_kip` declares each vocabulary once

A refactor. It adds no types and changes no command's meaning; the two wire
effects it does have are called out at the end of this section.

- **The Core Error Registry (§87) is one list.** Each of the 77 codes was
  written four times — in the enum, and again in `category()`, `retry_class()`
  and `hint()` — with only the compiler's exhaustiveness check holding three of
  them together and nothing at all holding `ALL` and `from_name`. A code now
  declares all four facts in one place (`Variant: Category[, RetryClass] =>
  "hint";`) and the four accessors are generated from it. Every code maps to
  the same category, retry class and hint it did before.
- **The closed wire vocabularies are declared by the enums that carry them.**
  `Stance`, `AssertionMode`, `AssertionStatus`, `BeliefStatus`, `ElementKind`,
  `ErrorCategory`, `RetryClass`, `SearchMode` and `ConformanceProfile` each
  spell their wire values once. `STANCES`, `ASSERTION_MODES`,
  `ASSERTION_LIFECYCLE`, `BELIEF_STATUSES` and `SEARCH_MODES` are now views on
  `Stance::NAMES` and friends rather than a second copy checked by a test.
- **Added, on those nine types:** `as_str()`, `from_wire()`, `Display`,
  `FromStr`, `ALL` (the variants) and `NAMES` (their wire spellings).
  `ConformanceProfile::name()` / `from_name()` are unchanged, and now read
  through `as_str()` / `from_wire()`. Ordering is *not* added: `ElementKind`
  stays unordered, which `anda_cognitive_nexus`'s `ElementId` relies on when it
  sorts by wire tag instead.
- **One parse gate.** `parse_kql`, `parse_kml`, `parse_meta` and `parse_kip`
  each applied a different subset of the schema-independent rules —
  `parse_meta` skipped the `EXPORT CAPSULE` selection rules and `parse_kql` the
  empty-projection rule, both of which `parse_kip` enforced. All four now run
  the same per-surface gate, which `validate_command` also dispatches to, so a
  narrower entry point is `parse_kip` restricted to one surface rather than a
  laxer parser. No text that parsed before is refused now: the rules the narrow
  entry points were missing were unreachable from text and reachable only from
  a transported `ast`.
- **`Request::validate` orchestrates rather than reaches in.** `space`,
  `execution`, `read`, `preconditions`, `context` and `options` each hold
  themselves to their own rules, next to the fields they constrain; the request
  decides only what no single block can. Same checks, same order, same messages.
- **`execute_kip` and `execute_readonly` share one body**, differing only in
  what the endpoint admits — decided, as before, on the parsed command and
  never on a declared label.
- The `ASSERT` desugaring's clause thunk is `FnOnce`, so the expansion moves
  what it parsed instead of cloning every captured field on its single call.

**The two wire effects.** A closed vocabulary now reads and writes a JSON
string and nothing else. Previously the eight `#[derive(Deserialize)]`
vocabularies also accepted serde's externally-tagged map form — `{"support":
null}` where the schema says `"support"` — which no conforming producer emits
and the vendored wire schemas type as `string`; that form is now refused.
`ConformanceProfile` moves the other way and is *restored*: its hand-written
deserializer had always been string-only, and a derive would have widened it.


#### Changed — `anda_cognitive_nexus` states each repeated shape once

A refactor of the engine crate. It moves no logic between layers and changes
no command's meaning; the one behavioural change it does make is called out at
the end.

- **The element envelope is declared once.** The five element rows share
  fifteen columns — `space`, `state`, `version`, `plane_versions`, `seq`, the
  four timestamps and transaction ids, `origin`, `governance`, `retention`,
  `expires_at`, `facets`, `structural` — and that list was written out by hand
  in six files: `EnvelopeParts` in the view renderer, plus eight five-arm
  `match`es for `state`, `governance`, `retention`, `facets` and the plane
  counters. Two of them had already drifted into duplicates of each other
  (`kml::clauses::set_state` reimplemented `Element::state_mut`). The columns
  are now enumerated once, in `store::write::envelope_columns!`, which
  generates `Envelope` / `EnvelopeMut` and the per-row implementations;
  `Element::envelope()` dispatches on the kind exactly once and every accessor
  reads a field off it. The five renderers no longer spell their own `C-`/`P-`/
  `A-`/`E-`/`X-` prefix either — the id is built from the kind the envelope
  already carries.
- **Each collection is declared once.** The `(name, row type, index setup)`
  triple for the engine's ten collections and the Governance plane's eight was
  written three times over — in `open`, in `reopen`, and in the flush and
  poison-detection lists — and only the first fails visibly when one is
  missed: a collection absent from `reopen` leaves the Nexus bricked after a
  poisoned flush, which no test that opens a fresh database can see. Both
  stores now generate all four from one `collections!` table.
- **The control-plane host calls share one gate.** Fifteen `Session` methods
  spelled out the same ceremony — take the write guard, recover a poisoned
  handle, take the §29 approval, run, spend — ten of them in full, three
  without the guard, and two with a hand-rolled resolve; four more repeated
  the guard-and-resolve-authority half. They now go through
  `Session::governed`, `Session::gated` / `gated_under` (for the callers that
  hold or take the guard themselves) and `Session::with_authority`. Each
  omission failed silently: a missing guard corrupts under concurrency, a
  missing recovery bricks the Nexus, an unspent approval stays available for a
  second use.

**The behavioural change.** `Session::designate_self` and
`Session::sweep_expired` spent their approval *before* performing the
operation, where the other nine control-plane calls spend it after. They now
spend after, like the rest: an approval is authority to perform an operation,
and an operation that refused did not perform it — previously a
`designate_self` naming a Concept that does not resolve consumed the approval
and left the caller to obtain another. Pinned by
`a_control_plane_operation_that_failed_does_not_consume_its_approval` and
`a_retention_sweep_gates_and_spends_like_every_other_control_plane_call`. As a
consequence of running the same gate as the other eleven, these two also now
write the Governance audit entries a denial or an `audit` obligation calls
for, where they previously wrote none.

### Sync: KIP 2.0 `793af73` — one TRANSITION, version planes, AS OF SEQ

Syncs upstream [KIP 2.0 `793af73`](https://github.com/ldclabs/kip), the
consolidation of the 2.0 draft that closed its 2026-09-02 review, in the
protocol crate and both engines. KIP 2.0 is unreleased and so is every engine
that tracks it, so nothing below keeps a compatibility path for earlier
2.0-draft storage or wire shapes; the KIP 1.x → 2.0 migration in
`anda_cognitive_nexus` is the one path that stays.

#### Changed — breaking: the language (`anda_kip`, `@ldclabs/kip-lang` 2.2.0)

- **One lifecycle statement.** `TRANSITION <target> TO "<state>" [BY <ref>]
  [SET FIELDS] [SET STRUCTURAL] [WHERE] [LIMIT] {EXPECT VERSION}` replaces
  `RETRACT ASSERTION`, `SUPERSEDE ASSERTION`, `CORRECT EVIDENCE`,
  `TRANSITION ACTIVITY`, `ARCHIVE` and `TOMBSTONE` (§52.5). The quoted state
  names the move — `retracted`, `superseded BY`, `corrected BY`, `running`,
  `completed`, `failed`, `cancelled`, `archived`, `tombstoned` — and the
  engine validates it against the target's kind and current state
  (`InvalidLifecycleTransition`, `details {from, to}`); a move to the state
  already held is `no_effect`. `BY` exactly for `superseded` / `corrected`
  and a finalizing `SET` only on an Activity state are parse-time
  `InvalidSyntax`; a state outside the registry is `ConstraintViolation`.
  `ASSERT … SUPERSEDING :old` desugars to `TRANSITION :old TO "superseded" BY
  <the new Assertion>`. AST: `MutationClause::Transition(Transition)` and
  `anda_kip::transition_state::*` replace the six removed clause types.
- **`EXPECT STATE` is gone** (§35.3): the transition checks the current state
  itself, so the guard carried no information.
- **`EXPECT VERSION` is always the trailing clause and gains version planes**
  (§35.1, §52.8): after `WHERE` and `LIMIT`, after `UPSERT`'s closing brace,
  after `ENSURE PROPOSITION`'s tuple, before `PURGE`'s own `REFERENCE POLICY`
  / `CONFIRM`; `EXPECT VERSION :v [OF ATTRIBUTES | STRUCTURAL | RETENTION |
  FACET "X"]` may repeat, one guard per plane, and the parser rejects a
  repeated plane and a guard between an `UPDATE` target and its actions.
  `EXPECT VERSION 0 OF <plane>` says the plane was never written; only the bare
  `EXPECT VERSION 0` is create-only (§35.2). AST: every `expect_version:
  Option<Scalar>` became `expect_versions: Vec<ExpectVersion>` with
  `ExpectVersion { version, plane: Option<VersionPlane> }`.
- **`AS OF SEQ` is the only history axis** (§48.1): `AS OF TX` and `AS OF
  TIME` are removed from KQL, META and `EXPORT CAPSULE`; a transaction id
  resolves through `DESCRIBE TRANSACTION`, an instant through `DESCRIBE
  SNAPSHOT AT TIME :t` (§68). The `SNAPSHOT` token statement, `DESCRIBE
  EXECUTION CONTEXT` and `DESCRIBE PROJECTION CAPABILITY` are removed —
  `DESCRIBE PRIMER` / `DESCRIBE SPACE` and `DESCRIBE CAPABILITIES` carry that
  information. AST: `AsOf::Seq` only, `DescribeTarget::Snapshot { as_of,
  at_time }`, no `MetaCommand::Snapshot`.
- **Cursor codes merge** (§87.7): `CursorExpired` and the new `CursorInvalid`
  cover every cursor family; `CursorInvalidated`, `ChangeCursorExpired` and
  `ChangeCursorInvalid` are gone, and `details.family` / `details.reason`
  (`expired | malformed | access_revoked | schema_changed`) say what happened.
  `KipError::cursor_expired`, `cursor_invalid`,
  `invalid_lifecycle_transition_from` and `version_conflict_on_plane` build the
  detail-carrying errors. The registry is 77 codes.
- **Semantics registries** gain `EVIDENCE_LIFECYCLE` (`active | corrected`),
  `ACTIVITY_STATUS` (`pending | running | completed | failed | cancelled`) and
  `TRANSITION_STATES`.

#### Changed — breaking: the wire (`anda_kip`)

- `_system.plane_versions { attributes, structural, retention, facets{} }`
  beside `version` (§6.3) — `SystemState.plane_versions`, `PlaneVersions`.
- `governance.authority_class` (`descriptive | advisory | behavioral |
  executable`, §31.3) replaces the engine-named `max_influence_authority`;
  an element without the field is `descriptive`.
- The Change Envelope has a normative entry shape
  (`schemas/kip-change-envelope.schema.json`, §36.1): `ChangeEnvelope.changes`
  is `Vec<ChangeEntry>` — `op` ∈ `create | update | lifecycle | retention |
  merge | purge | payload_purge`, `kind`, `id`, `new_version`, `old_version`,
  `state {from, to}`, `schema_ref`, `refs {proposition | subject +
  predicate_ref | merged_into}`, `touched` (names, never values) and `planes`.
- `ingest.evidence[].source_actor` is an element reference — `{id}` or
  `{type, key}`, never a name (§71.1) — and an entry may carry `facets`,
  validated exactly as `SET FACET` on `CREATE EVIDENCE` would be; an
  `outcome`-class entry needs `record_outcome` (§29.8). `ElementReference`,
  `IngestEvidence.facets`.
- `execution.on_error` defaults to `stop` (§75.2); `results[].receipt` carries
  each operation's own Receipt in `sequence` / `independent` mode (§75) and
  `execution.idempotency_key` is echoed (§81); a Receipt carries
  `receipt_digest` and `origin { principal_id, actor_binding_id,
  delegation_digest }` (§33.2).

#### Changed — vendored artifacts (`793af73`)

- `rs/anda_kip/{SPECIFICATION,KIPSyntax,SelfInstructions,SystemInstructions}.md`,
  `grammar/*.ebnf`, `profiles/CognitiveMemoryProfile-2.0.md`, `brain/*.md`,
  `schemas/kip-{request,response}.schema.json` re-synced through `793af73`;
  new `schemas/kip-change-envelope.schema.json`; the three normative
  companions the Specification now delegates to ship beside it:
  `Capsule-Specification.md` (§37–§41, §95),
  `Optional-Profiles-and-Migration.md` (§100, §101, §103, Appendix I) and
  `Invariants.md` (the 38 Core and 35 Profile invariants). The two prompts are
  now deltas over `brain/` — `SelfInstructions.md` loads with `BrainFormation`
  / `BrainRecall`, `SystemInstructions.md` with `BrainMaintenance`.
- `rs/anda_cognitive_nexus/profiles/cognitive-memory-2.0.0.json` re-copied
  verbatim; its `content_digest` moves to
  `sha256:c851d4e3638f1996c4caa3bb573b9dd33cd2a6b59945a0cc70b42f44a310840a`.
  `SkillUtility` is now `GradingState` (no `utility` member; applicable to
  Skill and Insight — a Skill's admission bet is `MnemonicState.utility`),
  `TrialState` and `DecisionRecord` are new Facets, `Commitment.conditions` is
  gone (a condition is a Watch), `Insight` gains an optional `task_family`, and
  `Watch.condition` has a baseline structured form. A development Space that
  installed the previous `@2.0.0` bytes has to be recreated.
- `@ldclabs/kip-lang` moves to `^2.2.0`. The WASM parser oracle, the generated
  error registry, profile module, fixtures and corpus are rebuilt with it, and
  the 89-case AST parity fixture is regenerated from its `lower()`.
- `fixtures/kip-conformance-2.0/` rewritten to the new syntax and vocabulary:
  `TRANSITION` legality, trailing and plane guards, `DESCRIBE SNAPSHOT AS OF
  SEQ`, `DESCRIBE TRANSACTION` of an unknown id, the normative `changes[]`
  entry shape in `HISTORY` / `CHANGES` results, `authority_class` reading
  `descriptive` by default, `source_actor` as an element reference, and the
  six Profile Facets `LIST FACETS` now reports.

#### Changed — breaking: the engines execute one `TRANSITION`

Both engines drop the six lifecycle statements and execute the single one.
`retracted` and `superseded` still ask for `retract_own` / `supersede_own`,
`archived` and `tombstoned` for `archive` / `tombstone`, so a moderator who
reaches for the source's own words is still refused — the permission follows
the state, not the keyword. A move to the state already held is a `no_effect`
receipt, an illegal one is `InvalidLifecycleTransition` with `details.from` and
`details.to`, and `EXPECT STATE` is gone because the engine validates the
current state whether the caller restated it or not.

`AS OF SEQ` is the only history axis either engine accepts. A caller holding a
wall-clock time resolves it through `DESCRIBE SNAPSHOT AT TIME`, which replaces
the removed `SNAPSHOT` statement; `DESCRIBE EXECUTION CONTEXT` and
`DESCRIBE PROJECTION CAPABILITY` are gone, the latter's answer folded into
`DESCRIBE CAPABILITIES`.

#### Added — version planes, and one spelling of what a commit touched

Every element carries `_system.plane_versions` beside `_system.version`: one
counter for `attributes`, one for `structural`, one for `retention` and one per
Facet. `EXPECT VERSION n OF ATTRIBUTES | STRUCTURAL | RETENTION | FACET "X"`
guards a single plane, so a `MnemonicState` decay sweep and a status verdict on
the same element stop knocking each other's guard over. A plane may be named
once per statement; a mismatch is `VersionConflict` with `details.plane`, and a
bare guard carries no `details.plane` because it guarded the whole element.

The counters are derived at commit from a diff of the row loaded against the row
written, not from the clause that ran — so a clause that writes the same value
back advances nothing, and a `TRANSITION` that finalized an Activity's outputs
advances the structural plane whatever its name says.

Both engines report the same `touched` vocabulary on a Change Envelope entry,
sorted and deduplicated: `fields.<column>`, `attributes.<name>`,
`structural.<LocalName>`, `facets.<LocalName>`, bare `retention`, bare `state`,
and `governance.<member>`. Lifecycle columns and Governance members are named in
`touched` but advance no plane, so a lifecycle entry carries `state {from, to}`
and `touched` and reports no `planes`. Profile fields and Facets are named by
local name rather than by resolved symbol.

#### Fixed — a recovered receipt was not the receipt that was sealed

`anda_cognitive_nexus` journalled a transaction without `Receipt.origin`, so a
client recovering a lost response under §80.4 got a replayed receipt whose
`receipt_digest` no longer matched the sealed one. The origin is now a column on
the transaction row and is replayed verbatim, never rebuilt from the resending
caller. `TransactionRow` and `JournalEntry` gained a column; a development Space
has to be recreated.

Four more, all in `anda_cognitive_nexus`:

- re-importing a Capsule looked a Proposition up under the exact
  `predicate_ref` while the write path stores `tuple_key` under its lineage
  (§12.3, §20.14), so the second import missed the existing tuple and died on
  the unique index with `IdentityConflict`;
- `Session::put` on the Governance plane read the before-image *after* applying
  the patch, so `touched` was always empty and every control-plane move was
  journalled `op: update` even when it moved the lifecycle state;
- `PREVIEW KML` read the atomic-only top-level receipt slot, so every preview
  reported `"receipt": null`;
- superseding an already-retracted Assertion answered `SupersessionMismatch`,
  because the self-supersession check ran before the lifecycle check. §52.5
  makes current-state validation the engine's first job.

#### Fixed — a batch after the first operation committed nothing

`@ldclabs/kip-do` handed the envelope's `execution.idempotency_key` verbatim to
every operation of a batch, so operations after the first replayed the first
one's outcome and wrote nothing while reporting success. An operation's own key
still wins (§73); otherwise the envelope key is narrowed by the operation's
position, which keeps a single-operation request on the bare key and lets an
identical retry still replay (§34.3).

Three more, all in `@ldclabs/kip-do`:

- `HISTORY` fetched exactly one page, so paging could never tell that more
  remained and never issued a continuation cursor — every page looked like the
  last;
- `LIST`, `HISTORY` and `CHANGES` turned a non-numeric `LIMIT` into `NaN` and
  silently paged nothing, where the KQL side already answered `TypeMismatch`;
- an Assertion written without `by:` was reported as a Schema failure; §55.1
  makes it required, and the shared grammar refuses it as `InvalidSyntax`.

#### Changed — the §67.4 capability registry reads the same on both engines

The 24 registry names are fixed by the Specification, but the two engines
reported them from different places: `anda_cognitive_nexus` under
`supported.registry` with each entry's detail on the entry, `@ldclabs/kip-do`
from a top-level `registry` with the details split into a sibling `limits` map
and a top-level `available` that listed the entries answering `true` — which is
not what §67.2 means by available. `@ldclabs/kip-do` now reports the registry
from `supported.registry` too, with `idempotency_retention` and
`search_index_freshness` carrying their values inline as §67.4 shows them, and
`limits` holding only real ceilings. A registry a client has to look for in a
different place on each engine is not a negotiation surface.

`fixtures/kip-conformance-2.0/request-envelope.json` now pins the semantics
rather than the response body: a supported name lets a request through, an entry
whose value is a detail object still answers as supported, an unsupported name
is refused before the command runs, and a name no registry knows fails the same
way instead of passing unrecognized.

#### Fixed — the two conformance harnesses read the same suite differently

The Rust harness renumbers a fixture's own `C:<1>` placeholders through the same
aliasing it applies to real ids, so it tolerates an ordinal an author guessed
wrong; the TypeScript one compares them literally. A `history.json` entry that
named the Assertion and its Proposition both `<1>` therefore passed one engine
and failed the other, where it was an authoring slip in a fixture rather than a
divergence between engines. The ordinals are corrected and the rule — one global
counter, sorted-key walk order, write what the walk produces — is now stated in
`fixtures/kip-conformance-2.0/README.md`.

#### Fixed — an `ingest` block on a read-only request was silently dropped

Both engines minted ingested Evidence on the KML path only, so a request that
paired an `ingest` block with a `FIND` or a `DESCRIBE` minted nothing and still
answered `succeeded`. The caller went on believing the observation was recorded
— the fidelity failure §88.12 has ingestion exist to prevent, arriving through
the mechanism meant to prevent it.

§71.1 mints each entry "inside the request's transaction scope" and makes
ingestion transactional, so a request carrying only reads opens no scope to mint
into. Such an envelope is now `InvalidRequestEnvelope`, refused before anything
runs. It is refused only once every operation parsed, so a command that does not
parse still reports its own syntax error rather than being recast as an envelope
fault. The rule lives in `anda_kip`'s `Request::validate`, which is the
structural gate `execute_request` already runs, and is mirrored in
`@ldclabs/kip-do`'s envelope check.

`tests/conformance.rs` now runs that gate too. It dispatches one operation
directly rather than through `execute_request`, so every envelope invariant was
enforced in production and invisible to the shared suite;
`fixtures/kip-conformance-2.0/request-envelope.json` pins the refusal for both
engines.

`derive_permission` stays `false` in both registries, and that is the compliant
answer rather than a gap: neither engine distinguishes a derived write, and
§29.6 makes rejecting `derive` where a Grant names it a MUST for exactly that
case. Both engines have a test on the rejection.

### Sync: KIP 2.0 `40e655f` — the proactivity gap, and the consequence channel

Syncs upstream [KIP 2.0 `40e655f`](https://github.com/ldclabs/kip) and
implements the two statements it adds, in both engines — and, following the
same sections, unifies the shape `HISTORY` and `CHANGES` answer in.

The gap the upstream commit names is this: a Brain that only answers when asked
cannot notice that something *did not* happen, and a Brain that revises a claim
leaves behind every Insight, Preference, Skill and SelfModel that was built
while the old claim stood. The Specification's answer is deliberately narrow —
it adds a way to *find* the derived cognition and a way to *record* the review,
and it forbids the engine from acting on either.

**`LIST DEPENDENTS :id [DEPTH :n]`** (§63.5) walks provenance in the derived
direction — `X ∈ Activity.inputs → that Activity → each element in
Activity.outputs` — so the artifacts downstream of a revised root are one
command away instead of a guess. §57.5 is the rule it serves: a runtime MUST
NOT auto-retract, auto-archive or auto-rewrite derived cognition because a root
moved. Reachability is topology, not a verdict.

**`PURGE PAYLOAD <target> [WHERE {…}] [LIMIT :n] CONFIRM "PURGE"`** (§60.6) is
the data-minimization instrument: it destroys an Evidence record's bytes while
the record, its `content_digest`, its citations and its provenance role survive.
Element purge (§60.3) remains the instrument for destroying the record itself,
and the difference is the point — an Assertion whose Evidence went to a stub is
a history pointing at nothing.

The Cognitive Memory Profile gains `Watch`, `WorkingState`, `DerivationState`,
`MnemonicState.utility`, the `watches` structural field, the `review_derived`
task class and four Activity classes (`watch_fire`, `action_gate`,
`derivation_review`, `working_state_refresh`). Those are Profile vocabulary,
not engine behaviour: both engines resolve them because they ship the artifact,
and neither has an opinion about them.

#### Added — closing the gaps `anda-brain` found between the two engines

An audit from the client side compared what each engine *declares* in
`DESCRIBE CAPABILITIES` and took the difference. Six gaps came out of it, and
the ones that mattered were the ones where the two deployments would answer the
same command differently. Every one of them is now closed in **both** engines,
and each closure is pinned by a cross-engine fixture rather than by two sets of
tests that could drift apart again.

**`SET RETENTION`** (§19) is built in `@ldclabs/kip-do`. The column and the
expiry sweep were already there; only the clause that sets the block was
missing, so a Worker deployment had no way to express a retention policy at
all. It takes the same selection block every other sweep does — `WHERE`,
`LIMIT`, `EXPECT VERSION` — and restating a block that is already recorded is a
`no_effect` rather than a version bump.

**`STRUCTURAL` reads both structural planes** (§8.2, §17). It used to walk
Profile fields only, so "which Assertions cite this Evidence" had no spelling —
the reverse index held the answer and the pattern was what did not ask it. A
Core field is now addressed by its plain name (`evidence`, `context`, `source`,
`generated_by`, `inputs`, `outputs`, `associated_actors`) and a Profile field by
its resolved symbol. The two are looked up independently and never merged, so a
Profile that declares a field named `evidence` *adds* edges rather than changing
what an Assertion cites, and `?edge.field` says which plane answered. A Core
field reports no `index`: its order is storage order, not a declared position.

**`ingest.evidence`** (§71.1) is built in `@ldclabs/kip-do`. The observation now
rides the request envelope and the command cites `:key`, which is the whole
point — §88.12's fidelity risk is a model retyping what it saw into command
text, truncating or paraphrasing it, so the record says the source said
something it did not. The Evidence is minted inside the statement's own
transaction, so a statement that fails takes it with it.

**`execution.idempotency_key` replays** (§26, §33). A timeout is not an abort: a
resend under a key the Space already committed hands back that transaction's
receipt — same `tx_id`, `space_seq`, `committed_at`, handles — instead of
writing a second time. `@ldclabs/kip-do` used to trip its unique index and
answer a constraint failure; `anda_cognitive_nexus` used to commit the
duplicate. A replay carries a warning saying it is one, because the caller
resent precisely to find out whether the first attempt landed. A dry run
neither replays nor is replayed.

**The control plane is authorized** (§29). `manage_grants`, `manage_delegation`,
`delegate`, `manage_membership`, `manage_actor_binding`, `manage_policy`,
`manage_schema`, `approve_high_risk` and `import` were registered names no gate
asked for, so a Grant listing one conferred nothing — authority that looks
conferred and is not, discovered during an incident. A `Session` now carries a
governed method for each, gated on the name §29 gives it. This does **not** put
the control plane in reach of cognition: no KML clause and no META command
resolves to any of them, which is what keeps a prompt injection off the plane.
What changed is that a host call made *as a Principal* is authorized as that
Principal, while the raw store handle (`nexus.governance()` /
`nexus.store.governance`) stays the unguarded path a Space needs before it has
any Grants.

`delegate` and `manage_delegation` are kept apart, and the distinction is why
both names exist: conferring part of one's *own* authority is `delegate`, and
administering a Delegation between two other Principals is `manage_delegation`.
Collapsing them would let anyone who may delegate their own authority hand out
somebody else's.

**Two more permissions now gate what they name.** `bind_canonical_identity` is
asked for when a Concept's `canonical_id` is written or cleared — §5.4 makes it
a high-assurance claim that this Concept *is* the thing another system names,
which is more authority than editing a label. `moderate_assertion` is asked for
when `ARCHIVE` or `TOMBSTONE` reaches an Assertion the caller neither wrote nor
represents — archiving one's own record is tidying, and administratively
excluding a third party's claim is moderation.

#### Changed — breaking: a permission is registered only where a gate asks for it

Three names were left over after the control-plane work: `derive`, `share` and
`manage_trust`. Both engines accepted them in a Grant and no gate ever asked for
any of them — which is worse than an unrecognized name, because an unrecognized
name is refused where the Grant is written while these were *accepted*, and the
holder would have discovered the difference during an incident.

Upstream KIP 2.0 now makes that a MUST (§29.6), so both engines drop the three
from the registry and a Grant naming one is refused where it is written. The
registry's own doc comment carries the resulting maintenance contract: a name is
added in the same change that adds the gate asking for it, never in advance.
`DESCRIBE CAPABILITIES` reports the three under `unregistered_permissions`,
which replaces the `ungated_permissions` entry — the distinction being reported
moved from "accepted but inert" to "refused, and here is why".

This is a breaking change only for a deployment whose Grants already list one of
the three. Such a Grant conferred nothing, so nothing it could do stops working;
what changes is that creating it now fails instead of succeeding emptily.

`share` and `manage_trust` name operations neither engine has a surface for — no
controlled cross-Space view, no trust policy to version. `derive` is the one
that is a judgement rather than an absence, and it is the reason the spec moved:
§29.6 said `derive` allows "creation of derived cognitive output" and never
defined the term, while §63.5 had defined derivation operationally all along, as
the provenance edge `LIST DEPENDENTS` traverses. The two now point at each other
and the trigger is stated — an element recorded as an output of an Activity that
has at least one input — which is Core-level, decidable at commit, and not every
write. Neither engine gates on it yet; both say so.

#### Changed — breaking: META reads answer in one shape

Two `LIST` families disagreed between the engines, and both disagreements were
silent — a reader written for one shape gets an *empty result* from the other,
which reads as an empty Space rather than as a wrong path. No error, no clue.
That is the most expensive kind of divergence to find, so the shapes are now
pinned by a shared `meta-shapes` fixture rather than by each engine's own tests.

- **`LIST TYPES | PREDICATES | FACETS | STRUCTURAL FIELDS`** answer with rows —
  `{ref, local_name, package_ref, status}` — in both engines. `@ldclabs/kip-do`
  used to answer with bare reference strings. `local_name` is what a command may
  write and `ref` is what it resolves to; `status` is why both are needed,
  because a deprecated package still resolves a qualified reference while no
  longer answering a bare local name. Sorted by `ref` in both, so a `LIMIT` cuts
  the same rows twice.
- **`LIST EPISTEMIC POLICIES`** and **`DESCRIBE EPISTEMIC POLICY`** answer with
  the policy, in the wire names `anda_cognitive_nexus` already wrote:
  `eligible_modes`, `accept_threshold`, `material_threshold`,
  `unstated_confidence_weight`, `conflict_set_expansion`, plus the two notes
  that keep a caller from reading a projection score as a probability.
  `@ldclabs/kip-do` used to answer with bare policy ids from `LIST` and with its
  internal field names from `DESCRIBE`.
- **`DESCRIBE PRIMER`** has one key structure. `@ldclabs/kip-do` was flat where
  the reference engine nests: `primer.types` against `primer.schema.types` is
  the same silent-empty failure. It now answers `execution_context`,
  `cognitive_identity`, `space`, `contents`, `schema`, `safety_invariants` and
  `golden_path`, honours `MODE "compact" | "full"`, and reports `contents` keyed
  by the lowercase wire tag. `anda_cognitive_nexus`'s `schema` block gains
  `facets`, `structural_fields` and the note about types being schema-defined,
  and its `packages` is a flat list of `package_id@version` rather than a map to
  reassemble.

#### Fixed — a legal hold could be lifted by a block that never mentioned it

`SET RETENTION` replaces the retention block rather than patching it, so a
caller holding only `manage_retention` could clear a hold by simply omitting
`legal_hold` — which is §19.1's attack, stated plainly: a cognitive writer must
not be able to evade deletion through the retention hook. Both directions are
now gated on the transition rather than on the words in the block, so placing a
hold needs `legal_hold` and so does any `SET RETENTION` over an element that
currently holds one.

#### Fixed — a search that can never work told the caller to retry

`anda_cognitive_nexus` refused `SEARCH ASSERTION` and `SEARCH ACTIVITY` with
`SearchIndexUnavailable`, whose registry entry carries the `safe_same_request`
retry class and the hint "the index is temporarily unavailable". Neither kind
carries free text to index and neither ever will, so a permanent absence was
being reported as a transient one — a retry loop wearing a diagnosis. It now
answers `UnsupportedCapability`, matching `@ldclabs/kip-do` and matching the
capability the engine declares.

#### Fixed — an ingest key could be shadowed by an operation parameter

`anda_cognitive_nexus` checked an ingest key against the *request*-level
parameters only. §74 merges request-level and operation-level parameters into
one binding environment, so an operation-level parameter of the same name would
shadow the ingested reference and leave the Evidence minted, unused and uncited.
Both levels are checked now.

#### Fixed — the journal recorded the key but not the answer

`anda_cognitive_nexus`'s `TransactionRow.result` was documented as "the response
this transaction produced, replayed on idempotent retry" and nothing populated
it, so a caller that found its transaction still could not learn what it bound.
The result body is now journalled through the same function that builds the
response, so the two are one shape by construction.

#### Changed — the capability registries answer the same questions

`requires` (§67) is a fail-fast check, and a name one engine does not recognize
fails the request rather than answering it — so a `requires` block written
against one engine has to be answerable by the other. Every name either engine
knows is now known to both: `anda_cognitive_nexus` registers
`search_over_assertions_and_activities`, `hop_quantifiers` and `set_retention`,
and `@ldclabs/kip-do` registers `trust_governance`, `retention_policy` and
`capsule_restore_mode`. Two names still answer *differently*, and both are real:
`capsule_import` and `hop_quantifiers` are built in `anda_cognitive_nexus` and
not in `@ldclabs/kip-do`.

#### Added — conformance: `retention`, `structural-core-fields`, `meta-shapes`, `request-envelope`

Four fixtures, and one harness change that made two of them possible: a case may
now carry an `envelope` block, merged over the request the harness builds. Most
behaviour is decided by the command, but `ingest` and
`execution.idempotency_key` are decided by the envelope around it, and those are
cross-engine contracts too.

The suite is 224 cases across 17 fixtures, and both engines pass all of them.

#### Added — `LIST DEPENDENTS` (§63.5)

- Both engines walk the closure, bounded by `DEPTH` (default 1, capped at 8)
  and paged by `LIMIT` / `CURSOR` like every other `LIST`. A row carries the
  dependent's `id`, `kind`, `distance` and the `via.activity` it was reached
  through.
- Governance applies per row, and a root the caller may not discover is
  answered exactly as an absent one is (§30.4) — an error there would turn the
  command into an existence oracle. An Activity the caller may not read is not
  a route: naming it in `via` would disclose it.
- The traversal is walked in sorted id order at every level, so which Activity
  first reached a shared dependent — and therefore what the `via` says and how
  the page splits — is the same in both engines rather than a function of
  storage layout.
- `DEPTH` and the root operand are typed the same way in both engines: the
  root is a string or a `TypeMismatch`, a `DEPTH` that is not a non-negative
  integer is a `TypeMismatch`, and only `DEPTH 0` is a `ConstraintViolation`.
  Stated because an agent branches on the code, and because the shared
  `scalar_usize` would otherwise have reported a non-numeric `DEPTH` as
  `CursorInvalidated`.
- The Structural-Field extension §63.5 permits is **not** taken, and
  `DESCRIBE CAPABILITIES` says so (`dependents.structural_lineage: false`). A
  Schema Package carries no machine-readable lineage marker, so honouring it
  would mean a Core engine hard-coding one Profile's field names and guessing
  each one's direction — and a guess in the wrong direction hands back an
  element's *sources* where it promised its dependents, which sends a reviewer
  to the wrong artifacts.

#### Added — `PURGE PAYLOAD` (§60.6)

- The target MUST be Evidence; other kinds are refused rather than succeeding
  vacuously over a set that never had bytes. `CONFIRM "PURGE"` is required, the
  `purge` permission is required, and `legal_hold` blocks it exactly as it
  blocks element purge.
- **The version log is scrubbed, not destroyed.** A payload cleared only in the
  current row stays fully readable through `AS OF`; destroying the log instead
  would erase the record's lifecycle, which is not what the caller asked for.
  The full-text index is rewritten with the row, so the bytes are not
  retrievable by the words that were minimized away. A version the engine
  cannot rewrite refuses the whole statement rather than being skipped: bytes
  that survive under a receipt saying they were destroyed is the one outcome a
  data-minimization instrument must never produce.
- `payload.mode` becomes `"purged"` — a distinct mode rather than an empty one,
  because "the bytes were destroyed" and "this Evidence never carried bytes"
  are different facts. Purging an already-purged payload is a `no_effect`.
- Purging a payload whose record carries no `content_digest` warns: this is the
  last instant that digest could have been computed, and §60.6 promises the
  surviving record keeps one. Neither engine mints a substitute — two engines
  would have to agree on the exact bytes for it to mean anything.

#### Changed — breaking: `HISTORY` and `CHANGES` answer in Change Envelopes

§68.1 defines `HISTORY` as *transition chronology* and §36.2 defines a
transition as one Change Envelope, so `HISTORY ELEMENT`, `HISTORY SPACE` and
`CHANGES` are the same unit asked for over different ranges. They were three
shapes across two engines. Now they are one, built from
`anda_kip::ChangeEnvelope` on the Rust side and a mirrored builder in
`@ldclabs/kip-do` — the type existed since the last release and neither engine
used it.

- **`@ldclabs/kip-do`'s `CHANGES` no longer flattens the envelope away.** It
  returned a bare list of changes with the transaction stripped off, so a
  consumer could not tell which of them were one transition (§36.2) and did not
  have `space_id` or `tx_id` to deduplicate with (§36.3). It now returns one
  envelope per commit, and its cursor moved from a field inside the body to the
  paging slot every other META command uses.
- **`@ldclabs/kip-do`'s `HISTORY ELEMENT` was version-grained** — one row per
  element version, `{element, version, space_seq, tx_id, op}` — where the Rust
  engine answered in transactions. It now answers in envelopes whose `changes`
  are narrowed to the element asked about.
- **The change cursor is the coordinate the page consumed**, issued whenever it
  consumed one. The Rust engine took it from the rows that survived the
  visibility filter and only issued it when the stream was truncated, so a
  reader whose whole page was hidden was handed back where it started and
  re-read the same window forever.
- **`HISTORY ELEMENT` on an element that is not there refuses** rather than
  answering with an empty chronology. Both engines were non-disclosing already —
  Rust returned `[]` for absent and invisible alike, kip-do refused both — but
  an empty page already means "nothing in this range", so silence was the less
  useful of the two equally compliant answers.
- **A change record's `kind` is lowercase** in both engines. kip-do spelled it
  `"Assertion"` in the change stream while spelling it `"assertion"` everywhere
  else, including in the elements the stream describes.
- The envelope carries `snapshot_seq`, `status` and
  `schema_environment_version` beyond §36.1's conceptual shape. They are on the
  shared type rather than added per engine: an envelope is the one artifact two
  engines hand the same consumer, so a field one invents is a field the other
  silently lacks.

#### Fixed — Clippy hangs on `anda_kip` under Rust 1.98.0

`clippy::needless_borrows_for_generic_args` asks whether a bound would still
hold with the `&` removed, which re-enters trait selection with the borrow
stripped. Under Rust 1.98.0 that recursion does not terminate on this crate —
`evaluate_predicate_recursively` → `enter_forall::<HostEffectPredicate>` →
itself — until the process is ~19 GB. On a GitHub runner the OOM takes the
agent down with it, so CI reported `exit code 143` and no diagnostic at all.

Confirmed as a toolchain regression rather than a code change: the last green
commit fails the same way when its job is re-run on the newer runner image
(Rust 1.97.1 → 1.98.0), and plain `rustc` is unaffected — the `coverage` job,
which builds and runs everything, passes on the same image. The one lint is
allowed in `anda_kip` alone; every other Clippy lint still runs there.

#### Fixed — `@ldclabs/kip-do` stored no scalar Evidence payload

`CREATE EVIDENCE ?e { SET FIELDS { payload: "she said yes" } }` committed and
kept nothing: the payload was read through a JSON-*object* accessor, so any
scalar became `{}` and `payload_mode` became the empty string. §15.3 makes the
payload the observation and invariant 33 forbids re-typing a transport-supplied
one. The reference engine always stored it. A conformance case now pins the
inline payload across both engines, which is what would have caught this.

#### Added — the consequence channel (§15.7) and the outcome-graded Skill lifecycle

Syncs upstream [KIP 2.0 `12cfd4d`](https://github.com/ldclabs/kip). Everything
the draft had so far let the system watch the world; nothing let the world vote
back. A signal in this memory can now be held three ways: asserted by whoever
claimed it (`confidence`), metabolized by use and disuse (`memory_strength`),
or **earned** — changed because a recorded consequence graded it.

- **Outcome Evidence** joins the Core baseline registry: `evidence_class:
  "outcome"` (§15.2, §15.7) is what the world did after a decision, an action
  or a trialed procedure. Invariant 36 is the discipline around it — an actor's
  report about its own action is `agent_statement`, never `outcome`, and
  re-typed instrument output is `derived_result`. That separation is auditable
  rather than enforceable: engine origin already records which Principal wrote
  an element, and it is Governance, not Core, that restricts who may write the
  class.
- The Cognitive Memory Profile gains the **`OutcomeRecord`** Facet — the graded
  index over an untouched payload: `task_family` (the join key grading
  subscribes to), `outcome_status` (`success | partial | failure | aborted |
  unknown`) and optional `magnitude`. It is the first Facet the Profile ships
  that declares members `required` and `mutable: false`, and both engines now
  hold that declaration (below).
- Two Activity classes: `outcome_observation` (the instrument's record of
  writing an outcome) and `lifecycle_verdict` (one deterministic, recomputable
  evaluation of a graded stream). Appendix F.6 spells the transition out as one
  guarded statement — a verdict Activity pinning `parameters_digest` and its
  graded `inputs`, plus an `UPDATE ... EXPECT VERSION` — and needs no new
  syntax; the existing plumbing was already suited to it.

Neither engine implements a verdict rule, and neither should: how a comparison
is constructed is Brain policy. What the engines owe is the schema discipline
and the guarantee that the transition lands as one recomputable commit.

#### Changed — breaking: the Skill lifecycle vocabulary

The Cognitive Memory Profile moves to an outcome-graded lifecycle, so a Space
holding Skills written against the old vocabulary needs a migration:

- `Skill.task_family` is **required**: the outcome stream that can prove the
  Skill wrong. A pattern no stream could grade is refused at creation — store
  it as an `Insight`.
- `Skill.status` becomes `proposed | trialed | adopted | revoked`. The old
  `candidate | validated | needs_review | deprecated | archived` values are
  gone, and a write carrying one is a `ConstraintViolation`.
- `Skill.last_validated_at` is removed. `SkillUtility` drops
  `last_validated_at` and gains `graded_count` and `last_verdict_at`; the
  tallies count graded outcomes under the Skill's `task_family`, never the
  acting model's own report.
- §31.4: an imported Skill enters `proposed` with no transferred lifecycle
  standing, exactly as source trust (§39.5) and source authority (§41.4) never
  transfer.

#### Fixed — a Facet assignment is judged as the merge it is

Both engines validated `UPDATE ... SET FACET` in ways that no Profile had yet
exercised, because no shipped Facet had required or immutable members. The
first one that does — `OutcomeRecord` — found three things:

- **`anda_cognitive_nexus` validated the assignment, not the result.** A Facet
  assignment merges (§59), so `SET FACET "OutcomeRecord" {magnitude: 0.25}`
  read as a Facet missing the two required members the element already carried.
  The merged state is now what the schema is shown, which is what `@ldclabs/
  kip-do` already did.
- **Neither engine held `mutable: false`.** Both had written the checker and
  neither called it. A declared-immutable member may now be established once
  and never rewritten, and erasing it through `UNSET FACET` is refused as the
  rewrite-to-absent it is. A grade its subject can edit is not a grade.
- **`@ldclabs/kip-do` refused every `UPDATE` on a record.** The gate was per
  element, so an Evidence's Facets were write-once-at-creation and
  `OutcomeRecord` could never establish an optional member. Gating is now per
  action, matching the Rust engine: `SET FIELDS`, `SET ATTRIBUTES` and
  structural mutation still refuse a record with the code that names the legal
  ritual (`EpistemicRevisionRequired`, `EvidenceCorrectionRequired`,
  `InvalidLifecycleTransition`), and Facets — representation-local state, none
  of it truth (§18.1) — are reachable on every kind.

#### Fixed — a schema contract that only held at creation

Both engines validated a Concept's attributes when it was created and never
again, so every constraint a type declares was one `UPDATE` away from being
bypassed:

```prolog
UPDATE :skill SET ATTRIBUTES {status: "validated"}   -- succeeded
```

`validated` has not been a lifecycle state since this release, and the write
went through anyway. So did a required attribute unset out of existence, a
string attribute overwritten with a number, and a value outside a declared
range. Both engines now validate the attribute map a statement *leaves behind*
against the Concept's type, and both wire up the `mutable: false` checkers they
had already written and never called (the Facet twins landed with
`OutcomeRecord`, above).

- Validated once per element after every action, not per action:
  `UNSET ATTRIBUTES {summary} SET ATTRIBUTES {summary: …}` passes through a
  state with no `summary` at all, and what a type requires is a statement about
  the element when the statement ends, not about the order its clauses were
  written in.
- Only when the statement writes attributes. An `UPDATE` that decays a Facet
  was not asked anything about the attributes, and refusing it for drift that
  predates it would make an unrelated clause the place a stale element finally
  fails.
- Immutability is judged against the element as the statement found it, so a
  `mutable: false` attribute can still be established once and never rewritten.
- A Concept whose type this environment cannot resolve is not refused: a type
  that cannot be read declares no contract to hold the write to, which is the
  stance a Proposition already takes on an unresolvable predicate.
  Deactivating a package stops validating its elements; it does not start
  refusing them.
- `UPSERT CONCEPT` goes through the same check on both halves in both engines.

#### Fixed — `@ldclabs/kip-do` never asked what a reference pointed at

A Schema Package says what may occupy each end of a tuple and what kind of
element may carry a Facet (§41–§44, §58). The reference engine checks those;
`@ldclabs/kip-do` had the `EndpointSpec` type, exported an `isUnconstrained`
nobody called, and checked nothing. So the two engines disagreed about every
package that constrains an endpoint — including the bundled Profile, where
`prefers` relates a Person to a Concept:

```prolog
ENSURE PROPOSITION ?p (?alice, "prefers", "dark")   -- refused by one engine only
```

`@ldclabs/kip-do` now carries `checkEndpoint` with the reference engine's
semantics, including the parts that are easy to get subtly wrong: an endpoint
this Space cannot resolve is reported as unknown rather than as wrong, because
inventing a violation out of a failed lookup would refuse legitimate
cross-Space data; a Concept whose type was never looked up is not a Concept of
the wrong type; a disallowed *kind* is refused before the Concept-type question
is asked, since an Activity is not a Concept of the wrong type but not a
Concept at all; and an element the same transaction just created resolves,
or a block that mints a Concept and then points at it would look untyped to
itself. It is wired at the two places the reference engine wires it — a
predicate's subject and object, and a Facet's carrier — and violations arrive
as `ConstraintViolation` like every other schema refusal.

#### Fixed — a Facet is state about the Concept type it names, not just the kind

The carrier check only ever saw the element's Core kind, in both engines: the
reference engine passed `schema_ref: None`, so `SkillUtility` — which declares
`concept_types: [Skill]` — was refused on an Evidence and accepted on a Person.
Half of the declaration was unenforceable. Both engines now supply the
carrier's own type, so a Facet declaring Concept types refuses a record (which
cannot be a Concept of any type) *and* a Concept of another type. A carrier
whose type was not supplied is still not a Concept of the wrong one.

#### Fixed — structural fields are held to the ends they declare

`has_step` says an Experience holds ordered, distinct ExperienceSteps. Neither
engine checked the ends: `@ldclabs/kip-do` validated cardinality and uniqueness
and never endpoint types, and the reference engine validated none of the three
on a write — `prepare_structural` existed and was called only from its own unit
tests. Both engines now validate a Concept's Profile structural map against the
declarations, endpoints and cardinality and uniqueness together, because they
are one declaration: an engine that counted references without asking what they
were would admit the wrong kind of element as long as it came alone.

Judged on the element's whole structural map after the statement rather than on
the clause, since a minimum cardinality is a statement about what the element
holds and `UNSET STRUCTURAL` can break it as easily as `SET` can. A field this
environment cannot resolve declares nothing to hold the write to and is skipped,
the stance a Proposition already takes on an unresolvable predicate. Writing the
same reference twice remains one edge rather than a duplicate — which is why a
`unique` declaration is not violable through a set clause, and the suite now
says so.

#### Fixed — `UPSERT CONCEPT` no longer mints an unvalidated Concept

An upsert's insert half wrote a Concept without checking it against its type in
either engine, so required attributes could be skipped by spelling a create as
an upsert. `CREATE CONCEPT` has always been held to §36; the insert half now is
too, whether or not the clause writes attributes.

#### Fixed — `@ldclabs/kip-do` had two spellings of "write mutable Concept state"

Its `UPSERT` merged Facets inline instead of running the clauses `UPDATE` runs,
so an upsert skipped the merged-result validation and the §39 immutability check
that the update path applies. Both now go through the same applier — which is
the arrangement the reference engine already had, and the reason `UNSET FACET`
was once accepted, parsed and silently dropped.

Two smaller divergences in the same area, also `@ldclabs/kip-do` moving to the
reference engine's behaviour:

- **The element is rendered once per statement, not once per action** (§52.4).
  Re-rendering let two clauses on the same Facet member compound, so what the
  second one was refused for depended on what the first had just written.
- **An emptied Facet is removed rather than left as `{}`.** A Facet present
  with no members reads as "carried, and every member unknown".

#### Fixed — an endpoint declaration now reads the same in both directions

An `EndpointSpec` naming only `datatypes` refused a Literal of the wrong
datatype and then let an element reference through, in both engines: the
element branch checked `kinds` and `concept_types`, found neither declared, and
returned. So the same declaration meant "this end carries text" when a Literal
arrived and "this end carries anything" when a reference did.

Both engines now refuse a reference on a datatype-only end, exactly as they
already refused a Literal on an end that names kinds or Concept types. An end
that names both still accepts both, and an end this Space cannot resolve is
still unknown rather than wrong. Only a package that declares a datatype-only
endpoint is affected; nothing in the bundled Profile does.

#### Added — conformance: `schema-endpoints`

`fixtures/kip-conformance-2.0/schema-endpoints.json`, 21 cases over a Schema
Package the fixture declares itself: a tuple whose ends match, a subject and an
object of the wrong Concept type, a Literal where a reference is declared and a
reference where a Literal is, a Literal of the wrong datatype, an end that
declares both forms and takes both, an unresolvable end that is unknown rather
than wrong, a Concept the same transaction just minted, a Facet carried by the
kind it declares and by neither a record nor a Concept of another type, a
structural edge held to both of its ends, and the cardinality and idempotent-set
behaviour of a field declared unique.

#### Added — conformance: `consequence`

`fixtures/kip-conformance-2.0/consequence.json`, 24 cases run by both engines:
the graded index and the family it joins on, the scoring handle a Skill cannot
be compiled without, the retired lifecycle words refused at creation *and* at
update, a grade that cannot be rewritten or erased or extended, an optional
member established once, a statement judged by the state it ends in rather than
its clause order, and the F.6 verdict landing as one guarded statement whose
rule and graded inputs are still on the record afterwards. It is also the first
fixture to declare a Schema Package of its own — a `GradedRun` type with an
immutable `run_id`, because a verdict binds to what it actually graded and
relabelling the run afterwards would move a grade onto something else. Two
further cases place each Facet on the kind it is about: the graded index on the
Evidence rather than on the cognition it grades, the tallies on the Skill rather
than on the outcome that moved them. With `schema-endpoints`, the suite goes
115 → 162 cases.

#### Changed — vendored artifacts

- `rs/anda_kip/{SPECIFICATION,KIPSyntax,SelfInstructions,SystemInstructions}.md`,
  `grammar/{KML,META}.ebnf`, `profiles/CognitiveMemoryProfile-2.0.md` and
  `brain/*.md` re-synced from upstream `v2/`, through `12cfd4d`.
- `rs/anda_cognitive_nexus/profiles/cognitive-memory-2.0.0.json` re-copied
  verbatim; its `content_digest` moves to
  `sha256:7a3a62d0b2257ea1b30d3be184eb7c791419d104d03fc328b70c875e76183384`.
  The Profile stays at `2.0.0`: KIP 2.0 is unreleased, and a draft that moved a
  version for every revision would spend the version space it exists to
  protect. §150 means what it says all the same — a Space that already
  installed the previous `@2.0.0` bytes refuses these with `DigestMismatch`, so
  a development Space carried across this change has to be recreated.
- `@ldclabs/kip-lang` moves to `^2.1.0`, which parses and lowers both new
  statements. The WASM parser oracle and the generated fixtures/corpus are
  rebuilt with it, and the AST parity fixture is regenerated: `ListCommand`
  gains `element` and `depth`, `ListTarget` gains `Dependents`, and
  `MutationClause` gains `PurgePayload`.

### Earlier in this cycle — holding the engines to the Specification, below the syntax

`anda_kip` 0.13.0, `anda_cognitive_nexus` 0.13.0,
`anda_cognitive_nexus_server` 0.13.0, `@ldclabs/kip-do` 0.13.0 (still
unpublished, so this accumulates into the same version).

The previous entry brought the *protocol layer* in line with the Specification
it vendors. This one does the same for the two engines underneath it, and the
findings fall into three shapes.

**Values that were accepted and then silently dropped.** The Core registries
(§20.13) were enforced against a written literal and not against a bound
parameter — so `stance: :s` with `"maybe"` committed, read back as `null`, and
counted in the projection as an actor who had engaged, turning `insufficient`
into `uncertain` on the strength of a typo. `{index: n}` on an ordered
structural field parsed and went nowhere. Every `WITH EPISTEMIC` member §49
names except four was ignored, `explanation: "none"` included, so a caller that
declined the ledger got it anyway. `SET RETENTION` accepted members the wire
type cannot carry. The request envelope's `preconditions`, `requires`, `ingest`
and `deadline_ms` were read by nobody.

**Answers that were well-formed and wrong.** A page cursor was a decimal
offset: not opaque (§88.4), not pinned to a snapshot (§44.8), and
interchangeable between operation families (§102.28), so a write between two
pages silently duplicated or skipped rows. A fully grounded `BELIEF` about a
Proposition nobody had created returned *no rows* instead of `insufficient`
(§46.4) — the inference §24 exists to prevent, and indistinguishable from a
query written wrong. A `BELIEF SLOT` leaked the storage layer's endpoint key
(`id\u001fC-1`) where §8 fixes a reference shape.

**Contracts the engines stated and did not keep.** `CLIENT KEY` was stored and
never read, so §52.1's retry-safe creation created twice. `DESCRIBE
CAPABILITIES` claimed retention was "enforced per element" while nothing swept
on `expires_at`. The Primer could not satisfy §64.2 because §5.6's Space self
identity was not modelled at all. And the three wire types the previous release
added to `anda_kip` — `Projection`, `ChangeEnvelope`, `Capabilities` — were
used by neither engine, which is how `support.root_groups` came to be spelled
`independent_groups` on one side alone.

KIP 2.0 is unreleased, so these are fixed rather than carried forward.

#### Changed — breaking

- **A Proposition has no author-writable attribute bag.** §6.4 removed the
  universal metadata bag and §12.2 gives a Proposition its tuple and the common
  envelope and nothing else. The bag was the one place §12.6's forbidden fields
  — `confidence`, `asserted_by`, `observed_at` — could be written onto a
  truth-neutral tuple and read back as if they belonged to it. The column and
  its FTS coverage are gone in both engines; representation-local state about a
  tuple goes in a Facet.
- **`support.root_groups` replaces `independent_groups`** (§27.2), and carries
  the groups rather than a count: which actors and which Evidence collapsed
  into each independent root, which is what lets a reader check that they were
  really independent. `temporal.as_of_seq` is reported alongside `valid_at`.
- **A page cursor is an opaque token.** `CURSOR "2"` is refused; the token a
  previous page returned is what continues it. It carries the Space, the
  coordinate the traversal began at, and the operation family that issued it.
- **A Capsule closure uses §40.3's vocabulary** — `closed` / `referential` /
  `selective`, where `none` used to mean `selective`. A `closed` export fails
  rather than shipping a self-containment claim with a hole in it, a
  `referential` one declares what it does not carry as `external_refs` (§40.1),
  and `proof_profile` is refused rather than ignored.
- **`options.deadline_ms` is refused** rather than accepted and ignored (§80.1,
  §80.2).

#### Fixed — the Core registries reach the values a command actually carries

`stance`, `mode`, an Evidence citation `role` and an Assertion's lifecycle
status are checked against §20.13 wherever they are written: a literal, a bound
parameter, or an imported Capsule record. `confidence` is bounded at both ends
— the lower one matters, because `-1` is the stored stand-in for "the actor
stated none", so a negative that got through would be stored as *silence*
rather than as a wrong number.

The Activity terminal states are the Core Package's, from
`anda_kip::ACTIVITY_TERMINAL`. The two engines had invented their own and
disagreed: `cancelled` froze an Activity in Rust and not in TypeScript, and
`aborted` froze it in both while §20.13 does not name it.

#### Fixed — §17.4 ordered structural references

An explicit `{index: n}` declares a position; a position outside the dense
range `0..len` fails validation; two references claiming one position in a
mutation plan fail. `?edge STRUCTURAL (…)` binds the edge and exposes
`?edge.index` — §43.7 calls it "virtual structural query state, not necessarily
a durable Cognitive Element", which is what it now is rather than a reason to
refuse it. A single-cardinality field replaces on `SET STRUCTURAL` (§17.5)
instead of appending and failing its own cardinality check.

#### Fixed — the request envelope

`preconditions.space_seq` and `preconditions.schema_environment_version` are
checked before the command runs (§35.4). `requires` is checked against the
capability names `DESCRIBE CAPABILITIES` reports, and an unrecognized name is
refused rather than assumed satisfied (§67) — a fail-fast check that passes
because nobody recognized it is worse than none. `ingest` mints its Evidence
inside the command's own transaction and binds each `key` as a request
parameter (§71.1), which is the Specification's answer to §88.12: an
observation reaches Evidence from the transport rather than through
model-written command text that can truncate or invent it.

#### Added — §5.6 Space self identity, and §64.2

A Space may designate one Concept as its semantic `$self`. It is protected
Space configuration reached through `Session::designate_self` /
`Session.designateSelf`, never a KML clause: cognitive content that could name
the Brain's own identity would be content deciding who the Brain is.
`DESCRIBE PRIMER` now reports the authenticated Principal and the designated
self as the two different things §64.2 requires it to distinguish, and carries
§64.3's safety reminders in full rather than half of them.

#### Added — retention expiry and the `expired` lifecycle

`retention.expires_at` was stored, indexed, and read by nothing. `sweep_expired`
acts on what lapsed, and `expire_lapsed_assertions` marks the Assertions whose
validity windows closed as `expired` (§14.3) — a state the model named and
nothing produced. Both engines have both.

Both are explicit rather than background timers: a thread or an alarm that
deleted memory on its own schedule would act while no request was in flight and
no Principal was accountable for it. A legal hold stops a sweep the holder
authorized (§163), and the report says how many were left and why rather than
returning a smaller number that reads as the whole truth. Purge is deliberately
not one of the actions — §19.3 makes erasure high-impact with its own reference
policy, and running it over a set the caller never enumerated would be the
largest irreversible action either engine can take, reached by a maintenance
call.

A projection still admits an `expired` Assertion at a coordinate its window
covered, so `FOR TIME` in the past does not lose every claim that has since
lapsed.

#### Added — the conflict shape §92 requires and §29's permission split

A Schema Package may declare `exclusive_values`: groups of object values that
cannot hold together for one subject (§25.1, §12.7). It is the weaker sibling of
`functional` — a person may hold many tags without being both alive and dead —
and §92 requires both.

`discover` and `read` are now different answers at element scope (§29.1,
§29.2). A Principal holding `discover` alone learns an element is there and
nothing about what it says; `read` subsumes `discover`, because content nobody
may know exists is not content anybody can read.

#### Fixed — merged references canonicalize on every write

§11.3 was implemented for `ENSURE PROPOSITION` endpoints only, which left a
merge decorative everywhere else: new Assertions kept accumulating under
`asserted_by: :A` after A was merged into B, and the two identities the merge
declared to be one never met again. Every reference slot canonicalizes now.

#### Fixed — smaller things

- **A Capsule written by either engine verifies in the other.** The digest is
  taken over `anda_kip::canonical_json` (RFC 8785, §37.7) rather than each
  engine's own encoder, and both hash it with SHA3-256 — `@ldclabs/kip-do`
  gained a synchronous Keccak for the purpose, because the digest is taken
  inside `transactionSync` where `crypto.subtle` cannot be awaited. A literal
  in each engine's tests pins the same payload to the same digest, so a drift
  on either side turns one test red rather than making every cross-engine
  `VERIFY CAPSULE` fail for a reason neither side can see. The engine-local
  digests — tuple identity, package content, purge stubs — stay on SHA-256;
  none of them crosses a boundary, and changing them would rewrite every stored
  `tuple_key`. `VERIFY` refuses a digest profile it cannot compute instead of
  reporting a mismatch, because the second is an accusation of tampering.
- `DESCRIBE CAPSULE` answers, in both engines. The refusal said "this engine
  has no Capsule reader" while `VERIFY CAPSULE` was using one.
- A KQL answer reports `snapshot_seq`, `valid_at` and its `cursor` in the
  result context (§50). `valid_at` was added to `ResultContext` in the previous
  release and populated by nobody.
- `SEARCH` widens its candidate window and reports whether the page was
  exhaustive: the index spans the database while a search is Space-scoped, so a
  narrow Space could have its whole page crowded out by hits it may not see
  (§66.6).
- `DESCRIBE CAPABILITIES` declares the §89 conformance profiles it claims — a
  MUST that neither engine met — and splits `available` and `limits` from
  `supported` (§67).

### Earlier in this cycle — logical keys, `SEARCH` in `@ldclabs/kip-do`, and the Core registries

`anda_kip` 0.13.0, `anda_cognitive_nexus` 0.13.0,
`anda_cognitive_nexus_server` 0.13.0, `@ldclabs/kip-do` 0.13.0 (still
unpublished, so this accumulates into the same version).

A Concept's logical `key` is unique within `(space_id, schema_ref, key)`, not
within `(space_id, key)` (§7.3). A `Person` and a `Preference` may both be
keyed `"alice"`; they are two identities, not a collision.

And `@ldclabs/kip-do` builds a full-text index. The 2.0 rewrite deleted the 1.x
search layer and refused `SEARCH` in every mode, which left associative
grounding — the thing §66 exists for — with no implementation at all in the
TypeScript engine. Keyword search is now built; the remaining gaps
(`SET RETENTION`, Capsule import, hop quantifiers, atomic multi-operation
batches) are still reported by `DESCRIBE CAPABILITIES`.

#### Added — full-text `SEARCH` in `@ldclabs/kip-do`

`SEARCH CONCEPT | PROPOSITION | EVIDENCE | COGNITION`, keyword mode, on SQLite
FTS5 with BM25 ranking (§66).

- **The corpus mirrors `anda_cognitive_nexus` field for field** — Concept
  `name` / `aliases` / `attributes`, Proposition `predicate_ref`, Evidence
  `payload_inline`, through the same `extract_json_text` shape. Two engines ranking one corpus differently is a quality difference a
  caller can live with; two engines searching *different text* is a correctness
  difference nobody can debug from the outside.
- **The index is maintained inside the write transaction.** Maintenance hangs
  off `Store.put`, the single funnel every write passes through, so an index
  entry commits or rolls back with the row it describes. That is what lets the
  answer report `index_seq` equal to `current_space_seq` rather than hedging
  (§66.5, §79): there is no window in which the index lags. Archive, tombstone
  and purge are correct for free, because the entry is recomputed from the row
  as it now stands and a purged stub carries no text.
- **`Intl.Segmenter` replaces the external tokenizer service, and it had to.**
  `unicode61` finds boundaries from Unicode categories, so a Han run collapses
  into one token and `深色模式` indexes as a single term nothing matches. 1.x
  solved that by making `cf-tokenizer` (jieba-rs, over HTTP) the sole
  segmentation authority for both paths — which cannot survive into 2.0,
  because the engine commits inside `ctx.storage.transactionSync` and a
  synchronous transaction cannot make an HTTP call. The alternatives were an
  async write path, losing the all-or-none commit the platform hands us, or
  indexing out of band and then reporting a freshness the index does not have,
  which §66.5 and §79 both forbid. ICU's dictionary breaking, in process,
  dissolves it: verified in workerd for Chinese and Japanese, and
  script-driven rather than locale-driven.
- **A segmenter fingerprint drives rebuilds.** ICU's dictionary changes when the
  runtime upgrades, and a row indexed under boundaries the query path no longer
  produces is unreachable rather than merely ranked worse — nothing about it
  looks wrong from the outside. `segmenterMark()` is stored beside the index and
  a mismatch rebuilds the whole thing. Schema version 5.
- **Scores are `-bm25()`**, so bigger is better and the default `THRESHOLD 0.0`
  keeps everything, matching the Rust engine's sign convention. They are
  comparable *within* one answer and never across engines: both are BM25 over
  the same corpus under different dictionaries. `retrieval.score` is relevance,
  never confidence (§2.10).
- The refusals match `anda_cognitive_nexus`'s exactly, each with its own reason
  rather than one word: `MODE "semantic"` / `"hybrid"` (no embedding model),
  `AS OF SEQ` (the index keeps no history of itself), and
  `SEARCH ASSERTION` / `ACTIVITY` (an Assertion carries a stance, a mode and a
  number; an Activity a class and two timestamps — an empty answer would read as
  "no such claim exists"). `DESCRIBE CAPABILITIES` now names these three
  instead of a blanket `search` gap.
- Space and lifecycle are joined from the element table rather than copied into
  the index, so there is one copy of the truth about which Space a row is in and
  the filter cannot drift away from `FIND`'s. Every hit goes through the same
  read decision a query would and carries the **redacted** view: a field a Grant
  masked out of a query must not come back through a search hit (§105).

The cross-engine conformance fixtures carry no `SEARCH` case today. One added
later must assert the contract — refusals, defaults, hit shape — and must not
assert scores.

#### Removed — `@ldclabs/kip-do` tokenizer client

`AlinkTokenizer`, `SimpleTokenizer`, `Tokenizer`, `FetcherLike`,
`TokenizeResult` and `MAX_TEXTS_PER_BATCH` are gone, and so is the `TOKENIZER`
service binding. Segmentation is in process and synchronous; keeping a second
segmentation authority reachable would invite exactly the write/read asymmetry
that makes an indexed document unreachable forever. `extractJsonText` stays,
because it is the shape both engines' corpora are built from.

#### Added — the Core Package registries are enforced before an engine sees them

`kip://core@2.0.0` is a virtual Schema Package the Specification defines itself
(§20.13): implicitly active everywhere, never deactivated, never shadowed. Its
registries therefore hold whatever packages a Space has installed, which makes
them decidable in the protocol layer — and until now neither engine checked
them. `stance: "maybe"`, `mode: "guessed"`, `role: "bogus"` and
`confidence: 5` all parsed, and were refused (or not) somewhere inside a
transaction, differently on each engine.

`anda_kip::semantics` and `ts/kip-do/src/kip/semantics.ts` are the two halves of
one implementation, and `test/parser-oracle.test.ts` is what holds them
together — its 661-command differential corpus now includes every one of these
cases. Both engines answer `ConstraintViolation`, naming the registry that was
broken.

- **Only written literals are checked.** `mode: :mode` passes: the value
  arrives with the envelope, and rejecting it here would refuse a command that
  is going to be perfectly legal.
- **Only protocol-fixed vocabulary is checked.** `confidence` is `[0,1]`
  because §13.6 says so. The Cognitive Memory Profile fixes `memory_strength`,
  `salience` and `utility` to the same interval, but those belong to a
  *package*, and a Space running a different Profile may mean something else by
  them. `@ldclabs/kip-lang`'s own linter checks them, which is why this is a
  separate implementation rather than a call into it.
- **Two things are deliberately not checked**, both because the Specification
  declines to fix them: `TRANSITION ACTIVITY … TO`, since §20.13 registers the
  Activity *terminal* states rather than its whole lifecycle vocabulary; and
  `SEARCH … THRESHOLD`, since §66.5 has an engine *declare* its score semantics
  rather than adopt one, and §27.3 lists `log_odds` among them.

`analyze` also reports warnings — an unbounded `PURGE` (§52.7), a `FIND`
without `LIMIT`, a `mode: "observed"` that cites no Evidence — for a tool that
shows findings rather than rejecting.

#### Added — the wire schemas are now tested against, not just shipped

`schemas/kip-request.schema.json` and `kip-response.schema.json` are the
normative description of what goes on the wire, and nothing validated the Rust
types against them. `tests/wire_schema.rs` now does, in both directions:
serialized output must satisfy the schema, and a payload using every field the
schema defines must survive the round trip. It found three divergences on its
first run, all fixed below.

#### Added

- **`anda_kip::conformance`** — the thirteen profile names §89 requires an
  implementation to declare, so an engine answering `DESCRIBE CAPABILITIES` and
  a client reading it agree on the list.
- **`Capsule::canonical_payload` / `canonical_json`** — the RFC 8785 form a
  Capsule's `content_digest` is taken over (§37.7). Two engines that disagree
  about which bytes a Capsule *is* produce different digests for the same
  cognition, and every cross-boundary `VERIFY CAPSULE` fails for a reason
  neither side can see. The hash function stays the caller's: `content_digest`
  is an `algorithm:value` pair precisely so it can be negotiated.
- **`Projection`, `ChangeEnvelope`, `Capabilities`** — the read-out shapes
  §27.2, §36.1 and §67 fix and every engine was otherwise inventing.
- **`Request::critical_extensions`** — §71 makes a critical extension a
  precondition rather than a hint, so a runtime has to be able to find them all
  before deciding whether it can honour the request.

#### Changed — the Core elements use the field names the Specification gives them

Four slots were spelled the way an older draft of the wire shape spelled them,
and both engines had grown compensating machinery around it — `anda_cognitive_nexus`
kept an alias table so `?a ASSERTION {proposition: ?p}` would match a field
actually called `proposition_id`, while `FIND(?a.proposition)` read `null`
because the *view* still spelled it the old way. The Specification's own KQL
examples use the short name (§6124), so the compensations were papering over a
divergence rather than bridging one.

```text
Assertion.proposition_id   →  Assertion.proposition   (§13.2)
Assertion.evidence_refs    →  Assertion.evidence      (§13.2)
Evidence.source_refs       →  Evidence.source         (§15.3)
EvidenceRef.evidence_id    →  EvidenceRef.id          (§13.2)
```

**References are objects now, not bare id strings.** `proposition` carries
`{"id": "P-1"}` the way `asserted_by`, `subject` and `generated_by` already
did, and a citation is `{"id": "E-1", "role": "support"}`. §8 admits a local
id, a validated `canonical_id` and (as an extension) a foreign-Space reference
in the same position; a string can only ever spell the first, and a reader
cannot tell one that was resolved from one that was guessed.

Storage column names are unchanged — §6.2 leaves physical representation to the
implementation, and `proposition_id` is a B-Tree index in both engines. What
changed is the wire: what a KQL dot path reads, what a Capsule carries, what
crosses between engines. Two shared conformance cases now pin it, so an engine
that renames one of these again fails against the other rather than silently
disagreeing.

One consequence worth stating plainly: `anda_cognitive_nexus`'s view built its
`EvidenceRef` list with `filter_map(|v| from_value(v).ok())`, which would have
*silently dropped* every citation once the shape changed. It is now mapped
field by field — a malformed entry surfaces as an empty id rather than
disappearing, because an Assertion that looks like it cited less than it did is
the one direction an evidence list must never be wrong in.

#### Changed — `BELIEF SLOT` states its own status

§47.3 puts `status` at the head of a slot projection and §47.4 asks a grounded
empty slot to answer `insufficient` with an empty `accepted_values` "rather
than force the Agent to infer unknown from zero raw rows". Neither engine
reported one, so an Agent had to derive the slot's state by scanning
`candidate_projections` — which is exactly the inference §47.4 exists to
prevent, and which has nothing to read when the slot is empty. The slot now
reports `status`, `uncertainty`, `temporal` and `policy` alongside the
candidate set.

This also fixes a divergence between the two engines that predates the change:
`anda_cognitive_nexus` counted two accepted values in one slot as `contested`
and `@ldclabs/kip-do` did not. Two accepted values in a functional slot is a
contradiction the caller has to see, so both count it now.

#### Changed

- **`ExecutionTimeout` and `InternalError` are now
  `outcome_lookup_required`,** not `safe_same_request`. That class states that
  nothing durable happened, which is the one thing neither of them establishes:
  §80.2 is explicit that a client deadline is not an abort, and an internal
  failure says nothing about whether the write landed. A caller acting on the
  old classification re-issues a mutation that may already be in the log. A
  runtime that *knows* its read timed out without touching state may still
  override `retry` on the wire.
- **`PolicyIdentity.id` and `SnapshotContext.snapshot_seq` are required
  fields.** Both types were all-optional and serialized to `{}` — which the
  wire schema forbids in both places, with `minProperties: 1` and a `required`
  respectively. A projection whose policy cannot be named cannot be audited,
  and a snapshot block with no coordinate says a read was pinned somewhere
  without saying where. Construct them with `PolicyIdentity::new` /
  `SnapshotContext::at`.
- **`ElementEnvelope.kind` is required and `space_id` is omitted when
  absent.** Every durable element is exactly one of the five Core kinds (§6.1);
  a reader that cannot tell which cannot tell an Assertion's `confidence` from
  a Concept attribute of the same name. `space_id` now disappears rather than
  serializing as `null`.
- **The request envelope is held to the schema's own limits.** Length ceilings
  on `request_id`, `op_id`, `idempotency_key`, `space.id` / `space.uri`,
  `compatibility_profile` and snapshot tokens; `extensions` keys must be
  namespaced as `vendor/feature`; `requires` keys must be capability names.
  Accepting a longer or unnamespaced value accepts something a conforming peer
  is entitled to reject, and the disagreement surfaces downstream instead of
  here.
- **`UPSERT CONCEPT ... MATCH {type: ..., key: ...}`.** `MATCH` is an object
  pattern, so `type` inside it is the same schema-resolution sugar it is in a
  KQL Concept pattern (§43.1), and it carries identity weight in both halves of
  an upsert: on a resolve it is part of the address, and on a create it is the
  only place the new Concept's type can come from. `schema_ref` is fixed at
  creation, so an upsert that would create and declares no type now fails with
  `SchemaSymbolNotFound` rather than minting a Concept no later write could
  repair. Both engines previously parsed `type` here and dropped it.
- **A bare `key` that names more than one Concept is `IdentityConflict`.**
  Answering with either would be the arbitrary winner §51 forbids for names,
  reaching the same outcome through `key`.
- **A duplicate logical key is refused at commit** — `CREATE CONCEPT`, the
  create half of `UPSERT` and Capsule import alike, including two Concepts
  minted by one transaction, which no store lookup would catch.
- **`anda_kip` vendors the Specification's normative companions.** The three
  EBNF grammars (`grammar/`) and the two wire schemas (`schemas/`) sit beside
  the documents that cite them, and the reference Brain design (`brain/`) beside
  the `$self` / `$system` pair it is the three-service form of. The prose half
  of the Profile moved to `profiles/CognitiveMemoryProfile-2.0.md`, which is
  where both prompts already said it was; `anda_kip::COGNITIVE_MEMORY_PROFILE`
  is unchanged. Vendored copies drop the upstream `KIP-2.0-` filename prefix and
  the EN/CN navigation line, as `SPECIFICATION.md` already did, and every
  relative link between them resolves.
- **The pnpm workspace root moved to the repository root.** `ts/kip-do` was
  its own pnpm root while the lockfile and `node_modules` it produced landed
  beside the Cargo workspace anyway. One `pnpm-workspace.yaml` at the top now
  declares `ts/kip-do` as its only package, so `allowBuilds` and the release-age
  policy are checked in with the tree they apply to. `make test-ts` and the CI
  job are unchanged: pnpm finds the root by walking up.

#### Fixed

- **`ResultContext` can report `valid_at` again.** The wire schema defines it —
  the world valid-time a projection was evaluated for, present whenever
  `FOR TIME` was applied — and the Rust type had no field for it, so serde
  dropped it silently on the way in and could not produce it on the way out.
  `AS OF` and `FOR TIME` are independent axes (§48.3); reporting only the first
  leaves a caller unable to tell a stale answer from a deliberately historical
  one.
- **The `ast` operation channel is held to the text channel's rules.** §73 lets
  an operation carry a pre-parsed `ast` instead of `command` text, and
  `validate_command` re-applies the guards such a tree never went through. It
  covered KML and `EXPORT CAPSULE` but returned `Ok` for KQL, so a `FIND` with
  an empty projection list — which never parses from text — passed. Both
  surfaces are now checked, registries included.
- **An Assertion's `evidence` is immutable under either spelling.** §13.7 lists
  the initial Evidence citations among the immutable payload, and the citation
  list is written `evidence` in KML source but `evidence_refs` in the wire
  view. Only the second was refused. *Known divergence from
  `@ldclabs/kip-lang` 2.0.2*, which still accepts the first and leaves the
  refusal to the engine; the parity fixture is a corpus of commands the
  reference *accepts*, so nothing there catches the two lists drifting. Both
  engines here refuse it, and `ts/kip-do` records the gap in
  `KNOWN_DIVERGENCES` with the reason. The fix belongs upstream.
- **`UPSERT CONCEPT ... MATCH {id: ...}` no longer creates** in `@ldclabs/kip-do`.
  An id that did not resolve — absent, or carrying a type the `MATCH` did not
  declare — fell through to the insert half and minted a *different* Concept
  under a *different* id, reporting success. §53 gives an upsert by id no
  create half; it now fails existence-neutrally, as the Rust engine does.
- **A `MATCH` member of the wrong type is refused** rather than read as absent.
  `{type: 42}` was silently taken as "no type declared" in `@ldclabs/kip-do`.
- **The `MATCH` block selects and does not seed.** `@ldclabs/kip-do` copied
  `name` and `canonical_id` out of `MATCH` into a newly created Concept, so the
  same command meant different things depending on whether it resolved or
  created. Grounding state arrives through `SET FIELDS` only.
- **`idx_concepts_key` is rebuilt on existing databases.** `CREATE UNIQUE INDEX
  IF NOT EXISTS` matches on the name alone, so widening it would otherwise have
  been a silent no-op and a deployed Space would have gone on refusing a
  `Preference` keyed like a `Person`. Schema version 4.
- **A storage failure during an upsert by id is no longer reported as
  absence.** Only `NotFoundOrNotVisible` means "no such Concept".
- **The parser budget no longer stops guarding after an unterminated string.**
  Both lexers close a string at a raw newline; neither budget scan did, so one
  `"` followed by a newline latched the scan into string mode for the rest of
  the input and every later bracket went uncounted — `"` + newline + a thousand
  `[` sailed past a ceiling that refuses a thousand `[` on its own. These
  budgets exist so that a command one engine refuses is refused by every other,
  which made it a cross-engine divergence as much as a missing guard. Fixed in
  `anda_kip`'s scan and, for `@ldclabs/kip-do`, by `@ldclabs/kip-lang` 2.0.2.
- **Six examples in the bundled documents that a conforming runtime would have
  rejected** (upstream `kip@85a911e`). These are teaching material — the
  `$self` / `$system` pair is loaded into prompts and copied by implementers —
  so a wrong enum value propagates. Against the Cognitive Memory Profile:
  `SleepTask.status` `"in_progress"` → `"running"`, `Skill.skill_class`
  `"procedure"` → `"workflow"`, `Event.outcome_status` `"completed"` →
  `"success"`, and a handoff `SleepTask` carrying an undeclared `reason`
  instead of its required `summary`. Against Core: §54.1's `CREATE` built an
  `Experience` without the `goal` that makes it one rather than an `Event`, and
  the consolidation example cited an `Experience` Concept as an Assertion's
  `evidence`, which §20.13 reserves for `Evidence` elements.
- `py/anda_cognitive_nexus_py` follows the workspace to 0.13.

#### Upgrading

- **An existing `anda_cognitive_nexus` database may already hold duplicate
  keys.** Before this release nothing checked a logical key on the way in —
  `CREATE CONCEPT ... SET FIELDS {key: ...}` staged whatever it was given and
  there is no unique index underneath — so a Space written by the KIP 2.0
  release (0.12) can hold two Concepts of one type sharing a key. Those keys now
  answer `UPSERT` with `IdentityConflict` instead of silently resolving to
  whichever row the index returned first. That is the ambiguity surfacing rather
  than a new failure, and it is fixed by `MERGE CONCEPT` on the pair, or by
  giving one of them a different key. `FIND(?c.name, ?c.key) WHERE { ?c CONCEPT
  {} }` lists the Concepts that carry one.
- `@ldclabs/kip-do` needs no such sweep: the old unique index made the
  duplicate unwritable in the first place.
- **Commands carrying a bad Core registry value now fail at parse time.** A
  stored `stance: "maybe"` or `confidence: 5` was already being refused
  somewhere further in; what changes is when, and that both engines now agree.
  If a caller was relying on such a command reaching the engine, the answer is
  `ConstraintViolation` naming the registry rather than whatever the engine
  happened to report. Values arriving through `:parameters` are unaffected —
  they are still the Schema layer's to judge.
- **`PolicyIdentity` and `SnapshotContext` no longer implement `Default`, and
  `ElementEnvelope.kind` is no longer `Option`.** Construct them with
  `PolicyIdentity::new(id)`, `SnapshotContext::at(seq)`, and a bare
  `ElementKind`.
- **Retry policies keyed on `ExecutionTimeout` or `InternalError` should be
  re-read.** Both moved from `safe_same_request` to
  `outcome_lookup_required`: recover by looking the transaction up under its
  idempotency key rather than re-sending (§80.3, §80.4).
- **A reader of the Core wire shape needs four renames**, listed above.
  `?a.proposition` is now a reference object, so a dot path that ended at the
  id needs one more step: `?a.proposition.id`. `?a.evidence_refs` becomes
  `?a.evidence`, and each entry's `evidence_id` becomes `id`. KQL *patterns*
  are unaffected — `?a ASSERTION {proposition: ?p}` was always the spelling the
  Specification's examples use, and it kept working through the alias table
  that is now unnecessary.
- **No data migration is needed.** The change is to the wire shape and to the
  JSON inside a stored citation, both of which are rebuilt from the row on
  every read; storage column names and indexes are untouched. KIP 2.0 is
  unreleased, so no Space predates this.

---

### Initial KIP 2.0 rewrite — 2026-08-17 (development snapshot)

`anda_kip` 0.12.0, `anda_cognitive_nexus` 0.12.0,
`anda_cognitive_nexus_server` 0.12.0, `@ldclabs/kip-do` 0.13.0.

KIP 2.0 across the workspace. This is a rewrite, not an upgrade: 1.x and 2.0 are
semantically different protocols, so the old API is gone rather than deprecated.
Every downstream has been ported — `anda_cognitive_nexus`,
`anda_cognitive_nexus_server`, `anda_kip_wasm`, `py/anda_cognitive_nexus_py`
and `ts/kip-do`. Nothing in the workspace still speaks 1.x.

The minor bump on `anda_cognitive_nexus` and `anda_cognitive_nexus_server`
matters more than it looks: under cargo's 0.x rules a `0.11.1` would have been
a compatible upgrade from the 1.x engine, so anyone pinning `"0.11"` would have
been moved onto a different protocol without being asked.

The workspace now declares `rust-version = "1.88"`, which is what let-chains in
edition 2024 need. Without it an older toolchain reports a syntax error instead
of a version mismatch.

#### Why it is a rewrite

KIP 1.x kept meaning, belief, evidence, provenance, retention and governance in
one self-describing graph, where a Proposition carried `metadata.confidence`, an
`author` string and an `access_level`. KIP 2.0 separates those planes, and
everything else follows from one line:

```text
a Proposition existing  ≠  the Proposition being true
```

A Proposition is now a truth-neutral tuple. An Assertion is one actor's
commitment about it — stance, mode, confidence, Evidence, valid time. What is
*currently believed* is projected from those Assertions and never stored, which
is why correcting a claim records a new Assertion with `SUPERSEDING` instead of
rewriting the old one.

#### Added

- **Three new grammars** implementing `v2/grammar/KIP-2.0-{KQL,KML,META}.ebnf`.
  KQL gains `ASSERTION` / `EVIDENCE` / `ACTIVITY` / `STRUCTURAL` patterns,
  `BELIEF` and `BELIEF SLOT` projections, raw predicate paths with alternation
  and hop quantifiers, `AS OF SEQ|TX|TIME` and `FOR TIME` as independent axes,
  and `WITH EPISTEMIC`. KML gains `CREATE CONCEPT/EVIDENCE/ASSERTION/ACTIVITY`,
  `UPSERT CONCEPT`, `ENSURE PROPOSITION`, the `ASSERT` sugar, `UPDATE`,
  `RETRACT` / `SUPERSEDE` / `CORRECT`, `TRANSITION ACTIVITY`, `SET RETENTION`,
  `ARCHIVE` / `TOMBSTONE` / `PURGE`, non-destructive `MERGE CONCEPT`, and
  `SET`/`UNSET` for fields, attributes, facets and structural references. META
  gains the full `DESCRIBE` / `LIST` / `SEARCH` / `VERIFY` / `VALIDATE` /
  `PREVIEW` / `HISTORY` / `CHANGES` / `SNAPSHOT` / `EXPORT CAPSULE` families.
  Keywords are now ASCII case-insensitive and contextual — `by`, `mode`, `key`,
  `type` and `status` are all legal field names, as the spec's own examples
  require — while `true` / `false` / `null` and `id` stay case-sensitive.
- **Schema-independent validation at parse time**, so a command that would ask
  an engine to corrupt the epistemic record never reaches one: `UPSERT CONCEPT`
  must match `id` or `key` (a name is mutable and duplicable); an `UPDATE` may
  not rewrite immutable Assertion, Evidence or Proposition payload; structural
  mutation reaches Concept topology only; `_system`, `governance`, `space_id`
  and `space_seq` are never author-writable; `ENSURE PROPOSITION (id: ...)` is
  rejected because `(id: ...)` is match-only; `ASSERT` requires `by` and `mode`,
  neither of which has a safe default; an update expression may read only the
  element being updated; local handles must be unique and resolvable.
- **`ast`** — a closed executable AST matching `exec-ast.ts` from
  `@ldclabs/kip-lang` field for field under serde's externally-tagged encoding,
  so the Rust and TypeScript implementations can be differentially tested.
- **`error`** — the 79-code Core Error Registry (§87) with categories and retry
  classes. `outcome_lookup_required` is the one to wire into client recovery: a
  lost response is not proof a write failed, and re-issuing it is how duplicate
  cognition gets created.
- **`request`** — the 2.0 envelope (§71–§85): `operations[]` with per-operation
  parameters and idempotency keys, `execution.mode` of
  `independent`/`sequence`/`atomic`, ingestion contexts that mint Evidence from
  the transport rather than from model-generated command text, snapshot
  binding, preconditions, receipts, and the `partial` top-level status that
  keeps a half-committed `sequence` from being reported as a total failure.
- **`types`** — the Core data model (§6–§19) with no universal metadata bag.
- **`capsule`** — portable Cognitive Capsules (§37–§41), import modes, identity
  resolution order, and the `redacted` vs `unavailable` distinction.
- **`executor::execute_request`** — runs `independent` and `sequence`, and
  refuses `atomic` rather than emulating it.
- **A differential test against `@ldclabs/kip-lang`** —
  `tests/fixtures/kip_lang_ast.json` holds 76 command → AST pairs produced by
  the reference TypeScript implementation, covering every KQL pattern family,
  every KML mutation family and every META statement family. `anda_kip` decodes
  all of them to byte-identical trees, in both directions. Plus
  `tests/syntax_docs.rs`, which parses every executable example in the bundled
  `KIPSyntax.md`.

#### Changed

- **`Response` is a struct, not an enum**: `{status, results[], receipt,
  warnings, ...}` per §81, with `succeeded` / `failed` / `partial` /
  `outcome_unknown` at the top level.
- **`execute_readonly` rejects writes by parsed semantics**, and now reports
  `ReadonlyViolation` instead of borrowing the syntax-error code.
- **A declared operation `language` can no longer relabel a write as a read** —
  a mismatch is `LanguageMismatch` (§73.1, §88.3).
- **Bundled prompts and tool schemas rewritten for 2.0**: `SPECIFICATION.md` and
  `KIPSyntax.md` are copies of the v2 documents; `SelfInstructions.md`,
  `SystemInstructions.md`, `FunctionDefinition.json` and
  `FunctionDefinitionReadonly.json` are new, and `KIP_SYNTAX` is exported
  alongside the existing statics.

#### Removed

- **The genesis capsules** (`capsules/*.kip`, `GENESIS_KIP`, `PERSON_KIP`, the
  `*_PROP_KIP` predicate sources, `META_CONCEPT_TYPE` and friends). KIP 2.0
  Schema is immutable Package state; a schema graph node is not authoritative
  Schema (§103.9), and these files are 1.x `UPSERT` scripts the 2.0 parser
  cannot read. `capsule.rs` now models Cognitive Capsules instead.
- **`ConceptNode` / `PropositionLink` / `Entity` / `UpsertResult` and the
  `metadata.*` constants**, superseded by the five Core element kinds.
- **The numeric `KIP_xxxx` error codes**, superseded by the named registry.

#### Downstream ports

- **`anda_cognitive_nexus` was rewritten, not migrated.** The 1.x engine that
  lived here is deleted; 2.0 is a different data model, and a renamed 1.x engine
  would have been a worse lie than an absent one. The new engine implements
  `Executor` over `anda_db` collections and runs KML transactions, KQL reads,
  the Epistemic Projection, the META families, Cognitive Capsule
  export/verification/import, the historical read path, and the full Governance
  control plane. What it still does **not** do — trust and evidence-quality
  evaluation, semantic and historical `SEARCH`, Capsule signatures, the Capsule
  `restore` mode, Space-level retention defaults, atomic multi-operation
  batches, grouped aggregation, `STRUCTURAL` over Core reference fields,
  idempotent replay, and the permissions no gate yet asks for — is reported by
  `DESCRIBE CAPABILITIES` as structured data with a reason, and refused rather
  than answered wrongly. The crate now ships
  the baseline cognitive-memory profile as `profiles/cognitive-memory-2.0.0.json`
  (`profiles::COGNITIVE_MEMORY`), vendored verbatim from the spec repository,
  and `CognitiveNexus::ensure_schema` activates a Schema Lock only when it
  differs from the one already in force.
- **Both time axes now answer.** `AS OF SEQ | TX | TIME` reads the Space at a
  past coordinate, and `SNAPSHOT` issues a token a later request binds to
  through `read.snapshot_token`. This needed state the engine did not keep: a
  row is updated in place, so version 3 overwrites version 2 and version 2 is
  gone. Every commit now appends the complete row it wrote to a version log —
  in the same commit as the row, because a history written afterwards can be
  missing exactly the write a crash interrupted, and a history with a hole
  answers wrongly instead of refusing. A historical pattern cannot use the
  indexes (they describe the present), so it reconstructs its candidates from
  that log and re-checks every constraint against the element as it stood;
  the cost is charged to the same query budget. `AS OF` resolves symbols
  through the Schema Environment that was in force *then* (§144), the
  projection sees only the Assertions of its coordinate, and a request bound to
  one coordinate whose command names another is refused rather than silently
  preferring one. `SEARCH ... AS OF SEQ` stays unsupported: the index reflects
  the present, and reporting today's matches as if they were then's is the one
  answer worse than none.
- **Hop-quantified paths traverse.** `(?a, "leads_to"{1,3}, ?b)` walks the raw
  Proposition graph, from whichever end is pinned — including by an earlier
  pattern in the same block, which is what made `Context::bound` real rather
  than a field nothing wrote. Binding a variable to a multi-hop path is
  refused: the walk is not a Proposition, and naming one of the tuples it
  crossed would name a claim the query never asked about. A path reports
  reachability, never belief (§45).
- **Capsule import performs the semantic merge.** Identity resolves in the
  spec's order (§38.2) — a prior import of the same artifact, a trusted
  `canonical_id`, then a Proposition's own tuple — and the mapping lives on the
  elements as their `client_key`, so a re-import after a restart resolves to
  what the first import created rather than duplicating it. Every reference is
  rewritten onto destination ids; a Capsule citing something it does not carry
  is refused whole. The source's Space-local `key` stays at the source (§5.3),
  the epistemic payload arrives unchanged, and what *this* runtime observed —
  the import — is stamped into engine origin (§27). Import is a host API
  (`CognitiveNexus::import_capsule`), not a command: KML has no import clause
  and META is read-only, so no prompt decides that a Space accepts another
  Brain's cognition. Two bugs surfaced on the way: an `EvidenceRef` spells its
  target `evidence_id`, so citations were being written through unrewritten,
  and the derived `evidence_ids` index column came out empty for the same
  reason.
- **The mutation path selects what it acts on.** `UPDATE` and `MERGE CONCEPT`
  are implemented, and `WHERE` selection blocks with `LIMIT` now work on
  `UPDATE`, `RETRACT ASSERTION`, `SET RETENTION`, `ARCHIVE` and `TOMBSTONE`.
  Three decisions a second engine has to match, all pinned by
  `fixtures/kip-conformance-2.0/mutation-selection.json`: a selection block
  reads the state the **transaction started from**, so a sweep cannot act on
  what the same `MUTATE` just created (clause order carries no mutation
  semantics, §24); `LIMIT` cuts in **ascending element id**, which §52.7 permits
  a runtime to document and which makes a bounded sweep repeatable; and a block
  that matches nothing is a `no_effect`, not an error — `UPDATE` never creates.
  `UPDATE`'s reach is enforced against the element the engine loaded, not
  against what the command looked like, because `UPDATE :A-7` names an id and
  only the engine knows what wears it: an Assertion answers
  `EpistemicRevisionRequired`, Evidence `EvidenceCorrectionRequired`, an
  Activity `InvalidLifecycleTransition`, each naming the ritual that *is* legal.
  `MERGE CONCEPT` is non-destructive (§11.1) — the source keeps its state and
  gains `merged_into`, cycles and re-pointing are refused — and a new write
  canonicalizes a merged reference to the survivor (§11.3), without rewriting
  the history that referred to it (§11.2). `PURGE` remains refused: erasure is a
  Governance decision this engine cannot make.
- **Two defects surfaced by that work**: `UPSERT CONCEPT` parsed
  `UNSET FACET` / `SET STRUCTURAL` / `UNSET STRUCTURAL` and silently dropped
  them (both clause families now run through one applier), and a structural
  reference written from a `:parameter` was stored as a bare id string rather
  than `{"id": …}`, so the edge existed but no `STRUCTURAL (…)` pattern could
  follow it. A Facet's local name now also resolves in a dot path —
  `?m.facets["MnemonicState"].salience` — on both the read and the write side,
  instead of quietly reading `null` outside its canonical `kip://…` spelling.
- **`anda_cognitive_nexus_server` speaks the 2.0 envelope.** `execute_kip`'s
  `params` is now the KIP 2.0 request envelope rather than a bare command:
  `{"kip": "2.0", "operations": [{"command": "..."}]}`. Execution goes through
  `execute_request`, so `independent` and `sequence` batches run and `atomic` is
  refused with `UnsupportedCapability` instead of being downgraded. HTTP status
  mapping follows the named registry (§87) — including `207` for a `partial`
  batch, whose earlier commits are durable, and `501` for a capability this
  runtime declares it lacks. The `$self` genesis KML and `SELF_PRINCIPAL_ID` are
  **removed**: a `Person` is not a Principal (§88.1), and Principals are
  Governance control-plane state written through host APIs, never minted by
  cognitive content. In their place, the server
  installs and activates the bundled cognitive-memory profile in the default
  Space, extensible with `SCHEMA_PACKAGE` / `--schema-package`. The `kip_logs`
  audit document records `languages` (classified from the parsed commands, never
  from the advisory `operation.language`) and the response's status, `tx_id` and
  errors; the size cap now also bounds `ingest` payloads and client-supplied
  correlation metadata. A mutation that overruns its *response* deadline now
  answers `outcome_unknown` instead of `ExecutionTimeout`: the execution is
  deliberately not cancelled, so it may still commit, and `ExecutionTimeout`'s
  registered retry class (`safe_same_request`) would have invited the client to
  write the same cognition twice.
- **`anda_kip_wasm` reports the 2.0 error shape.** `error_catalog()` enumerates
  `KipErrorCode::ALL` with each code's category, retry class and hint, so a code
  added to `anda_kip` cannot be missed by the generated TypeScript table, and
  parse failures carry the full `ErrorObject` — `retry` included, because
  flattening `outcome_lookup_required` into "it failed" is how a lost write
  becomes a duplicated one. `ts/kip-do` consumes this: its
  `scripts/codegen-errors.mjs` now loads the vendored WASM and calls
  `error_catalog()` rather than parsing `error.rs` as text, so a code added to
  `anda_kip` reaches the TypeScript table without anyone remembering to add it.
- **`py/anda_cognitive_nexus_py` builds a 2.0 envelope.** `execute_kip` wraps
  the command in a single-operation request, binds parameters as request-level
  bindings, and returns `(CommandType, Response)` instead of a `Result` whose
  `Err` never happened — a KIP failure is an answer with a code, a hint and a
  retry class, and flattening it into a Python string throws away everything
  the caller needs to recover. `create_kip_db` activates the bundled
  cognitive-memory profile, so `$ConceptType` bootstrapping is gone: a type is
  a Schema Package symbol now, not something a write can invent.
- **`ts/kip-do` was rewritten too, and is a sibling engine rather than a
  binding.** The 1.x executor is deleted for the same reason the Rust one was.
  Storage is SQLite inside a Durable Object instead of `anda_db`, and the
  grammar is `@ldclabs/kip-lang` — a native TypeScript parser, not a port —
  which means nothing structural forces the two engines to agree on what a
  command means. `test/parser-oracle.test.ts` is what does: it loads `anda_kip`
  compiled to WebAssembly and compares both directions over a generated corpus,
  because a divergence here is the most expensive bug this project can have —
  the same command succeeding on one deployment and failing on the other, or
  worse, meaning two different things. That oracle found four real defects in
  `kip-lang`, the worst being an out-of-range integer *rounded* rather than
  rejected, which would have executed a command carrying a different number
  than the one written. All are fixed upstream in 2.0.1.
  The engine now runs Schema Packages, transactions and the KML clauses, KQL,
  the Epistemic Projection, META, Capsule export and verification, the
  Governance control plane at the same per-element granularity as the reference
  engine, and the historical read path. It runs the same 62 shared conformance
  cases from `fixtures/kip-conformance-2.0/`, inlined by a codegen step rather
  than transcribed. Its gaps are named in `DESCRIBE CAPABILITIES` with reasons,
  and the ones it shares with the reference engine say so.
- **Both engines' capability documents were corrected.** Three gaps were real
  but undeclared on the Rust side (`grouped_aggregation`,
  `structural_core_fields`, `ungated_permissions`), and one was declared
  backwards on both: `transactions.idempotency` reported `true` while neither
  engine replays. A key is recorded and findable through
  `DESCRIBE TRANSACTION BY IDEMPOTENCY KEY`, but the write path never looks it
  up, so a resend re-executes. Both now report `recorded_not_replayed` and
  carry an `idempotent_replay` gap, and both have a test pinning what a resend
  actually does — the reference engine commits a duplicate, `ts/kip-do` trips a
  unique index and fails. That asymmetry is named too. Reporting `true` here is
  worse than reporting nothing: it is the field a retry policy reads before
  deciding a resend is free.
- **`ORDER BY` over an aggregate is refused instead of silently mis-answered.**
  `rs/anda_cognitive_nexus` was dropping the aggregation and sorting by the
  bare variable, which returns a plausible-looking answer to a question nobody
  asked — the one failure mode this project refuses everywhere else.
  `ts/kip-do` already refused it; now both do, and both declare it.
- **A KIP 1.x database now migrates itself on the first 2.0 start.** Before
  this, pointing 0.12.0 at a 1.x directory failed — but only by accident.
  `Schema::needs_upgrade` compares version numbers, both layouts derive to 0, so
  the 2.0 schema was silently ignored and the collection kept the 1.x one; the
  engine then failed building an index on a field the old schema never had.
  Safe, and unreadable as a diagnosis.
  `CognitiveNexus::connect` now detects the 1.x layout from the schema the
  collection actually carries and migrates in three phases with a durable
  staging area between them, so a crash resumes instead of losing: extract the
  1.x rows verbatim into `kip_legacy_v1`, drop the two colliding collections,
  then load them through the ordinary engine — real KML, real validation, real
  Governance, because a migration that wrote rows directly would be the one
  writer allowed to produce elements the engine would have refused. The 1.x
  rows are kept afterwards.
  The shape change is the substance. A 1.x Proposition row is a
  multi-predicate edge; a 2.0 Proposition is one tuple, so one row fans out
  into one Proposition per predicate, each with its own Assertion, because each
  carried its own `confidence`. 1.x types and predicates were free strings with
  no package to resolve against, so the migration reads the vocabulary off the
  data and publishes `kip://legacy/nexus@1.0.0` (§8) — generated types are
  open-attribute and generated predicates are never functional, since a
  constraint invented here would be one the old data was never checked against
  and its first act would be to reject the deployment's own history.
  What it refuses to invent is the point (§2). Every migrated Assertion carries
  `mode: "imported"`, the registered mode for *carried in from another system*.
  `asserted_by` is a generated actor Concept standing for the engine, not a
  fabricated speaker. Legacy `confidence` is carried onto the Assertion and
  also preserved verbatim, because 1.x deployments used that field for truth,
  staleness and importance and only the operator knows which (§13, §14). And
  `access_level` stays a legacy attribute rather than becoming a
  classification: 1.x's annotated where 2.0's enforces, and promoting one to
  the other silently would either over- or under-protect every migrated
  element (§21).
  `migrate::plan` is the dry run: it works out what the migration would do —
  element counts after the fan-out, the vocabulary that would be published,
  and what would block it — and writes nothing, not even the staging area,
  because a dry run that staged would leave the database different for having
  been asked. It reports the ambiguous legacy fields as an inventory rather
  than as advice: §13 and §21 are unactionable in the abstract and become
  actionable when an operator can see that *this* deployment has 2 tuples
  carrying confidence between 0.25 and 0.90 and one `access_level` value.
  A legacy `author` that names exactly one migrated Concept now becomes that
  Concept's Assertion rather than the migration actor's — that is a speaker
  the old system really did record, and dropping it would lose attribution the
  data actually had. A name shared by two Concepts identifies neither, so it
  is left alone rather than resolved by picking one (§12).
  One consequence worth knowing: `ensure_schema` now retains the generated
  package unless a caller deactivates it by name. A host activates its own
  baseline lock on every start, that lock cannot name a package this engine
  generated, and without the retention the next ordinary restart would orphan
  every migrated element's `schema_ref` — the elements still there, nothing
  able to read them.
- **`ts/kip-do` wrote Capsules the reference engine could not open.** Found by
  putting the shared fixtures through the request envelope, which is where the
  artifact actually shows. Two breaks, both fatal to the one thing a Capsule is
  for: the frame said `format: "KIP-Capsule"` / `format_version: "2.0-draft"`
  where §37.6 and `anda_kip::Capsule` say `KIP-Cognitive-Capsule` / `2.0` — and
  `validate_frame` refuses any other `format` outright — and each schema
  dependency was a single `package_ref`, where `anda_kip::SchemaDependency`
  requires `package` and `version` as separate non-optional fields, so the
  whole payload failed to decode. Both are now the canonical shape, pinned by a
  test that says why. The remaining differences between the two engines'
  Capsule payloads are additive (`installed_here`, `digest_profile`, empty
  record arrays, `nexus_id`) and do not stop a decode, but they still have to
  converge before a Capsule fixture can compare the artifacts byte for byte.
- **The shared conformance suite grew a Transactions fixture**, and `ts/kip-do`
  now runs the whole suite **through the request envelope** rather than by
  calling `nexus.find` and `nexus.mutate`. The old harness proved the two
  engines agreed about everything except the layer a client actually talks to.
  71 cases across 8 fixtures, both engines.
- **CI runs the TypeScript engine.** It previously ran neither its tests, its
  conformance suite, nor the parser oracle, so the cross-engine agreement the
  oracle exists to prove was checked only by whoever last remembered to run it.
  The new job also regenerates the four generated files and fails on drift —
  which is how the oracle corpus had quietly lost ten commands.

## [KIP v1.0-RC11] — 2026-08-14

`anda_kip` 0.11.1 · `anda_cognitive_nexus` 0.11.1 · `@ldclabs/kip-do` 0.12.2.

Titled by protocol revision rather than by a workspace version: `0.11.1` was
already used on 2026-07-31 for `anda_db` / `anda_db_btree` / `anda_db_server`,
and the two KIP crates are only now catching up to that number. No other crate
changes, and the inter-crate requirements (`anda_kip = "0.11"`) are unaffected.

### Added

- **KIP v1.0-RC11 — the Experience Learning cognitive profile** — RC11 adds no
  KQL/KML syntax; it extends the recommended cognitive memory profile and the
  metadata catalog, and both engines pick that up through their bundled
  capsules. `anda_kip` now bundles three new concept types — `Experience` (a
  goal-directed state/action/observation trajectory), `ExperienceStep` (one
  ordered unit of it) and `Skill` (procedural memory compiled from
  Experiences) — plus eight standalone predicate capsules. Four of those are
  not new predicates but a **relocation**: `involves`, `mentions`,
  `consolidated_to` and `derived_from` used to be declared inside
  `Event.kip` and now ship as their own capsules, widened so `Event` **and**
  `Experience` are legal subjects (`derived_from` gains `Experience` as a
  legal object). The other four are Experience-specific: `has_step`,
  `caused_by` (effect → cause, and only with evidence beyond temporal
  adjacency), `derived_insight` and `compiled_to`. New `anda_kip` constants:
  `EXPERIENCE_TYPE` / `EXPERIENCE_STEP_TYPE` / `SKILL_TYPE`, the eight
  `*_TYPE` predicate names, and the matching `EXPERIENCE_KIP` /
  `EXPERIENCE_STEP_KIP` / `SKILL_KIP` / `*_PROP_KIP` capsule sources.
- **`memory_strength` as an orthogonal memory axis** — Appendix 1 of the spec
  now separates mnemonic accessibility (`memory_strength`, raised by
  reinforcement and lowered by disuse) from epistemic support (`confidence`,
  which changes on evidence, contradiction or retraction — never on the mere
  passage of time). The canonical sleep-cycle decay sweep in §4.3 was
  retargeted accordingly. This is a guidance change: no engine field is
  reserved or enforced, and both metadata keys remain ordinary user metadata.

### Changed

- **Bundled-capsule anchors carry their meta-type** — The self-healing
  existence check that runs beside each capsule's content hash used to look
  the anchor up as a `$ConceptType` unconditionally, which cannot express a
  capsule that owns a predicate. `anda_cognitive_nexus`'s `BUNDLED_CAPSULES`
  entries and `kip-do`'s generated `Capsule` records now carry the anchor's
  meta-type (`$ConceptType` or `$PropositionType`) beside its name, so
  `kip-do`'s `Capsule.anchor` becomes `anchorType` + `anchorName`. Both are
  internal — neither `BUNDLED_CAPSULES` nor `Capsule` is re-exported from
  `@ldclabs/kip-do`'s entry point — so no published API changes.
- **Existing databases upgrade on the next connect** — `Event.kip`,
  `Genesis.kip`, `Insight.kip`, `Preference.kip` and `SleepTask.kip` all
  changed content, and the ten new capsules have no recorded hash, so
  `CognitiveNexus::connect` (and the Durable Object's bootstrap-version
  check) re-applies exactly the affected capsules. Capsules are idempotent
  `UPSERT` scripts, so no user data is touched. `Preference` gains a
  `source_memory` attribute (`source_event` is kept and documented as legacy),
  and `SleepTask.requested_action` gains `compile_to_skill`.

### Documentation

- `docs/anda_kip.md` and `docs/anda_cognitive_nexus.md` synced to KIP
  v1.0-RC11, including the expanded capsule constant table and the capsule
  dependency order (concept types before the predicates that reference them);
  `SPECIFICATION.md`, `KIPSyntax.md`, `SystemInstructions.md` and
  `SelfInstructions.md` mirrored from the RC11 upstream.

### Known gap

- `kip-do`'s `DESCRIBE PRIMER` still reports `spec_revision: "v1.0-RC10"`. The
  value comes from `KIP_SPEC_REVISION` in the upstream `@ldclabs/kip-lang`
  package (0.4.0), which has not been republished for RC11; it will correct
  itself when that dependency is bumped.

## [0.11.1] — 2026-07-31

### Fixed

- **Which end of a page you get is now the method's contract, not the
  filter's shape** — A bounded filter query used to keep whichever end its
  scan happened to reach: a bare `_id Lt cursor` walks backwards and returned
  the **newest** ids, while the same predicate inside `And([user Eq u, _id Lt
  cursor])` evaluates unbounded and returned the **oldest**. Newest-first
  cursor pagination therefore broke the moment a second condition was added —
  the first page came back as the oldest rows and the next cursor pointed
  below them, ending the walk after one page. `Collection::query_ids` (and
  the filter-only path of `search_ids` / `search` / `search_as`) now returns
  the **smallest** matching ids for every filter shape, and the new
  `Collection::query_last_ids` returns the **largest** — exposed over HTTP as
  `doc.query_last_ids`. Scans walk in the requested direction, so both ends
  still stop as soon as the page is full (`BTreeIndex::range_query_rev_with`
  is the new reverse-walking primitive). Callers who relied on a bare
  `Lt`/`Le` filter returning the newest page must switch to `query_last_ids`.

## [0.11.0] — 2026-07-31

Workspace-wide audit pass. Shipped as a minor bump rather than a patch: it
removes cargo features, changes public Rust signatures, and tightens request
validation in ways an existing caller can observe. It also repairs the semver
mistake made by 0.10.1 (see the note in that section).

Every crate in `rs/` moves to 0.11.0 together, and the Python binding
(`py/anda_cognitive_nexus_py`) to 0.5.0.

### Breaking — public Rust API

- **`anda_kip::ErrorObject` is `#[non_exhaustive]`** — Struct-literal
  construction is no longer possible from outside the crate; build errors with
  `ErrorObject::new(code, message)` plus the `with_name` / `with_hint` /
  `with_data` setters, or convert from `KipError` (which fills in the matching
  `name` and `hint`). This closes the hole that made 0.10.1's added `name`
  field a source-breaking change on a patch release, and lets future fields be
  added without another break. The JSON wire shape is unchanged.
- **`anda_kip::CommandItem::WithParams` is a tuple variant** — Its inline
  struct body moved into the new public `ParameterizedCommand`
  (`CommandItem::WithParams(ParameterizedCommand { command, parameters })`).
  Rust pattern matches must be updated; the JSON wire shape is unchanged.
  The move exists so `#[serde(deny_unknown_fields)]` can apply to the item:
  `#[serde(untagged)]` struct variants ignore unknown fields, so a misspelled
  `"params"` key used to deserialize into a valid-looking item with an *empty*
  parameter map, and batch execution then silently substituted the shared
  parameters instead.
- **`anda_db_schema::as_wildcard_map` is public and returns the key too** —
  Signature is now `Option<(&FieldKey, &FieldType)>` (previously a private
  `Option<&FieldType>`). Index key-type resolution has to agree with schema
  validation about which maps are wildcards, and a one-entry approximation
  outside the crate did not.
- **`anda_db` drops the `tantivy` and `tantivy-jieba` cargo features** — Both
  gated nothing: they toggled a second, unused copy of the dependency, while
  `anda_db` depended on `anda_db_tfs` with `features = ["full"]`
  unconditionally, so `cargo check -p anda_db --no-default-features` always
  compiled `tantivy`, `tantivy-jieba` and `jieba-rs`. Tantivy + Jieba
  tokenization is a hard requirement of the crate (`index::bm25` re-exports
  `default_tokenizer` / `jieba_tokenizer` unconditionally and every
  `Collection` installs `default_tokenizer()` on open), so the honest
  representation is no feature at all. `full` remains and now means exactly
  `object_store/fs`. Manifests naming the removed features fail with
  "does not contain this feature" instead of silently doing nothing; drop them.
- **`EncryptedStoreBuilder::with_conditional_put()` is `#[deprecated]`** — It
  has been a no-op since the 0.10.0 immutable-generation refactor
  (`PutMode::Update` / `if_match` / `if_none_match` are always evaluated
  against the logical ETag on every backend). Remove the call; the method
  still compiles and is scheduled for removal.
- **`anda_db_server::ServerInfo::primary_db` is `Option<String>`** — It is
  `None` when `info` is answered for a per-database key, which must not learn
  the instance's layout; an admin still gets `Some(name)`, so the JSON/CBOR
  shape an existing (necessarily admin) client sees is unchanged.
  `AppState::register_db` also takes a fourth argument, the optional API key
  to bind to a newly created database.

### Breaking — request validation and response shape

- **`anda_kip::Request` and `ParameterizedCommand` reject unknown fields** —
  Both carry `#[serde(deny_unknown_fields)]`; JSON bodies that previously had
  extra keys silently ignored now fail to deserialize. This is deliberate:
  `readonly` and `dry_run` default to the *unsafe* value, so a typo
  (`"read_only"`, `"dryRun"`) silently downgraded a validate-only request into
  a committed write.
- **Batch command count is capped** — More than
  `anda_kip::MAX_KIP_BATCH_COMMANDS` (256) commands in one `Request` is
  rejected with `KIP_4002` before any command runs; the count is
  attacker-controlled and drives the result vector's pre-allocation.
- **Parameter substitution output is bounded** — Substitution stops once the
  expanded command exceeds `MAX_KIP_INPUT_LEN`; the oversized string was
  rejected by the parser budget anyway, but a small body could expand without
  limit first (`occurrences × value_len`).
- **`doc.get` JSON responses no longer carry `"field": null` keys** —
  `Document`'s named-map serialization (`Document::try_into`, the
  `doc.get` HTTP payload) omits fields that are absent from the document
  instead of emitting an explicit `null`. `#[serde(default)]` only fills in
  *missing* keys, so the old shape made `Document::try_from` → `try_into` a
  one-way trip for any type that skips a field on serialization. A field that
  *is* present holding `Fv::Null` still serializes as `null`.
- **KML writes to protected schema nodes are rejected everywhere** — `UPSERT`
  concept blocks and `DELETE PROPOSITIONS` now enforce `KIP_3004` on the
  engine-owned schema identities, matching the guards `UPDATE` and
  `DELETE ATTRIBUTES` already had. Previously an `UPSERT` could graft
  attributes or metadata onto the meta-type nodes or the `CoreSchema` domain,
  and `DELETE PROPOSITIONS` could sever e.g.
  `$ConceptType belongs_to_domain CoreSchema` (which `DESCRIBE PRIMER` builds
  its domain map from). Bootstrap keeps working through a private privileged
  path, so the bundled capsules still re-apply on crate upgrade — the
  identical statement submitted by a caller is rejected.
- **KIP JSON literals are case-sensitive** — `TRUE` / `FaLsE` / `NULL` are no
  longer accepted as spellings of `true` / `false` / `null`; the protocol is
  case-sensitive (§2.8.2).
- **KIP keywords require a trailing word boundary** — Multi-word keywords no
  longer glue to the next token: `DESCRIBE CONCEPT TYPESLIMIT 5` used to parse
  as `DESCRIBE CONCEPT TYPES LIMIT 5`. `INTO?b` and `WITH TYPE"Drug"` are
  likewise two tokens again.
- **Out-of-range integer literals are rejected** — `serde_json` (without
  `arbitrary_precision`) degrades an integer literal that does not fit into
  `f64`, storing a *different* number (`18446744073709551617` became
  `1.8446744073709552e19`) so `EXPORT` capsules stopped round-tripping. The
  exact value is recovered when it fits and rejected otherwise, matching how
  overflowing float literals were already handled. `-0` now yields the integer
  `0` rather than the float `-0.0`.
- **`\uXXXX` escapes require exactly four hex digits** —
  `u16::from_str_radix` accepts a leading sign, so `\u+041` used to decode to
  `A`.
- **`AndaDBSchema` requires a serialized `_id: u64` field** — The schema
  builder injects `_id` as a *required* entry and `Document::try_from` reads it
  back out of the serialized value, so a struct without `_id` (or with it
  hidden by `#[serde(skip)]` / `#[serde(skip_serializing)]`) could be derived
  but never stored — it failed at runtime with `field "_id" is required`. It is
  now a compile error with that explanation.
- **`Collection::create_hnsw_index_nx` reports configuration conflicts** —
  When the field already carries an HNSW index whose *persisted* configuration
  differs from the request, it returns an error instead of silently keeping the
  old one; a discarded `dimension` change used to surface much later as a
  `DimensionMismatch` on every insert. Remove and recreate the index to change
  its configuration. `create_btree_index_nx` / `create_bm25_index_nx` are
  unaffected — their field list is their whole configuration.
- **`Collection::query_ids` clamps `limit`** — `limit` is clamped to
  `Collection::MAX_SEARCH_LIMIT` and `None` means "as many as that bound
  allows" rather than "every match"; the call is reachable over HTTP as
  `doc.query_ids` and an unbounded filter materialized one `u64` per matching
  document. `Some(0)` returns an empty result, matching `search_ids`.
- **`anda_db_server` requires an explicit request `Content-Type`** — An absent
  or unrecognized type is answered with `415 unsupported_media_type` instead
  of being parsed as CBOR. Accepting `text/plain` made every RPC endpoint
  reachable as a browser "simple request", i.e. a CSRF surface in the
  supported loopback / `--insecure-no-api-key` modes. Send
  `application/cbor` or `application/json`; response negotiation is unchanged.
- **`anda_db_server` caps `doc.query_ids` and `doc.get_many`** —
  `doc.query_ids` returns at most 1 000 IDs and an omitted `limit` now means
  that bound rather than "every match" (`limit: 0` still returns nothing); a
  `limit` above it is a `400` rather than a silent clamp. `doc.get_many`
  accepts at most 1 000 IDs, each of which costs one object-store fetch. IDs
  are also fetched with the same bounded concurrency `doc.search` uses instead
  of one serial round trip each.
- **`anda_db_server` bounds the database registry** — At most
  `--max-databases` (default 64) non-primary databases may be registered;
  `db.create` / `db.open` / `db.connect` past the limit return `409
  limit_exceeded`. Every registered database costs a permanent background
  flush task. Reopening at startup is never blocked by the bound, so lowering
  it cannot break a restart.
- **`anda_cognitive_nexus_server` no longer returns HTTP 200 for a failed KIP
  execution** — The JSON body is unchanged, but the status now reflects the
  KIP error class: `400` for syntax/schema/reference errors and
  `ResourceExhausted`, `404` for `NotFound`, `409` for `DuplicateExists` /
  `VersionConflict`, `403` for `ImmutableTarget`, `408` for
  `ExecutionTimeout`, `500` for internal or unrecognized codes. A failed KML
  mutation used to be indistinguishable from success to load balancers, retry
  policies, uptime probes, and 5xx alerting.
- **`anda_cognitive_nexus_server` authenticates before parsing the body** —
  `/kip` runs its API-key check as a route layer, so an unauthenticated caller
  always receives `401` instead of a `400`/`413` that revealed how its body
  was processed.
- **`anda_cognitive_nexus_server` bounds the KIP audit log by default** —
  `LOG_RETENTION_DAYS` now defaults to `30`; unbounded retention (`0`) must be
  chosen explicitly. The stored request is capped by the new
  `MAX_LOGGED_REQUEST_BYTES` (default 8 KiB) and truncated above it into a
  still-parseable stand-in; raise it to `MAX_BODY_SIZE` to keep full bodies.
  Previously each request appended its whole body (up to 2 MiB) forever.
- **`anda_db_shard_proxy` rejects unroutable requests** — A request whose path
  carries no valid database name is answered with `404` instead of being
  forwarded to `--default-backend-addr`. With the default `--path-prefix /`,
  `POST /` is the backend's root scope (`db.list`, `db.create`, `db.open`,
  `db.close`), so any tenant able to reach the proxy could enumerate, create,
  or close databases on the shared shard; malformed and percent-encoded names
  were silently funnelled there too. The default backend still serves
  requests that name a database.
- **`anda_db_shard_proxy` drops the `read_only` flag** — It is gone from
  `ShardBackend`, `ResolvedRoute`, the `PUT /_admin/shard_backends` body, the
  NOTIFY payload, and the `shard_backends` DDL. Nothing enforced it: the RPC
  protocol is POST-based with the method inside the body, so the proxy cannot
  classify a request without buffering and parsing every body. Read-only
  enforcement belongs to the backend (`db.set_read_only`). Existing rows keep
  their column, which is simply no longer read.
- **`anda_db_shard_proxy` rejects out-of-range shard ids** — `shard_id` is
  stored in a signed `INT`, so an id above `i32::MAX` was silently written
  negative and became invisible to external tooling; it is now a `400`. A
  negative id read back is logged and ignored instead of wrapping into a huge
  `u32` that routes to a shard no operator configured, and newly created
  tables carry `CHECK (shard_id >= 0)`.

### Breaking — object store format and observable behavior

Metadata now carries an optional commit timestamp. Data written by 0.10.0 and
early 0.11 builds stays readable; new encrypted metadata authenticates the
timestamp, so older binaries cannot verify objects written after this upgrade.
Do not roll back after writing with 0.11.0.

- **`MetaStore`'s logical ETag is a per-commit CAS token, not a content
  hash** — It is now `base64url(SHA3-256(generation ‖ payload))`, seeded with
  the freshly minted per-commit generation, mirroring what `EncryptedStore`
  already did with its per-put nonce. A bare content hash made
  `PutMode::Update(UpdateVersion { e_tag })` a content-*equality* check rather
  than a version CAS: after an A → B → A rewrite a writer holding the token
  for the first A still passed the precondition and silently clobbered both
  intervening commits — a classic ABA lost update.
  **Migration:** every ETag changes on upgrade, and **two puts of identical
  bytes now produce different tokens**. Any consumer that persisted ETags
  across the upgrade must re-read them; a persisted token will no longer match
  and its next conditional update will fail with `Precondition` (safely — it
  errors rather than clobbering). Do not use the ETag as a content digest or
  deduplication key.
- **`copy` / `rename` mint a new logical ETag for the target** — Previously
  the source's token was propagated, so two distinct keys shared one CAS token
  and the target could be handed a token it had already retired; either let a
  stale `PutMode::Update` precondition pass. The target's token is now derived
  from its own fresh generation, exactly as a put's is.
- **`get` / `head` report the committed size** — The authenticated size from
  the metadata commit point, not the backing generation object's length.
- **`list` / `get` / `head` report one `last_modified`** — All three now
  read the explicit commit timestamp from the metadata pointer. Previously
  listings used the `meta/<loc>` object's mtime while `get` / `head` used the
  payload object's — two different clocks for one logical object, so a listing
  and a subsequent read could disagree about when the same object was written.
  Deriving the timestamp from generation creation was also incorrect for long
  puts and multipart uploads, whose generation exists before commit.
  Pre-0.10 documents carry no generation or commit timestamp and still report
  the backend's timestamp; metadata written by early 0.11 builds falls back to
  its generation timestamp.
- **Date preconditions are evaluated in-wrapper and stripped** —
  `if_modified_since` / `if_unmodified_since` are answered against the same
  commit-point `last_modified` the call reports, and removed before the
  request reaches the backend, which would otherwise evaluate them against the
  payload object's own mtime. RFC 9110 §13.2.2 precedence is honoured: an
  `if_match` suppresses `if_unmodified_since` and an `if_none_match`
  suppresses `if_modified_since`, so a paired date condition can no longer
  reach the backend and produce a spurious `Precondition` / `NotModified`.
  Pre-0.10 documents (no generation) still defer to the backend, which matches
  the timestamp such a read reports.

### Added

- **`anda_kip::ErrorObject::new` / `with_name` / `with_hint` / `with_data`** —
  The supported construction path now that the type is `#[non_exhaustive]`.
- **`anda_db_server::ApiError::from_collection_state`** — Classifies a
  collection handle's lifecycle state into the status a client can act on.
- **`anda_db_server` `--max-databases` / `MAX_DATABASES`** — Bounds the
  registry of non-primary databases (default 64).
- **`anda_cognitive_nexus_server` `--max-logged-request-bytes` /
  `MAX_LOGGED_REQUEST_BYTES`** — Caps the KIP request stored in each audit log
  document (default 8 KiB).
- **`anda_kip::MAX_KIP_BATCH_COMMANDS`** — Public batch-size cap (256).
- **`anda_db_schema::FieldValue::try_into_cbor`** — Depth-bounded counterpart
  of the infallible `From<FieldValue> for Cbor`, which truncates an over-deep
  subtree to `Cbor::Null` instead of recursing until the stack is exhausted.
  Both directions now report the same `SchemaError::FieldValue`.
- **`anda_db_tfs::BM25Params::MAX_K1`** — Largest `k1` honored at scoring time
  (1000).
- **`EncryptedStoreBuilder::with_meta_cache_ttl`** — Sets the metadata cache
  TTL while preserving the capacity passed to `EncryptedStoreBuilder::new`.
- **`anda_cognitive_nexus::compare_sort_key` / `compare_order_row`** — The
  total order `ORDER BY` sorts with, exposed for downstream executors.
- **`anda_db_shard_proxy::MAX_SHARD_ID`** — The largest shard id representable
  in the PostgreSQL `int4` column.
- **`anda_db_schema::FieldType::prune_undeclared` /
  `FieldType::is_compatible_upgrade_of`** — Nested-struct schema evolution:
  the first drops stale keys of a removed nested field on the read path, the
  second states which nested-map changes are compatible upgrades.
- **Per-database API keys** (`anda_db_server`) — `db.create` accepts an
  `api_key` for the new database, and the new root-scope methods
  `db.set_api_key` (rotates; generates a CSPRNG key and returns it once when
  none is supplied) and `db.remove_api_key` manage it afterwards. Only the
  SHA3-256 hash is persisted, alongside the database registry in the primary
  database's extensions (`server:api_keys`), and it is compared in constant
  time. The new `anda_db_server::auth` module documents the precedence rules.
  Provisioning requires an admin key, the primary database cannot be
  delegated, and a server started without `API_KEY` while bindings exist in
  storage refuses to start rather than silently serving them unauthenticated.
- **`anda_db_tfs::BM25Index::purge_ids`** — Erases a *set* of document ids
  without their indexed text, for repair paths whose document bodies are gone
  and which therefore cannot call `remove(id, text, now_ms)`. Sweeps every
  posting list once for the whole set, keeps `doc_tokens` / `total_tokens` (and
  the average document length derived from them) consistent with the surviving
  postings, and marks the affected buckets dirty so the purge survives a flush
  and reload. Re-exported as `anda_db::index::BM25::purge_ids`.
- **`anda_db::error::CollectionState` / `CollectionStateError`,
  `DBError::collection_state` / `DBError::is_poisoned`,
  `Collection::state`, and `Collection::is_poisoned` (was `pub(crate)`)** — The
  collection lifecycle state (closing, closed, deleting, deleted, poisoned) is
  now structurally detectable. It travels as a typed source inside the
  `DBError::Generic` a rejected call returns, so downstream crates can classify
  a poisoned handle — and tell "reopen and retry"
  (`CollectionState::is_recoverable`) from "give up" — without matching on the
  message text. No `DBError` variant was added and the rendered message is
  unchanged, so this is purely additive.

### Fixed

- **`Collection::query_all_ids` restores completeness for in-process
  callers** — This release's `query_ids` clamp silently truncated the
  `anda_cognitive_nexus` call sites whose correctness depends on the full
  result set: `DELETE CONCEPT` cascades and `MERGE` re-pointing missed links
  beyond the first 1 000 (leaving dangling references while reporting
  success), KQL type/name matching, full scans and `NOT` evaluation returned
  silently incomplete answers, and the nexus's own `KIP_4002` budget guards
  sat above the clamp and could never fire. The new unbounded
  `query_all_ids` serves those integrity-critical paths; the HTTP-facing
  `query_ids` keeps its documented bound.
- **`Or` filters evaluate every operand unbounded** — `filter_by_id`'s
  `RangeQuery::Or` stopped evaluating operands once the union exceeded
  `limit`, and `Filter::Or` passed the caller's `limit` into each branch even
  though a `Lt`/`Le` branch scans descending and collects the largest keys.
  Both made a page depend on operand order — logically equivalent filters
  returned different pages, and some matching documents were unreachable at
  any page size. `Or` operands now evaluate with no bound, like `And` and
  `Not`, before the canonical ascending trim.
- **A 0.10 B-tree index on a one-field nested struct no longer bricks the
  collection** — 0.10's `BTree::new` accepted any one-entry `Map` field and
  resolved it to the first key's own type; 0.11's stricter resolution
  rejected that persisted shape during `bootstrap`, so `Collection::open`
  failed forever with no way to remove the index. `bootstrap` (and only
  `bootstrap`) now resolves the legacy shape as 0.10 did, with a warning
  recommending the index be recreated.
- **Intent replay sweeps phantom postings by id** — When a retained mutation
  intent's recorded image no longer decodes against the schema, the replay
  skipped it, but index removal is value-keyed, so a posting written under
  the old image's value survived forever: a unique B-tree key kept rejecting
  new documents (`AlreadyExists`) and queries kept matching a value the
  document no longer holds. The replay now sweeps such ids out of every
  index (the same by-id purge `reconcile_storage` uses) before re-indexing
  the stored document.
- **`stream_reader` scales its decompression bound to the object** — The new
  decompression-bomb bound applied the buffered-fetch cap
  (`max_small_object_size * 16`) to the streaming path, whose whole purpose
  is objects larger than `max_small_object_size` — a 100 MiB document
  written by `stream_writer` (or by 0.10) failed its own read path. The
  streaming bound is now 16× the on-disk size (never below the buffered
  cap), which still rejects the tiny-input/huge-output bomb shape.
- **Schema-invalid stored documents stay manageable** — A document persisted
  by an earlier release that a later validation tightening rejects (e.g. a
  wildcard-map key variant 0.10 write paths accepted) made every matching
  `search` fail wholesale and could be neither updated nor removed — a
  permanently poisoned document with no in-band way out. `search` now skips
  such a document with a warning, and `remove` deletes it by sweeping its
  postings by id; `get`/`update` stay strict.
- **`reopen_collections` is serialized against KML execution** — The public
  recovery entry point swapped the two collection slots without `kml_lock`,
  so a host-driven reopen during a running statement let that statement
  finish "successfully" across two collection generations, and a reader
  could observe one fresh and one stale handle. It now takes `kml_lock`
  (internal callers already held it), `save_capsule_version` holds the lock
  like every other mutating step, and both slots swap under their guards in
  one step.
- **Endpoint ID batches use `RangeQuery::Include`** — The subject/object
  batching built an `Or` of per-id `Eq` nodes chunked at 4 096, but filter
  validation caps `Or` at 1 024 branches, so batches of 1 025–4 096 ids were
  rejected at query time — the exact queries the chunking exists to serve.
  `Include` carries up to 4 096 keys as a single node.
- **A read RPC can no longer poison a collection** — `anda_db_server` opened
  collections inline on the cancellable read path, but
  `AndaDB::open_collection` finishes a cold open with `Collection::flush`,
  whose cancel guard poisons the handle when its future is dropped. The first
  `doc.get` on a cold collection that hit the request timeout (or a shutdown)
  therefore abandoned a storage write mid-flight and invalidated a healthy
  collection. The open now runs on its own task and completes even when the
  request that started it is gone.
- **The cancellation policy is declared with the dispatch entry** — The list
  of mutating method names in `anda_db_server` was maintained by hand next to
  the dispatch match, so a new mutating method that nobody added to the list
  silently ran on the cancellable path — a durability classification the
  compiler could not check. Method name, side-effect class, and handler now
  come from one table per scope, and the dispatch match is exhaustive over it.
- **A poisoned or deleted collection is reported honestly** — Every non-active
  collection handle state used to surface as an opaque `internal` 500.
  `anda_db_server` now answers `503 collection_unavailable` for the states a
  reopen recovers (poisoned by a cancelled operation, closing, closed) and
  `410 gone` for a deleted one, using the engine's own
  `CollectionState::is_recoverable` split. A `_id` B-Tree index, which the
  engine rejects, is also refused as a `400` at definition time.
- **`anda_db_server` authorizes before reading the body** — Authorization ran
  inside the RPC handlers, after the `Bytes` extractor had already buffered
  the request body, so an anonymous caller could make the server buffer up to
  `max_body_size` per request and could tell the body-limit `413` apart from
  the `401`. A route layer now rejects unauthenticated `POST`s from the
  headers and the matched path alone — an anonymous oversized body answers
  `401`, matching `anda_cognitive_nexus_server` — and the in-handler check
  remains as defense in depth. `GET /` stays unauthenticated.
- **`collection.ensure` reports HNSW configuration drift as a `409`** —
  `Collection::create_hnsw_index_nx` now refuses a request whose
  configuration differs from the persisted one (see *Breaking*), but
  `collection.ensure` passes the client's configuration on every call and the
  engine's `DBError::Index` is sanitized into an opaque `500` — one that only
  fired on the first load after a restart, making it look intermittent. The
  server now proves the conflict inside the create/open callback and answers
  `409 conflict` naming the field and both configurations, with the
  remove-and-recreate remediation.
- **Database-scope authorization does constant work** — When the named
  database had no per-database key binding (or did not exist),
  `anda_db_server::auth::authorize` skipped the hash-and-compare a bound
  database performs on the presented token, so response timing could reveal
  which names carry per-database keys despite the deliberately uniform `401`.
  The unbound branch now verifies the token against a fixed dummy digest and
  discards the result.
- **Cold-open failures are logged after request cancellation** —
  `anda_db_server` runs `AndaDB::open_collection` on a detached task so a
  cancelled request cannot poison the handle (see above), but when the
  awaiting request was gone its `JoinHandle` was dropped, and the engine open
  paths log nothing — a failed cold open was observed by nobody. The spawned
  task now logs its own failure.
- **`anda_cognitive_nexus_server` shuts down on runaway KIP executions** —
  A timed-out execution was detached with no deadline while
  still holding its bounded mutation permit, so `MAX_CONCURRENT_MUTATIONS`
  expensive requests could exhaust capacity for the rest of the process's
  life (every later request answering "server mutation capacity is
  exhausted", and shutdown escalating to an abort). Detached executions now
  carry a hard deadline of four times the response timeout. Reaching it closes
  admission and initiates process shutdown while continuing to poll the
  mutation; the existing drain path either lets it finish or terminates at a
  crash-recoverable point. The server therefore never cancels a database
  mutation and then continues serving a poisoned collection.
- **Already-registered databases can reopen at the registry cap** —
  A database retained in the registry after a transient startup-open failure
  now reuses its existing slot when `db.open` retries it. Previously a full
  registry rejected the recovery attempt as if it were a new registration.
- **Unusable mutation intents are retired after recovery** — Undecodable
  records and records targeting reserved document id `0` are tracked by path
  and deleted after the next successful checkpoint instead of being skipped
  and logged again on every reopen.
- **Shard-backend notifications remain rolling-upgrade compatible** — 0.11
  listeners still ignore the removed `read_only` routing flag, but upsert
  notifications carry `read_only:false` for 0.10 listeners that require the
  field. Mixed 0.10/0.11 proxy fleets therefore converge on backend moves.
- **`anda_db_shard_proxy` no longer answers 404 during a routing-cache
  resync** — `reload_backend_cache` cleared the live cache before refilling
  it, so every request during the window (any `PgListener` reconnect,
  i.e. a routine network blip) reported "no backend found" instead of the 503
  a routing-store problem is supposed to produce.
- **`anda_db_shard_proxy` validates backend addresses wherever the cache is
  filled** — `validate_backend_addr` ran only in the admin handler, while the
  startup reload and the NOTIFY listener inserted rows verbatim; the admin
  path itself re-entered through the listener. A row written by a DBA, a
  migration, or an older build (`https://…`, `host:port`) made every request
  for every database on that shard fail. Bad rows are now rejected and logged.
- **`anda_db_shard_proxy` range-checks shard ids in NOTIFY events** — The
  NOTIFY listener validated the backend address but accepted the event's
  shard id unchecked, while the startup reload rejects out-of-range rows. A
  hand-crafted `pg_notify` payload with an id above `MAX_SHARD_ID` — which no
  real `shard_backends` row can carry — could insert a cache entry the reload
  path would never load. Such events are now ignored and logged like
  out-of-range rows.
- **`anda_db_shard_proxy` logs backend request failures** — A proxied request
  that timed out or failed answered 504/502 without any log line, unlike
  every route-resolution failure above it, leaving no way to tell which
  backend was unreachable. Both arms now log the backend address (and the
  hyper error for failures).
- **`anda_db_shard_proxy` rejects unroutable database names at assignment** —
  `PUT /_admin/db_shards` accepted any `db_name`, but routing only matches
  `[a-z0-9_]{1,64}`, so assigning a name like `My-DB` answered 200 and
  NOTIFYed yet could never route a single request. Such names are now
  refused with 400. `DELETE /_admin/db_shards` deliberately stays
  unvalidated so rows predating the check can still be removed.
- **`reconcile_storage` repairs index postings for missing documents** —
  Dropping a dead document id from the bitmap is not a repair on its own: the
  derived index postings survive it. A unique B-tree key kept rejecting new
  documents with `AlreadyExists` forever, and `query_ids` / `search_ids` kept
  returning the dead id (`search_ids` does not filter BM25 hits against the
  bitmap), while the dead document's length kept skewing every BM25 score. The
  bodies are gone, so the indexed values cannot be recomputed; each index is
  now purged as far as it can be purged *by id*: HNSW directly, B-tree by one
  sweep of the key space for the whole dead set, and BM25 by one sweep of the
  inverted index through the new `BM25Index::purge_ids`, which also drops the
  dead documents from the counters BM25 scores are derived from. Each sweep is
  `O(index size)` per index, proportional to the `data/` listing
  `reconcile_storage` already performs.

- **B-Tree flush no longer persists postings owned by another bucket** — A
  bucket's key list could name a key whose posting had since migrated
  elsewhere; the flush wrote a stale copy into the non-owning bucket, and the
  higher-numbered bucket then won on load, resurrecting deleted ids. The flush
  now only serializes postings the bucket actually owns.
- **B-Tree scan direction is reported, not guessed** — `Lt`/`Le` range scans
  walk the key space backwards and are trimmed from the head; every other path
  collects ascending and is trimmed from the tail. The direction cannot be
  re-derived from the filter AST (composite `And`/`Or`/`Not` filters evaluate
  their operands unbounded and always yield ascending results), so guessing
  from the AST made logically equivalent filters return disjoint pages —
  `Between(5, 14)` and `And(Ge(5), Lt(15))` returned opposite ends of the same
  key range. The scan now reports its own direction, and `query_ids` returns
  the same ids for equivalent filters. A `Filter::Id` inverted `Between` that
  matches nothing now returns empty instead of a spurious page.
- **HNSW forward edges never point below their layer** — Neighbor selection
  could record a forward edge to a node that does not exist at the current
  build layer (the reverse edge was correctly skipped), leaving a dangling
  half-edge that search had to defend against. Candidates below the build layer
  are now skipped on both sides, and neighbor selection skips candidates that
  are no longer present in the node map.
- **BM25 average document length is derived, not cached** — The cached
  `avg_doc_tokens` could disagree with `total_tokens` / `doc_tokens.len()` (in
  particular after a `load_metadata` with no documents loaded yet, which seeded
  it from persisted stats). It is now computed on demand, once per query and
  once per `stats()` call.
- **BM25 parameters can no longer produce `NaN` scores** — `k1` and `b` arrive
  straight from deserialized queries; a finite-but-huge `k1` (`f32::MAX` passes
  `is_finite`) overflowed the scoring formula to `inf` and turned the score into
  `inf / inf = NaN`, which broke the ranking comparator's total order. `k1` is
  clamped to `[0, MAX_K1]`, `b` to `[0, 1]`, and non-finite values fall back to
  the defaults. Score comparison is a total order in the presence of `NaN`.
- **BM25 token counters stay consistent under concurrent insert/remove**, and
  `remove` keeps a bucket token that a concurrent insert recreated.
- **`compact_buckets` is exclusive with mutations again** (`anda_db_tfs`,
  `anda_db_btree`) — 0.10.0 deleted the internal mutation gate and made
  "coordinate compaction against writes" the caller's problem (see *Changed —
  de-complexity pass* under 0.10.0). That contract was not safe to hand out:
  compaction rebuilds the bucket map non-atomically, so a posting created
  after it snapshotted `postings` was re-binned into nothing and silently
  dropped by the next flush. Both crates restore a `mutation_gate` that
  `insert` / `insert_array` / `remove` / `remove_array` take **shared** (they
  still run concurrently with each other) and `compact_buckets` takes
  **exclusively**; it is the first lock a mutation acquires, so it never nests
  inside a `DashMap` shard guard. **Callers no longer need to serialize
  compaction against writes.** Excluding `flush` against mutations,
  compaction and other flushes remains the caller's responsibility, unchanged.
- **KIP parser budget cannot be defeated by a quote inside a comment** — The
  budget pre-scan did not skip line comments, so a lone `"` in a comment
  latched its in-string state for the rest of the input: every bracket after it
  went uncounted, the depth guard was bypassed entirely, and the parser then
  recursed once per bracket and overflowed the stack. The mirror failure
  (brackets inside a string literal counted against the budget, rejecting valid
  input) is fixed by the same change.
- **Truncated KIP escapes report a location** — Streaming `take`/`tag`
  combinators returned `Incomplete`, which `format_nom_error` renders without
  line, column or context; the `complete` variants are used so a truncated
  `\uXX` is a located parse error.
- **Batch responses keep their partial result** — A batch item that failed with
  a partial result (e.g. an over-budget KQL query carrying the page it did
  manage to produce) had the response rebuilt without it, silently dropping the
  data.
- **`"error": null` deserializes as success** — The canonical JSON-RPC success
  shape spells an absent error as an explicit `null`; `Response`'s
  deserializer treated it as an unparseable error payload.
- **Placeholder-misuse hints are produced up front** — The post-hoc hint
  rewriting that ran after a `KIP_1xxx` failure is replaced by the existing
  `validate_placeholder_usage` pre-check, so the hint no longer depends on the
  parser having failed in a particular way.
- **`Json` field values survive a storage round trip** — A `FieldType::Json`
  field reads back as its plain `Map` / `Array` / primitive shape;
  normalization now rebuilds the declared `Fv::Json` variant instead of leaving
  the read-back shape in place.
- **Wildcard maps enforce the declared key variant** — A `Map<Text, T>` could
  be filled with integer keys: the value validated structurally but could never
  be deserialized back into its declared Rust type. Non-wildcard maps are
  rejected rather than indexed by name.
- **`FieldValue` → CBOR conversion is depth-bounded** — Deeply nested values no
  longer recurse until the stack is exhausted (see `try_into_cbor` above).
- **An unusable write-ahead intent no longer makes a collection unopenable** —
  Nothing cleared such a record, so every reopen replayed it and failed
  identically with no operator escape hatch. Unusable records are logged and
  skipped (the treatment a schema-mismatched document already got) and retired
  by the next flush.
- **`Storage::connect` adopts the caller's path after relocation** — A database
  directory moved on disk kept the recorded path and read from the old
  location.
- **`AndaDB::auto_flush` no longer swallows its final close error** — The
  cancellation path discarded the result of `close()`, and callers observe the
  task only through a `JoinHandle<()>`, so a failed shutdown flush was reported
  as a clean shutdown. It is now logged at error level. (`auto_flush` still
  returns `()`; it is not a `Result`.) `set_extension_from` likewise logs the
  values it drops instead of discarding them silently.
- **`read_only` is live handle state, not durable state** — `Collection::open`
  always starts a handle writable, so the flag is written as `false` in every
  persisted snapshot; only `stats()` / `metadata()` report the live value.
- **Object-store garbage collection cannot reclaim an in-flight generation** —
  A freshly written payload is unreferenced between the payload write and the
  pointer switch; it is now registered as in-flight for that window (and for
  the whole of a multipart upload), so a concurrent `collect_garbage` cannot
  delete a generation that is about to be committed. A cold read can no longer
  resurrect a replaced pointer.
- **Legacy-layout objects heal the stale-pointer `NotFound` like generational
  objects do** (`anda_object_store`) — The read paths' backend-`NotFound`
  re-resolve was gated on the cached document carrying a generation, so a
  cached pre-0.10 (generation-less) pointer was never refreshed after the
  key's first overwrite migrated it to the generation layout and deleted
  `data/<location>`: `get` / `get_ranges` / copy / rename through that cache
  answered a spurious `NotFound` for an object that exists, sticky until the
  cache entry expired (up to an hour). The re-resolve now runs once regardless
  of the cached pointer's layout.
- **`EncryptedStoreBuilder::with_meta_cache_ttl` keeps the configured
  capacity** — It used to rebuild the cache with the default capacity,
  silently discarding the value passed to `new`. It still discards a cache
  previously supplied through `with_meta_cache` (which replaces the built-in
  cache wholesale, capacity and eviction policy included), so the two are
  order-sensitive; both behaviors are now documented.
- **KQL `FIND` columns that mix entity ids and predicate names** — Reachable
  through `UNION` (branches merge by variable name, and a variable in the
  predicate position binds a name). One kind used to be dropped, which also
  contradicted `COUNT(?x)`. Mixed columns now paginate with a numeric offset
  cursor over one deterministic order. An invalid cursor on a single-column
  projection is rejected instead of being misread.
- **KQL `ORDER BY` is a total order** — Sort keys are partitioned into the
  classes on which `compare_json` applies a single rule (booleans, numbers and
  numeric-looking strings, datetime strings, other strings, containers, null),
  so sorting is deterministic across mixed-type columns.
- **Removing a field from a nested struct no longer bricks stored documents** —
  A non-wildcard `FieldType::Map` (what `#[derive(FieldTyped)]` emits for a
  nested struct) names its keys one by one and `validate` rejects undeclared
  ones, so dropping one nested field made every already-stored document
  unreadable. Undeclared keys are now pruned on the read path just before
  validation — the same treatment a value stored under a retired top-level
  field index already got — and disappear on the next rewrite. Schema upgrade
  compatibility follows the same rule as top-level fields: a nested map may
  gain an *optional* key or lose a key; a changed key type, a new *required*
  key, and any change of wildcard-ness or key variant remain incompatible.
- **Shard ids round-trip through PostgreSQL** — Conversion to and from the
  `int4` column is checked against `MAX_SHARD_ID` instead of wrapping; an id
  above `i32::MAX` used to be stored negative and become invisible to every
  reader.
- **Unroutable shard-proxy requests are rejected, not sent to the default
  backend** (security) — A request whose database name could not be resolved
  fell through to `default_backend`. With the default `--path-prefix /`,
  `POST /` carries no database name at all and is the backend's *root* scope
  (`db.list`, `db.create`, `db.open`, `db.close`), so any tenant that could
  reach the proxy could enumerate, create or close databases on the shared
  shard; the same catch-all also swallowed every malformed or percent-encoded
  name. The default backend keeps its legitimate purpose: a valid database
  name with no routing row is still served by it. `ResolvedRoute` drops its
  `read_only` field — read-only is backend RPC state
  (`db.set_read_only` / `collection.set_read_only`), never proxy routing state.
- **One API key no longer opens every database** (`anda_db_server`, security)
  — The single process-global key authorized *all* scopes, so any holder
  could `POST /{any_db}` (including `doc.remove` and `collection.delete`) and
  reach the root scope. Keys now have two tiers: the configured `API_KEY` is
  the **admin** key (root scope plus every database), and a database may be
  given its **own** key, accepted on `POST /{that_db}` only and never at the
  root scope. Unauthorized database-scope requests all return the same `401`,
  so a caller cannot probe which databases exist, and database-scoped `info`
  stops enumerating the instance for a per-database key. Existing deployments
  are unaffected until they provision a per-database key: with none bound,
  every database falls back to the admin key exactly as before, and the
  keyless loopback mode is unchanged.

### Documentation and packaging

- **The Python binding builds again** (`py/anda_cognitive_nexus_py`) — Its
  manifest inherited `pyo3`, `pyo3-asyncio`, `serde-pyobject` and
  `pyo3-build-config` from `[workspace.dependencies]`, where none of them was
  declared, so `cargo metadata` on it failed outright; and it pinned its four
  sibling crates at `"0.9"`, which cannot match `0.10.x`. The pyo3 family is
  now declared at the workspace root (pinned to the 0.20 line, the last one
  `pyo3-asyncio` supports — CPython 3.7–3.12; set `PYO3_PYTHON` when the
  `python3` on PATH is newer) and the sibling requirements are `"0.10"`. The
  documented `cargo test -p anda_cognitive_nexus_py --lib` flow, broken for two
  minor releases, passes again; `make test-py` now checks that the workspace
  member is uncommented first.
- **`AGENTS.md` no longer drifts from `CLAUDE.md`** — The two files are the
  same document (`AGENTS.md` was stale by two minor versions, telling every
  non-Claude harness to pin `anda_db` 0.8 and `object_store` 0.13). `CLAUDE.md`
  is the source; `AGENTS.md` is a byte-identical copy regenerated by
  `make sync-agents-doc`, and `make lint` fails when they differ.
- **`README.md`** — The copy-paste dependency block pinned `anda_db = "0.8"`,
  two minor versions behind the example ten lines below it.
- **`skills/anda-db/references/anda_db_quick_ref.md`** — Pinned `0.9` while
  `SKILL.md` in the same skill said `0.10`, and told readers to call
  `EncryptedStoreBuilder::with_conditional_put()` for compare-and-swap
  semantics that have been unconditional since 0.10.0.

## [0.10.1] — 2026-07-20

### Semver note — 0.10.1 should have been 0.11.0

This release added the public field `name` to `anda_kip::ErrorObject`, a fully
public, non-`#[non_exhaustive]` struct, and shipped it as a **patch** bump. Any
consumer that built an `ErrorObject` with a struct literal — the only
documented way at the time — stops compiling with ``missing field `name` `` on
a plain `cargo update` while pinned to `anda_kip = "0.10"`.

The same release changed
`anda_cognitive_nexus::normalize_search_score` from `(f32, f32) -> f64` to
`(f32) -> f64`, also source-breaking, also on a patch bump.

Both are addressed in 0.11.0: `ErrorObject` becomes `#[non_exhaustive]` with an
`ErrorObject::new` + `with_*` construction path, so this cannot recur.
Consumers pinned to `anda_kip = "0.10"` who cannot take a source break should
pin `=0.10.0`.

### Added

- **`ErrorObject::name`** (`anda_kip`) — Optional semantic error name
  accompanying the `KIP_xxxx` code (`"InvalidSyntax"`, `"TypeMismatch"`, …), so
  an LLM does not have to memorize the code table. Serialized only when
  present (`skip_serializing_if`), and `#[serde(default)]` on the way in, so
  the JSON wire shape stays backward compatible in both directions.
  `From<KipError>` fills it in automatically. **Source-breaking for struct
  literals** — see the semver note above.

### Changed

- **BM25 search scores are absolute, not relative to the top hit**
  (`anda_cognitive_nexus`; breaking behavior) — `META SEARCH` scores were
  normalized as `score / max_score` over the returned set, so the best hit
  always scored `1.0` however weak the match, and the same document scored
  differently depending on what else came back. Scores now use the
  corpus-independent saturation curve `score / (score + 2)`, rounded to six
  decimals, which makes `THRESHOLD` the honest-miss gate KIP §5.2.2 describes.
  **Every existing `THRESHOLD` value now means something different** and must
  be recalibrated: values tuned against the relative curve (where the top hit
  was pinned at `1.0`) will be far too aggressive against the absolute one.
  `normalize_search_score` loses its `max_score` parameter —
  `(f32, f32) -> f64` becomes `(f32) -> f64`, source-breaking; see the semver
  note above.
- **Unbounded `{m,}` multi-hop queries fail instead of answering partially**
  (`anda_cognitive_nexus`; breaking behavior) — An unbounded quantifier is
  still capped at the 10-hop engine limit, but if the transitive closure is
  incomplete at the cap the query now fails with `KIP_4002` rather than
  returning the paths found so far. A partial closure is a silently wrong
  answer (KIP §3.4.2). Queries that used to return partial results now error;
  bound the quantifier explicitly (`{m,n}` with `n <= 10`) or traverse in
  stages.
- **Read-only mode rejects KML with an actionable hint** (`anda_kip`) — The
  generic "check parentheses" syntax hint is replaced by a message naming the
  rejected statement kinds and the recovery action. The code stays `KIP_1001`
  until the spec defines a permission-denied code.

### Documentation

- `docs/anda_kip.md` and `docs/anda_cognitive_nexus.md` synced to KIP v1.0-RC10
  and the row-based solution model; `KIPSyntax.md`, `SPECIFICATION.md`, the
  system/self instruction documents and the `Insight` / `Preference` capsules
  refreshed.

## [0.10.0] — 2026-07-16

De-complexity release. 0.9.2 was never published; its review-driven hardening
(see "0.9.2 (unpublished)" below) ships here together with a follow-up review
that fixed defects the hardening itself introduced, and a structural
simplification pass that removes the machinery built for extreme edge cases.
The release rests on three explicit contracts:

1. **Single writer per database** is a deployment contract; each metadata
   object keeps one conditional PUT as the last defense against a second
   writer, and a `Precondition` conflict is never reconciled in place.
2. **Cancellation is a crash (poison-on-cancel).** Dropping a mutating future
   mid-operation — or a storage write failing with an unknown outcome —
   poisons the collection handle; every further operation on it errors.
3. **Recovery happens only on reopen**: write-ahead intent replay plus a
   repair scan bounded exactly by the new allocation watermark.

### Migration note: poison-on-cancel

Do not wrap AndaDB mutating calls (`add*`, `update`, `remove`, `flush`,
`close`, extension writes, compactions) in `tokio::select!`/`timeout`.
A cancelled mutation poisons the collection handle; reopen it via
`AndaDB::open_collection`, which discards the poisoned handle and recovers
from storage. The built-in drivers (`auto_flush`, both HTTP servers) never
cancel mutating futures.

### Migration note: on-disk formats roll forward only

Four durable formats gained fields or layouts this release. All of them read
existing data and upgrade it lazily; **binaries older than 0.10 cannot read
data written by 0.10** (do not roll back after writing):

- object store immutable-generation layout (see the dedicated note below),
- BM25/B-Tree bucket manifests (see Changed),
- the collection allocation watermark object (`alloc_watermark.cbor`),
- the schema allocation watermark (`next_idx`, serialized with each schema).

### Migration note: HNSW deletion repair is now opt-in

`HnswConfig::reconnect_on_delete` now defaults to **`false`** for new
configurations *and* for persisted metadata that lacks the field — which
matches the behavior those indexes were built with, since `remove()` in every
published release through 0.9.1 pruned the reverse edges without any re-link
step. (The unconditional re-link, and the `true` default that preserved it,
existed only in the unpublished 0.9.2.) Neighbor repair keeps recall stable under delete-heavy
workloads but runs O(M²·L) distance computations while holding the
structural write lock; enable it explicitly when recall stability matters
more than deletion throughput.

### Migration note: object store immutable-generation layout

`anda_object_store` replaced the mutable dual-object sidecar protocol with an
immutable-generation layout. A logical put now writes the payload to a fresh,
never-overwritten object `gen/<path>/<generation>` and commits by atomically
switching the pointer inside the metadata document `meta/<path>` (a single
backend put). Consequences:

- **Torn states are gone by construction.** A crash before the pointer switch
  leaves the previous version fully readable (previously the old version was
  already overwritten and unrecoverable, and `EncryptedStore` surfaced the
  window as an AES-GCM authentication failure); a crash after it means the
  write took effect.
- **Format rolls forward only.** Pre-0.10 data (payload at `data/<path>`, no
  generation pointer) stays fully readable, and the first overwrite of a key
  migrates it to the new layout. Metadata written by this version carries the
  generation pointer, which older releases do not understand — **do not roll
  back to a pre-0.10 binary after writing with this version.**
- **Garbage collection.** Replaced payloads are deleted best-effort right
  after each commit; crash leftovers are reclaimed by the new explicit
  mark-sweep `MetaStore::collect_garbage` / `EncryptedStore::collect_garbage`
  (run it at open or on a maintenance schedule). The collector reads every
  commit point before deleting anything and re-checks each key immediately
  before each deletion, so referenced payloads are never deleted.
- **Versions are no longer reported.** `PutResult::version` and
  `ObjectMeta::version` are `None` (replaced generations are reclaimed
  eagerly, so version-addressed reads cannot be honoured); conditional
  updates use the content-addressable ETag. Persisted
  `ObjectVersion { version: None }` tokens from `LocalFileSystem` deployments
  keep working unchanged.
- **Conditional semantics unified.** `PutMode::Create` is now arbitrated
  cross-process by a conditional write of the commit point (strictly stronger
  than the old orphan self-heal, which weakened `Create`);
  `PutMode::Update` / `if_match` / `if_none_match` are evaluated against the
  logical ETag on every backend. `EncryptedStore`'s `with_conditional_put()`
  is a retained no-op: those semantics are always on, and `EncryptedStore`
  now always exposes the logical (ciphertext-hash) ETag.
- **Listings enumerate commit points** (`meta/`), so uncommitted payloads and
  crash leftovers are invisible; entries report the logical size and ETag.
  A metadata document that no longer decodes is skipped with a warning in
  compatibility mode (strict `EncryptedStore` mode still fails the listing),
  reads of such a key keep failing loudly, and an overwrite rebuilds it.
- **Removed machinery**: the per-key mutation-lease table, the
  `heal_create` orphan self-heal branches, the conditional-GET rewrite of
  backend ETags, and the listing orphan-tolerance dance are all gone —
  the immutable-generation protocol makes them unnecessary.

### Changed — de-complexity pass

- **Poison-on-cancel recovery model** (`anda_db`; breaking behavior) — The retained-write/read-back state machines (kept payload snapshots, expected-version slots, `Precondition` read-back comparison — four copies across collection metadata, B-Tree, BM25 and HNSW adapters), the pending-checkpoint retry state and the in-flight-add checkpoint clamp are deleted. In their place: a cancelled mutating future or an unknown-outcome storage failure moves the handle to a poisoned lifecycle state, `AndaDB::open_collection` transparently discards a poisoned handle after draining it, and reopening converges from storage (intent replay + repair scan). Handles no longer attempt to "resume in place" after cancellation.
- **`add` writes no per-mutation WAL record** (`anda_db`) — A durable **allocation watermark** (`alloc_watermark.cbor`, published one small PUT per 64 allocations) guarantees every id that may have a document object lies inside `checkpoint+1 ..= max(metadata max, watermark)`. The reopen repair scan probes exactly that window — the consecutive-miss heuristics (and their "more than N consecutive holes can hide documents" failure mode) are gone. Updates and removes keep their durable intents.
- **Flush no longer replays mutation intents** (`anda_db`) — Under the poison contract a live handle only ever holds completed intents, so the normal flush path persists dirty state and retires the intent log without the delete-and-rebuild reconciliation the unpublished 0.9.2 follow-up ran on every flush (which re-inserted every pending document into every index, including re-randomizing HNSW placements). Reconciliation now runs only on reopen.
- **KQL solver rewritten on a row-based solution model** (`anda_cognitive_nexus`) — The parallel representations (columnar entity/predicate bindings, fixed 3+1-slot relation rows, grouped-pair maps, alignment marker sets), the four FIND fallback projection paths and the three FILTER sub-paths are replaced by a single `SolutionTable` (header + rows, columnar layout) with relational operators: natural join, left join (OPTIONAL), padded union (UNION), row-level FILTER, tuple anti-join (NOT), group-aggregate and §3.3 projection dedup. `kql.rs` shrinks from 3,326 to 1,482 lines. Fixed by construction, each with a regression test: concept-only UNION no longer degenerates into a cartesian product; UNION branches with multi-pattern equi-joins no longer lose solutions; NOT anti-joins with 3+ shared variables remove exact tuples only; FILTER after UNION filters both branches; UNION branches are no longer limited to 3 entity / 1 predicate variables.
- **Shard proxy routing caches are invalidate-only** (`anda_db_shard_proxy`) — Administrative writes and NOTIFY events no longer back-fill caches from request payloads (racing back-fills could re-apply an older commit); they only invalidate, and lookups re-resolve against PostgreSQL. The `route_generation` epoch machinery is deleted; the positive route TTL (now 30s) is the convergence bound for the one remaining stale-insert race, and the backend mirror is maintained solely by commit-ordered NOTIFY events.
- **Index-crate concurrency contracts narrowed** (`anda_db_tfs`, `anda_db_btree`, `anda_db_hnsw`) — The internal mutation gates, the hand-written persistence gates (three verbatim copies of an async mutex), BM25/B-Tree empty-posting flush healing and B-Tree's dirty-bucket counter with its drift-healing CAS are deleted. Coordinating mutations against flush/compaction — and flushes against each other — is the caller's responsibility; `anda_db`'s `Collection` already holds an exclusive operation gate across every flush. HNSW additionally drops its per-layer id tracker (entry-point replacement falls back to an O(N) scan on the rare paths that need it).
- **Schema tracks an allocation watermark** (`anda_db_schema`) — `Schema` persists `next_idx`, the exclusive upper bound of every field index the schema lineage ever allocated. This fixes a latent index-reuse bug (removing the highest-indexed field let the next upgrade reallocate its index, so stale values of the removed field could be misread as the new field) and lets `try_from_doc`/`set_doc` distinguish retired-field leftovers (still silently dropped) from indexes the lineage never allocated — which are now **rejected** instead of silently deleted on the next rewrite.
- **`Filter::Or` is order-independent** (`anda_db`) — Every branch is evaluated (each bounded by `limit` on its own) and the union is returned in canonical order; previously evaluation stopped once the union reached `limit`, so equal boolean sets returned different results depending on operand order.
- **Server registry persistence is part of RPC success** (`anda_db_server`) — `db.create`/`db.open` unwind their registration (and close the database) when the registry write fails, and `db.close` reports the failure and stays retryable; previously the registry write was best-effort and a "successful" lifecycle transition could silently not survive a restart.
- **HNSW bootstrap sweeps orphan node blobs** (`anda_db`) — A crash between the ids PUT and the metadata PUT used to leak the removed node's blob forever (no load or purge would ever visit it); bootstrap now deletes node blobs that neither the id set nor the tombstone set references.
- **`EncryptedStore` ETags are seeded with the per-commit nonce** — The logical ETag is now SHA3-256 over the random per-commit nonce followed by the ciphertext. Hashing the bare ciphertext collided for short payloads (a one-byte ciphertext has only 256 possible values), which let a stale CAS token pass a conditional update and silently lose writes once conditional updates switched to logical ETags; found by an OCC stress test that now guards the property.
- **UPSERT self-loop preflight propagates read errors** (`anda_cognitive_nexus`) — Only a definite NotFound degrades to "new concept"; storage or index failures during the preflight now propagate instead of silently skipping the self-loop check it exists to perform.

### Fixed

- **I64 read-back shape no longer corrupts B-Tree indexes** — Stored documents deserialize non-negative `i64` values as `U64` (and `f32` as `F64`); 0.9.2 accepted these shapes at validation but left them un-normalized, so single-field `I64` B-Tree index maintenance silently no-opped: `update` left stale keys behind (queries returned documents by their *old* values), `remove` leaked index entries forever, and creating an index over existing data failed outright. Read-back shapes are now normalized to the declared variant at every document materialization boundary (`try_from_doc`, `set_doc`, `set_field`), and the B-Tree scalar paths additionally tolerate in-range `U64` for `I64` indexes as defense in depth.
- **Collection lifecycle deadlock and double-writer windows** — The global `create_lock` introduced in 0.9.2 was held across the user callback, so creating another collection from inside an `open_or_create_collection` callback deadlocked forever; it also serialized unrelated creations. Replaced with per-name lifecycle locks shared by create / open (slow path) / close / delete: nested creation of a *different* collection works again, `close_collection` no longer races a concurrent `open_collection` into two live writers on one storage prefix (the 0.9.2 ordering removed the handle from the registry *before* flushing, letting an open load a second writable instance whose index writes the closing flush then overwrote), and both create paths re-check `dropping_collections` after acquiring the lock. Lifecycle operations on the *same* name from inside a creation callback are documented as unsupported. `close_collection` failure now puts the (read-only) handle back into the registry so the un-flushed state can be retried instead of being silently dropped.
- **`save_extension` durability window and write amplification** — 0.9.2 routed `save_extension`/`remove_extension` through a full collection flush; a concurrent flusher that had already claimed the metadata version made the call return `Ok` while the winner's write could still fail or be lost to a crash, and every call rewrote the ids bitmap and flushed all indexes. They now perform one unconditional small metadata put (with version precondition and bounded retry) that does not advance the flush watermark: `Ok` means durably written, and the next full flush still persists everything else.
- **Storage cache capacity semantics restored** — 0.9.2 reinterpreted the *persisted* `cache_max_capacity` from entry count to KiB weight, collapsing read-cache hit rates on existing deployments with no way to override (the persisted value wins). `cache_max_capacity` is entry-count again; byte-based bounding is now the separate, optional `cache_max_bytes` (serde-default, backward compatible with existing `storage_meta.cbor`).
- **Hybrid search no longer discards BM25 hits** — A `text`+`vector` query against a collection with no dimension-matched HNSW index degrades to the full-text results with a warning (0.9.2 made the whole query error, dropping valid BM25 hits); a *vector-only* query still errors as intended.
- **F32 JSON read-back** — The 0.9.2 "F64 read-back" acceptance only covered CBOR's exact widening; JSON serializes `f32` via shortest-decimal, so values like `2.71` failed validation on round-trip while `1.25` passed. Both read-back forms are now accepted (and normalized); out-of-range or genuinely lossy `f64` values are still rejected.
- **KIP exact numeric comparison** — 0.9.2's unified `==`/`!=` compared all numbers as `f64`, so integers above 2^53 falsely compared equal (`9007199254740993 == 9007199254740992` was true) and `MIN`/`MAX` could select the wrong element. Integer×integer comparisons now use `i128` (matching `SUM`), integer×float comparisons avoid rounding the integer, and `MIN`/`MAX` are correct at the extremes.
- **KIP loose-equality semantics tightened** — String×string equality is exact again (`"1.10" == "1.1"`, `"1e3" == "1000"`, `"3" == "3.0"` are all false now; datetimes representing the same instant remain equal), while number×string comparisons coerce numerically (`3 == "3.0"` is true). Arrays/objects compare by structural equality again (0.9.2 made `[1] == [1]` false and `[1] != [1]` true — a value unequal to itself). `==`/`!=` are exact negations, exposed as the new public helper `anda_kip::loose_equal`, and the KQL `IN` filter now uses the same equality so `IN(?x, [v])` and `?x == v` cannot disagree. Datetime comparison works across RFC 3339 and RFC 2822 spellings of the same instant.
- **KIP parse-error quality** — `LIMIT 0` (or any invalid LIMIT operand) reports "LIMIT takes a positive integer" at the right position instead of a misleading "unexpected trailing content"; duplicate-key errors point at the duplicated key instead of the start of the object.
- **Derive: bare generic fields with a `FieldTyped` bound compile again** — 0.9.2 unconditionally rejected bare type-parameter fields; the pre-0.9.2 pattern (a `FieldTyped` trait bound supplying `field_type()`) is accepted again, and only unbounded bare generics without `#[field_type]` are compile errors.
- **KQL NOT/grouped aggregation consistency** — The 0.9.2 per-solution anti-join left the old column-wise `ctx.groups` cleanup in place, so grouped `COUNT` over a `NOT`-filtered pattern returned 0 even when members survived; group membership is now narrowed to surviving rows. `NOT` blocks with multiple clauses no longer over-exclude: the excluded tuple set is narrowed by the block's other clauses (`NOT { (?a,"blocked",?b) ?b {type:"Bot"} }` only excludes pairs where `?b` *is* a Bot).
- **KQL dangling-id graceful degradation** — 0.9.2's existence preflight threw `KIP_3002` from *any* execution path; per spec §3.4.7, a dangling `{id:}`/`(id:)` inside `NOT` now makes the clause succeed, inside `OPTIONAL` preserves the outer solution with `null` bindings, and inside a `UNION` branch contributes an empty set — only main-pattern references still fail fast. Storage I/O errors are still propagated everywhere.
- **KQL row-wise UNION with hetero-signature siblings** — A UNION branch's rows were only merged into pattern relations with an *identical* variable signature, so adding a semantically redundant clause that additionally bound a proposition variable silently dropped branch solutions; branch rows now pad into every compatible relation with `null` for unbound slots.
- **KQL solution dedup keys** — Three dedup paths keyed solutions by `|`-joined strings, merging distinct solutions when a predicate contained `|`; keys are structural now.
- **BM25 crash-safe flush ordering (grow-then-shrink)** — 0.9.2's "buckets before metadata" ordering *widened* the crash window for token migration (a token moved to a freshly allocated bucket could vanish with all its postings, and the orphaned file was later overwritten); `flush` now writes migration-target buckets first, then metadata, then rewrites of already-referenced buckets, with the inverse ordering auto-detected after compaction shrinks. The `anda_db` production path now delegates to this single implementation (it had silently kept the old metadata-first order). *Superseded in this release by the bucket-manifest protocol (see Changed), which removes the ordering problem by construction.*
- **HNSW purge persists** — `purge_removed_nodes` now bumps the metadata version so the cleared tombstone set is persisted by the next flush; previously purged deletions were replayed on every reload and the tombstone set grew without bound (a warning now fires past 10k pending tombstones).
- **`UniqueVec` strict panic safety** — The 0.9.2 reordering still had a window (set insertion unwinding after the vec push) that could later admit duplicates, violating the uniqueness invariant B-Tree postings rely on; mutations are now guarded on both sides, including the `remove` variants.
- **B-Tree depth-cap visibility** — Range queries exceeding the depth cap log a warning (index name and depth) instead of only returning a silently empty — and for `Not` roots, semantically inverted — result.
- **Server request timeouts are cancel-safe** — Both `anda_db_server` and `anda_cognitive_nexus_server` wrapped mutating dispatch in `tokio::time::timeout`, truncating non-cancel-safe operations at arbitrary await points; in the worst case a timed-out `db.close` left a detached auto-flush task holding the database open while a retried `db.open` created a second writer. Dispatch now runs on its own spawned task (timeout returns 408, the operation completes in the background), `close_db` cancels the flush token before any await, and `DbEntry` cancels on drop as a backstop.
- **Server shutdown and slow-body hardening** — A shutting-down server rejects new RPCs with 503 instead of racing the database close; an outer route-level timeout (2× request timeout) bounds the whole request including body reading, so a slow-transmitting client cannot hold a connection open indefinitely.
- **Non-loopback startup requires `API_KEY` everywhere** — 0.9.2 added the check only to the shard proxy; `anda_db_server` (which exposes full CRUD) and `anda_cognitive_nexus_server` (arbitrary KML mutation) now also refuse to start on a non-loopback address without an API key unless `INSECURE_NO_API_KEY` explicitly opts in; empty keys are always rejected.
- **Shard proxy negative-cache DoS** — 0.9.2 started caching negative db-route lookups in an unbounded map that only expired logically; unauthenticated requests probing random names could grow proxy memory without limit. The db→shard cache is now a bounded moka cache (100k entries) with per-variant physical TTLs.
- **Shard proxy reconnect resync actually runs** — sqlx's `PgListener::recv()` reconnects transparently and silently drops NOTIFY events, so the 0.9.2 "clear caches on reconnect" never fired for common network blips; the listener now uses `try_recv()` and resyncs the routing caches when it reports a reconnect.
- **Sidecar listings tolerate corrupted metadata** — A sidecar document that exists but fails to decode (torn write before a crash) is treated like a missing one during `list` (entry surfaces with no logical e-tag) instead of failing the whole scan — matching the write path, which already self-heals such objects on the next put. The cross-process weakening of `PutMode::Create` by the orphan self-heal path is now documented as part of the single-writer assumption.
- **`list_logs` limit=0 and `prune_logs` liveness** — `limit=0` returns an empty page (0.9.2 clamped it to 1 and returned data, contradicting KIP's `LIMIT 0` parse error); `prune_logs` exits when a round deletes nothing instead of spinning on a pathological index/document mismatch.

### Changed

- **BM25 & B-Tree bucket persistence replaced by a manifest protocol** (`anda_db_tfs`, `anda_db_btree`; breaking API, rolling on-disk format) — The multi-phase "grow-then-shrink" write ordering, the saved-bucket watermark, and the crash-repair heuristics are gone. Every flush now writes dirty buckets to **fresh immutable objects** keyed by `(bucket_id, generation)` and then commits the metadata, whose new `buckets` manifest (`bucket_id -> generation`) is the loader's single source of truth. The metadata write is the only atomic commit point: a crash before it leaves the previous snapshot fully intact (new objects are unreferenced garbage); after it, the replaced objects are returned as `FlushOutcome::obsolete` for best-effort deletion. Compaction no longer has a special persistence contract — its layout becomes durable atomically with the next manifest commit.
  - **Format rolls forward**: metadata written by earlier releases (no manifest) still loads — the loader falls back to scanning bucket ids `0..=max_bucket_id` at generation `0` (the legacy un-suffixed objects, e.g. `b_3.cbor`) and keeps the legacy higher-bucket-wins/tombstone reconciliation; the first flush upgrades the durable layout to the manifest format and retires rewritten legacy objects. Earlier binaries cannot read data written by this release.
  - **API**: bucket callbacks now receive a `BucketObject { bucket_id, generation }` and return `Result<(), _>` (the cooperative `Ok(false)` stop is gone); `flush`/`flush_with`/`flush_owned_with` return `FlushOutcome { saved, obsolete }` instead of `bool`; `load_all`/`load_buckets` callbacks take `BucketObject`. The low-level `store_metadata`, `store_metadata_with` and `store_dirty_buckets` building blocks are removed — the coordinated flush is the only persistence path. `BTreeIndex::flush_with` (borrowing variant) is folded into `flush_owned_with`.
  - **Concurrency contract narrowed**: both crates no longer serialize flushes internally or defend a flush against concurrent mutations (the internal mutation gate, persistence gate, dirty-bucket counter and empty-posting flush defenses are deleted). Coordinating mutations vs. flush/compaction, and flushes against each other, is the caller's responsibility — `anda_db`'s `Collection` already holds an exclusive operation gate across every flush; a single writer per durable index is a deployment contract.
- **BM25 flush callback signatures** — `BM25Index::flush` / `flush_with` callbacks are now plain `FnMut`/`FnOnce` closures returning a future and receive owned `Vec<u8>` blobs (previously `AsyncFn*` over `&[u8]`); the `AsyncFn*`-over-borrow pattern made every downstream `tokio::spawn` of a flush fail to prove `Send` (rustc "implementation of `Send` is not general enough").
- **HNSW delete-time reconnection is configurable** — New `HnswConfig::reconnect_on_delete` lets recall-sensitive workloads opt into the O(M²·L) under-lock neighbor repair introduced by the unpublished 0.9.2. It now defaults to `false` (see the migration note above).
- **`anda_kip::loose_equal` is public** — The engine's `==`/`!=`/`IN` equality is exposed for downstream executors.

### 0.9.2 (unpublished, 2026-07-10) — folded into this release

Workspace-wide hardening driven by a full per-crate code review. All 13
crates were audited and fixed; ~60 regression tests were added. This version
was never published; entries contradicted by the follow-up review above are
annotated.

### Added

- **`AndaDB::close_collection`** — Closes a collection and releases its handle from the database registry so the collection can be reopened later; previously a closed collection's handle lingered forever and the name could never be reopened in-process.
- **Multi-dimension HNSW routing** — A collection with several HNSW indexes now routes `Search.vector` to the index whose dimension matches the query vector (new `Hnsw::dimension()` accessor); previously any vector search on such a collection always errored.
- **`BTree::try_range_query_ids` and `BTree::flush_with`** — Error-reporting range-query variant (type-mismatched filter values surface `DBError::Index` instead of a silent empty set) and a persist-callback flush that only advances the saved-version watermark after the external write succeeds.
- **Strict metadata authentication mode** — `EncryptedStoreBuilder::with_strict_metadata_auth()` rejects even genuine legacy (pre-auth) metadata; the default mode is now fail-closed against auth stripping (see Fixed) and logs a warning when it accepts legacy metadata.
- **Server operational controls** — `anda_db_server`: `REQUEST_TIMEOUT_SECS` (408 on expiry), `MAX_BODY_SIZE`, `SHUTDOWN_TIMEOUT_SECS` drain deadline. `anda_cognitive_nexus_server`: background auto-flush task (`FLUSH_INTERVAL_SECS`), `kip_logs` retention pruning (`LOG_RETENTION_DAYS`, default off), `SELF_PRINCIPAL_ID`, request timeout and body-limit knobs. Shard proxy: `X-Forwarded-For/-Host/-Proto` injection.
- **RangeQuery depth cap** — `RangeQuery::MAX_DEPTH` (64) with an iterative depth check; hostile deeply-nested filters return an error (or an empty result on the infallible path) instead of overflowing the stack.
- **Derive-macro trybuild UI tests** — Compile-pass and compile-fail coverage for generated code, including shadowed user type names and bare generic fields.

### Changed

- **Search and filter misuse now error instead of returning empty results** — `Search.text` without a BM25 index, `Search.vector` without a dimension-matching HNSW index, and filter values whose type does not match the B-Tree index key now return `DBError::Index`; previously all three silently returned empty result sets.
- **Hybrid search truncation keeps the most-relevant results** — With `Lt`/`Le` filters, result truncation now keeps the head of the RRF-ranked candidates; the tail-keeping strategy only applies to the pure-filter (id-ascending) path. Previously hybrid queries returned the *least* relevant `limit` documents.
- **KQL default result order is deterministic** — Solutions without `ORDER BY` are returned in ascending `EntityID` order (previously clause-insertion order), which also fixes cursor pagination skipping pages over unordered bindings.
- **KIP comparison semantics unified** — `==`/`!=` now use the same loose numeric/datetime comparison as the ordering operators (`3.0 == 3` is true); previously `3.0 == 3` was false while `3.0 <= 3` was true. *The "arrays/objects never compare equal" part was reverted by the follow-up review (structural equality again), and exact big-integer comparison landed there too.*
- **KIP aggregate integer semantics** — `SUM`/`MIN`/`MAX` over all-integer inputs return integers (i128 accumulation, no precision loss above 2^53); `SUM` of an empty set is integer `0`, `AVG` of an empty set is `null`.
- **KIP duplicate keys are parse errors** — Duplicate keys in concept matchers, `SET ATTRIBUTES`/`WITH METADATA` blocks, and nested JSON objects now fail with `KIP_1001` instead of silently keeping the last value; `SEARCH ... LIMIT 0` is likewise rejected at parse time.
- **`UPDATE` response `matched` counts pre-truncation hits** — `updated < matched` now signals `LIMIT` truncation; dangling `{id:}`/`(id:)` references fail fast with `KIP_3002` instead of matching an empty set.
- **Shard proxy refuses insecure exposure** — Listening on a non-loopback address without `API_KEY` now aborts startup unless `INSECURE_NO_API_KEY` is set; `backend_addr` must be an absolute `http://` URI; backend PostgreSQL failures return 503 instead of being misreported as 404, with a 5s negative cache and db-name pre-validation protecting the connection pool.
- **Server 500 responses are generic** — Internal error details go to logs; query-usage errors surfaced by the engine's new `DBError::Index` behavior map to 400.

### Fixed

- **Collection flush checkpoint vs. concurrent adds** — `flush` clamps the crash-recovery checkpoint below the smallest in-flight `add` (ids allocated but not yet in the bitmap), so a crash between id allocation and bitmap update can no longer permanently hide the document from `auto_repair_indexes`. *Superseded in this release by the allocation watermark plus the exclusive flush gate.*
- **`set_extension` persistence** — `set_extension`/`set_extension_with`/`set_extension_from_with` now bump the metadata version so extension data actually persists on the next flush; the prior test passed spuriously against the in-memory cache and has been rewritten to reconnect from storage.
- **Collection lifecycle races** — `delete_collection` vs. `open_collection` can no longer resurrect a zombie collection; `open_or_create_collection` serializes creation and falls back to open on `AlreadyExists`; `inner_drop_prefix` bumps `write_seq` so deleted objects stop being served from cache.
- **Grouped aggregation respects FILTER/NOT narrowing** — Group members are intersected with the narrowed bindings before aggregation, so `COUNT` no longer includes filtered-out members; grouped `FIND` also honors `ORDER BY ?group_var` (previously a silent no-op).
- **Row-wise UNION and sequential pattern joins** — Multi-variable `FIND` no longer keeps only the last covering relation: UNION branches with the same variable signature merge row-wise per KIP §3.4.7.3 (disjoint branches null-pad), and sequential dual patterns over the same variable pair perform a true row-level equi-join instead of an endpoint approximation that produced phantom solutions.
- **Cross-variable NOT anti-join** — `NOT` blocks referencing multiple outer variables prune per solution tuple instead of over-pruning by column; literal-predicate branches retain the `AnyPropositions` constraint.
- **`SET PROPOSITIONS` self-loop preflight** — Self-loops are rejected during validation, before any concept writes, honoring the documented reject-before-write contract; UPSERT preflight was hardened so all detectable failures reject before mutation (true rollback still requires a WAL and remains out of scope).
- **Cascade paths no longer swallow storage errors** — DELETE/UPDATE cascades propagate real storage failures (only "already gone" is tolerated) and removal counts reflect actual deletions; predicates containing `:` now round-trip through `EntityID`.
- **I64/F32 stored-document read-back** — Untyped CBOR deserialization restores non-negative integers as `U64` and `f32` as `F64`; validation and typed conversion now accept these read-back forms (mirroring the existing `Vector` compatibility branch), so such documents no longer fail to load after a flush.
- **JSON prefix escaping inside `FieldValue::Json`** — Strings embedded in `Json` values are `b64:`/`txt:`-escaped symmetrically with deserialization, so values like `"b64:AQID"` survive a human-readable round trip instead of being mangled into `Bytes`.
- **Deep-nesting stack overflow guards** — `FieldValue` recursive conversions enforce `MAX_CONVERSION_DEPTH` (128); the BM25 logical-query parser handles trailing-`)` floods iteratively with a 64-level nesting budget (an 8K-`)` input previously aborted the process); KIP nesting/input limits are now exported as public constants.
- **HNSW deletion repairs the graph** — Removing a node reconnects its former neighbors through neighbor-selection repair, preventing monotonic recall degradation over delete-heavy workloads (recall@10 after deleting 50% of nodes: 0.81 → 0.90 in the new regression test); tombstones persist with metadata so purge survives reload. *The repair now defaults to off and the per-layer tracker was removed again in this release.*
- **BM25 statistics consistency** — `avg_doc_tokens` updates are serialized under one lock so concurrent insert/remove can no longer leave a permanently skewed average; flush persists buckets before advancing the metadata version watermark (HNSW likewise).
- **B-Tree ghost keys after crash** — Empty postings persisted during a remove/flush crash window are treated as tombstones on load (skipped, marked dirty for self-heal), so reloaded trees no longer report keys with no documents; serialization failures during insert return errors instead of panicking.
- **Encrypted metadata auth stripping** — Metadata carrying an auth version but missing `auth_nonce`/`auth_tag` is rejected by default (previously it silently downgraded to legacy verification, allowing cross-path object moves and chunk-boundary truncation by an attacker with storage write access).
- **Sidecar store self-healing** — Corrupted (torn-write) sidecar metadata no longer permanently bricks a key: overwrite puts rebuild it; orphaned data objects (crash between data and meta writes) no longer fail whole `list` scans; `rename(from == to)` no longer deletes the object; concurrent multipart completes serialize per key.
- **`list_logs` remote panic** — `limit=0` (or an empty page) in `anda_cognitive_nexus_server` no longer panics the handler via `rt.last().unwrap()`; limits are clamped and cursors derived safely.
- **Shard proxy stale routing** — The PostgreSQL LISTEN reconnect path clears `db_cache` (missed NOTIFY events could route tenants to shards that no longer own them), with a TTL as a last line of defense; management mutations write and notify inside one transaction.
- **Server registry durability** — `anda_db_server` performs open/create I/O outside the registry lock (a slow S3 open no longer stalls all RPCs), keeps databases that failed to reopen in the registry for retry after restart, and refuses to start on a corrupted registry instead of silently overwriting it.
- **Derive-macro diagnostics and hygiene** — Bare generic fields produce a targeted compile error at the field span (instead of a misleading E0599); generated code uses fully-qualified paths so user types named `FieldType`/`Schema` no longer collide; `#[cbor(key)]` on `AndaDBSchema` top-level fields and container-level `#[unique]` are compile errors.

## [0.9.1] — 2026-07-05

### Changed

- **AES-GCM dependency migrated 0.10 → 0.11** — `anda_object_store` moved to the `aes-gcm` 0.11 `AeadInOut` API; no wire-format change.
- **Workspace dependency alignment** — Internal crate dependency requirements aligned to the `0.9.x` line.

## [0.9.0] — 2026-07-05

### Added

- **KIP v1.0-RC10 specification** — Per-command result shapes (columnar `FIND` result model, solution-set deduplication), `CURSOR` pagination for `EXPORT`, structural `(s, "p", o)` references for higher-order endpoints, `SEARCH PROPOSITION ... WITH TYPE` predicate semantics, `MERGE` source provenance chaining and "already merged" replay self-diagnosis, zero-hop path semantics, bare-variable `ORDER BY` keys, `System`/`Unsorted`/`Archived` operational domains in Genesis bootstrap.
- **EXPORT pagination** — `EXPORT` now supports `CURSOR` with deterministic, idempotent pages; each page is an independently valid capsule.
- **FILTER predicate-variable support** — FILTER expressions over predicate variables (`(?s, ?p, ?o)` patterns) evaluate per-binding without per-iteration cloning.
- **`handle_full_scan_matching`** — Supports the unconstrained `(?s, ?p, ?o)` proposition pattern for memory-metabolism operations (e.g., confidence-decay UPDATE).
- **`compare_order_key`** — Numeric, boolean, datetime-aware string, and null-last ORDER BY semantics matching KIP §3.5.
- **MERGE `diagnose_already_merged`** — Replay of an already-applied MERGE self-diagnoses when the source no longer exists but the target's `_merged_from` already records it.
- **Genesis bootstrap: operational domains** — `Unsorted`, `Archived`, and `System` domains created by Genesis.kip; `Commitment` added to key concept types; `committed_to`/`owed_to` added to key predicates.

### Changed

- **`QueryRelationRow` fields are `Option`** — Enables OPTIONAL left-join padded rows: unbound positions project `null` per KIP §3.4.7.2.
- **`ConceptPK`/`PropositionPK` Display emits valid KIP syntax** — `{id: "C:7"}` instead of `{id: Concept(7)}`, so error messages are directly reusable by self-correcting agents.
- **`$system` type corrected** — From `System` to `Person`, consistent with `$self`.
- **PRIMER degrades gracefully** — A nexus without `$self` still returns a complete domain map; `search_modes` advertises keyword-only capability out-of-band.
- **Multi-hop traversal capped** — Explicit hop bounds beyond 10 return `KIP_4002`; `{m,}` unbounded quantifier is soft-capped.
- **`instance_schema` meta-keys expanded** — Added `item_type` (for arrays), `enum`, and `default_value`; `Person.id` made optional.
- **SleepTask domain** — Moved from CapsuleCreate to Genesis bootstrap; `SleepTask` instances belong to the `System` domain.
- **Lightweight NOT/OPTIONAL sub-context** — `QueryContext::scoped_child` clones only variable bindings and shares the entity cache; `NOT` / `OPTIONAL` no longer clone the (potentially large) relation row sets, groups, or regex cache on every clause.

### Fixed

- **JSON `FieldValue`/`FieldKey` prefix disambiguation (breaking wire change)** — Human-readable serialization now uses explicit prefixes: `Bytes` is `"b64:<url-safe base64>"`, `I64` keys stay `"i64:<n>"`, and text that itself starts with a reserved prefix is escaped as `"txt:<original>"`. The old heuristic promoted *any* Base64-decodable string to `Bytes`, silently corrupting ordinary text like `"test"` on the JSON path (e.g. `anda_db_server` JSON requests). Malformed payloads after a prefix are now hard errors. CBOR encoding is unchanged.
- **Row-based FIND pagination over proposition-less rows** — The relation-row FIND path now paginates with a numeric offset cursor (same convention as the cartesian path). The previous cursor was anchored to the row's proposition id, which multi-hop paths, OPTIONAL-padded rows, and synthetic FILTER relations do not have — a page boundary landing on such a row silently truncated the result with no `next_cursor`.
- **Strict offset-cursor parsing** — The relation-row / cartesian FIND paths and predicate-variable pagination reject a cursor token that is not a plain decimal offset (`KIP_1001`) instead of silently restarting from page one and handing the client duplicate data.
- **Unconstrained `(?s, ?p, ?o)` scan capped** — The full-scan pattern rejects graphs with more propositions than the solution-materialization cap (`KIP_4002`) instead of materializing an unbounded row set; `LIMIT` only bounds projection, not the scan itself.
- **`LIMIT 0` rejected at parse time** — The engine's internal "no limit" sentinel is `0`, so `LIMIT 0` used to silently mean *unlimited* in `FIND`/`EXPORT`; the parser now requires a positive integer (omit `LIMIT` for unlimited).
- **`apply_order_by` JSON pointer construction** — Uses `DotPathVar::to_pointer()` so path components containing `/` or `~` are escaped and a bare-variable key maps to the whole value (`""`) instead of the `""` object key (`"/"`).
- **`reconcile_storage` concurrent-add guard** — The dead-id sweep only considers ids at or below the `max_document_id` snapshot taken before the storage listing, so a document added while the listing runs can no longer be mistaken for a dead id and dropped from the bitmap.
- **Response deserialization** — Custom `Deserialize` dispatches on `error` key presence so a response with both `error` and partial `result` always deserializes as `Err`, not silently as `Ok`.
- **Cross-variable FILTER join semantics** — `FILTER` comparing two different variables (e.g. `FILTER(?a.risk > ?b.risk)`) now evaluates per solution (join) instead of positionally zipping each variable's bindings, which silently returned wrong or empty results. Predicate-variable filters (`FILTER(?p != "…")`) narrow the covering proposition (`?link`) itself, so the memory-metabolism `UPDATE` idiom operates on the correct target set.
- **Multi-variable FIND column alignment** — When no single relation connects all projected variables, the solution set is materialized as their (capped) cartesian product so the columnar `FIND` result stays index-aligned across solutions per KIP §6.2.2; previously the columns could have mismatched lengths and could not be zipped back into rows.
- **Constant FILTER no longer loops** — A variable-free `FILTER` (e.g. `FILTER("a" == "b")`) is evaluated once and clears the solution set on `false`; the previous consume-based evaluator could loop indefinitely on it.
- **Disconnected-solution guard** — Cross-variable `FILTER` and cartesian `FIND` over disconnected variables are capped (`KIP_4002`) rather than materializing an unbounded product.
- **NOT variable scoping** — Only narrows outer-bound variables the NOT block actually references; unrelated variables are preserved intact.
- **OPTIONAL left-join padding** — Outer-bound entities without a match now receive padded rows (projecting `null` for unbound positions) instead of being silently dropped.
- **MERGE provenance chaining** — Source's own `_merged_from` entries are carried forward (duplicates dropped) so provenance survives chains of merges.
- **DELETE PREDICATE cascade** — Higher-order propositions referencing a deleted link are transitively removed; no dangling references.
- **Self-loop proposition error clarity** — Error message now explains the engine storage-model limitation and suggests reification.
- **PRIMER domain type performance** — Populates key schema types in O(#type definitions) instead of O(#members × #domains).
- **Striped document-level concurrency locks** — Added 128-stripe async lock set serializing `update`/`remove` per document id so concurrent mutations of the same document cannot race between index mutations and the versioned storage write, eliminating phantom index entries.
- **`Collection::reconcile_storage` maintenance API** — Full data-directory scan that recovers orphaned documents into the id bitmap and drops dead ids whose objects no longer exist; complements the bounded crash-recovery scan by covering gaps beyond large id discontinuities.
- **HNSW `removed_nodes` tombstone tracking and `purge_removed_nodes`** — Records removed node ids so the persistence layer can delete the corresponding on-disk node blobs during flush cleanup; without this, removed node files accumulated forever.
- **BM25 `store_metadata_with` atomic persistence** — Persist callback variant that only advances the saved-version watermark after the external write succeeds, preventing stale metadata on a failed object-store write.
- **`FieldValue::bytes_from` array coercion** — Accepts CBOR integer arrays in addition to byte strings so `Vec<u8>` and `[u8; N]` struct fields (whose serde serializers emit integer sequences) can populate `FieldType::Bytes` fields.
- **`json_to_cbor` helper** — Replaces the panicking `Cbor::serialized(&obj).expect(...)` path for `FieldValue::Json` with a total conversion function.
- **Derive macro auto-imports schema types** — Added `schema_crate_path()` resolution so `#[derive(AndaDBSchema)]` and `#[derive(FieldTyped)]` import `Schema`, `FieldType`, `FieldKey`, etc. through the correct crate path; callers no longer need explicit `use` statements.
- **CJK tokenizer detection expanded** — `Script::Cjk` now also matches Japanese kana and Hangul syllables alongside Han ideographs, so mixed Japanese/Korean text routes correctly to the CJK tokenizer pipeline.
- **HNSW `ef_search` capped** — `search_layer` caps the user-supplied top-k against `MAX_EF_SEARCH` so a large `Query::limit` cannot force an arbitrarily expensive beam search.
- **BTree bucket size drift** — Unified `posting_entry_size` to account for the field-value key's serialized size in every bucket-size estimate (create, migrate, remove-last, compaction); long string keys previously caused buckets to overshoot `bucket_overload_size`.
- **`FieldValue::deserialized` ownership** — Takes `&self` instead of consuming `self`, allowing reuse of the same value for multiple deserialization targets.
- **Re-insert safety** — HNSW `add` / `insert` clears any pending tombstone for the id so a re-inserted document does not have its new node blob deleted by a stale `removed_nodes` entry.

## [0.8.4] — 2026-06-26

### Added

- **Resource-exhaustion guards** — Added structural complexity validation for runtime field values, query filters, BM25 logical queries, searchable text extraction, KIP parsing input, and HNSW public configuration limits.
- **Authenticated encrypted object metadata** — Added AES-GCM authentication for encrypted object sidecar metadata and chunk associated data so swapped or tampered encrypted payload metadata is rejected, including copy/rename metadata rebinding.

### Changed

- **Workspace crates prepared for 0.8.4** — Bumped `anda_db`, `anda_db_schema`, `anda_db_hnsw`, `anda_db_tfs`, `anda_kip`, `anda_object_store`, and `anda_cognitive_nexus` to `0.8.4` for the new hardening release.
- **Object store dependency updated** — Updated `object_store` from `0.13` to `0.14` and filled default extension metadata in wrapper object-store responses.
- **Server and shard proxy request validation tightened** — Rejected empty API keys, required explicit `Authorization: Bearer <key>` headers, and ignored client-supplied shard headers in favor of server-side/path routing metadata.

### Fixed

- **Read-only extension mutation checks** — Enforced read-only mode for database and collection extension save/remove operations.

## [0.8.3] — 2026-06-19

### Added

- **Integer schema map keys** — Added `FieldKey::I64`, integer wildcard map support via `I64_WILDCARD_KEY`, and signed-integer `Map<I64, T>` / `BTreeMap<i64, T>` schema inference.
- **CBOR integer-keyed nested schemas** — Added `#[cbor(key = N)]` support to `FieldTyped` so nested CBOR-native structs can model integer map labels while keeping schema validation aligned with `cbor2` serialization.

### Changed

- **Workspace crates prepared for 0.8.3** — Bumped `anda_db`, `anda_db_schema`, `anda_db_derive`, and `anda_cognitive_nexus` to `0.8.3`, refreshed schema/derive documentation, and added `cbor2` derive test coverage for integer-keyed CBOR maps.
- **Developer fix target formats first** — Updated `make fix` to run `cargo fmt --all` before applying clippy fixes.

## [0.8.2] — 2026-06-14

### Changed

- **Workspace crates aligned for the 0.8.2 release** — Bumped the published Rust crates to `0.8.2` and kept internal workspace dependency requirements on the matching `0.8` line.
- **Repository metadata normalized** — Updated Cargo package repository and homepage URLs from the old `anda_db` path to the canonical `anda-db` GitHub repository path.
- **Canonical CBOR encoding consolidated on `cbor2`** — Switched index key and virtual-field encoding paths to call `cbor2::to_canonical_vec` directly.
- **Index runtime stats refreshed consistently** — Reused live counter overlays for BM25 and HNSW metadata/stat snapshots so callers observe current element, search, bucket, document, and token statistics.
- **BM25 query execution streamlined** — Reused per-token dedup buffers and merged conjunctive scores during intersection to reduce avoidable allocations and passes.

### Fixed

- **B-Tree posting size accounting** — Reworked existing-posting append and bucket-migration accounting to avoid repeated full-posting measurement while preserving exact source-bucket size updates at CBOR size boundaries.
- **Storage streaming writer sendability** — Made `Storage::stream_writer` return a `Send` async writer so callers can hold it across await points and spawned tasks.
- **Zstd streaming decompression edge cases** — Prevented oversized preallocation for small `max_size` limits and returned an error for truncated frames instead of spinning without progress.
- **HNSW entry-point repair** — Repaired dangling persisted entry points even when the entry id is `0`, treating node id 0 as valid rather than as an unset sentinel.

## [0.8.1] — 2026-06-13

### Added

- **Python binding close API** — Added an idempotent async `PyAndaDB.close()` method so Python clients can explicitly flush and close file-backed Cognitive Nexus stores.
- **CBOR-first Anda DB server RPC API** — Added the `anda_db_server` 0.2.0 RPC surface with root/database-scoped dotted methods, JSON fallback, content negotiation, `GET /` health info, structured HTTP error envelopes, and explicit database lifecycle methods.
- **Server database registry and lifecycle management** — Added multi-database registration, restart-time auto-reopen from primary database extension metadata, per-database background flush tasks, and graceful close/shutdown handling.
- **Quality-assurance test infrastructure** — Added crash-consistency fault injection, on-disk format compatibility fixtures, B-Tree/BM25 property tests, HNSW recall floors, and KIP parser fuzz/proptest coverage.
- **Regression coverage for server RPC and Python binding behavior** — Added HTTP integration and Python tests for server CBOR/JSON/auth/lifecycle behavior, parameter conversion failures, nested parameters, and close idempotency.

### Changed

- **Python binding moved to the 0.3 line** — Bumped `anda_cognitive_nexus_py` to `0.3.0`, updated it to depend on the `0.8` Rust crates, and switched the Python package metadata to derive its version from the binding crate manifest.
- **Python wheel build profile clarified** — Added a `release-py` profile for PyO3 extension wheels and pointed maturin at the binding crate manifest.
- **Anda DB server API modernized** — Replaced the legacy method-name payload handlers with focused `api`, `encoding`, `error`, and `state` modules; updated the README around the new CBOR-first protocol and `local --path` CLI usage.
- **Testing workflow documented and instrumented** — Added testing standards documentation, Makefile coverage targets, and an informational CI coverage job that uploads LCOV artifacts without gating releases.
- **Workspace crate versions aligned for the 0.8 line** — Bumped the supporting database, schema, index, object-store, server, and Cognitive Nexus crates to matching `0.8.x` dependency requirements for the 0.8.1 release train.
- **CBOR stack migrated to `cbor2`** — Replaced direct `ciborium` usage with `cbor2`, updated CBOR encoding/decoding and serialized-size accounting across storage, B-Tree, BM25, HNSW, schema, server, and sidecar code, and updated `ic_auth_types` to the 0.9 line.
- **Developer guidance refreshed for the cbor2-era APIs** — Updated repository agent instructions, docs, README snippets, and the AndaDB skill reference to avoid outdated `ciborium` and removed `cbor_size` examples.

### Fixed

- **Safer Python parameter handling** — Replaced panic-prone JSON string round-tripping with direct JSON-compatible Python value conversion and clear `ValueError` failures for unsupported values, non-finite floats, non-string keys, and excessive nesting.
- **Lossless server parameter decoding** — Kept CBOR and JSON RPC params in their original wire format until typed handler decoding, avoiding lossy cross-format conversion for CBOR-only values such as byte strings.
- **Negotiated server error responses** — Returned authentication, parsing, validation, not-found, conflict, precondition, payload-too-large, and internal failures as structured RPC error envelopes in the negotiated response encoding.
- **Python extension import/build robustness** — Made logger initialization non-fatal when a host process already installed a logger, added PyO3 macOS extension link arguments, and documented the correct module import path in the Python README.

## [0.8.0] — 2026-06-11

### Added

- **KIP mutation primitives** — Added `EXPECT VERSION` optimistic concurrency guards for `UPSERT`, pattern-matched `UPDATE` statements with numeric update expressions, and `MERGE CONCEPT` support for atomic entity consolidation.
- **KIP recall and portability commands** — Extended `SEARCH` with retrieval modes (`keyword`, `semantic`, `hybrid`) and score thresholds, and added `EXPORT` for serializing matched knowledge into idempotent UPSERT capsules.
- **Commitment capsule** — Added the `Commitment.kip` capsule and updated built-in capsule metadata so agents can model durable commitments alongside events and people.
- **Cognitive Nexus KIP execution coverage** — Implemented KML/KQL/META support for the expanded KIP surface, including update execution, merge handling, search scoring, export generation, and version-conflict reporting.
- **Regression coverage for KIP and Cognitive Nexus behavior** — Added parser and executor tests for optimistic concurrency, update expressions, merge semantics, search modes, export capsules, and the split database implementation.

### Changed

- **Workspace crates moved to the 0.8 line** — Bumped `anda_db`, `anda_kip`, and `anda_cognitive_nexus` to `0.8.0`, and updated dependent workspace crates to require the matching `0.8` APIs.
- **Cognitive Nexus database implementation split by responsibility** — Replaced the monolithic `db.rs` with focused modules for KML execution, KQL execution, proposition matching, META commands, shared database setup, and tests.
- **KIP specification and tool schemas refreshed** — Updated the specification, syntax guide, self/system instructions, and function definition JSON files to describe the RC KIP semantics and the new read/write command set.
- **System metadata semantics clarified** — Documented reserved engine-maintained `_` metadata fields, versioning behavior, and protected-scope constraints for write operations.

### Fixed

- **Safer endpoint matching syntax** — Tightened embedded endpoint clause handling so nested concept/proposition endpoints remain unnamed, with explicit guidance for binding endpoints through separate clauses.
- **More robust query and mutation behavior** — Hardened Cognitive Nexus helper/type paths around KIP execution, protected scopes, cache invalidation, and proposition matching while preserving concurrent read and exclusive write semantics.
