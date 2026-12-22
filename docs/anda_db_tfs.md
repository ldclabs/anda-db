# anda_db_tfs - Full-Text Search Engine for AndaDB

[中文版](anda_db_tfs.zh.md)

`anda_db_tfs` is the embedded full-text search component of [AndaDB](../README.md). It implements the classic **Okapi BM25** ranking algorithm and is designed for long-term textual memory in AI agents. It is written in Rust, thread-safe, and has few dependencies. It can be used on its own or reused directly by the upper-layer database as the `anda_db::BM25` index.

---

## 1. Design Goals

| Goal                                       | Implementation                                                                                           |
| ------------------------------------------ | -------------------------------------------------------------------------------------------------------- |
| Embedded, zero external services           | A library; no search server required                                                                     |
| Friendly to mixed Chinese and English text | English stemming, Jieba segmentation, or any other `Tokenizer`                                           |
| Small incremental writes                   | Documents are partitioned into **buckets** of bounded size; a flush writes only the ones that changed    |
| Concurrent use                             | Searches share the index; a mutation takes it exclusively for microseconds, after tokenizing its text    |
| Small memory footprint                     | Postings of 8 bytes, variable-length integers on disk                                                    |
| Boolean queries                            | `AND / OR / NOT` syntax with parentheses for agent retrieval                                             |

---

## 2. Algorithm: Okapi BM25 at a Glance

For a multi-term query `q`, the score of document `d` is:

$$
	ext{score}(d, q) \;=\; \sum_{t \in q} \text{idf}(t) \cdot \frac{tf_{t,d}\,(k_1 + 1)}{tf_{t,d} + k_1\!\left(1 - b + b \cdot \dfrac{|d|}{\text{avgdl}}\right)}
$$

- $tf_{t,d}$: the number of times term $t$ appears in document $d$.
- $|d|$: the total number of tokens in document $d$; $\text{avgdl}$ is the average document length across the corpus.
- $\text{idf}(t) = \ln\!\left(1 + \dfrac{N - df_t + 0.5}{df_t + 0.5}\right)$, the classic Okapi IDF smoothing formula.
- The hyperparameters $k_1$ and $b$ are configured through `BM25Params`, with defaults `k1=1.2` and `b=0.75`.

Before scoring, the library defensively clamps user-provided parameters: `k1` is clamped to `[0, 1000]`, and `b` to `[0, 1]`; non-finite inputs fall back to the defaults to avoid generating `NaN` or `inf`.

---

## 3. In-Memory Data Structures

```text
BM25Index
├── name, tokenizer, config
└── RwLock<State>
    ├── docs       doc_id -> (bucket_id, slot)
    ├── buckets    BTreeMap<bucket_id, Bucket>
    │     ├── ids      slot -> doc_id
    │     ├── lengths  slot -> token count, 0 once the document is removed
    │     └── terms    token -> [(slot, term frequency)], ascending slots
    ├── total_tokens, stats
    └── manifest, saved_version      // what the last flush committed
```

A **bucket** is a complete inverted index over some of the documents. Within it, documents are numbered by *slot* in insertion order, so a posting takes 8 bytes whatever the size of the document ids.

- A posting list has one entry per document that contains the token. The document frequency of a token is the sum of its list lengths over all buckets.
- Removing a document drops its postings at once and leaves its slot empty. Slots are reclaimed when the bucket is next written or compacted.
- `docs` finds the bucket and slot of a document, so a removal touches one bucket only.

---

## 4. Buckets

`BM25Config.bucket_overload_size` (default `512 KiB`, at least 64 bytes) is the encoded size at which a bucket stops taking new documents. `insert` adds to the newest bucket, or opens the next one when that is full; a bucket therefore exceeds the limit by at most one document. This bounds what a flush writes:

| Change               | Buckets rewritten                                     |
| -------------------- | ----------------------------------------------------- |
| Add documents        | The newest, plus those that were filled               |
| Remove a document    | The one that holds it                                 |
| Update a document    | The one that held it and the newest                   |

Neither the size of the index nor the frequency of the words matters. (Up to 0.14, buckets were split by *token*. One new document touched the postings of all its words, which were spread over most of the index, and a frequent word made its bucket grow without limit.)

Between two flushes the size of a bucket is an estimate. A flush measures it exactly.

### 4.1 Joining buckets

Removals leave buckets sparse. A flush drops the empty slots of the buckets it writes and joins those that fit into the limit together, so repeated updates do not leave a trail of small objects. It never rewrites a bucket that did not change.

`compact_buckets()` does the same for all buckets. It is only worth calling after many removals, or after raising the limit. It returns `(old_count, new_count)`; repeating it changes nothing, and its result becomes durable with the next flush.

---

## 5. Concurrency Model

- Any method may be called from any thread. Searches share one `RwLock` and see a consistent index for the whole query. `insert`, `remove`, `purge_ids` and `compact_buckets` take it exclusively. Text is tokenized before the lock is taken, which is most of the work of a mutation.
- The caller must keep a flush from overlapping mutations, compaction and other flushes for the entire async call. The exclusive operation lease of `anda_db`'s `Collection` does this. No lock is held while a callback runs.
- One writer per durable index is a deployment contract.
- A search reuses its score array across buckets and keeps the best `top_k` hits as it goes. It also stores a posting-list reference per query token and bucket.
- `search_scoped` reads membership, lengths and postings under one read lock. A `PreparedScope` caches a bitmap per participating bucket and remaps its IDs after compaction or reopening. Prepare it again if any document in the scope changes.

---

## 6. Persistence Layout

One index consists of **one metadata blob** plus **bucket blobs**. The caller stores them in files, object storage or any other backend.

```text
<root>/
  metadata                # CBOR-encoded BM25Metadata (carries the bucket manifest)
  buckets/
    b_0_7                 # encoded bucket, addressed by (bucket_id, generation)
    b_1_9
    b_2                   # generation 0: written before manifests existed, read-only
    ...
```

Bucket objects are **immutable once referenced**: a flush writes each changed bucket to a fresh `(bucket_id, generation)` object, and the manifest in the metadata is the loader's single source of truth.

### 6.1 `BM25Metadata`

```rust
pub struct BM25Metadata {
    pub name: String,
    pub config: BM25Config,
    pub stats: BM25Stats,          // version / counts / timestamps / watermarks
    /// Bucket manifest: bucket_id -> generation of the current durable object.
    pub buckets: BTreeMap<u32, u64>,
}
```

### 6.2 Bucket encoding

A bucket starts with the byte `1`, followed by LEB128 integers and token bytes:

```text
documents, then per document: zigzag(id - previous id), token count
tokens,    then per token:    byte length, bytes, postings,
                 per posting: (slots skipped since the previous) * 2 + more,
                              frequency - 2 if `more`, else it is 1
```

Most postings take one byte. The loader checks counts, slots and strings and rejects a bucket if a document's term frequencies do not add up to its stored length. When converting legacy buckets, it recomputes lengths from the surviving postings.

Buckets written by releases before 0.15 are CBOR maps, which never start with that byte. They are split by token, so the loader reads all of them, rebuilds buckets split by document, and the first flush replaces every old object. **Older releases cannot read the new buckets** and fail to open the index.

### 6.3 Incremental flush

```rust
let outcome = index.flush_with(
    now_ms,
    8,                       // buckets written at the same time
    |metadata| commit(metadata),
    |object, bytes| write(object.bucket_id, object.generation, bytes),
).await?;
for object in &outcome.obsolete {
    // best-effort: delete the objects the new manifest no longer references
}
```

- Each dirty bucket is encoded just before it is written, so at most `concurrency` encoded buckets are in memory.
- The generation is this flush's metadata version, so committed objects are never changed in place.
- The metadata is written **last**. That single write is the atomic commit point: a crash or error before it leaves the previous snapshot intact, and a retry may reuse the generation; after it, the replaced objects are garbage and are returned in `FlushOutcome::obsolete`.
- Without changes a flush calls nothing and returns `saved == false`. `has_pending_flush()` tells in advance.
- `flush(writer, now_ms, f)` is the same with a `Write` for the metadata and one bucket at a time.

### 6.4 Loading

```rust
let index = BM25Index::load_all(tokenizer, metadata_reader, 8, |object| async move {
    read_bucket(object).await   // Ok(None) if the object does not exist
}).await?;
```

`load_all` reads the objects of the manifest, up to `concurrency` at a time, and fails if one is missing. Metadata of the oldest releases has no manifest; the loader then probes the ids `0..=max_bucket_id` at generation `0` and tolerates holes.

---

## 7. Query Language

`search_advanced(query, top_k, params)` accepts boolean expressions, and `QueryType::parse` turns the input string into an AST:

```text
or    := and ( "OR" and )*
and   := not ( "AND" not )*
not   := "NOT" not | terms
terms := ( word | "(" or ")" )+
```

Precedence is `OR < AND < NOT`. The operators are case-sensitive whole words: `a and b` is three search words, and `NOT NOT a` is `a`. They need no space next to a parenthesis: `a AND NOT(b)` is `a AND NOT b`. Key properties:

- **Multi-term queries default to OR**: `"quick fox"` and `"quick OR fox"` return the same results in `search` and `search_advanced`. A group next to words is one more OR operand: `rust (async AND tokio)` is `rust OR (async AND tokio)`.
- **Score merging**: `AND` and `OR` sum the BM25 scores of the operands a document matched. `NOT` only filters; documents that match nothing but a `NOT` score `0`.
- **Forgiving syntax**: user input can be passed on directly. An operator without an operand is an ordinary word, a surplus `)` is ignored and a missing one is implied. An empty group matches nothing, so `a AND ()` returns nothing.
- **Limits**: a query may have 8 KiB, 64 nested groups or `NOT`s, and 512 operands. `try_search_advanced` and `QueryType::try_parse` report a query beyond them; `search_advanced` returns an empty result.
- **Tokenization belongs to the tokenizer**: the parser preserves case and tokenizes every operand on its own. An OR of terms merges the resulting tokens, never the raw text.
- **Execution**: AND evaluates its rarest operand first, bucket by bucket, and the others only look at what is left. Under `try_search_in_ids` document frequencies remain those of the whole index. IDFs are computed once per query, with `ln_1p` for numerical stability.
- **`NOT` works on any index size**: a complement is a bitmap per bucket, so `NOT a` and `a OR NOT b` have no document limit.

Example:

```rust
let hits = index.search_advanced(
    "(brown AND fox) AND NOT (rare OR sleeps)",
    10,
    None,
);
```

OR normalization flattens nested ORs and merges their direct token operands even
when AND/NOT branches are present. Duplicate normalized tokens contribute once
within that OR; redundant OR parentheses do not change scores. Complex branches
still contribute their own scores.

---

## 8. Tokenizers

All tokenizers implement `tantivy_tokenizer_api::Tokenizer`:

| Function                                                      | Role                                                                                          |
| ------------------------------------------------------------- | --------------------------------------------------------------------------------------------- |
| `default_tokenizer()`                                         | Splits at everything that is not alphanumeric, then lower case and English stemming           |
| `jieba_tokenizer()`                                           | Also segments words with Chinese, Japanese or Korean characters (requires the `jieba` feature) |
| `TokenizerChain::builder(base).filter(f1).filter(f2).build()` | Wraps any other tokenizer and filters, for example those of the `tantivy` crate               |
| `collect_tokens(tok, text, only)`                             | Counts the tokens of a text; with `only`, just those among its keys                           |

`jieba_tokenizer()` splits text the same way first. A word without CJK characters goes through the same steps as in `default_tokenizer()`; one with them is replaced by its Jieba search-mode segments: `"北京市东城区长安街"` gives `北京`, `北京市`, `京市`, `东城`, `东城区`, `城区`, `长安`, `长安街`. The segments keep their offsets in the text and share the position of the word.

Words of 32 or more **bytes** (not characters) are dropped, before the case conversion. `collect_tokens` also drops tokens of a single byte, which removes isolated ASCII letters and digits; a Chinese character has at least 3 bytes.

> **Tokens are part of the index format.** A document is found, and removed efficiently, only if its text still splits into the tokens that were indexed. The two built-in tokenizers produce what the `tantivy` pipeline of earlier releases produced. `frostem` (stems) and `jieba-rs` (segments) decide the tokens, so update them only if the token tests in `src/tokenizer.rs` still pass. `frostem` releases a new minor version whenever any language changes and is pinned to one in the workspace manifest.

---

## 9. Error Handling

```rust
pub enum BM25Error {
    Generic       { name: String, source: BoxError },
    Serialization { name: String, source: BoxError },
    AlreadyExists { name: String, id: u64 },
    TokenizeFailed{ name: String, id: u64, text: String },
}
```

`Generic` is used for errors returned by I/O closures, for missing bucket objects and for queries that exceed the limits of `try_search_advanced`; `Serialization` for metadata or buckets that cannot be read; `AlreadyExists` and `TokenizeFailed` occur during `insert` (`TokenizeFailed` carries at most the first 256 bytes of the document text).

---

## 10. Configuration and Tuning

```rust
let cfg = BM25Config {
    bm25: BM25Params { k1: 1.5, b: 0.6 },
    bucket_overload_size: 1024 * 1024,     // 1 MiB
};
let index = BM25Index::new("mem".into(), jieba_tokenizer(), Some(cfg));
```

Tuning guidance:

- **`k1` in [1.2, 2.0]**: for shorter documents with denser keywords, increasing it slightly can amplify the effect of high-frequency terms.
- **`b` in [0.5, 0.9]**: choose `0.75` to `0.9` when document lengths vary significantly; drop closer to `0.5` when most documents are similar in length.
- **`bucket_overload_size`**: a flush after a small change writes one or two buckets of this size. Smaller values (for example `64 KiB`) make frequent checkpoints cheaper; larger ones (for example `2 MiB`) mean fewer objects to read when loading, a slightly smaller index, and faster searches for rare words.

---

## 11. Testing and Benchmarks

Test coverage includes:

- `cargo test -p anda_db_tfs --all-features`
- `cargo test -p anda_db_tfs`
- `cargo test -p anda_db_tfs --features full --example tfs_demo`
- Correctness of insert / remove / search, damaged buckets, conversion of older buckets, what a flush writes, compaction, query parsing, the exact output of the tokenizers, and a model-based property test with updates and restarts.

Benchmarks: `cargo bench -p anda_db_tfs --features full --bench tfs_tokenizer` and `cargo bench -p anda_db_tfs --features full --bench tfs_index`. The latter covers scoring, mutations, load/flush, compaction and mixed Chinese text. Earlier measurements are in [the review record](anda_db_tfs_review.md).

---

## 12. Quick Start

```rust
use anda_db_tfs::{BM25Index, default_tokenizer};

let idx = BM25Index::new("notes".into(), default_tokenizer(), None);
idx.insert(1, "The quick brown fox jumps over the lazy dog", 0).unwrap();
idx.insert(2, "A fast brown fox runs past the lazy dog",     0).unwrap();
idx.insert(3, "The lazy dog sleeps all day",                 0).unwrap();

for (id, score) in idx.search("fox", 10, None) {
    println!("doc {id}: {score:.3}");
}

for (id, score) in idx.search_advanced("(brown AND fox) AND NOT sleeps", 10, None) {
    println!("doc {id}: {score:.3}");
}
```

Persisting to the local filesystem uses the tested [`write_atomic` helper](../rs/anda_db_tfs/examples/support/atomic_file.rs). It creates a temporary file beside the target, writes and syncs it, renames it atomically, and syncs the directory on Unix. If a crashed process left the first temporary name behind, the helper advances its sequence until it creates a fresh file; it never deletes an existing temporary file that could belong to another writer. The complete runnable adapter is in [`tfs_demo`](../rs/anda_db_tfs/examples/tfs_demo.rs).

```rust
use std::{fs, path::{Path, PathBuf}};
use anda_db_tfs::{BoxError, BucketObject};
// Import write_atomic from the linked helper into your application.

fn bucket_path(object: BucketObject) -> PathBuf {
    format!("./idx/b_{}_{}.bin", object.bucket_id, object.generation).into()
}

fs::create_dir_all("./idx")?;
let outcome = idx.flush_with(
    now_ms,
    4,
    |bytes| std::future::ready(
        write_atomic(Path::new("./idx/metadata.cbor"), &bytes)
            .map_err(BoxError::from)
    ),
    |object, bytes| std::future::ready(
        write_atomic(&bucket_path(object), &bytes).map_err(BoxError::from)
    ),
).await?;
for object in outcome.obsolete {
    let _ = fs::remove_file(bucket_path(object));
}

let idx = BM25Index::load_all(
    default_tokenizer(), fs::File::open("./idx/metadata.cbor")?, 4,
    |object| std::future::ready(match fs::read(bucket_path(object)) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err.into()),
    }),
).await?;
```

Never open the committed metadata with `File::create` before flush: a clean flush invokes no callback, so that would leave an empty file. `flush<W: Write>` writes and flushes its writer but cannot supply atomic replacement or filesystem durability on its own. A metadata callback with an uncertain outcome requires reopening from durable state.

---

## 13. Usage Notes

1. **Removal wants the original text**: `remove(id, text, now_ms)` tokenizes the text to find the document's postings. If those do not add up to the document's token count (wrong text, or a changed tokenizer), it reads the whole bucket that holds the document: still correct, but slower. When the text is lost, use `purge_ids(&BTreeSet<u64>, now_ms)`, and pass all ids in one call: it reads each affected bucket once.
2. **`top_k = 0`** returns an empty result.
3. **Flush coordination**: the crate does not serialize flushes. See [§5](#5-concurrency-model).
4. **Embedded-only**: this library is intended for in-process embedding inside AndaDB and does not provide HTTP or gRPC services. For remote access, use `anda_db_server` or `anda_db_shard_proxy`.

---

## 14. References

- Robertson & Zaragoza. *The Probabilistic Relevance Framework: BM25 and Beyond*, 2009.
- [`tantivy_tokenizer_api`](https://docs.rs/tantivy-tokenizer-api) - tokenizer trait.
- For regression cases and design discussion, see `rs/anda_db_tfs/src/bm25/tests.rs` and `tests/regressions.rs`.
