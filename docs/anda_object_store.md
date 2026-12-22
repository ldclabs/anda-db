# anda_object_store

[中文版](anda_object_store.zh.md)

`MetaStore` adds logical metadata and conditional updates to an `ObjectStore`.
`EncryptedStore` adds chunked AES-256-GCM encryption and uses the same commit
protocol. Choose one wrapper; nesting both usually adds redundant metadata I/O.

## Storage layout and commit protocol

```text
meta/<key>             CBOR metadata: the logical object's commit point.
                       Holds the payload itself for an object of at most 16 KiB
gen/<key>.<id>         payload of a larger object, immutable once published
gen/<key>/<id>         the same, as written before 0.15
data/<key>             legacy payload for metadata without a generation
```

A put of a small object is one backend write: its metadata document carries the
payload, so there is no second object to write, read or clean up. A put of a
larger object writes a new generation, publishes its metadata, then removes the
replaced payload best-effort. `with_inline_limit(bytes)` on either builder
changes the 16 KiB limit; `0` gives every object its own payload, as before
0.15. Reads accept both forms at any setting. Multipart uploads, and puts that
carry attributes or tags, always get their own payload. The inline limit is
capped at half of `max_metadata_bytes`. If the payload and metadata together
exceed the byte budget, the payload is stored separately. Copying or renaming
an inline object also respects the current inline limit.

Every generation path is fresh, so payload puts,
copies and multipart uploads write it in overwrite mode with a single request:
no existence probe, no conditional create and no collision retry. The 128-bit
random salt plus the process sequence below make a collision negligible, and
the single-writer contract rules out a foreign writer on the same key.

Multipart allocates and registers a fresh ID, then starts the backend upload
directly. It does not persist an empty reservation object, so abort and setup
failure cannot leak placeholders or add an extra version. Metadata remains the
logical commit point in every case.

New generation IDs contain a 16-digit hexadecimal millisecond timestamp, a
32-digit random salt (128 bits), and a 16-digit process-wide monotonic sequence.
The sequence prevents reuse within the process even if the clock moves backward
or the random source repeats. Randomness separates independent processes.
Readers and GC also recognize the older `<16 hex>-<8 hex>` form. Both formats
require hexadecimal characters.

The stored generation starts with a dot when the payload is a sibling of the
other keys' payloads, `gen/<key>.<id>`. Until 0.15 each key had a directory of
its own instead. A file system backend does not remove directories, so every
deleted key left an empty one behind; AndaDB creates and deletes a mutation
intent per update, which made that one directory per update. Generations without
the dot are still read, replaced and collected, and new writes still use that
form for a final path segment longer than 180 bytes, because file systems limit
a name to 255. Directories left by older versions are not removed. Delete them
while the store is closed: `find <root>/gen -type d -empty -delete`.

A failure before metadata publication leaves the previous committed object
readable. A failure after publication may mean the new write took effect even
though the caller received an error. When a metadata put or delete returns an
error after reaching the backend, that key is evicted from the shared metadata
cache and the next lookup reloads the backend's committed state. If the future
is cancelled instead, a synchronous drop guard cannot run the async per-key
eviction, so it invalidates the whole cache. Successful operations update only
their own key.

Readers resolve a commit point and read its immutable payload. If that payload
has been replaced and reclaimed, `get`, range reads and copy resolve the key again
and retry on `NotFound`. A newer commit in the cache is used directly, without
waiting for a writer of the key; otherwise the backend is read. The retry repeats
only while the key's commit keeps changing, so a read that races several
overwrites does not report an existing object as missing. A key deleted
meanwhile is evicted and reported as `NotFound`, and other refresh failures leave
the cache untouched. This is not a general network retry policy. Older payloads are reclaimed, so historical
version addressing is unavailable.

A HEAD request (`get_opts` with `head`; a range is ignored) is answered from the commit
point alone, without a payload request, once its logical timestamp is known.
It therefore does not prove that the payload is still present and returns no
backend attributes; like listings, it reports the logical object, which exists
iff its commit point does. Pre-0.10 documents still consult the legacy payload,
whose backend timestamp they report.

## Concurrency and conditional operations

Clones of a wrapper share their metadata cache, per-key compute locks and
in-flight generation registry. The backend itself need not implement `Clone`.
Separately built wrappers do not automatically share this coordination, even if
they are in the same process.

Use one coordinated writer per logical store. Within a shared wrapper instance,
mutations of the same key are serialized, and every commit, reload and eviction
of a key happens inside its per-key section. A cached commit point is therefore
the committed truth for that instance: puts, copies and deletes resolve the
current document from the cache when it holds the key and read the backend only
on a miss. Across independent instances,
`PutMode::Create` on an absent commit point is arbitrated by the backend's
conditional metadata put. Cross-instance `Overwrite`, `Update` and GC require
external single-writer coordination.

The wrappers do not emulate a backend conditional write. A backend without
conditional metadata puts therefore cannot provide cross-instance logical
`Create`; use external coordination when that operation is required.

- `Create` never replaces an existing commit point, even if its metadata cannot
  be decoded or validated. A wrong encryption key or changed resource limits
  must not turn an existing object into an absent one. Explicit `Overwrite` may
  rebuild invalid metadata; its untrusted pointer is never followed for cleanup.
- `Update` requires the current logical ETag, checked against the committed
  document inside the per-key section. Invalid or absent metadata cannot satisfy
  it. `UpdateVersion::version` is rejected.
- `if_match`, `if_none_match`, and date conditions are evaluated against the
  logical object. ETag conditions take precedence over their corresponding date
  conditions, as in `GetOptions::check_preconditions`.
- `GetOptions::version` returns `NotSupported`; results expose `version: None`.
- Rename is copy-then-delete, not a multi-key atomic transaction. Self-rename
  validates existence and mode without deleting the object.

Conditional copy/rename checks the target commit point before copying any payload.
An existing target therefore fails without allocating a garbage generation. A
small source has no payload to copy and skips the check. The
final conditional metadata put still arbitrates a target created after this check.

### Logical ETags

An ETag is an opaque **commit identity**, not a content checksum. New writes,
copies and renames calculate padded URL-safe Base64 of
`SHA3-256("anda_object_store.commit.v2:" || generation)`.
No full payload hash is needed to mint the token. Identical bytes in successive
commits have different ETags, preventing stale tokens from surviving an A → B → A
rewrite. Conditional operations continue to accept existing metadata's older
payload-derived ETags as opaque strings. Do not recalculate ETags from content.

`MetaStore` does not authenticate payload bytes. `EncryptedStore` verifies
ciphertext through AES-GCM chunk tags and authenticates its sidecar separately.

## Metadata formats and compatibility

Metadata uses compact CBOR and `cbor2` serialization. Common fields are:

| Field | Meaning |
| --- | --- |
| `s` | Logical size in bytes |
| `e` | Optional opaque logical ETag |
| `g` | Optional generation: identity of the commit and pointer to its payload; absent means legacy `data/<key>` |
| `p` | Optional payload of a small object, encrypted by `EncryptedStore`; no `gen/` object exists |
| `m` | Optional commit timestamp in Unix milliseconds |
| `o`, `v` | Legacy backend ETag/version fields |

`MetaStore` no longer writes absent `o`/`v`. Encrypted metadata retains them in
its serialization because older authentication AAD includes them. Encryption
adds these fields:

| Field | Meaning |
| --- | --- |
| `n` | 12-byte base nonce |
| `t` | Array of 16-byte chunk tags, in order |
| `c` | Chunk size used to encrypt this object |
| `av` | Chunk AAD version: 0 for legacy empty AAD, 1 for bound AAD |
| `an`, `at` | Sidecar authentication nonce and tag |

The sidecar's authenticated fields include its logical path, size, ETag, nonce,
tags, chunk settings, generation and commit time. New optional fields are added
to the AAD only when present, preserving verification of older sealed documents.
`p` is not part of the AAD: the chunk tags in `t` already authenticate every byte
of it, and its length must equal the authenticated size.

Pre-0.10 documents without `g` remain readable. An overwrite migrates them to a
new generation and removes the legacy payload best-effort. Copy and rename
retain the source's chunk-AAD mode, explicitly record its actual chunk size (even
when old metadata lacked `c`), and reseal for the target path. Reconfiguring a
store's default chunk size therefore does not change how migrated objects read.
The format only rolls forward: a pre-0.10 binary cannot read the generational
layout, and versions 0.10 to 0.14 reject documents written by 0.15 or later with
"invalid generation identifier".

`m` provides the same logical timestamp for get/head/list. Early generational
metadata without `m` falls back to the generation timestamp. Older metadata
without either falls back to the resolved backend object's timestamp; legacy
listing and payload timestamps may differ.

## Encryption and range access

The cipher is AES-256-GCM. Ciphertext has the plaintext's length because tags are
stored in the sidecar. The default encryption chunk size is 256 KiB; zero is
normalized to one byte. Choose a chunk size suited to expected range accesses
and configure metadata limits if using unusually small chunks.

Throughput depends on the build profile, because the cipher is generic code
compiled with its caller. On an Apple M1 Pro, AES-GCM reaches about 3,400 MB/s at
`opt-level = 3`, but 86 MB/s at `opt-level = 'z'`. A size-optimized build that uses
`EncryptedStore` should raise the level for the crates involved, which gave about
1,300 MB/s:

```toml
[profile.release.package]
anda_object_store.opt-level = 3
aes.opt-level = 3
aes-gcm.opt-level = 3
cipher.opt-level = 3
ctr.opt-level = 3
ghash.opt-level = 3
polyval.opt-level = 3
```

Each object receives a random 96-bit base nonce. A chunk nonce keeps the first
four bytes and adds the chunk index to the trailing 64-bit counter. Indices
remain unique within an object; randomness across objects is probabilistic.
A 32-bit salt alone has about a 39.3% birthday collision probability at 65,536
samples; a salt match does **not** itself mean complete 96-bit nonces or counter
ranges collide. Key-use planning must account for chunk ranges and sidecar GMAC
invocations, rather than claiming that the salt can never repeat.

New chunk AAD binds the chunk size and index with domain separation. The fixed
52-byte AAD is built on the stack. Plaintext is yielded only after the relevant
chunk tag has been verified. A malformed/truncated chunk fails the read.

`get_opts(range)` expands to whole crypto chunks and trims the verified
plaintext. A chunk-aligned span of at most 1 MiB is read with one body read and
decrypted in place (without a copy when the backend hands over a uniquely owned
buffer, as local files do); file backends would otherwise stream it in 8 KiB
blocks, each read on the blocking pool. Larger spans stream through the
decryption stream, which copies bounded batches (at most 64 KiB or one crypto
chunk, whichever is larger) out of each upstream buffer into a preallocated
batch buffer. The upstream backend may still retain its own buffer.
After range trimming, a result smaller than half its plaintext allocation is
copied into an independent buffer. Retaining a one-byte range therefore does not
retain a whole crypto chunk; full streaming batches keep their zero-copy handoff.
HEAD and empty-object reads do not decrypt a body. `get_ranges` likewise
decrypts each range response in place when its buffer is uniquely owned.

`get_ranges` plans all requested ranges together, deduplicates overlapping
chunks, and coalesces adjacent spans without filling holes. Requests are bounded
to 8 MiB, or one crypto chunk when a configured chunk is larger. Up to eight
requests run concurrently. Fragments are returned in original input order, and
small results are copied out to avoid retaining large buffers. Large requested
results necessarily require memory proportional to the returned bytes.

## Multipart lifecycle

Encrypted uploads separate crypto chunks from transport parts. The default
physical part size is 8 MiB, configurable with `with_multipart_part_size`; values
below 5 MiB are normalized upward. All non-final physical parts are the same
size, even when callers provide differently sized or non-aligned input. This
matches the equal-size requirement documented for
[R2 multipart uploads](https://developers.cloudflare.com/r2/objects/upload-objects/#part-size-limits).
After emitting complete physical parts, a short residual tail is copied into an
independent allocation so it cannot retain a much larger ciphertext buffer.
Backend-specific maximum object/part limits still apply.

The wrapper reserves part order synchronously; callers may await returned part
futures concurrently. Every returned part future must succeed before completion.
A failed or dropped part, or cancelled/failed payload materialization, makes the
upload terminal: abort it and start a new upload. A cancelled tail cannot be
silently omitted by a later successful complete.

Once payload completion succeeds, metadata publication can be retried without
calling the backend's complete twice. The first attempt records the prior commit
identity. A retry succeeds only when the commit point is unchanged or already
references this upload, and it also verifies that the completed payload still
exists with the expected size. This prevents a stale retry from replacing a
newer acknowledged commit even when cleanup left the older payload in storage.
A repeated complete after a reported success returns the original result.

The commit timestamp is assigned under the per-key lock immediately before each
new metadata publication, after any retry checks. Encrypted metadata is sealed
there as well. A retry after a failed publication gets a fresh timestamp; if the
generation was already committed but its acknowledgement was lost, the retry
preserves the committed timestamp and ETag.

Abort performs backend cleanup before marking the handle aborted, so a definite
abort or delete failure remains retryable. If payload materialization has
finished, abort re-reads metadata under the per-key writer lock and deletes the
generation only when it is uncommitted. An uncertain metadata response therefore
cannot make abort delete a committed object. Successful completion, successful
abort and failed materialization release the GC registration; a completed handle
need not be dropped to permit GC. Abort a failed-part upload to release its
remaining backend resources. Dropping it releases the local GC registration,
while provider-side incomplete multipart sessions remain subject to that
provider's lifecycle cleanup. GC does not enumerate or abort those sessions.

## Metadata cache and resource limits

Both builders retain the historical entry-count parameter and also use a default
64 MiB **estimated key/value byte budget**. The payloads of small objects are
cached with their metadata and count towards it. Weighted admission limits large
tag tables. Moka eviction is asynchronous and bookkeeping/allocator overhead is
additional; this is not an exact process-RSS bound.

- Metadata TTL defaults to one hour.
- Encrypted metadata additionally has a 20-minute idle timeout.
- `with_meta_cache_bytes(bytes)` sets the byte budget.
- `with_meta_cache_ttl(ttl)` sets the time-to-live.

The cache is private to a store and its clones. A document enters it only after
authentication, encoded-size and layout checks, or by this instance's own commit,
so a cache hit is not verified again.

Cold reads and listings load and validate metadata under the same per-key lock as
commits, then fill the cache. Repeated listings and subsequent reads can reuse
those entries without refetching sidecars. A listing cannot insert its older
snapshot after a newer commit. Missing entries and compatibility-mode CBOR
failures are skipped without caching; semantic/authentication failures propagate.

`with_metadata_limits(MetadataLimits { ... })` configures these defaults:

| Limit | Default |
| --- | --- |
| Encoded metadata bytes | 64 MiB |
| Logical object size | 1 TiB |
| Encryption chunks per object | 4,194,304 |

Limits apply together. The encoded limit may be reached before the chunk-count
limit. Bodies are checked while streaming, including when their reported length
is inaccurate. Authenticated size/chunk-size/tag-count relationships must agree.
Increase limits explicitly for larger valid objects; very small chunks can make
metadata larger than the payload. A bound failure returns an error rather than
publishing an unreadable object.

## Garbage collection and corrupt metadata

`collect_garbage()` uses `GarbageCollectionOptions::default()`; the configurable
variant accepts a logical prefix and the number of concurrent requests (eight by
default).

GC lists the payload objects under `gen/` and `data/` and checks each one against
its key's metadata, reread and authenticated under the per-key mutation lock. A
payload that the document does not reference is deleted inside the same section.
Memory stays constant, and small objects cost nothing because they have no
payload object. Metadata is read once per payload. A failure stops the pass; what
it has deleted until then was verified garbage.

In-process readers and writers may run concurrently. Both servers collect in
the background at startup, scoped to the prefixes of databases they opened.
An unscoped pass assumes ownership of the entire store, including all files
under `data/`.

Unrecognized generation IDs, generations minted at/after collection start, and
registered in-flight payloads are skipped. A decodable but unauthenticated or
structurally invalid document is treated conservatively, just like undecodable
metadata: all its payloads are retained. Fetch failures abort collection.

The same validation policy governs old-payload cleanup after overwrite/delete.
An explicit repair can replace/remove a corrupt commit point while leaving its
untrusted payload references alone. A forged generation containing a path
separator cannot redirect cleanup into another key.

Strict encrypted listings reject legacy and undecodable metadata. Compatibility
listings skip undecodable documents with a warning but still reject failed
metadata authentication. Compatibility reads accept genuine unauthenticated
legacy objects; enable strict mode after migration to close that fallback.

## Request context and errors

Caller Extensions are forwarded to metadata get/put subrequests as well as
payload requests for APIs that accept them, including copy and multipart
publication. Get results preserve payload response Extensions. Inline reads
return the Extensions of the metadata GET that supplied the bytes. An inline
read served entirely from cache returns empty Extensions. Put/complete
results expose the metadata commit response Extensions. Delimiter listing
preserves the backend listing response Extensions.

The ObjectStore delete/list/get_ranges interfaces do not carry request
Extensions; do not depend on them for per-request authorization that must execute
on every metadata cache hit. Configure authorization at the caller/store boundary.

Errors use `object_store::Error`: logical NotFound/AlreadyExists/Precondition
paths are reported where remapped by the wrapper; backend and validation errors
retain their useful diagnostics. A backend failure is not proof that no mutation
occurred. Invalid version addressing returns NotSupported for get and
Precondition for update.

## Local filesystem composition and durability

```rust,no_run
use anda_object_store::{EncryptedStoreBuilder, MetaStoreBuilder};
use object_store::local::LocalFileSystem;

# fn configure() -> object_store::Result<()> {
let plain = MetaStoreBuilder::new(
    LocalFileSystem::new_with_prefix("./db")?.with_fsync(true),
    10_000,
).build();
let encrypted = EncryptedStoreBuilder::with_secret(
    LocalFileSystem::new_with_prefix("./encrypted-db")?.with_fsync(true),
    10_000,
    [7; 32], // Supply a managed secret key in an application.
).with_meta_cache_bytes(64 * 1024 * 1024).build();
# let _ = (plain, encrypted);
# Ok(())
# }
```

The reviewed service entry points and storage demo enable fsync for local writes.
In object_store 0.14.1, this synchronizes written files and affected directories
on supported platforms for put/copy/rename/multipart completion. It trades write
latency for durability. **It does not fsync standalone deletes**, and directory
fsync is platform dependent. Do not enable `with_automatic_cleanup(true)`: when a
delete empties a directory, it can remove it while another key is being created
there, and that write fails with "Unable to create dir" or "Unable to open file".
Accordingly, neither this option nor FaultStore
proves end-to-end host-power-loss durability for every operation. Deployments
requiring durable standalone deletion need a backend that provides that guarantee.
Actual device/controller power-loss testing is separate from process/future
failure tests.

## Fault injection and verification

`FaultStore` is a test/chaos wrapper with shared `FaultHandle` controls. Budgets
count attempted mutation stages, including MultipartStart, MultipartPart,
MultipartComplete and MultipartAbort. For compatibility, Put rules also match
MultipartStart. Targeted rules can match source or destination of copy/rename.

Fault kinds include pre-operation Error/Crash, ordinary-Put-only TornWrite,
ErrorAfter (backend succeeds, response is lost), and one-shot PauseBefore/
PauseAfter gates. PauseBefore for a multipart part gates polling after the backend
has reserved its part number; eager backends may have buffered the part already.
Complete remains a separate intercepted publication event. Already admitted
requests may finish after another request triggers a simulated crash.

`mutation_log()` records admitted requests, including backend failures. Use
`event_log()` to distinguish Attempted, BackendSucceeded, BackendFailed,
ResponseFailed and Cancelled. BackendSucceeded means the backend returned Ok,
not that hardware has made a durable write. Reset controls only when requests
are quiescent.

```bash
cargo test -p anda_db_utils -p anda_object_store --all-features --locked
cargo clippy -p anda_db_utils -p anda_object_store --all-targets --all-features --locked -- -D warnings
CARGO_PROFILE_BENCH_LTO=false CARGO_PROFILE_BENCH_OPT_LEVEL=3 cargo bench -p anda_object_store --bench storage
```

The suite includes InMemory/LocalFileSystem trait conformance, legacy formats,
CAS/ABA and concurrency checks, authenticated cleanup, unknown outcomes and
cancellation, multipart retries, cache trust boundaries, size budgets, range
oracles and request/response Extensions. The benchmark harness records latency,
allocation count, cumulative allocated bytes and largest allocation. Tiny-range
cases additionally report outstanding allocator bytes while holding the result;
conditional-copy cases report backend copies and remaining target generations.
Cloud integration and real power-loss tests remain deployment-specific.

### Review-fix measurements (2026-09-23)

Compared the implementation at `308c5cd` with these changes, using the same
extended benchmark and resolved dependencies on macOS arm64, Rust 1.98.1.
Both builds used `CARGO_PROFILE_BENCH_LTO=false CARGO_PROFILE_BENCH_OPT_LEVEL=3`.
Three alternating before/after runs each used two warmups and 15 samples per
case. Times below are medians of the three per-run medians. These are local,
allocator-instrumented microbenchmarks, not cloud-throughput estimates.

| Case | Before | After |
| --- | ---: | ---: |
| One-byte range, default 256 KiB chunk, offset 100: retained heap bytes | 262,168 | 1 |
| Same range: latency (µs) | 119.38 | 119.04 |
| Conditional copy to existing target: latency (µs) | 4.46 | 0.96 |
| Conditional copy: backend copies over 17 attempts | 17 | 0 |
| Encrypted listing, 100 keys, repeated after cold listing (µs) | 180.42 | 61.29 |
| Encrypted listing, 100 keys, cold cache (µs) | 179.38 | 297.42 |
| Plain listing, 100 already-cached keys (µs) | 52.92 | 58.04 |
| Encrypted full read, 4 MiB (µs) | 2,341.92 | 2,371.33 |

The range change removes retained memory without avoiding the required full
chunk decryption. Listing cache population adds work to the first scan; repeated
scans save sidecar reads and authentication. Regression request counters verify
three metadata GETs for two listings plus a head over three cached keys, versus
seven with caching disabled. Conditional-copy rejection leaves only the original
target generation. Successful conditional copies pay one extra metadata HEAD to
avoid unnecessary payload copies when the target already exists.

### Review-fix measurements (2026-09-24)

Compared `46e3798` with these changes on macOS arm64, Rust 1.98.1, both with
`CARGO_PROFILE_BENCH_LTO=false CARGO_PROFILE_BENCH_OPT_LEVEL=3` and the same
extended benchmark (the local-disk encrypted cases were added in this change).
Two alternating before/after runs; times are the median of the two per-run
medians. Microsecond-scale InMemory cases varied by up to 2× between runs and
showed no difference beyond that noise.

| Case | Before | After |
| --- | ---: | ---: |
| Encrypted local read, 64 KiB (µs) | 263.17 | 126.50 |
| Encrypted local read, 1 MiB (µs) | 1,865.71 | 718.48 |
| Same 1 MiB read: allocated bytes | 4,200,891 | 1,055,158 |
| Encrypted local `get_ranges`, 64 KiB object (µs) | 152.23 | 106.71 |
| Encrypted local HEAD, cached (µs) | 56.23 | 0.88 |
| Encrypted local overwrite of a cached key (µs) | 828.29 | 483.54 |
| MetaStore local put, fsync off (µs) | 763.17 | 397.98 |
| MetaStore local put, fsync on (µs) | 33,091.96 | 19,441.31 |

Spans up to 1 MiB are read with one body read instead of 8 KiB blocks, and
decrypted in the buffer the file backend returns. Commits of cached keys skip
the metadata GET, payload writes skip conditional creation, and HEAD skips the
payload request.

### Inline payload measurements (2026-12-22)

Compared `30888d6` with this change on an Apple M1 Pro with macOS 27.3 and Rust
1.99.1 at `opt-level = 3`, on a local file system. Runs of both versions
alternated twice, and each value is the mean of the two medians. Other builds were
running on the machine, so differences below about 20% are noise.

| Case | Before | After |
| --- | ---: | ---: |
| MetaStore create, 1 KiB, fsync on (ms) | 28.8 | 13.1 |
| MetaStore overwrite, 1 KiB, fsync on (ms) | 25.1 | 12.2 |
| MetaStore create, 1 KiB, fsync off (µs) | 504 | 229 |
| MetaStore cold read, 1 KiB (µs) | 88 | 47 |
| MetaStore cached read, 1 KiB (µs) | 40 | 0.7 |
| EncryptedStore create, 1 KiB, fsync on (ms) | 32.1 | 11.1 |
| EncryptedStore cached read, 1 KiB (µs) | 41 | 1.1 |
| AndaDB insert with fsync, per document (ms) | 30.3 | 11.6 |
| AndaDB flush of 30 documents with fsync (ms) | 779 | 306 |
| Directories after 500 updates of one document | 533 | 7 |

A create without a wrapper takes about 10.5 ms with fsync, so a small put now costs
little more than the one file it writes. Objects of 64 KiB still need two writes
and show no difference beyond noise.
