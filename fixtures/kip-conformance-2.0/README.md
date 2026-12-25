# KIP 2.0 engine suite (vendored)

These fixtures are KIP's executable engine suite —
[`conformance/engine-suite/`](https://github.com/ldclabs/KIP/tree/main/conformance/engine-suite)
in the KIP repository — copied **byte for byte**. KIP owns them; this
directory is a pinned copy, not a second suite. The copy was taken at KIP
`2c6f42d`, the protocol baseline too, and `manifest.json` records its
upstream provenance. At this revision Rust passes all 491 cases. The Durable
Object passes 489 and skips the two cases requiring `capsule_import`. The
manifest retains the earlier results recorded by KIP for AndaDB `e9c4959`.

```bash
make sync-kip-conformance KIP_REPO=/path/to/KIP   # copy the suite from a KIP checkout
make check-kip-conformance KIP_REPO=/path/to/KIP  # fail if the copy has drifted
```

Never edit a fixture here. A case that looks wrong is fixed in KIP and synced
back; a local edit would make the two reference engines agree about something
KIP's runner does not check.

Both engines run the same bytes:

- `rs/anda_cognitive_nexus` — `tests/conformance.rs` reads this directory;
- `ts/kip-do` — `test/conformance.test.ts`, via
  `test/conformance/fixtures.generated.ts`, which `pnpm run codegen:fixtures`
  inlines from these files (tests run inside workerd, which has no filesystem).
  Regenerate and commit after a sync.

## How the harnesses read a case

Both harnesses reproduce KIP's runner (`conformance/engine-runner.mjs`):

- a case sends one operation (`command`, `ast` or `control`, with an optional
  `language`) or a whole operations batch in one request. A `control` operation
  carries no parameters.
  A request error takes precedence over the first operation error. Success
  requires one `succeeded` or `no_effect` result per operation, and the
  harness compares the first result value. An incomplete or uncertain reply
  stops execution;
- `expect.operation_statuses` checks each successful operation's status in
  request order. Ordinary KML can return a binding-specific summary (§81.1).
  An explicit `expect.result: null` still requires a null payload;
- a setup step is a command or `{command, params?, capture?}`; `capture` maps
  parameter names to JSON Pointers into that step's raw result, supplied to
  later steps and to every case of the fixture;
- `expect.result` is compared exactly after normalization; `expect.result_contains`
  matches objects member by member and arrays row by row, allowing extras;
  `result_contains_any` accepts any one of the declared partial results.
  `alternative_errors` adds allowed error codes to an explicit error expectation;
  an empty `expect` passes on any result;
- an explicit `UnsupportedCapability` expectation passes on that error.
  With `expect.check_requires`, the engine must produce the expected result
  when it advertises every required capability, or return `UnsupportedCapability`
  if one is missing. For other cases an unexpected `UnsupportedCapability`
  is **SKIP** only if the declaration lacks a required capability, otherwise
  it is a failure;
- a fixture marked `"status": "pending_engine"` has been verified by no engine
  yet. Its failures are reported but do not fail the run; its passes are new
  evidence. Promoting it is a KIP change.

`manifest.json` is provenance, not a fixture, and both harnesses skip it.

## Normalization

Element ids are engine-assigned, so they are rewritten to `C:<1>`, `P:<2>`, …
in the order a **sorted-key** walk of the answer first reaches them — one
counter across every kind, so inside a change entry the element's own `id` is
numbered before anything under `refs`. Wall-clock timestamps, transaction ids,
content digests, authorization views and search scores are dropped. Everything
else is compared exactly.

An exact multi-row expectation containing ID placeholders requires
`ordered: true` and a deterministic row order. A `FIND` fixture supplies
enough stable `ORDER BY` keys to break ties.

## `vectors`, and the coverage matrix

`vectors` names the parent-suite vectors a case pins, declared by the suite's
authors. `rs/anda_cognitive_nexus/tests/coverage.rs` turns the declarations
into the §102 invariant matrix (`Invariants.md` Part A), reports vectors that
pin no Part A invariant, and holds a floor so coverage cannot quietly shrink:

```bash
cargo test -p anda_cognitive_nexus --test coverage -- --nocapture
```
