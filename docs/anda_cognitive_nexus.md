# `anda_cognitive_nexus` — Technical Reference

[中文版](anda_cognitive_nexus.zh.md)

For the 0.13.1 protected Watch/wake host APIs, atomicity guarantees, real-time
lease bounds and remaining host responsibilities, see
[Durable Watch handoff](../rs/anda_cognitive_nexus/README.md#durable-watch-handoff).

Session control mutations and transaction descriptions enforce the selected
Space. Global Principal/Group administration requires a direct system session;
the trusted host retains `nexus.governance()`. Both explicit `AS OF` and
`read.snapshot_token` require `read_history`.

KQL/HISTORY pages retain their first snapshot. Continuations are bound to the
Principal in a bounded Store-local registry (1024 entries); reconnect, eviction
or an unissued token produces `CursorExpired`, requiring a new traversal.
Legitimate KQL continuations retain their original snapshot without an extra
`read_history` grant. LIST/SEARCH expire after relevant state changes; other
META commands explicitly refuse unsupported snapshot-token reads.

Dry runs and commits share final identity checks, and a statement that is
rejected or previewed writes nothing. Capsule creations validate types, attributes, Facets and
endpoints. ValidationOnly packages can still validate imported data without
allowing local creation. The new output index backfills old Activity reference
keys on first open without changing cognitive content, versions or file formats.

Queries also have a 100,000 intermediate-row/candidate-pair work budget. A LIMIT
lets a query stop early only when its block starts from an element pattern
without a fixed `id`, every later clause follows from what that binds, and it has
no ORDER BY or aggregate; any other LIMIT does not bypass the budget. Historical reads choose a small version range or per-element predecessor
lookups, charge the visited versions/candidates, and reuse reconstruction per
kind within one query. See the [paired benchmarks](benchmarks/anda_nexus_2026-09-23/README.md).

Tracks KIP at `3907db7`, with the draft memory package
`kip://profiles/cognitive-memory@2.0.0` (content digest `sha256:d28de430…`). See the
[KIP reference](anda_kip.md) and the
[Anda Brain host-contract guide](anda-brain-nexus-contracts.zh.md).

Both engines ground Proposition keyword search in the predicate reference, its
discoverable description and the visible string literal object. A predicate's
current description also matches tuples written under earlier package versions
or a draft promoted to that predicate. Use Concept
search for endpoint display names. META search and KQL search use the same fields.

World time and belief follow the 2.0 draft at that commit. A claim with no
`from` holds from `{latest: asserted_at}`; `valid_time` endpoints may be
`{earliest, latest}` bounds, and a projection that cannot place a claim is
`uncertain` with reason `temporal_indeterminate`. One actor's later stated or
observed value ends the earlier open one at its start (temporal succession,
§25.4), so a world change is one `ASSERT` and `SUPERSEDING` is only for a claim
that was wrong. `functional` slots hold a conflict set, `functional_by:
"object_type"` partitions them by the object's Concept Type,
`functional_by: "object_kind"` (what `prefers` declares) also by an
`attributes.kind` its Concept Type makes immutable, and
`WITH EPISTEMIC {policy: "kip:memory-default"}` resolves conflicts by context
specificity, first-person testimony and recency. `expired` is computed, never
stored. `?x SEARCH <KIND> "term" LIMIT k` joins keyword retrieval into a
`FIND`. A projection reports its policy, `valid_at` and snapshot only in
`basis`; structural policies (`kip:memory-default`, the engine-private
`kip:policy:structural`) output `score: null`. A supersession keeps the actor,
the context set and the slot, or fails `SupersessionMismatch`.
`MnemonicState.effective_strength` is computed on read from a
`kip:strength-half-life-30d` pin, and `null` without one.

`DEFINE PREDICATE` / `DEFINE CONCEPT TYPE` add to the Space's draft vocabulary
`kip://local/draft@0.0.0` (§20.16) under `propose_schema`: each is its own
governance transaction, the draft package is synthesized from the Schema Lock
and kept by every later activation, and `Session::promote_draft_symbol`
(`manage_schema`) maps a draft symbol onto an installed package's symbol so
both read as one lineage — for matching and for identity, so a tuple, logical
key or `CLIENT KEY` written under the draft resolves to the same element
afterwards.

`Session::repair_recording` repairs an extraction the recorder got wrong
(§57.8): against the exact source digest and locator, with CAS on the wrong
Assertion, it appends a terminal `recording_repair` Activity, marks the
Assertion invalidated in its protected governance block (payload and lifecycle
untouched, `_system.recording_validity` shows the repair) and removes it from
projection. `Session::record_exposures` keeps the §66.8 exposure log outside
the cognitive store; `read_exposures` needs `read_audit`. Selection
dependencies (`DependencyBasis.queries`) and temporal validity horizons
(`next_invalid_at`, §57.7) are evaluated on read. The engine claims `KIP-Core`
and `KIP-CognitiveMemory` (plus `prospective_trials`): `GradingState` and the
lineage fields (`derived_from`, `compiled_from`, `compiled_by`,
`consolidated_to`) are refused on write and computed on read. `CognitiveNexus::set_host_capabilities`
is how a Brain declares the Memory Interface and Brain Runtime capabilities it
serves.

> The reference **KIP 2.0** Cognitive Nexus — an embedded memory brain for AI
> agents, built on Anda DB.

|                       |                                                                                                                                                      |
| :-------------------- | :--------------------------------------------------------------------------------------------------------------------------------------------------- |
| Crate                 | [`anda_cognitive_nexus`](../rs/anda_cognitive_nexus/)                                                                                                |
| Version               | `0.18.x`                                                                                                                                             |
| Implements            | KIP **2.0** [`Executor`](../rs/anda_kip/src/executor.rs) ([SPECIFICATION.md](../rs/anda_kip/SPECIFICATION.md))                                        |
| Storage backend       | [Anda DB](../rs/anda_db/) — embedded document store with B-Tree + BM25 + HNSW indexes                                                                 |
| Other implementations | [`anda_cognitive_nexus_server`](../rs/anda_cognitive_nexus_server/) (HTTP/JSON-RPC) |

> The KIP 1.x engine that used to live in this crate was **deleted, not
> ported**. KIP 2.0 is a different data model, and a renamed 1.x engine would
> have been a worse lie than an absent one. Nothing in this document describes
> `DELETE PROPOSITIONS`, `_version` metadata or Domains; if you are looking for
> those, you are looking at the wrong major version.

Current reads can push safe bound variables and scalar predicates into exact
indexes. A single fully indexed element pattern under unrestricted authority
can page by ID or answer an element COUNT from the index; general joins and
paths retain their work limits. SEARCH keeps a stable top-k and bounded caches
of corpus statistics/authorized text, with fresh returned views. New optional
`query_keys` and `lookup_key` columns are computed by index hooks; the
first open upgrades schemas and backfills their indexes over existing rows.
See the [million-row implementation and measurements](query-performance-million.zh.md)
for supported fast paths, cache limits, cold-read costs and remaining bounds.

---

For existing deployments, read the [published v1 migration guide](kip-v1-migration.md) before opening a backup copy with this build.

## Contents

1. [The idea everything hangs on](#1-the-idea-everything-hangs-on)
2. [Crate layout](#2-crate-layout)
3. [Storage](#3-storage)
4. [Schema Packages](#4-schema-packages)
5. [Transactions](#5-transactions)
6. [Executing KQL](#6-executing-kql)
7. [Executing KML](#7-executing-kml)
8. [The Epistemic Projection](#8-the-epistemic-projection)
9. [Executing META](#9-executing-meta)
10. [Governance](#10-governance)
11. [Capsules](#11-capsules)
12. [History](#12-history)
13. [Host APIs](#13-host-apis)
14. [What this engine does not do](#14-what-this-engine-does-not-do)
15. [Testing](#15-testing)

---

## 1. The idea everything hangs on

```text
a Proposition existing  ≠  the Proposition being true
```

A **Proposition** is a truth-neutral tuple. An **Assertion** is one actor's
commitment about it, carrying a stance, a mode, a confidence, its Evidence and
its valid time. What is *currently believed* is **projected** from Assertions
under a named policy and is never stored.

That is why [`PropositionRow`](../rs/anda_cognitive_nexus/src/store/rows.rs) has
no `confidence` column and `AssertionRow` does, and why correcting a claim
records a *new* Assertion with a supersession link rather than rewriting the old
one.

Distinctions the code deliberately keeps apart, each of which a well-meaning
simplification would collapse:

```text
missing              ≠ false
confidence           ≠ trust ≠ memory strength
retention.expires_at ≠ valid_time.until
Space                ≠ Domain
Principal            ≠ semantic actor
search score         ≠ confidence
batch                ≠ transaction
VALIDATE ≠ PREVIEW   ≠ Receipt
FOR TIME             ≠ AS OF        (what was true then ≠ what this Brain held then)
epistemic trust      ≠ influence authority ≠ tool permission
```

---

## 2. Crate layout

```text
src/
├── id.rs          ElementId: `C-1` `P-1` `A-1` `E-1` `X-1` — the kind is in the id
├── term.rs        references, Core Literals, tuple_key
├── time.rs        one normalized UTC form; lexicographic order == chronological
├── view.rs        the raw Core view (§53.1) — what a KQL dot path reads
├── profiles.rs    the bundled cognitive-memory profile, vendored from the spec
├── store/         ten anda_db collections: rows, the write path, Spaces,
│   ├── history.rs   the journal, and the element version log AS OF reads
│   └── planes.rs    the per-plane version counters, derived from the row diff
├── schema/        symbol identity, package artifacts, per-Space environment
├── governance/    the protected control plane — see §10
├── tx.rs          transactions: staging, handles, one version per transaction
├── kml/           mutation clauses, value evaluation, target selection
├── kql/           solutions, pattern matching, traversal, filters, projection
├── projection/    the Epistemic Projection and its policy
├── meta/          DESCRIBE / LIST / SEARCH / VALIDATE / PREVIEW / HISTORY / …
├── capsule/       export, verify, and the import semantic merge
└── nexus.rs       CognitiveNexus and Session: the Executor impls
```

---

## 3. Storage

Twelve collections for cognitive state, plus eight for Governance (§10). One per
Core element kind, because they have genuinely different columns and genuinely
different hot paths: a projection starts by fetching every Assertion about one
Proposition, while a grounding `SEARCH` looks only at Concept names.

| Collection                        | Holds                                        |
| :-------------------------------- | :------------------------------------------- |
| `concepts` `propositions` `assertions` `evidence` `activities` | the Core elements   |
| `spaces`                          | the MemorySpace registry and its sequence     |
| `transactions`                    | the commit journal                            |
| `kip_control_records` `kip_commit_log` | protected controls and durable redo plans |
| `schema_packages` `schema_envs`   | installed artifacts, and per-Space activation |
| `element_versions`                | one row per element version — what `AS OF` reads |

Four decisions worth stating once.

**Every index is single-field.** An `anda_db` composite B-Tree index is built on
a virtual field created `with_unique()`, so a composite index is *also* a
uniqueness constraint. Declaring one over `(space, state)` would assert that a
Space contains at most one active element. Only `tuple_key`, `space_id` and
`tx_id` are genuinely unique; everything else is indexed per column and
intersected with `Filter::And`.

**Existing optional business text uses the empty-string sentinel.** Optional
index columns are supported by AndaDB; the derived query indexes use optional
schema slots so old rows can be upgraded without changing their content.
Existing business text keeps `""` as its unambiguous unset value, and sparse
index hooks omit that sentinel.

**Every reference gets a key column beside its JSON.** The JSON is the record;
the key is `Endpoint::key`, a deterministic string that makes reference equality
an index lookup rather than a scan-and-compare.

**Timestamps use canonical UTC milliseconds** — `YYYY-MM-DDTHH:mm:ss.SSSZ` — so
lexicographic order *is* chronological order and a temporal range query is a
B-Tree range over text.

---

## 4. Schema Packages

In KIP 1.x, authoritative schema was graph state, so an ordinary write could
change what a type meant. In 2.0 it is an immutable versioned artifact resolved
through a per-Space **Schema Environment**, and every persisted `schema_ref`
names an exact version — which is why an element's meaning cannot drift when
somebody publishes something.

```text
install_package   the artifact exists here
activate_schema   these packages are in force in this Space
```

Installing is not activating. The same `package_id@version` arriving with
different content is a `DigestMismatch`, not an update. Environment versions are
appended and never rewritten, so a transaction that recorded which version it
ran under keeps meaning what it meant.

A `functional` predicate does **not** reject a competing write. Two rival
objects are a *disagreement*, and refusing to store one would make disagreement
unrecordable; the conflict is expanded by the projection instead (§8).

---

## 5. Transactions

One KML statement is one transaction, whether or not the source wrote
`MUTATE { … }`.

```text
Phase 1   declare every handle
Phase 2   interpret every clause, with all handles bound
Commit    write once, version once, journal once
```

Splitting the phases is what makes forward references legal, and forward
references are what make atomic provenance formation possible: an Evidence
record generated by an Activity that lists it as an output is a legitimate
cycle.

A handle's element id is reserved in memory (`Collection::reserve_id`), so
nothing is written before commit and an abandoned transaction leaves nothing to
clean up. Commit stores one durable redo plan, then the rows it names; recovery
finishes a stored plan before reads resume. `anda_db` stores each row before the
write returns, so a commit does not flush: the host's periodic flush is a
checkpoint that keeps the next open short. A selection block cannot see its own
transaction's writes: clause
order carries no mutation semantics, so a selection that could see them would mean
different things depending on where its author put it.

**Versions are assigned at commit**, not per write: one element, one increment
per transaction, however many clauses touched it. A clause that computes the
state an element is already in changes nothing and produces a `no_effect`
receipt rather than claiming a transition that did not happen.

**`CognitiveNexus` serializes writes within each MemorySpace.** A reader
waits for the preceding writer in its Space and completes any pending recovery
before reading. Transactions in different Spaces can proceed concurrently.
Recovery, Capsule import previews, and cross-Space catalog reads take exclusive
access to the Nexus.
These guarantees apply to a single live writer instance per database.

---

## 6. Executing KQL

A query is a `WHERE` block joined into one set of solutions, then projected.

Supported: element, tuple and structural patterns, hop-quantified path
traversal, `FILTER` (all 11 functions), `NOT` / `OPTIONAL` / `UNION`, dot-path
projection, aggregates, `ORDER BY`, paging, and both time axes — `FOR TIME`
(what was applicable then) and `AS OF SEQ` (what this Brain held then).

`AS OF SEQ` is now the *only* history axis a query carries. A coordinate is a
sequence number, and a caller holding a wall-clock time asks
`DESCRIBE SNAPSHOT AT TIME "…"` for the coordinate that time resolves to, then
reads at it. Two spellings of one axis meant a caller could write a read whose
answer depended on which spelling the engine believed.

Two rules a caller will otherwise get wrong:

- a KQL result is a **bare array**: one projected variable ⇒ each row is a
  scalar; several ⇒ each row is an **array**, never an object;
- patterns match `active` elements unless the pattern says otherwise. That is
  what archiving *means*.

`NOT` and `OPTIONAL` evaluate their complete inner blocks for each incoming
solution. An independent `UNION` branch starts with an empty binding; when it
is nested, the enclosing operator joins only results compatible with its
incoming binding. `NOT` locals stay inside their block. Missing optional or
branch variables can be bound by a later pattern. Complete solutions are
deduplicated before projection and grouping; repeated projected values can
remain when their unprojected bindings differ.

Filters use three-valued logic: comparisons and string tests on null produce
unknown, and negating unknown does not make it true. Function arity, constant
regular expressions, bound parameters, visible binding sites, and Schema
symbols are checked even when a branch has no rows. Empty or all-null
aggregates produce `0` for `COUNT` and null for `SUM`, `AVG`, `MIN`, and `MAX`;
non-null incompatible inputs fail with `TypeMismatch`. Aggregate sort keys
must also appear in `FIND`.

`REGEX` uses Rust's `regex` crate syntax: Unicode-aware regular expressions,
without backreferences or look-around. Compiled expressions use the crate's
default 10 MiB compiled-size limit and nesting limit of 250; the process caches
at most 256 distinct patterns. Invalid or oversized expressions fail with
`InvalidSyntax`.

Raw paths support exact, bounded, and unbounded hop counts. Zero hops include
the same visible Element at both endpoints without requiring an edge. A path
can revisit a vertex when its hop count requires it; endpoint solutions are
deduplicated. Multi-hop and zero-hop paths cannot bind a Proposition variable.
Every candidate load and expanded path frontier is charged against the shared
100,000-candidate budget (`MAX_CANDIDATES`). Exhaustion fails explicitly with
`ResourceExhausted`; `LIMIT` does not truncate a walk.
Unbound zero-hop queries enumerate visible Elements and consume that budget.

**`Context::load` is the read path's authorization choke point.** Every pattern,
filter, projection, aggregate, search hit and capsule root reaches an element
through it, so an element the caller may not read is outside the query universe
for the whole query — see §10.

### Both structural planes

`STRUCTURAL (?src, "field", ?dst)` reads both. A **Profile** field is addressed
by its resolved symbol; a **Core** field (§8.2) — an Assertion's
`evidence`/`context`, an Evidence record's `source`/`generated_by`, an
Activity's `inputs`/`outputs`/`associated_actors` — is addressed by its plain
name. So *which Assertions cite this Evidence* is
`STRUCTURAL (?a, "evidence", :e)`.

The two are looked up independently and never merged, and `?edge.field` carries
the full symbol for a Profile field and the plain name for a Core one — so a
Profile that declares a field named `evidence` *adds* edges rather than changing
what an Assertion cites, and a caller that wants only the Profile one addresses
it by its full symbol. A Core field reports no `index`: its order is storage
order, not a declared position, and the write path appends rather than honouring
`AT`.

`?edge STRUCTURAL (…)` binds the edge itself. §43.7 calls it "virtual
structural query state, not necessarily a durable Cognitive Element", which is
exactly what it is here: an object carrying `source`, `field`, `target` and —
for a field the schema declares `ordered` — `index`, the reference's current
zero-based position (§17.4). An unordered field has no positions, so its
`index` reads null rather than reporting one it does not have.

**Paging carries its coordinate.** A `CURSOR` is the opaque token this engine
issued, never an offset a caller can type (§88.4). It pins the coordinate the
traversal began at, so page two answers over the same canonical snapshot as
page one (§44.8), and it names the operation family that produced it, so a
`HISTORY` cursor cannot continue a `FIND` (§102.28). Every KQL answer reports
that coordinate as `snapshot_seq` in its result context (§50).

---

## 7. Executing KML

`CREATE CONCEPT` / `UPSERT CONCEPT` / `ENSURE PROPOSITION` /
`CREATE EVIDENCE|ASSERTION|ACTIVITY` / `ASSERT` (desugared) / `UPDATE` /
`TRANSITION` / `SET RETENTION` / `PURGE` / `PURGE PAYLOAD` / `MERGE CONCEPT`,
each with an optional `WHERE` selection block and `LIMIT`, plus handles,
`EXPECT VERSION`, receipts and dry runs.

### One `TRANSITION`

Every lifecycle move is one statement (§52.5):

```text
TRANSITION <target> TO "<state>" [BY <ref>]
    [SET FIELDS {…}] [SET STRUCTURAL {…}] [WHERE {…}] [LIMIT n]
    [EXPECT VERSION …]
```

`retracted`, `superseded`, `corrected`, `running`, `completed`, `failed`,
`cancelled`, `archived`, `tombstoned` — nine states under one grammar, where
earlier drafts had six statements that each re-derived selection, guards and
receipts. `BY` is required exactly where the move names a replacement
(`superseded`, `corrected`) and refused everywhere else; `SET FIELDS` and
`SET STRUCTURAL` are accepted only on the Activity states, because finalizing an
Activity is the one move that also writes content.

There is no `EXPECT STATE`. A guard that restates the state the caller expects is
a guard the engine has to check anyway: `TRANSITION` reads the current state, and
a move that is not legal from it fails as `InvalidLifecycleTransition` carrying
`details.from` and `details.to`. The caller who wrote the guard and the caller
who did not now get the same answer.

### Version planes

`EXPECT VERSION` is always the trailing clause, and it may name a plane:

```text
EXPECT VERSION 7                          the whole element
EXPECT VERSION 7 OF ATTRIBUTES            Core fields and attributes
EXPECT VERSION 3 OF STRUCTURAL            Structural References
EXPECT VERSION 2 OF RETENTION             the retention record
EXPECT VERSION 5 OF FACET "MnemonicState" one Facet, by symbol
```

Each plane keeps its own counter under `_system.plane_versions`, and the counters
are derived at commit from a diff of the row loaded against the row written — not
from the clause that ran. A clause that writes the same value back touches no
plane, and a `TRANSITION` that finalized an Activity's outputs touches the
structural plane whatever its name says. That is what lets a `MnemonicState`
decay sweep and a status verdict on the same element run without spoiling each
other's guard: they contend for different counters. A mismatch is a
`VersionConflict` naming the plane in `details.plane`.

An idempotency key is **replayed** (§26, §33): a timeout is not an abort, so a
resend under a key this Space already committed hands back that transaction's
receipt — same `tx_id`, `space_seq`, `committed_at` and handles — instead of
writing a second time. The reply carries a warning saying it is a replay,
because the caller resent precisely to find out whether the first attempt
landed. An operation's own key wins over the request's, so a batch sharing one
key does not have its second write replay the first. A dry run neither replays
nor is replayed: a preview establishes no durable commit (§69.3), and answering
one from an earlier real commit would report a write as a preview of itself.
`DESCRIBE TRANSACTION BY IDEMPOTENCY KEY` still finds the transaction, which is
the other way to recover.

A transaction takes its Space sequence when it commits a change, not when it
opens: a dry run, a refused statement and a no-op leave `space_seq` where it was
(§32.8, §69.3). A committed transaction's id is `{space}#{seq}`, the coordinate
it produced; a no-op's is `{space}#{snapshot}~{suffix}`, and it is journalled
only when an idempotency key must be able to find it again.

`CLIENT KEY` is the finer-grained mechanism (§52.1): a `CREATE` under a key some
earlier attempt already used resolves to that element and writes nothing at all,
which makes one *clause* retry-safe rather than one transaction. The same key on
a request-level `ingest` entry does the same for the Evidence it mints.

Planning runs in three passes (`clauses::plan_pass`): `CREATE CONCEPT`, then
`UPSERT`/`ENSURE`, then everything else. `ENSURE` needs to see a Concept the
same transaction created before it can check a predicate's subject type, and the
`CREATE ASSERTION` that `ASSERT` desugars to needs the handle `ENSURE` bound.

**`LIMIT` cuts in ascending element id.** §52.7 permits a runtime to document an
order, and documenting one is what makes a bounded sweep repeatable.

**The request envelope is honored or refused, never ignored.**
`preconditions.space_seq` and `preconditions.schema_environment_version` are
checked before the command runs (§35.4); `requires` is checked against the
capability names `DESCRIBE CAPABILITIES` reports, and an unrecognized name is
refused rather than assumed present (§67); `ingest` mints its Evidence inside
the command's own transaction and binds each entry's `key` as a request
parameter, so an observation reaches Evidence from the transport rather than
through model-written command text (§71.1, §88.12) — one Evidence per entry
per request, so a request with more than one write transaction (a KML
operation other than a standalone `DEFINE`) is refused unless every entry
carries `client_key`, through which each transaction resolves the same
Evidence, and one with none is refused rather than dropping the observation; `options.deadline_ms` is
refused, because §80.2 makes a client timeout not an abort and this engine
cannot cancel a commit in flight.

`UPDATE` reaches mutable, non-protected state only. Its reachable surface is
decided by *the element the engine loaded*, not by how the command looked:
an Assertion answers `EpistemicRevisionRequired`, an Evidence record
`EvidenceCorrectionRequired`, a terminal Activity `ActivityTerminal`.

`MERGE CONCEPT` is non-destructive: the source keeps all its state plus
`merged_into` and `state: "merged"`, and future writes canonicalize to the
survivor — every reference slot, not only a tuple endpoint (§11.3). An
Assertion written afterwards under the merged-away actor lands on the survivor,
which is the fragmentation a merge exists to end.

---

## 8. The Epistemic Projection

`BELIEF` and `BELIEF SLOT` project rather than read. Three rules carry most of
the weight:

- **silence is `insufficient`, never `rejected`** — an open world does not
  answer "no" to a question nobody addressed;
- **repetition is not corroboration** — Assertions are grouped by corroboration
  group and each group contributes once;
- **shared Evidence merges groups** — two people relaying one observation are
  one observation, and a third Assertion citing both collapses what looked like
  two independent groups into one. That is exactly the shape of manufactured
  corroboration.

Two defaults decide what counts. `imported` claims are left out unless the read
says `include_imported: true` (§49), and `basis.include` then says so. This
applies to `kip:memory-default` everywhere, and to the baseline in Spaces
created by 0.18 or later: an older Space keeps the baseline recorded with it,
which admits them, until the host publishes another with
`set_projection_policy`. A conflict that `kip:memory-default` resolves is
settled by elimination: each rule drops the candidates another one prevails
over, and what is left goes to the next rule.

`BELIEF SLOT` answers one row per subject. `accepted_values` holds the accepted
objects as KQL returns them — a literal, or `{id}` for a Concept — and a slot
whose only candidates are rejected is `uncertain`. A third argument narrows a
`functional_by` slot to one partition: `BELIEF SLOT (:alice, "prefers",
"color_scheme")`.

For a fully specified tuple with no Proposition, `BELIEF` returns
`status: "insufficient"`. Other values in the same slot can still determine
`slot_status`. Their earliest known expiry is included in `basis.next_invalid_at`.

A functional predicate triggers conflict-set expansion: nobody said "not
healthy", but somebody said "degraded", and the schema says there can be only
one.

The policy is named and versioned and travels with the answer. Changing a
threshold changes the reported policy id — otherwise the audit trail would be
fiction.

Protected actor trust weights participate in projection and are retained by Space
sequence. Evidence quality is not automatically graded; the returned warning
states that boundary. `DESCRIBE TRUST` reports the protected configuration.

---

## Structured operations

An operation carries exactly one of `command`, `ast` and `control` (§73.2).

`ast` is the executable AST `parse_kip` produces. It is held to the rules its
text would be, so a tree no text could have produced fails as that text would,
and a resend under the same idempotency key may use either form.

`control` runs a host operation that no KIP text can express:

| `action` | Permission | Answers |
| --- | --- | --- |
| `repair_recording` | `repair_recording` on each invalidated Assertion | `{repair_ref, invalidated_refs, replacement_refs}` |
| `read_exposures` | `read_audit` | `{entries, next_cursor, cursor}` |
| `promote_draft` | `manage_schema` | `{kind, from, to, schema_environment_version}` |
| `set_quarantine` | `quarantine` on the element | `{target_ref, quarantined}` |

A write is authorized first, then replayed by its idempotency key, then checked
against the request's preconditions. It commits by itself with a `governance`
Receipt, and work already done answers `no_effect`. The read-only path admits
`read_exposures` alone. `DESCRIBE CAPABILITIES` lists the served actions under
`control_operations`; `erasure_plan` and a dry run of any action fail
`UnsupportedCapability`. Never let a model fill in `control`.

---

## 9. Executing META

The five-layer discipline, which the module layout follows because collapsing
any two of these is how a caller ends up believing something the engine never
said:

```text
DESCRIBE / SEARCH   find        — what is here
VERIFY              integrity   — is this artifact what it claims to be
VALIDATE            legality    — would this be accepted
PREVIEW             effect      — what would it do
Receipt             fact        — what actually committed
```

`DESCRIBE CAPABILITIES` reports what this engine supports **and what it does
not**, as structured data with a reason for each gap. An Agent that has to
discover a gap by triggering an error has wasted a turn; one that never
discovers it will read an absent feature as an absent fact.

`PREVIEW KML` runs the real dry-run path rather than a separate simulation, so
the preview cannot drift from what a commit would do.

Keyword `SEARCH` ranks exactly the caller's authorized, field-redacted corpus,
so hidden text cannot affect membership or scores (§66.4). A caller whose
authority reaches the whole Space unnarrowed — no field mask, classification or
result cap, no policy deny — is ranked from the persistent BM25 index with
statistics (document count, average length, document frequencies) computed over
the Space's active documents of that kind only, which are the scores the scan
below would produce; only the hits it returns are read. Any other caller gets a
temporary BM25 corpus built from its authorized, redacted views, scanned within
the shared candidate budget, so a very large Space can return
`ResourceExhausted` for it even with a small `LIMIT`. Either way the engine
converts the non-negative BM25 score `s` to `s / (1 + s)` and applies stable
identity tie-breakers. A search continuation fails with `CursorExpired` when
its index coordinate has changed, because historical search remains
unsupported.

---

## 10. Governance

```text
Cognitive content may describe authority.
Only the Governance Control Plane can grant it.
```

A Space can hold a Proposition saying *Alice is an administrator*, an Assertion
supporting it with high confidence, and Evidence for both — and Alice
administers nothing. Without that separation, any path that can write memory is
a path to privilege escalation, and an agent memory system has such a path by
construction.

### The plane

Eight collections beside the cognitive ones, in the same database and written by
the same commit plan, and **reachable from no KML clause**: `gov_principals`,
`gov_principal_groups`, `gov_actor_bindings`, `gov_grants`, `gov_delegations`,
`gov_policies`, `gov_approvals`, `gov_audit`.

Grant and Delegation are separate row types because they are evaluated
differently. A Grant stands on its own; a Delegation is only ever as good as its
delegator's authority *right now*, so revoking the parent disables the child
even though the child's record still says `active`.

A named delegation chain applies to one Space. With that chain, `LIST SPACES`
lists only the request Space and `DESCRIBE SPACE` treats other Spaces as hidden.

Policy versions append and never overwrite, so an audit can still answer *which
version authorized this* after the policy has moved on. Revocation is a status
change, never a delete, for the same reason.

### Who is asking

A caller reaches the engine through `CognitiveNexus::session(auth)`. The
`AuthContext` is built by the **host** from authenticated transport state, never
deserialized from the request body — the envelope's own `context` block is
documented as non-authoritative because an Agent under prompt injection can
write anything into it. The one place the two meet is purpose, and
asymmetrically: a declared purpose fills a gap at `declared` assurance and can
never replace what the host bound.

Authority is re-resolved on every request, which is what makes revocation take
effect for a session that started before it.

An embedded host that executes against the `CognitiveNexus` directly runs as the
system Principal, which owns the default Space. That is a real authorization
through the same path, not a bypass.

### The decision

```text
protocol invariant
    ↓
matching explicit deny
    ↓
matching allow: owner, Grant, Delegation, or Policy statement
    ↓
default deny
```

Several authorities may permit the same operation; each is independently
sufficient, so the **least restrictive** matching allow is chosen and its
constraints are the decision's. Obligations go the other way and accumulate.

Two scopes, asking different questions: the command gate asks *may this
Principal do this here at all*, and the element check asks *may it do it to
that*. A Grant narrowed to a classification still lets a query run; the
narrowing applies element by element.

### What that buys, per element

- an element the caller may not read is outside the query universe — not
  matched, not counted, not ranked, not paged over;
- a field mask is applied to the cached view, so a masked field cannot be probed
  through which rows come back;
- `_system.origin` needs `read_raw_origin`, and is *withheld* rather than
  removed — dropping it would claim no origin was recorded;
- a Space-wide count is refused with a reason for a Principal whose authority is
  narrower than the Space, and a transaction's change list is filtered for the
  same reason;
- every mutation target is authorized individually, and a sweep that reaches one
  it may not touch fails rather than doing less.

### Attribution and retraction

Which epistemic permission a new Assertion needs is decided by the writer's
ActorBinding, not by the command: bound as the actor needs `assert`, bound as
representing it needs `assert_as_actor`, no binding needs
`record_attributed_assertion`. Recording someone else's claim is not
impersonation and must stay ordinary.

One statement now spells every lifecycle move, but the permission still follows
the state, not the keyword. A move to `retracted` or `superseded` records that
the *source* withdrew or replaced its claim, and there are two ways to hold that
standing: you wrote it, or a binding says you represent its actor. Everyone else
moves it to `archived` or `tombstoned`, which say what they mean. So
`retract_own` and `supersede_own` gate the first pair, `archive` and `tombstone`
the second, and a moderator who reaches for the source's words is refused rather
than quietly granted them.

"You wrote it" means you made the first write. `_system.origin.principal_id`
names whoever made the latest one, so the engine keeps the author beside it when
someone else updates, relabels or releases the claim. Recording repair and the
observer check on graded outcomes ask the same author. A claim that another
Principal had already updated under an earlier version has no author on record,
and that Principal stands in for it.

### Classification, authority, quarantine

An element's `governance` block is refused by `anda_kip`'s parser in every
assignment, on the text path and the pre-parsed AST path alike. It changes
through `Session::classify` / `elevate_authority` / `quarantine`, where the
*revealing* or *empowering* direction is the privileged one: raising a
classification needs `update` and lowering it needs `declassify`; lowering an
authority ceiling needs no approval and raising one may.

Classification joins upward along derivation links at commit — an Assertion's
cited Evidence, an Evidence record's sources, an Activity's inputs, and its
outputs from its inputs. Authority never amplifies along the same links: the
lineage recorded at commit is what an elevation is checked against.

Quarantine is a state ordinary recall excludes and a reviewer can still read,
carrying why. It is neither archival nor retraction: it says this Brain does not
currently allow ordinary use.

### Erasure

`PURGE` is guarded four ways: the `purge` permission, a legal hold that stops it
outright, a `REFERENCE POLICY` defaulting to `deny_if_referenced`, and an
erasure that leaves an identity stub carrying a content digest.
Nexus looks up Evidence corrections through indexes on `corrects` and
`corrected_by` so it can still find references to a stub.

Every recorded version is destroyed with the content — a purge that left the
version log behind would leave the element fully readable through `AS OF`.
History is destroyed first: a crash between the two steps is recoverable by
purging again, where the other order leaves a readable stub and nothing saying
to look.

### Audit

Every control-plane mutation is mirrored into the audit with the complete new
record, and authorization decisions are recorded beside them. `read_audit` and
`read_governance_history` are separate permissions from `read`: one is what
people *did*, the other is what the control plane *was*.

`EffectiveAuthority::resolve_at` answers *who had access at time T*, which is
never a claim about today. High-impact receipts carry the identity and policy
version that authorized them.

---

## 11. Capsules

`EXPORT CAPSULE` selects roots with the KQL solver, walks the reference closure,
and ships exact schema refs and package digests. `VERIFY CAPSULE` recomputes the
digest and reports `signed` **separately from** `valid`, because nothing here is
signed and calling an unverified artifact valid would cancel the point of
asking.

Import is a **host operation**, not a command: KML has no import clause and META
is read-only, so no prompt decides that a Space accepts another Brain's
cognition. Modes: `preview`, `merge`, `isolate` (lands in quarantine).

Identity resolution goes prior import → `canonical_id` → Proposition tuple. The
idempotency mapping lives on the elements themselves, as the `client_key`
`kip:import:{digest}:{source id}` — a side table can survive a crash the
elements did not, and then a re-import resolves to things that are not there.

The source's Space-local `key` is **not** imported: two Spaces' `person:alice`
may be two people.

`_system.origin` names the Principal that ran the import and the `import_id`,
and later writes keep the `import_id`. Importing a claim gives no standing over
it: the importer cannot retract or supersede it as its author, and an imported
outcome never counts as a local grade, released from quarantine or not.

---

## 12. History

Every commit appends the complete row it wrote to `element_versions`, in the
same commit as the row. A history written afterwards can be missing exactly the
write a crash interrupted, and a history with a hole answers `AS OF` wrongly
instead of refusing. Whole rows, not diffs.

A historical read **cannot use the indexes** — they describe the present — so it
reconstructs candidates from the version log and re-checks every constraint,
charged to the same query budget. Three things must hold: symbols resolve
through the Schema Environment of *that* coordinate, the projection sees only
the Assertions that existed then, and one read has exactly one coordinate.

---

## 13. Host APIs

Deliberately outside the command surface, because none of them is a decision a
prompt should make:

```rust
nexus.install_package(&package, "source")      // installing is not activating
nexus.activate_schema(space_id, lock)
nexus.ensure_schema(space_id, lock)            // no-op when the lock is unchanged
nexus.install_and_activate(&artifacts, space)  // the ordinary bootstrap
nexus.governance()                             // the raw control plane, unguarded
nexus.session(auth)                            // an authenticated caller

// on a Session, because each is a Governance decision with a Principal behind it
session.designate_self(space_id, Some(concept)) // the Space's semantic $self (§5.6)
session.sweep_expired(space_id, action, limit)  // retention expiry (§19.1)
session.classify / elevate_authority / quarantine / release_quarantine

// the control plane, authorized as the Session's Principal (§29)
session.create_grant / revoke_grant                      // manage_grants
session.create_delegation                                // delegate | manage_delegation
session.revoke_delegation                                // manage_delegation
session.put_group / set_principal_status                 // manage_membership
session.create_binding / revoke_binding                  // manage_actor_binding
session.publish_policy                                   // manage_policy
session.approve                                          // approve_high_risk
session.install_package / activate_schema                // manage_schema
session.import_capsule(space, &capsule, isolate)         // import
```

The control-plane methods do **not** put the plane in reach of cognition: no
KML clause and no META command resolves to any of them, which is what keeps a
prompt injection off it. They exist because a host call made *as a Principal*
should be authorized as that Principal — a Grant listing `manage_grants` has to
confer something, or it is authority that looks conferred and is not.
`nexus.governance()` stays the unguarded path underneath, because a Space has to
be able to write its first Grant.

`delegate` and `manage_delegation` are kept apart: conferring part of one's
*own* authority is the first, and administering a Delegation between two other
Principals is the second. Collapsing them would let anyone who may delegate
their own authority hand out somebody else's.

`designate_self` is a host API and not a KML clause because §5.6 makes the
designation protected Space configuration: cognitive content that could name
the Brain's own identity would be content deciding who the Brain is.

The two sweeps are explicit rather than background timers. A Nexus is a library
inside somebody's process; a thread that deleted memory on its own schedule
would act while no request was in flight and no Principal was accountable for
it. The host decides *when* forgetting happens; the engine decides *what* may
be forgotten — a legal hold stops a sweep the holder authorized, and every
element it touches is authorized individually.

`ensure_schema` exists because every activation mints a new environment version:
a host that unconditionally re-activated its baseline lock would walk the
version forward on each restart, invalidating clients' preconditions and filling
`HISTORY` with schema changes that changed nothing.

---

## 14. What this engine does not do

Reported by `DESCRIBE CAPABILITIES` as structured data with a reason, and
refused rather than answered wrongly:

| Gap                          | Why                                                                        |
| :--------------------------- | :------------------------------------------------------------------------- |
| semantic / hybrid `SEARCH`   | no embedding model; refused rather than silently downgraded to keyword      |
| `SEARCH … AS OF SEQ`         | the index reflects the present; today's matches are not then's              |
| atomic batches               | one transaction across several operations is an engine property a loop lacks |
| Capsule signatures           | nothing is signed, and `VERIFY` says so separately from `valid`             |
| the `restore` import mode    | its point is mapping a source `$self` onto the destination's, which is the one thing an import must never do by resemblance |
| automatic evidence quality | no built-in evidence-quality model |
| controlled cross-Space sharing | no implicit shared view |
| Space-level retention policy | retention is set per element and swept on request, not defaulted by kind or class |
| `SEARCH ASSERTION` / `ACTIVITY` | neither carries free text to index; refused rather than answered empty, which would read as "no such claim exists" |
| Capsule digest profiles      | both engines use kip-jcs-safe-v1 and SHA-256 over the native frame excluding integrity; an artifact from elsewhere under another profile is refused as unreadable, never reported as tampered with |
| `options.deadline_ms`        | §80.2 makes a client timeout not an abort, and a commit here is not cancellable; accepting one would promise a cancellation that never happens |

---

## 15. Testing

```bash
cargo test -p anda_cognitive_nexus --all-features
```

Eleven suites plus a cross-engine conformance harness. **Write end-to-end tests
through the real parser**, not hand-built ASTs: every interesting defect in this
project has been found that way and would have been invisible to a unit test of
the same function — a clause the parser accepts, the engine ignores, and the
receipt reports as success.

`tests/conformance.rs` runs the plain-data fixtures in
[`fixtures/kip-conformance-2.0/`](../fixtures/kip-conformance-2.0/), which exist
so a second engine can run the same cases. Ids are normalized to `C:<1>`;
timestamps, `tx_id`s and scores are dropped.

`tests/governance.rs` includes the §236–§247 threat fixtures — content
self-escalation, policy injection, delegation amplification, actor
impersonation, retraction honesty, search side channels, derived classification,
derived authority, trust self-escalation, revocation, approval and audit
integrity — written as the design writes them: a setup an attacker controls, and
an outcome the engine owes.
