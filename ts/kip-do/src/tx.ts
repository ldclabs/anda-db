/**
 * # Transactions
 *
 * A KML statement is one atomic cognitive transition (Spec §2), and three of
 * its properties are the reason this module exists rather than each clause
 * writing directly.
 *
 * **A mutation block is declarative, not sequential** (§21–§24). Forward
 * references are legal, and they have to be: `Evidence.generated_by → Activity`
 * and `Activity.outputs → Evidence` is a legitimate structural cycle, so a
 * define-before-use ordering would make atomic provenance formation impossible.
 * Planning therefore happens in two phases — declare every handle, then
 * interpret every clause with all handles known.
 *
 * **An element's version increments once per transaction** (§35.5), no matter
 * how many clauses touched it. A transaction is one externally visible state
 * transition, and `EXPECT VERSION`, audit and the change stream all read that
 * counter. So versions are assigned here, at commit, not by each write — and
 * so are the **plane counters** (§6.3): each of `attributes`, `structural`,
 * `retention` and `facets[X]` advances only when the committed row differs
 * from the loaded one on that plane, which is what lets a guard `OF
 * ATTRIBUTES` survive a concurrent Facet sweep (§35.1).
 *
 * **A no-effect final state changes nothing.** Writing the same value back
 * would burn a version and emit a change record for a transition that did not
 * happen.
 *
 * ## Transaction boundaries
 *
 * `ctx.storage.transactionSync` is a real transaction: a clause that throws
 * rolls the whole statement back, shells included. The Rust engine uses a
 * durable redo plan for the equivalent multi-collection commit. Shells
 * still exist here, because a row id is only assigned by inserting and a
 * forward reference needs the id first — but they are no longer the recovery
 * mechanism, and `sweepPending` is kept as a cheap invariant check rather than
 * as the thing that makes a crash survivable.
 *
 * A Durable Object is also single-threaded, so there is no concurrent reader to
 * observe a half-applied transaction and no lock to hold against one.
 */

import { validateCommitLeases } from './attention/common.js'
import { validateDurable } from './runtime.js'
import type { ControlRecord } from './control.js'
import { validateLearning } from './learning.js'
import { isJsonMap } from './json.js'
import type { ActivityRow } from './store/rows.js'
import { dependencyBasisOf, isDerived } from './projection/dependency.js'
import { validateRecord, validateValue, pinnedPlane } from './schema/contracts.js'
import { render } from './view.js'
import { referencedIds, referenceText } from './store/references.js'
import { detailed, errors } from './errors.js'
import {
  classification,
  requirePermitted,
  resourceOfElement,
  spaceResource,
  type AuthContext,
  type EffectiveAuthority,
  type Permission,
} from './governance/index.js'
import {
  formatElementId,
  tryParseElementId,
  type ElementId,
  type ElementKind,
} from './id.js'
import { asJsonMap, canonicalJson, jsonEquals, type Json, type JsonMap } from './json.js'
import {
  allowsWrite,
  conceptTypeDef,
  facetDef,
  formatSymbolRef,
  parseSymbolRef,
  predicateDef,
  structuralFieldDef,
  validateAttributes,
  validateFacet,
  validateFacetCarrier,
  validatePredicateEndpoints,
  validatePredicateObjectLiteral,
  validateStructural,
  validateStructuralEndpoints,
  type EndpointFacts,
  type SchemaEnvironment,
} from './schema/index.js'
import { endpointFromJson, endpointKey } from './term.js'
import {
  State,
  bumpPlane,
  changeEntryOf,
  classificationOf,
  emptyPlanes,
  planeCounter,
  planesToJson,
  restampOrigin,
  symbolLocalName,
  wireOp,
  type AssertionRow,
  type ChangeEntry,
  type ChangeVerb,
  type Element,
  type ElementRow,
  type PlaneKey,
  type PlaneVersions,
  type Store,
} from './store/index.js'
import { nowTime } from './time.js'

/**
 * What an element was derived from, for the authority lineage.
 *
 * The *material* inputs — the ones whose content shaped this element — rather
 * than every reference it happens to carry. An Assertion's Proposition is what
 * it is *about*, not what it was derived from; its Evidence is.
 */
function materialInputs(element: Element): string[] {
  const ids: string[] = []
  const push = (value: unknown) => {
    const id = referenceText(value)
    if (id !== '') ids.push(id)
  }
  switch (element.kind) {
    case 'Assertion':
      for (const ref of element.row.evidence_refs) push(ref.id)
      for (const ref of element.row.context_refs) push(ref)
      break
    case 'Evidence':
      for (const ref of element.row.source_refs) push(ref)
      push(element.row.generated_by)
      break
    case 'Activity':
      for (const ref of element.row.inputs) push(ref)
      break
    default:
      return []
  }
  return [...new Set(ids)]
}

/** One element this transaction will write. */
export interface Staged {
  element: Element
  isNew: boolean
  /** Whether the final state differs from what was there before. */
  changed: boolean
  /** What the version log calls this. */
  verb: ChangeVerb
  /** The version the element had when this transaction first loaded it. */
  baseVersion: number
  /** The plane counters it had then (§35.1). */
  basePlanes: PlaneVersions
  /**
   * The row as this transaction first saw it, for the plane diff at commit.
   *
   * `null` for an element this transaction created: there is no before.
   */
  baseRow: JsonMap | null
}

/** One `EXPECT VERSION` guard, resolved (§35.1). */
export interface VersionGuard {
  version: number
  /** `null` guards the element's whole `_system.version`. */
  plane: PlaneKey | null
}

/** What a committed (or previewed) transaction produced. */
export interface Outcome {
  status: 'committed' | 'no_effect'
  tx_id: string
  space_id: string
  space_seq: number | null
  snapshot_seq: number
  committed_at: string | null
  schema_environment_version: number
  /** Every handle this mutation bound, mapped to the element it named. */
  handles: Record<string, string>
  /** One record per changed element, in the normative shape (§36.1). */
  changes: ChangeEntry[]
  warnings: string[]
  /**
   * The ActorBinding this statement exercised, if it exercised one (§33.2).
   *
   * Set when the statement recorded an Assertion attributed to an actor the
   * caller is bound to — the one case where a Receipt's `origin` has a
   * binding to name; `null` otherwise.
   */
  actor_binding_id: string | null
  /**
   * What the idempotency key was spent on (§33.1), empty when the caller
   * supplied no key.
   */
  request_digest: string
  /**
   * The operation's result, for the statements that answer with one rather
   * than with handles: `DEFINE` answers `{ref, schema_environment_version}`
   * (§20.16).
   */
  result?: Json
  /**
   * The access decision that authorized this statement (§33.1).
   *
   * Present only on high-impact statements — an erasure, an export, a
   * Governance change. Attaching it to every commit would bury the cases that
   * matter under the ones that do not.
   */
  governance?: JsonMap
}

/** The engine truth stamped on everything one transaction writes. */
export interface WriteContext {
  tx_id: string
  space: string
  at: string
  /**
   * `_system.origin` — what the runtime observed, never a claim (§26).
   *
   * The Principal comes from the authenticated session and the channel from the
   * transport, never from the command's content: content that could set this
   * would be laundering provenance.
   */
  origin: JsonMap
}

/**
 * The precedence between verbs when one element is touched by several clauses
 * of one transaction.
 *
 * A lifecycle move outranks an ordinary update: an Activity completed and
 * finalized in one statement is one `lifecycle` entry whose `touched` names
 * the finalized fields, not an `update` that happens to also change status.
 */
function outranks(next: ChangeVerb, current: ChangeVerb): boolean {
  if (current === 'create') return false
  if (current === 'update') return true
  if (current === 'set_retention') return wireOp(next) !== 'update'
  return next === 'purge' || next === 'purge_payload' || next === 'merge'
}

/** The engine state one KML statement runs against. */
export class Transaction {
  readonly store: Store
  readonly cx: WriteContext
  /**
   * The Schema Environment this transaction is bound to.
   *
   * Captured once at the start: a transaction evaluates against one consistent
   * environment snapshot (§32.5), so an activation racing alongside cannot
   * change what half of it means.
   */
  readonly env: SchemaEnvironment
  /** Whether this run may become durable. */
  readonly dryRun: boolean
  /** The Space sequence the transaction started from. */
  readonly snapshotSeq: number

  readonly declaredTypes = new Map<string, string>()
  private readonly handleMap = new Map<string, ElementId>()
  private readonly handleViews = new Map<string, Element>()
  readonly staged = new Map<string, Staged>()
  readonly controlEffects: Omit<ControlRecord, 'id'>[] = []
  runtimeResult: JsonMap | null = null
  /** What a protected operation answers with, journaled so that a resend gets it. */
  result: JsonMap | null = null
  readonly attentionLeases: {
    reference: string
    version: number
    fence: number
  }[] = []
  readonly authorizedWatchFires = new Set<string>()
  /** `recording_repair` Activities staged by the protected repair (§57.8). */
  readonly authorizedRecordingRepairs = new Set<string>()
  identityChanged = false
  readonly authorizedWatchUpdates = new Set<string>()
  readonly guarded = new Map<string, Set<string>>()
  private readonly referenceBindings: Json[] = []
  private readonly shells: ElementId[] = []
  private readonly warnings: string[] = []
  private actorBinding: string | null = null
  private requestDigest = ''

  /**
   * What the caller may do here, resolved once for the whole transaction.
   *
   * Resolved before the statement starts rather than per clause: a Grant
   * revoked halfway through a `MUTATE` must not leave half of it applied, and
   * one transaction is one decision about who is writing.
   */
  readonly authority: EffectiveAuthority
  /** Who the caller is. */
  readonly auth: AuthContext

  constructor(
    store: Store,
    space: string,
    env: SchemaEnvironment,
    origin: JsonMap,
    dryRun: boolean,
    authority: EffectiveAuthority,
    auth: AuthContext,
  ) {
    this.store = store
    this.env = env
    this.dryRun = dryRun
    this.authority = authority
    this.auth = auth
    this.snapshotSeq = store.currentSeq(space)
    this.cx = {
      // Provisional until commit: a dry run never advances the Space clock, so
      // the id it reports must not claim a coordinate it did not take.
      tx_id: `tx-${space}-${this.snapshotSeq + 1}-${nowTime()}`,
      space,
      at: nowTime(),
      origin,
    }
  }

  /**
   * Authorizes one permission over an element this transaction will touch.
   *
   * The command gate already asked whether the caller may do this *here*; this
   * asks whether it may do it to *that*. The two are different questions
   * whenever a Grant is scoped to a kind, a type or a classification, and
   * answering only the first is how a narrowed Grant turns into an unnarrowed
   * one.
   *
   * The element is read through {@link load}, so the classification judged is
   * the one it had when this transaction first saw it. Nothing a KML statement
   * can write changes that — the `governance` block is not author-writable —
   * so there is no window where a clause could relabel an element and then act
   * on the new label.
   */
  authorizeElement(id: ElementId, permission: Permission): void {
    requirePermitted(
      this.authority.authorize(
        permission,
        resourceOfElement(this.load(id)),
        this.auth,
      ),
    )
  }

  /**
   * Authorizes a permission over an element this transaction is about to
   * create, judged on the element as it will be written.
   *
   * The id is the one this transaction minted and nothing has committed yet, so
   * a Grant narrowed to specific elements cannot be satisfied by an element that
   * does not exist. Judging on kind and type is what such a Grant can actually
   * be about.
   */
  authorizeCreated(element: Element, permission: Permission): void {
    const resource = resourceOfElement(element)
    resource.element_id = ''
    if (resource.classification === '') {
      resource.classification = this.authority.defaultClassification()
    }
    requirePermitted(this.authority.authorize(permission, resource, this.auth))
  }

  /**
   * Authorizes a permission over an element that does not exist yet.
   *
   * A creation has no element to read a classification off, so it is judged at
   * the Space default — which is what the element will carry. A Grant narrowed
   * to Concepts must not be a way to create Evidence.
   */
  authorizeNew(
    kind: ElementKind,
    schemaRef: string,
    permission: Permission,
  ): void {
    requirePermitted(
      this.authority.authorize(
        permission,
        {
          kind: kind.toLowerCase(),
          schema_ref: schemaRef,
          classification: this.authority.defaultClassification(),
          element_id: '',
        },
        this.auth,
      ),
    )
  }

  /** Authorizes a permission that is about the Space rather than an element. */
  require(permission: Permission): void {
    requirePermitted(
      this.authority.authorize(permission, spaceResource(), this.auth),
    )
  }

  /**
   * Whether this caller may withdraw or supersede one Assertion (§57.3, §57.4).
   *
   * Two ways to hold that authority, and administrative dislike is neither:
   *
   * ```text
   * the caller wrote it              withdrawing one's own record
   * the caller represents the actor  an ActorBinding says so
   * ```
   *
   * A moderator who holds neither may exclude the Assertion from recall with
   * `TRANSITION … TO "archived"` or `"tombstoned"`, but must not record it as
   * *the source having retracted* — that would be the engine stating something
   * about the source that never happened, which is the dishonesty §14.1 exists
   * to forbid. Importing is not writing it either: an imported claim's origin
   * names the Principal that ran the import, who gains no standing over it
   * (§41.7).
   */
  mayRepresentAssertion(row: AssertionRow): boolean {
    const wroteIt =
      row.origin.import === undefined && row.origin.principal_id === this.auth.principal_id
    return wroteIt || this.authority.isBoundToActor(row.asserted_by_key)
  }

  /**
   * Records that this statement exercised an ActorBinding (§33.2).
   *
   * First one wins: a Receipt names one binding, and a statement that spoke
   * as two actors is attributed to the first it spoke as.
   */
  exerciseBinding(bindingId: string): void {
    if (this.actorBinding === null) this.actorBinding = bindingId
  }

  /** Records a non-fatal caveat. */
  warn(message: string): void {
    this.warnings.push(message)
  }

  /** Whether this transaction formed the element, before its first commit. */
  isNewElement(id: ElementId): boolean {
    return this.staged.get(formatElementId(id))?.isNew === true
  }

  /** The handles bound so far, in wire form. */
  handles(): Record<string, string> {
    return Object.fromEntries(
      [...this.handleMap].map(([name, id]) => [name, formatElementId(id)]),
    )
  }

  /** The element a handle names, or `null` when it names none. */
  handle(name: string): ElementId | null {
    return this.handleMap.get(name) ?? null
  }

  /**
   * Declares a handle and mints the element it will name.
   *
   * The id has to exist before any clause is interpreted, because a clause may
   * reference a handle a later clause declares.
   *
   * A handle may be declared exactly once (§25): two clauses binding `?x` leave
   * every reference to it ambiguous, and picking either one would be a guess.
   */
  declare(name: string, kind: ElementKind): ElementId {
    this.requireFreeHandle(name)
    const id = this.mint(kind)
    this.handleMap.set(name, id)
    return id
  }

  /**
   * Claims one explicit position in an ordered structural field (§17.4).
   *
   * Returns `false` when this plan already claimed it — two references cannot
   * both be third, and picking one would be the engine choosing.
   *
   * Plan-wide rather than clause-wide, because §17.4 forbids *conflicting
   * explicit positions in one mutation plan* and a plan is free to spread them
   * across clauses.
   */
  claimPosition(elementId: number, field: string, index: number): boolean {
    const key = `${elementId}${field}`
    const claimed = this.structuralPositions.get(key) ?? new Set<number>()
    if (claimed.has(index)) return false
    claimed.add(index)
    this.structuralPositions.set(key, claimed)
    return true
  }

  /**
   * Re-points a declared handle at an element that already exists.
   *
   * The shell minted for the handle stays unstaged and is discarded at commit,
   * so a resolved retry writes nothing at all — which is the point: §52.1 says
   * a `client_key` proves a *retry*, and a retry that left a spare row behind
   * would still be a duplicate, just an invisible one.
   */
  rebind(name: string, id: ElementId): void {
    this.handleMap.set(name, id)
  }

  /**
   * Records one path's final value, refusing a plan that specifies two.
   *
   * §53.4: "Conflicting final mutation specifications for the same existing
   * target SHOULD fail." Clause source order is not a hidden last-write-wins,
   * and the alternative to failing is exactly that — the caller reads a
   * success and gets the value they wrote second, or first, depending on an
   * ordering the language does not give them.
   *
   * Two clauses writing the *same* value are not in conflict: a plan assembled
   * from parts may legitimately say a thing twice.
   *
   * @see rs/anda_cognitive_nexus/src/tx.rs — `claim_assignment`
   */
  claimAssignment(id: ElementId, path: string, value: Json): void {
    this.claimFinalValue(id, path, `set:${canonicalJson(value)}`)
  }

  /** Final absence differs from assigning null, including across clauses. */
  claimRemoval(id: ElementId, path: string): void {
    this.claimFinalValue(id, path, 'unset')
  }

  private claimFinalValue(id: ElementId, path: string, token: string): void {
    const key = `${formatElementId(id)}\u0000${path}`
    const seen = this.assignments.get(key)
    if (seen === undefined) {
      this.assignments.set(key, token)
      return
    }
    if (seen !== token) {
      throw errors.duplicateMutationTarget(
        `this mutation block gives ${formatElementId(id)}'s \`${path}\` two ` +
          `different final values; clause order is not a tie-break (§53.4), ` +
          `so say it once`,
      )
    }
  }

  private readonly structuralPositions = new Map<string, Set<number>>()
  private readonly assignments = new Map<string, string>()

  /** Freeze formed outputs before any selection mutation can change them. */
  freezeHandleViews(): void {
    this.handleViews.clear()
    for (const id of this.handleMap.values()) {
      const key = formatElementId(id)
      const staged = this.staged.get(key)
      if (staged !== undefined)
        this.handleViews.set(key, structuredClone(staged.element))
    }
  }

  handleView(id: ElementId): Element | null {
    const view = this.handleViews.get(formatElementId(id))
    return view === undefined ? null : structuredClone(view)
  }

  /** Mints an element with no handle — an anonymous `ENSURE PROPOSITION`. */
  mint(kind: ElementKind): ElementId {
    const id = this.store.reserve(kind, this.cx.space)
    this.shells.push(id)
    return id
  }

  /**
   * Binds a handle to an element that already has an id.
   *
   * Used by the clauses whose target cannot be minted up front — `UPSERT` may
   * resolve to an existing Concept and `ENSURE` to an existing tuple — so their
   * handles are bound during interpretation rather than declaration.
   */
  bindExisting(name: string, id: ElementId): void {
    this.requireFreeHandle(name)
    this.handleMap.set(name, id)
  }

  private requireFreeHandle(name: string): void {
    if (this.handleMap.has(name)) {
      throw errors.duplicateLocalHandle(
        `?${name} is declared more than once in this mutation block`,
      )
    }
  }

  /** Stages a newly created element's final row. */
  stageNew(id: ElementId, element: Element, verb: ChangeVerb = 'create'): void {
    this.staged.set(formatElementId(id), {
      element,
      isNew: true,
      changed: true,
      verb,
      baseVersion: 0,
      basePlanes: emptyPlanes(),
      baseRow: null,
    })
  }

  /**
   * Loads an existing element for modification, or returns the staged copy.
   *
   * Read-your-writes inside the transaction (§27): a clause that reads an
   * element another clause already changed sees the change, because both are
   * the same staged row.
   */
  load(id: ElementId): Element {
    const key = formatElementId(id)
    const found = this.staged.get(key)
    if (found !== undefined) return found.element

    const element = this.store.load(id)
    if (element === null) {
      throw errors.notFoundOrNotVisible(`no element ${key}`)
    }
    if (element.row.space !== this.cx.space) {
      throw errors.notFoundOrNotVisible(`${key} lives in another MemorySpace`)
    }
    this.staged.set(key, {
      element,
      isNew: false,
      changed: false,
      verb: 'update',
      baseVersion: element.row.version,
      basePlanes: structuredClone(element.row.plane_versions),
      baseRow: structuredClone(element.row) as unknown as JsonMap,
    })
    return element
  }

  /**
   * Reads an element without staging it or failing when it is absent.
   *
   * Read-your-writes like {@link load}, and deliberately weaker in both other
   * respects: a walk that only *follows* references — the `merged_into` chain
   * (§11.1) — should neither enlist every Concept it passed through in the
   * transaction nor abort because one of them is gone. A reference that
   * resolves to nothing is left as written, which is what §11.3 asks for.
   */
  peek(id: ElementId): Element | null {
    const found = this.staged.get(formatElementId(id))
    if (found !== undefined) return found.element
    const element = this.store.load(id)
    if (element === null || element.row.space !== this.cx.space) return null
    return element
  }

  /**
   * The Concept type of a staged element, when this transaction staged one.
   *
   * Endpoint validation has to see the transaction's own writes: a Proposition
   * whose subject was created by an earlier clause of the same block would
   * otherwise look untyped.
   */
  stagedConceptType(id: ElementId): string | null {
    const staged = this.staged.get(formatElementId(id))
    if (staged?.element.kind !== 'Concept')
      return this.declaredTypes.get(formatElementId(id)) ?? null
    const ref = staged.element.row.schema_ref
    return ref === ''
      ? (this.declaredTypes.get(formatElementId(id)) ?? null)
      : ref
  }

  /**
   * Marks a staged element as actually changed.
   *
   * Separate from {@link load} because loading is not modifying: a clause that
   * reads an element and decides to do nothing must not burn a version.
   */
  markChanged(id: ElementId, verb: ChangeVerb): void {
    const staged = this.staged.get(formatElementId(id))
    if (staged === undefined) return
    if (!staged.changed) {
      staged.changed = true
      if (!staged.isNew) staged.verb = verb
      return
    }
    if (!staged.isNew && outranks(verb, staged.verb)) staged.verb = verb
  }

  /**
   * Checks the trailing `EXPECT VERSION` guards against the pre-transaction
   * counters (§35.1, §35.2).
   *
   * The comparison is against what the element had when the transaction
   * started, not a value this transaction produced: a guard is a statement
   * about what the caller believed, and the caller could not have seen a
   * version that does not exist yet.
   *
   * A bare guard compares `_system.version`; one naming a plane compares that
   * plane's own counter, so a concurrent write to another plane of the same
   * element does not spoil it. An element this transaction is creating is at
   * version 0 on every plane, which is what makes the bare `EXPECT VERSION 0`
   * the create-only form (§35.2) and `EXPECT VERSION 0 OF <plane>` an
   * ordinary "never written" guard. Every guard is checked, in the order
   * written, and the first mismatch names its plane in `details.plane`.
   */
  expectVersions(id: ElementId, guards: readonly VersionGuard[]): void {
    if (guards.length === 0) return
    this.load(id)
    const staged = this.staged.get(formatElementId(id))
    const isNew = staged?.isNew === true
    const named = formatElementId(id)
    for (const guard of guards) {
      const set = this.guarded.get(named) ?? new Set<string>()
      set.add(guard.plane ?? 'version')
      this.guarded.set(named, set)
      if (guard.plane === null) {
        const actual = isNew ? 0 : (staged?.baseVersion ?? 0)
        if (actual !== guard.version) {
          throw errors.versionConflict(
            `${named} is at version ${actual}, not the expected ` +
              `${guard.version}; re-read it and decide again`,
          )
        }
        continue
      }
      const actual = isNew
        ? 0
        : planeCounter(staged?.basePlanes ?? emptyPlanes(), guard.plane)
      if (actual !== guard.version) {
        throw detailed.versionConflictOnPlane(
          guard.plane,
          `${named} is at version ${actual} of its ${guard.plane} plane, not ` +
            `the expected ${guard.version}; re-read it and decide again`,
        )
      }
    }
  }

  /**
   * Records that a caller-supplied reference resolved to another element
   * (an identity decision), so the commit can note it on whatever cites it.
   */
  recordReference(supplied: string, resolved: string): void {
    const identity = (this.authority.space.policies._kip_identity_changes ??
      []) as number[]
    this.referenceBindings.push({
      supplied,
      resolved,
      identity_version: Math.max(0, ...identity),
      path: `references[${this.referenceBindings.length}]`,
      op_id: this.cx.tx_id,
    })
  }

  /**
   * Commits everything staged, or reports what a dry run would have done.
   *
   * A dry run never establishes a durable cognitive commit (§69.3): it takes no
   * Space sequence and journals nothing. The caller runs it inside a
   * transaction it rolls back, so the shells go with it.
   *
   * A `no_effect` outcome under an idempotency key is journaled without a
   * sequence (§34.3): a client that lost the response to a write that changed
   * nothing must still be able to learn that it changed nothing, rather than
   * being told its key was never seen.
   */
  commit(idempotencyKey: string, requestDigest = ''): Outcome {
    for (const staged of this.staged.values()) {
      if (staged.changed && staged.verb !== 'purge') {
        const referenced = new Set(referencedIds(staged.element))
        // One entry per distinct resolution the element carries: every clause
        // that named the same reference records its own binding, and
        // attaching all of them to each citing element grows the audit
        // quadratically with the statement.
        const seen = new Set<string>()
        const bindings = this.referenceBindings.filter((binding) => {
          if (
            !isJsonMap(binding) ||
            typeof binding.resolved !== 'string' ||
            !referenced.has(binding.resolved)
          )
            return false
          const pair = JSON.stringify([binding.supplied ?? '', binding.resolved])
          if (seen.has(pair)) return false
          seen.add(pair)
          return true
        })
        if (!bindings.length) continue
        const origin = staged.element.row.origin
        origin._kip_runtime = {
          ...((origin._kip_runtime ?? {}) as JsonMap),
          input_references: bindings,
        }
      }
    }
    const importing = this.cx.origin.import !== undefined
    if (importing) this.validateImportedSchema()
    for (const staged of this.staged.values()) {
      if (staged.changed && staged.verb !== 'purge') {
        const old = baseElement(staged)
        validateRecord(
          this.env,
          render(staged.element),
          old ? render(old) : null,
          importing ? 'read' : 'write',
        )
        if (!importing) this.validateRevalidation(staged.element)
      }
    }
    this.captureActivityVersions()
    validateLearning(this)
    validateDurable(this)
    this.requestDigest = requestDigest
    const pending = [...this.staged.entries()].filter(
      ([, staged]) => staged.changed,
    )

    // Logical identities are checked before either preview or persistence.
    const keys = new Set<string>()
    for (const [, staged] of pending) {
      const element = staged.element
      if (element.kind !== 'Concept' || element.row.key === '') continue
      const row = element.row
      // Scoped by type lineage after promotions (§7.3, §20.16).
      const key = canonicalJson([this.env.lineage('ConceptType', row.lineage), row.key])
      const existing = this.store.conceptByKey(
        this.cx.space,
        this.env.lineagesOf('ConceptType', row.lineage),
        row.key,
      )
      if (keys.has(key) || (existing !== null && existing.id !== row.id))
        throw errors.identityConflict('a logical Concept key already identifies another element')
      keys.add(key)
    }
    this.propagateGovernance(pending)

    if (this.dryRun) {
      // A dry run leaves nothing behind. The caller usually wraps this in a
      // transaction it rolls back, but PREVIEW does not — and a shell that
      // survives is an id nobody can reach and nothing will reuse.
      const previewed = pending.map(([, staged]) => this.entryFor(staged, true))
      this.discardShells()
      return this.outcome('no_effect', null, null, previewed)
    }

    if (pending.length === 0 && this.controlEffects.length === 0) {
      // No sequence is taken, because nothing happened: a Space clock that
      // ticks for a no-op makes every `CHANGES SINCE` cursor report a change
      // that is not there.
      this.discardShells()
      if (idempotencyKey !== '')
        this.journal(null, null, idempotencyKey, [], requestDigest)
      return this.outcome('no_effect', null, null, [])
    }

    validateCommitLeases(this)
    const seq = this.store.nextSeq(this.cx.space)
    if (this.identityChanged || pending.some(([, s]) => s.verb === 'merge')) {
      const space = this.store.space(this.cx.space)!
      const history = (space.policies._kip_identity_changes ?? []) as Json[]
      space.policies = {
        ...space.policies,
        _kip_identity_changes: [...history, seq],
      }
      this.store.putSpace(space)
    }
    for (const [id, s] of pending) {
      if (s.verb === 'merge' && s.element.kind === 'Concept') {
        const key = `identity:${this.cx.tx_id}:${id}`
        this.controlEffects.push({
          record_id: key,
          space: this.cx.space,
          key,
          seq,
          version: 1,
          kind: 'identity',
          value: {
            decision_id: key,
            source: id,
            target: s.element.row.merged_into,
            actor: this.auth.principal_id,
            basis_seq: this.snapshotSeq,
            resolution_version: seq,
            status: 'active',
          },
          origin: this.cx.origin,
        })
      }
    }
    for (const row of this.controlEffects)
      this.store.putControl({ ...row, seq })
    const committedAt = nowTime()
    const changes: ChangeEntry[] = []
    const written = new Set<string>()

    for (const [id, staged] of pending) {
      const row = staged.element.row
      // The plane diff reads the row before the envelope is stamped, so the
      // stamp itself — `updated_at`, `updated_tx` — never counts as a change
      // to any plane.
      const entry = this.entryFor(staged, false)
      row.space = this.cx.space
      row.seq = seq
      row.updated_at = committedAt
      row.updated_tx = this.cx.tx_id
      // A purge keeps the origin it had, which is why `origin` is in
      // PURGE_KEEPS. Every other write records who the runtime observed (§26),
      // but the whole point of an identity stub is that an auditor can still
      // say something was here and who wrote it — and the version log that
      // would otherwise answer that has just been destroyed.
      if (staged.verb !== 'purge') row.origin = restampOrigin(row.origin, this.cx.origin)
      if (staged.isNew) {
        row.created_at = committedAt
        row.created_tx = this.cx.tx_id
      }
      if (row.state === '' || row.state === State.PENDING) {
        row.state = State.ACTIVE
      }
      this.store.put(staged.element, staged.verb, this.cx.tx_id, baseElement(staged))
      changes.push(entry)
      written.add(id)
    }

    // A shell nobody staged is a handle that was declared and never filled in —
    // a planning bug rather than data, so it is removed instead of committed
    // half-formed.
    this.discardUnwritten(written)

    this.journal(seq, committedAt, idempotencyKey, changes, requestDigest)
    return this.outcome('committed', seq, committedAt, changes)
  }

  /**
   * Requires `derive` for a derived element or a DependencyBasis carrier, and
   * holds a `dependency_validation` Activity to what it may claim: its pins
   * among its inputs, its outputs exact, and an Assertion's original premises
   * unchanged.
   */
  private validateRevalidation(element: Element): void {
    const contract = dependencyBasisOf(element.row)
    if (isDerived(element) || contract)
      requirePermitted(
        this.authority.authorize(
          'derive',
          resourceOfElement(element),
          this.auth,
        ),
      )
    if (element.kind !== 'Activity') return
    const row = element.row
    if (!contract) {
      if (row.activity_class === 'dependency_validation')
        throw errors.constraintViolation(
          'revalidation requires DependencyBasis',
        )
      return
    }
    for (const group of contract.groups as JsonMap[])
      for (const pin of group.pins as JsonMap[]) {
        if (!row.inputs.some((r) => referenceText(r) === pin.id))
          throw errors.constraintViolation(
            'dependency pin is absent from Activity inputs',
          )
      }
    if (row.activity_class !== 'dependency_validation') return
    if (row.status !== 'completed' || !row.outputs.length)
      throw errors.constraintViolation(
        'revalidation must complete and name its exact outputs',
      )
    const premises = (basis: JsonMap): string => {
      const groups = (basis.groups as JsonMap[])
        .map((g) => ({
          role: g.role,
          pins: (g.pins as JsonMap[])
            .map((p) => ({
              id: p.id,
              planes: isJsonMap(p.planes)
                ? Object.keys(p.planes).sort()
                : null,
            }))
            .sort((a, b) => canonicalJson(a).localeCompare(canonicalJson(b))),
        }))
        .sort((a, b) => canonicalJson(a).localeCompare(canonicalJson(b)))
      if (Array.isArray(basis.queries) && basis.queries.length > 0) {
        const queries = (basis.queries as JsonMap[])
          .map((q) => ({
            kind: q.kind,
            selector: q.selector,
            expectation: q.expectation,
          }))
          .sort((a, b) => canonicalJson(a).localeCompare(canonicalJson(b)))
        return canonicalJson({ groups, queries })
      }
      return canonicalJson(groups)
    }
    for (const output of row.outputs) {
      const id = tryParseElementId(referenceText(output))
      const target = id && this.store.load(id)
      if (!target || target.row.space !== this.cx.space)
        throw errors.notFoundOrNotVisible('revalidation target unavailable')
      if (this.staged.get(referenceText(output))?.changed)
        throw errors.constraintViolation(
          'refreshing an output requires a producing Activity, not revalidation',
        )
      requirePermitted(
        this.authority.authorize(
          'derive',
          resourceOfElement(target),
          this.auth,
        ),
      )
      if (target.kind !== 'Assertion') continue
      let original: string | null = null
      // A producer lists the output among its own, so the reverse index names
      // every candidate.
      for (const producer of this.store
        .activitiesWithOutput(this.cx.space, id)
        .map((activity) => activity.row as ActivityRow)) {
        if (
          producer.activity_class === 'dependency_validation' ||
          producer.status !== 'completed' ||
          producer.state !== State.ACTIVE ||
          (producer.created_tx !== target.row.created_tx &&
            producer.updated_tx !== target.row.updated_tx)
        )
          continue
        if (
          (
            (producer.origin._kip_runtime as JsonMap)
              ?.output_versions as JsonMap
          )?.[referenceText(output)] !== target.row.version
        )
          continue
        requirePermitted(
          this.authority.authorize(
            'read',
            resourceOfElement({ kind: 'Activity', row: producer }),
            this.auth,
          ),
        )
        const basis = dependencyBasisOf(producer)
        if (basis !== undefined) original = premises(basis)
      }
      if (original !== premises(contract))
        throw errors.constraintViolation(
          'revalidation cannot replace an Assertion original premises; create a new Assertion',
        )
    }
  }

  /**
   * Validates the Core and Package schema contracts of newly imported rows,
   * admitting packages in `validation_only` state (§41.3) while refusing
   * `installed`, `blocked` and `quarantined` ones.
   */
  private validateImportedSchema(): void {
    const endpointFacts = (value: Json): EndpointFacts => {
      const endpoint = endpointFromJson(value)
      if (endpoint.kind === 'literal') {
        return { kind: 'literal', datatype: endpoint.literal.datatype }
      }
      if (endpoint.kind === 'local') {
        const target = this.peek(endpoint.id)
        return {
          kind: 'element',
          elementKind: endpoint.id.kind,
          ...(target?.kind === 'Concept' && target.row.schema_ref !== ''
            ? { schemaRef: target.row.schema_ref }
            : {}),
        }
      }
      return { kind: 'unresolved' }
    }

    for (const staged of this.staged.values()) {
      if (!staged.isNew || !staged.changed || staged.verb === 'purge') continue
      const element = staged.element
      const primaryRef =
        element.kind === 'Concept'
          ? element.row.schema_ref
          : element.kind === 'Proposition'
            ? element.row.predicate_ref
            : ''
      const symbolNames = [
        primaryRef,
        ...Object.keys(element.row.facets),
        ...Object.keys(element.row.structural),
      ].filter((name) => name.startsWith('kip://'))
      for (const name of symbolNames) {
        const parsed = parseSymbolRef(name)
        const state = this.env.state(parsed.package.packageId)
        if (!allowsWrite(state) && state !== 'validation_only') {
          throw errors.protectedSchemaState(
            'package does not admit imported records',
          )
        }
      }

      const carrier: EndpointFacts =
        element.kind === 'Concept' && element.row.schema_ref !== ''
          ? { kind: 'element', elementKind: 'Concept', schemaRef: element.row.schema_ref }
          : { kind: 'element', elementKind: element.kind }

      if (element.kind === 'Concept') {
        const symbol = this.env.resolveSymbol('ConceptType', element.row.schema_ref, 'read')
        const pkg = this.env.definitionPackage(symbol)
        const def = pkg === undefined ? undefined : conceptTypeDef(pkg, symbol.name)
        if (def?.value_schema !== undefined) {
          validateValue(def.value_schema as Json, element.row.attributes)
        }
        validateAttributes(
          formatSymbolRef(symbol),
          def?.attributes,
          element.row.attributes,
        ).throwIfInvalid()
      } else if (element.kind === 'Proposition') {
        const symbol = this.env.resolveSymbol('PredicateType', element.row.predicate_ref, 'read')
        const pkg = this.env.definitionPackage(symbol)
        const def = pkg === undefined ? undefined : predicateDef(pkg, symbol.name)
        if (def !== undefined) {
          const ref = formatSymbolRef(symbol)
          validatePredicateEndpoints(
            ref,
            def,
            endpointFacts(element.row.subject),
            endpointFacts(element.row.object),
          ).throwIfInvalid()
          validatePredicateObjectLiteral(
            ref,
            def,
            endpointFromJson(element.row.object),
          ).throwIfInvalid()
        }
      }

      for (const [name, value] of Object.entries(element.row.facets)) {
        if (!isJsonMap(value)) {
          throw errors.typeMismatch(`Facet ${name} must be a JSON object`)
        }
        const symbol = this.env.resolveSymbol('Facet', name, 'read')
        const pkg = this.env.definitionPackage(symbol)
        const def = pkg === undefined ? undefined : facetDef(pkg, symbol.name)
        if (def === undefined) throw errors.schemaSymbolNotFound(name)
        const ref = formatSymbolRef(symbol)
        validateFacetCarrier(ref, def, carrier).throwIfInvalid()
        validateFacet(ref, def, value).throwIfInvalid()
      }

      for (const [field, values] of Object.entries(element.row.structural)) {
        if (!Array.isArray(values)) {
          throw errors.typeMismatch('structural references must be an array')
        }
        const symbol = this.env.resolveSymbol('StructuralField', field, 'read')
        const pkg = this.env.definitionPackage(symbol)
        const def = pkg === undefined ? undefined : structuralFieldDef(pkg, symbol.name)
        if (def === undefined) throw errors.schemaSymbolNotFound(field)
        const keys = values.map((v) => endpointKey(endpointFromJson(v)))
        const targets = values.map(endpointFacts)
        const ref = formatSymbolRef(symbol)
        validateStructural(ref, def, keys).throwIfInvalid()
        validateStructuralEndpoints(ref, def, carrier, targets).throwIfInvalid()
      }
    }
  }

  private captureActivityVersions(): void {
    const importing = this.cx.origin.import !== undefined
    for (const staged of this.staged.values()) {
      const element = staged.element
      if (
        !staged.changed ||
        element.kind !== 'Activity' ||
        !['completed', 'failed', 'cancelled'].includes(element.row.status)
      )
        continue
      if (
        staged.baseRow &&
        ['completed', 'failed', 'cancelled'].includes(
          String(staged.baseRow.status),
        )
      )
        continue
      const activity = element.row
      const contract = importing ? undefined : dependencyBasisOf(activity)
      const inputs: JsonMap = {}
      if (contract) {
        const seq = Number(contract.basis_seq)
        if (
          !Number.isSafeInteger(seq) ||
          seq < 0 ||
          seq > this.store.currentSeq(this.cx.space)
        )
          throw errors.constraintViolation(
            'DependencyBasis cannot name a future snapshot',
          )
        for (const group of contract.groups as JsonMap[]) {
          for (const pin of group.pins as JsonMap[]) {
            const id = tryParseElementId(String(pin.id))
            if (!id)
              throw errors.constraintViolation('invalid DependencyBasis source')
            const pending = this.staged.get(formatElementId(id))
            const retained = pending?.isNew
              ? pending.element
              : this.store.elementAt(this.cx.space, id, seq)
            if (!retained)
              throw errors.constraintViolation(
                'DependencyBasis source version is unavailable',
              )
            if (!pending?.isNew)
              requirePermitted(
                this.authority.authorize(
                  'read',
                  resourceOfElement(retained),
                  this.auth,
                ),
              )
            const version = pending?.isNew ? 1 : retained.row.version
            if (version !== pin.version)
              throw errors.versionConflict(
                'DependencyBasis must pin the version actually read',
              )
            const planes = render(retained)._system as JsonMap
            for (const [plane, expected] of Object.entries(
              (pin.planes ?? {}) as JsonMap,
            )) {
              if (
                pinnedPlane(planes.plane_versions as JsonMap, plane) !==
                expected
              )
                throw errors.versionConflict(
                  'DependencyBasis plane pin does not match retained input',
                )
            }
            const key = formatElementId(id)
            if (inputs[key] !== undefined && inputs[key] !== version)
              throw errors.constraintViolation(
                'conflicting DependencyBasis pins',
              )
            inputs[key] = version
          }
        }
      }
      for (const reference of activity.inputs) {
        const key = referenceText(reference)
        const id = tryParseElementId(key)
        if (!id || inputs[key] !== undefined) continue
        if (contract)
          throw errors.constraintViolation(
            'derived Activity input is missing its read pin',
          )
        const pending = this.staged.get(key)
        const version = pending
          ? pending.isNew
            ? 1
            : pending.baseVersion
          : this.store.load(id)?.row.version
        if (version === undefined)
          throw errors.notFoundOrNotVisible('Activity input is unavailable')
        inputs[key] = version
      }
      const outputs: JsonMap = {}
      for (const reference of activity.outputs) {
        const key = referenceText(reference)
        const id = tryParseElementId(key)
        if (!id) continue
        const pending = this.staged.get(key)
        const output = pending?.element ?? this.store.load(id)
        if (!importing && activity.inputs.length && output)
          requirePermitted(
            this.authority.authorize(
              'derive',
              resourceOfElement(output),
              this.auth,
            ),
          )
        const version = pending?.changed
          ? pending.isNew
            ? 1
            : pending.baseVersion + 1
          : this.store.load(id)?.row.version
        if (version === undefined)
          throw errors.notFoundOrNotVisible('Activity output is unavailable')
        outputs[key] = version
      }
      activity.origin = {
        ...activity.origin,
        _kip_runtime: {
          ...((activity.origin._kip_runtime ?? {}) as JsonMap),
          input_versions: inputs,
          output_versions: outputs,
        },
      }
    }
  }

  /**
   * Assigns the version and plane counters one staged element will commit
   * with, and builds its Change Envelope entry (§35.5, §6.3, §36.1).
   *
   * The counters are advanced on the row itself, so the row the store writes
   * and the entry the stream reports agree by construction. A preview
   * computes the same entry without keeping the advance: the row is discarded
   * with the transaction.
   */
  private entryFor(staged: Staged, preview: boolean): ChangeEntry {
    const row = staged.element.row
    const diff = diffPlanes(staged.element, staged.baseRow)
    const planes = structuredClone(staged.basePlanes)
    for (const plane of diff.planes) bumpPlane(planes, plane)
    const version = staged.isNew ? 1 : staged.baseVersion + 1
    if (!preview) {
      row.version = version
      row.plane_versions = planes
    }
    const op = wireOp(staged.verb)
    const state = lifecycleMove(staged.element, staged.baseRow)
    // A lifecycle entry with no visible move is the one shape §36.1 forbids:
    // every lifecycle verb this engine writes changes `state` or the record's
    // own status, so reaching here without one is a bug, not a wire choice.
    const entryElement: Element = preview
      ? ({ kind: staged.element.kind, row: { ...row, version } } as Element)
      : staged.element
    return changeEntryOf(entryElement, op, {
      ...(staged.isNew ? {} : { old_version: staged.baseVersion }),
      ...(op === 'lifecycle' && state !== null ? { state } : {}),
      touched: staged.isNew ? [] : diff.touched,
      // §36.1 asks for the counters of each plane the entry touched. The wire
      // shape carries the three named planes together, so an entry that moved
      // any plane reports the element's complete counters after the commit and
      // `touched` says which moved; a create reports none, its counters being
      // implied by the content it was created with.
      //
      // Through `planesToJson`, so `facets` is absent when the element carries
      // no Facet counter — the same bytes the Rust engine writes, and the same
      // spelling `_system.plane_versions` already uses.
      ...(!staged.isNew && diff.planes.size > 0
        ? { planes: planesToJson(planes) }
        : {}),
    })
  }

  private journal(
    seq: number | null,
    committedAt: string | null,
    idempotencyKey: string,
    changes: ChangeEntry[],
    requestDigest: string,
  ): void {
    this.store.putTransaction({
      tx_id: this.cx.tx_id,
      space: this.cx.space,
      // A `no_effect` outcome took no sequence; it is journaled at the one it
      // started from, and `transactionsInSpace` reads committed rows only.
      seq: seq ?? this.snapshotSeq,
      snapshot_seq: this.snapshotSeq,
      committed_at: committedAt ?? this.cx.at,
      status: seq === null ? 'no_effect' : 'committed',
      transaction_class: changes.length
        ? 'cognitive'
        : this.controlEffects.some((c) =>
              [
                'schema',
                'identity',
                'policy',
                'trust',
                'authorization',
              ].includes(c.kind),
            )
          ? 'governance'
          : this.controlEffects.length
            ? 'service'
            : 'cognitive',
      idempotency_key: idempotencyKey,
      request_digest: requestDigest,
      semantic_plan_digest: '',
      result_digest: '',
      schema_environment_version: this.env.version,
      result: {
        ...this.result,
        ...(this.runtimeResult ? { runtime: this.runtimeResult } : {}),
        handles: this.handles(),
        actor_binding_id: this.actorBinding,
        control_changes: this.controlEffects
          .filter((c) =>
            ['schema', 'identity', 'policy', 'trust', 'authorization', 'recording'].includes(
              c.kind,
            ),
          )
          .map((c) => ({ kind: c.kind, version: String(seq) })),
      } as Json,
      changes,
    })
  }

  /**
   * Carries classification and authority lineage onto derived elements.
   *
   * At commit rather than per clause: a mutation block is declarative, so an
   * Activity may list its outputs *after* the clause that created them, and a
   * per-clause walk would miss exactly the inputs that arrived later (§21–§24).
   *
   * Two things travel along those links, in opposite directions:
   *
   * ```text
   * classification   joins upward    the output is at least as restricted
   * authority        recorded        the ceiling it may later be raised to
   * ```
   *
   * Classification is applied here because it has to be right the moment the
   * element becomes readable — *read secret Evidence, summarize, write public
   * summary* is an exfiltration path if the summary lands public even briefly
   * (§31.2). Authority is only *recorded*, because everything is created at
   * the bottom of the ladder and so cannot exceed anything; the lineage is what
   * an elevation reads when somebody asks to raise it (§31.5).
   */
  private propagateGovernance(pending: [string, Staged][]): void {
    const derived = this.derivations()
    for (const [key, staged] of pending) {
      if (!staged.isNew) continue
      const inputs = derived.get(key) ?? []
      if (inputs.length === 0) continue

      const block: JsonMap = { ...staged.element.row.governance }
      const fallback = this.authority.defaultClassification()
      const own = classificationOf(staged.element)
      let joined = own === '' ? fallback : own
      for (const input of inputs) {
        joined = classification.join(joined, this.classificationOfInput(input))
      }
      // Only stated when it says something the Space default does not: an
      // element labelled with the default carries no label, which is what keeps
      // "states none" and "states the default" the same element.
      if (joined !== fallback) block.classification = joined
      block.authority_lineage = inputs
      staged.element.row.governance = block
    }
  }

  /**
   * The material inputs of every new element this transaction stages (§99).
   *
   * Two directions, because derivation is recorded from both ends: an element's
   * own citations, and — walking the other way — the inputs of any Activity that
   * lists it as an output. A summarizer that records `Activity{inputs: [E-1],
   * outputs: [E-2]}` has said E-2 came from E-1 without E-2 mentioning E-1.
   */
  private derivations(): Map<string, string[]> {
    const out = new Map<string, string[]>()
    const add = (target: string, inputs: readonly string[]) => {
      const found = out.get(target) ?? []
      for (const input of inputs) {
        if (input !== target && !found.includes(input)) found.push(input)
      }
      out.set(target, found)
    }
    for (const [key, staged] of this.staged) {
      add(key, materialInputs(staged.element))
    }
    for (const staged of this.staged.values()) {
      if (staged.element.kind !== 'Activity') continue
      const inputs = staged.element.row.inputs
        .map(referenceText)
        .filter((v) => v !== '')
      for (const output of staged.element.row.outputs.map(referenceText)) {
        if (output !== '') add(output, inputs)
      }
    }
    return out
  }

  /**
   * The classification of one derivation input.
   *
   * Read from the staging map *and* the store. Reading only the staged ones
   * makes propagation work inside a single `MUTATE` and stop working the moment
   * the Evidence was written earlier — which is the ordinary case, and the
   * failure is silent.
   *
   * An input that is not there at all reads as the Space default rather than as
   * unclassified: §95 forbids letting absence mean `public`.
   */
  private classificationOfInput(reference: string): string {
    const fallback = this.authority.defaultClassification()
    const id = tryParseElementId(reference)
    if (id === null) return fallback
    const staged = this.staged.get(formatElementId(id))
    const element = staged?.element ?? this.store.load(id)
    if (element === null) return fallback
    const label = classificationOf(element)
    return label === '' ? fallback : label
  }

  /**
   * Removes the shells this run minted.
   *
   * Called on the paths that do not commit. `transactionSync` would roll them
   * back anyway; doing it explicitly keeps a `PREVIEW` that runs outside one
   * from leaving rubbish behind.
   */
  discardShells(): void {
    this.discardUnwritten(new Set())
  }

  private discardUnwritten(written: ReadonlySet<string>): void {
    for (const id of this.shells) {
      if (!written.has(formatElementId(id))) {
        this.store.removeShell(id)
      }
    }
    this.shells.length = 0
  }

  private outcome(
    status: 'committed' | 'no_effect',
    seq: number | null,
    committedAt: string | null,
    changes: ChangeEntry[],
  ): Outcome {
    return {
      status,
      tx_id: this.cx.tx_id,
      space_id: this.cx.space,
      space_seq: seq,
      snapshot_seq: this.snapshotSeq,
      committed_at: committedAt,
      schema_environment_version: this.env.version,
      handles: this.handles(),
      changes,
      warnings: this.warnings,
      actor_binding_id: this.actorBinding,
      request_digest: this.requestDigest,
    }
  }
}

/**
 * The element as this transaction first loaded it, or `null` for one it
 * created. Nothing writes an element row before commit, so this is the stored
 * row, without reading it again.
 */
export function baseElement(staged: Staged): Element | null {
  return staged.baseRow === null
    ? null
    : ({ kind: staged.element.kind, row: staged.baseRow } as unknown as Element)
}

// ---------------------------------------------------------------------------
// Version planes (§6.3)
// ---------------------------------------------------------------------------

/**
 * The row columns that belong to the `attributes` plane, by kind: fields and
 * attributes, as §6.3 puts it. Core record fields are reported as
 * `fields.<name>` and a Concept's attribute members as `attributes.<name>`.
 *
 * Lifecycle columns live in {@link LIFECYCLE_COLUMNS} instead: they are named
 * in `touched` like everything else, and they advance no plane.
 */
const FIELD_COLUMNS: Readonly<
  Record<ElementKind, readonly [column: string, path: string][]>
> = {
  Concept: [
    ['key', 'fields.key'],
    ['name', 'fields.name'],
    ['canonical_id', 'fields.canonical_id'],
    ['aliases', 'fields.aliases'],
  ],
  Proposition: [],
  Assertion: [
    ['proposition_id', 'fields.proposition'],
    ['asserted_by', 'fields.asserted_by'],
    ['stance', 'fields.stance'],
    ['mode', 'fields.mode'],
    ['confidence', 'fields.confidence'],
    ['asserted_at', 'fields.asserted_at'],
    ['valid_from', 'fields.valid_time'],
    ['valid_until', 'fields.valid_time'],
  ],
  Evidence: [
    ['evidence_class', 'fields.evidence_class'],
    ['payload_mode', 'fields.payload'],
    ['payload_inline', 'fields.payload'],
    ['content_ref', 'fields.payload'],
    ['content_digest', 'fields.content_digest'],
    ['media_type', 'fields.media_type'],
    ['observed_at', 'fields.observed_at'],
  ],
  Activity: [
    ['activity_class', 'fields.activity_class'],
    ['started_at', 'fields.started_at'],
    ['ended_at', 'fields.ended_at'],
    ['parameters_digest', 'fields.parameters_digest'],
  ],
}

/**
 * The lifecycle columns, by kind: named in `touched` and belonging to no plane.
 *
 * `_system.state`, a record's own `status`, the supersession and correction
 * links, `retracted_at`, `merged_into` — a lifecycle move advances `version`
 * and nothing else, unless the same statement also finalized content (§6.3).
 * They are still named so a Watch can see what moved without reading payload
 * (§36.1).
 */
const LIFECYCLE_COLUMNS: Readonly<
  Record<ElementKind, readonly [column: string, path: string][]>
> = {
  Concept: [['merged_into', 'fields.merged_into']],
  Proposition: [],
  Assertion: [
    ['status', 'fields.status'],
    ['retracted_at', 'fields.retracted_at'],
    ['supersedes', 'fields.supersedes'],
    ['superseded_by', 'fields.superseded_by'],
  ],
  Evidence: [
    ['status', 'fields.status'],
    ['corrects', 'fields.corrects'],
    ['corrected_by', 'fields.corrected_by'],
  ],
  Activity: [['status', 'fields.status']],
}

/** The Core structural columns, by kind (§8.2), for the `structural` plane. */
const CORE_STRUCTURAL_COLUMNS: Readonly<
  Record<ElementKind, readonly [column: string, path: string][]>
> = {
  Concept: [],
  Proposition: [],
  Assertion: [
    ['evidence_refs', 'structural.evidence'],
    ['context_refs', 'structural.context'],
  ],
  Evidence: [
    ['source_refs', 'structural.source'],
    ['generated_by', 'structural.generated_by'],
  ],
  Activity: [
    ['inputs', 'structural.inputs'],
    ['outputs', 'structural.outputs'],
    ['associated_actors', 'structural.associated_actors'],
  ],
}

/** What one commit changed on an element: the paths, and the planes they sit on. */
export interface PlaneDiff {
  touched: string[]
  planes: Set<PlaneKey>
}

/**
 * Diffs an element against the row it was loaded as (§6.3, §36.1).
 *
 * A created element has no before, so every populated plane counts as written
 * once: a Concept created with a name and a Facet starts at `attributes: 1,
 * facets: {X: 1}`, and `EXPECT VERSION 0 OF ATTRIBUTES` on it afterwards is a
 * stale guard rather than a true statement. `touched` is empty for a create —
 * the entry says `create`, and listing every path would only repeat the row.
 */
export function diffPlanes(
  element: Element,
  before: JsonMap | null,
): PlaneDiff {
  const after = element.row as unknown as Record<string, Json>
  const touched: string[] = []
  const planes = new Set<PlaneKey>()
  const differs = (column: string): boolean =>
    before === null
      ? populated(after[column])
      : !jsonEquals(
          (before[column] ?? null) as Json,
          (after[column] ?? null) as Json,
        )

  const seen = new Set<string>()
  /** Names a path, and — where one is given — the plane it advances. */
  const touch = (path: string, plane?: PlaneKey): void => {
    if (plane !== undefined) planes.add(plane)
    if (before !== null && !seen.has(path)) {
      seen.add(path)
      touched.push(path)
    }
  }

  for (const [column, path] of FIELD_COLUMNS[element.kind]) {
    if (differs(column)) touch(path, 'attributes')
  }
  for (const [column, path] of LIFECYCLE_COLUMNS[element.kind]) {
    if (differs(column)) touch(path)
  }
  if (element.kind === 'Concept') {
    const was = before === null ? {} : asJsonMap(before.attributes)
    const now = asJsonMap(after.attributes)
    for (const name of memberDiff(was, now))
      touch(`attributes.${name}`, 'attributes')
  }
  for (const [column, path] of CORE_STRUCTURAL_COLUMNS[element.kind]) {
    if (differs(column)) touch(path, 'structural')
  }
  {
    const was = before === null ? {} : asJsonMap(before.structural)
    const now = asJsonMap(after.structural)
    for (const symbol of memberDiff(was, now)) {
      touch(`structural.${symbolLocalName(symbol)}`, 'structural')
    }
  }
  if (differs('retention') || differs('expires_at'))
    touch('retention', 'retention')
  {
    const was = before === null ? {} : asJsonMap(before.facets)
    const now = asJsonMap(after.facets)
    for (const symbol of memberDiff(was, now)) {
      const local = symbolLocalName(symbol)
      touch(`facets.${local}`, `facets.${local}`)
    }
  }
  // The engine state, and the Governance block: both move under a lifecycle or
  // a Governance decision rather than a content write, so both are named and
  // neither advances a plane. Reported so a Watch sees an archive or a relabel
  // without reading payload (§36.1).
  if (differs('state')) touch('state')
  if (before !== null) {
    const was = asJsonMap(before.governance)
    const now = asJsonMap(after.governance)
    for (const member of memberDiff(was, now)) touch(`governance.${member}`)
  }
  // Sorted, so the same commit reports the same list whichever order the
  // clauses that made it ran in — the two engines then agree entry for entry.
  touched.sort()
  return { touched, planes }
}

/**
 * The stored status before and after, for a `lifecycle` entry (§36.1).
 *
 * `_system.state` when the engine state moved — archived, tombstoned,
 * quarantined, merged, purged — and otherwise the record's own lifecycle
 * status: an Assertion's retraction, an Evidence correction, an Activity
 * status. `null` when neither moved.
 */
export function lifecycleMove(
  element: Element,
  before: JsonMap | null,
): { from: string; to: string } | null {
  if (before === null) return null
  const row = element.row as ElementRow
  const stateBefore = typeof before.state === 'string' ? before.state : ''
  if (stateBefore !== row.state) return { from: stateBefore, to: row.state }
  if ('status' in row) {
    const statusBefore = typeof before.status === 'string' ? before.status : ''
    if (statusBefore !== row.status)
      return { from: statusBefore, to: row.status }
  }
  return null
}

/** The members whose value differs between two maps, in `after`-then-`before` order. */
function memberDiff(before: JsonMap, after: JsonMap): string[] {
  const out: string[] = []
  for (const name of Object.keys(after)) {
    if (
      !Object.hasOwn(before, name) ||
      !jsonEquals(before[name] as Json, after[name] as Json)
    ) {
      out.push(name)
    }
  }
  for (const name of Object.keys(before)) {
    if (!Object.hasOwn(after, name)) out.push(name)
  }
  return out
}

/** Whether a freshly created element carries anything on one column. */
function populated(value: Json | undefined): boolean {
  if (value === undefined || value === null || value === '') return false
  if (Array.isArray(value)) return value.length > 0
  if (typeof value === 'object') return Object.keys(value).length > 0
  if (typeof value === 'number') return value !== 0 && value !== -1
  return true
}
