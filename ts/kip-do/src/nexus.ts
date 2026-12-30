/**
 * The Cognitive Nexus: one KIP 2.0 engine over one Durable Object's SQLite.
 *
 * This is the seam a host holds. It owns the Space registry, the Schema
 * Environment, and the transaction boundary — and it is deliberately thin,
 * because everything interesting lives in the layers below it.
 *
 * The transaction boundary is the one thing it cannot delegate.
 * `ctx.storage.transactionSync` gives real all-or-nothing commit, so a KML
 * statement either lands whole or leaves nothing behind, shells included. The
 * Rust engine supplies this property with durable redo plans; this engine
 * uses the platform transaction.
 */

import * as attentionWatch from './attention/watch.js'
import * as attentionWork from './attention/work.js'
import * as attentionEvaluation from './attention/evaluation.js'
import * as attentionDispatch from './attention/dispatch.js'
import * as attentionCatalog from './attention/catalog.js'
import * as contextualTrust from './trust.js'
import type {
  AttentionConfig,
  RuntimePin,
  WakeRecord,
  WakeRetry,
  WakeContinuation,
  WakePage,
  WakeResumeVerifier,
  PreparedWatchPage,
  WatchEvaluation,
  DispatchLookup,
  DispatchLookupObserver,
} from './attention/types.js'
import type { TrustConfiguration } from './trust.js'
import * as runtime from './runtime.js'
import { Transaction } from './tx.js'
import { artifactValue } from './control.js'
import { digest } from './schema/contracts.js'
import type {
  ArtifactPin,
  EvaluationPolicy,
  DispatchRequest,
  EvaluationRule,
} from './cognitive.js'
import { isJsonMap } from './json.js'
import { lineageText as lineageOf } from './schema/symbol.js'
import { parseElementId, tryParseElementId } from './id.js'
import { resourceOfElement } from './governance/index.js'
import type { ConceptRow, ElementVersionRow } from './store/rows.js'
import { publishControl, type ControlRecord } from './control.js'
import { policyFromSettings } from './projection/policy.js'
import { verifyArtifact } from './schema/contracts.js'
import { scopedIdempotencyKey } from './idempotency.js'
import { errors, KipError } from './errors.js'
import { formatElementId } from './id.js'
import {
  EffectiveAuthority,
  archiveExpired,
  classify,
  Approved,
  elevateAuthority,
  isPermitted,
  parsePermission,
  principalClass,
  quarantine,
  release,
  tombstoneExpired,
  requirePermitted,
  resolveApproval,
  spaceResource,
  SYSTEM_PRINCIPAL,
  systemAuth,
  type ActorBindingRow,
  type ApprovalRow,
  type AuthContext,
  type Authorization,
  type DelegationRow,
  type ElementGovernanceContext,
  type GovernancePolicyRow,
  type GrantRow,
  type Permission,
  type PrincipalGroupRow,
  type PrincipalRow,
  type ResourceContext,
} from './governance/index.js'
import {
  kmlPermissions,
  kqlPermissions,
  metaPermissions,
} from './governance/gate.js'
import { isAlwaysAudited } from './governance/index.js'
import type { Json, JsonMap } from './json.js'
import { parseKip } from './kip/parser.js'
import type { ElementId } from './id.js'
import type { Command, KmlStatement, KqlQuery, MetaCommand } from './kip/ast.js'
import { executeKml, type IngestContext, type KmlContext } from './kml/index.js'
import { boundValue, parameter } from './kml/value.js'
import { executeKqlPage, type KqlAnswer, type KqlContext } from './kql/index.js'
import { executeMeta, type MetaContext } from './meta/index.js'
import {
  importCapsule as runImportCapsule,
  type CapsuleImportOptions,
  type ImportReport,
  type SymbolMapping,
} from './capsule/index.js'
import { capabilityState } from './meta/capabilities.js'
import { type HostCapabilities, validateHostCapabilities } from './meta/host.js'
import { repairRecording as runRepair, type RecordingRepair } from './repair.js'
import {
  controlResult,
  type ControlAnswer,
  type ControlOperation,
  type ControlTarget,
} from './control-operation.js'
import {
  readExposures as runReadExposures,
  recordExposures as runRecordExposures,
  type ExposureInput,
  type ExposureQuery,
} from './exposure.js'
import {
  BUNDLED_PACKAGES,
  CORE_PACKAGE,
  CORE_PACKAGE_REF,
  DRAFT_PACKAGE_ID,
  DRAFT_PACKAGE_REF,
  DRAFT_PACKAGE_VERSION,
  KIND_NAMES,
  SchemaEnvironment,
  answersLocalNames,
  checkDraftDefinition,
  defines,
  draftIsEmpty,
  draftPackage,
  draftSymbolRef,
  emptyLock,
  isQualified,
  lockFromJson,
  packageRefOf,
  formatPackageRef,
  parsePackage,
  parseSymbolRef,
  rejectCoreShadowing,
  retainSpaceLocal,
  checkFunctionalBy,
  type DraftKind,
  type SchemaLock,
  type SchemaPackage,
} from './schema/index.js'
import {
  Store,
  type TransactionRow,
  type ActorBindingDraft,
  type DelegationDraft,
  type GrantDraft,
  type GroupDraft,
  type PolicyDraft,
  type SpaceRow,
  State,
  type Element,
} from './store/index.js'
import { canonicalJson } from './json.js'
import { sha256Text, sha3_256Text } from './digest.js'
import { normalizeTime, nowTime } from './time.js'
import type { Outcome } from './tx.js'

/**
 * What one retention sweep did, and what it left alone (§19.1, §60.3).
 *
 * The counts are the point. A sweep that reported only what it touched would
 * read as complete, and "swept 4" when 9 expired is the shape of a compliance
 * failure nobody notices.
 */
export interface RetentionSweep {
  /** The elements it acted on. */
  swept: string[]
  /** How many were kept because a legal hold blocks removal (§60.3). */
  held: number
  /** How many the caller was not authorized to act on. */
  refused: number
  /** How many were left for the next sweep by `limit`. */
  remaining: number
}

/** The Space a Nexus uses when the caller names none. */
export const DEFAULT_SPACE = 'kip:space:default'

/**
 * How many resolved environments a Nexus keeps: the current one of each
 * Space it serves, plus the few a historical read or a `DEFINE` burst reaches.
 */
const ENVIRONMENT_CACHE_SIZE = 16

/** The artifacts this build ships, by exact reference. */
const BUNDLED_BY_REF = new Map<string, SchemaPackage>(
  [CORE_PACKAGE, ...BUNDLED_PACKAGES].map((artifact) => [
    formatPackageRef(packageRefOf(artifact)),
    artifact,
  ]),
)

/**
 * Declared digests of the earlier revisions of each bundled package that a
 * released engine bundled.
 *
 * The draft revises these packages without a version bump, so an object an
 * earlier release bootstrapped holds the old bytes and would refuse the
 * current ones as a same-version replacement (§20.11). Connecting replaces
 * exactly these revisions with the bundled one; any other mismatch stays an
 * integrity failure.
 */
const SUPERSEDED_BUNDLED = new Map<string, readonly string[]>([
  ['kip://profiles/cognitive-memory@2.0.0', [
    'sha256:734aa0fd93b6258d433a6f71915d9d5118552e2ea0458a3050d368dcfcc1d1b3',
    'sha256:6639aa468d8728a7adf42ae4a306394a06ed69906ee8e29c87c25c06a6a6dd9c',
    'sha256:d9ac14b97268297c5c6718e2a88f21ff3dea36697329bd83c13226fe9216b32e',
  ]],
  ['kip://domains/general@1.0.0', [
    'sha256:454f59b9d54dbeded59a24e167e5c5cbf880e015622ba7b713d43ab521e55b87',
    'sha256:ef27799f6aa0b4960103af8a61334ed40e5452ce69eca1bdcba89d390782253f',
    'sha256:fb3b3d9f4dc043515f4f327c7a459548bafd5854c7fee8bee11b9fdd2eac2c04',
  ]],
])

/** Content digests of the bundled artifacts, each checked once per isolate. */
const bundledDigests = new Map<SchemaPackage, string>()

/**
 * Checks an artifact for installation and returns its content digest.
 *
 * A bundled artifact is this module's own constant, installed on every
 * construction and never mutated, so it is checked once. A host's artifact
 * is checked every time: the same object may have been changed since.
 */
function checkedDigest(artifact: SchemaPackage): string {
  const known = bundledDigests.get(artifact)
  if (known !== undefined) return known
  verifyArtifact(artifact)
  packageRefOf(artifact)
  rejectCoreShadowing(artifact)
  checkFunctionalBy(artifact)
  const digest = sha256Text(canonicalJson(artifact))
  if (BUNDLED_BY_REF.get(formatPackageRef(packageRefOf(artifact))) === artifact) {
    bundledDigests.set(artifact, digest)
  }
  return digest
}

/**
 * The Principal a Nexus attributes its own bootstrap writes to.
 *
 * Re-exported rather than restated: the Governance lattice already fixes this
 * id, and two spellings of one identity is the kind of drift that reads as a
 * different Principal only after something has already been written under the
 * wrong one.
 */
export { SYSTEM_PRINCIPAL }

/** Options a host may set when connecting. */
export interface NexusOptions {
  /** The Space every command runs in unless told otherwise. */
  space?: string
  /**
   * Whether to install the bundled Schema Package artifacts.
   *
   * Installing is not activating (§20.12): a host still has to say which
   * packages its Space resolves through.
   */
  installBundled?: boolean
}

export class CognitiveNexus {
  registerWakeResumeVerifier(
    condition: Json,
    pin: RuntimePin,
    verifier: WakeResumeVerifier,
  ): string {
    return attentionWork.registerResumeVerifier(this, condition, pin, verifier)
  }

  /** Restore trusted bindings on startup. A digest cannot be rebound live. */
  registerEvaluationRule(artifact: Json, evaluator: EvaluationRule): string {
    return this.store.evaluationRules.register(artifact, evaluator)
  }

  /**
   * Declares what the host serves around this Nexus: a Memory Interface
   * binding, durable Brain Runtime workers, receiver fencing (§67.4).
   *
   * A raw Nexus answers `false` for all three. The declaration is checked
   * against this engine — a level whose Nexus level this engine does not claim
   * is refused rather than advertised (Memory Interface §2) — and replaces any
   * earlier one. It is process state: a restarted host declares it again.
   */
  setHostCapabilities(host: HostCapabilities): void {
    validateHostCapabilities(host, (name) => capabilityState(name) === true)
    this.store.hostCapabilities = structuredClone(host)
  }

  /** What the host has declared; empty for a raw Nexus. */
  hostCapabilities(): HostCapabilities {
    return structuredClone(this.store.hostCapabilities)
  }

  readonly store: Store
  readonly space: string
  private readonly storage: DurableObjectStorage

  /** Lazily built by {@link CognitiveNexus.systemSession}. */
  private system: Session | null = null

  /** Resolved Schema Environments, oldest first; see `resolveEnvironment`. */
  private readonly environments = new Map<string, SchemaEnvironment>()

  private constructor(
    storage: DurableObjectStorage,
    store: Store,
    space: string,
  ) {
    this.storage = storage
    this.store = store
    this.space = space
  }

  /** Opens (or creates) the Nexus held by one Durable Object. */
  static connect(
    storage: DurableObjectStorage,
    options: NexusOptions = {},
  ): CognitiveNexus {
    const store = new Store(storage.sql)
    const space = options.space ?? DEFAULT_SPACE
    const nexus = new CognitiveNexus(storage, store, space)

    storage.transactionSync(() => {
      // A shell surviving a crash is impossible while every statement runs in
      // a transaction; the sweep stays because the invariant is cheap to
      // enforce and a surviving `pending` row would be invisible rather than
      // obviously wrong.
      store.sweepPending()
      // Default deny would lock an embedded host out of its own database, so
      // the system Principal exists and owns the default Space. That is not a
      // bypass: the in-process host runs with owner authority *through* the
      // authorization path, so a Space whose policy denies something denies it
      // here too (§28.2).
      store.governance.ensurePrincipal({
        principal_id: SYSTEM_PRINCIPAL,
        principal_class: principalClass.SYSTEM,
        display_name: 'the engine itself',
        auth_provider: 'engine',
      })
      if (store.space(space) === null) nexus.registerSpace(space)
      nexus.upgradeBundledPackages()
      if (options.installBundled !== false) {
        for (const artifact of [CORE_PACKAGE, ...BUNDLED_PACKAGES]) {
          nexus.installPackage(artifact, 'bundled')
        }
      }
    })
    return nexus
  }

  /** The Space registry row. */
  spaceRow(space = this.space): SpaceRow {
    const row = this.store.space(space)
    if (row === null) {
      throw errors.notFoundOrNotVisible(`no MemorySpace ${space}`)
    }
    return row
  }

  /**
   * Installs one Schema Package artifact.
   *
   * Immutable by reference: the same `package_id@version` arriving with
   * different content is an integrity error rather than an update (§20.4), so
   * a re-install of identical bytes is a no-op and a changed one is refused.
   */
  installPackage(artifact: SchemaPackage, source: string): void {
    const digest = checkedDigest(artifact)
    const ref = formatPackageRef(packageRefOf(artifact))
    const existing = this.store.packageByRef(ref)
    if (existing !== null) {
      if (existing.content_digest !== digest) {
        throw errors.digestMismatch(
          `${ref} is already installed with different content; a package ` +
            `version identifies one canonical content forever`,
        )
      }
      return
    }
    const declared = artifact.integrity?.content_digest ?? ''
    this.store.installPackage({
      package_ref: ref,
      package_id: packageRefOf(artifact).packageId,
      version: artifact.manifest?.version ?? '',
      content_digest: digest,
      // Recorded, not verified: the artifact's own digest is computed under a
      // canonicalization profile that is still a draft.
      declared_digest: declared,
      artifact: artifact as unknown as JsonMap,
      installed_at: nowTime(),
      source,
    })
  }

  /**
   * Replaces an installed earlier revision of a bundled package with the
   * bundled bytes ({@link SUPERSEDED_BUNDLED}), before any environment
   * resolves, whether or not this object installs the bundle.
   */
  private upgradeBundledPackages(): void {
    for (const [ref, superseded] of SUPERSEDED_BUNDLED) {
      const row = this.store.packageByRef(ref)
      const artifact = BUNDLED_BY_REF.get(ref)
      if (row === null || artifact === undefined || !superseded.includes(row.declared_digest)) {
        continue
      }
      this.store.replacePackage({
        ...row,
        content_digest: checkedDigest(artifact),
        declared_digest: artifact.integrity?.content_digest ?? '',
        artifact: artifact as unknown as JsonMap,
        installed_at: nowTime(),
      })
    }
  }

  /**
   * Activates a Schema Lock, minting a new environment version.
   *
   * An identical lock is not re-activated: every activation mints a version
   * that transactions record (§20.9), and a restart is not a schema change.
   */
  ensureSchema(lock: SchemaLock, space = this.space): SchemaEnvironment {
    return this.storage.transactionSync(() => {
      const current = this.store.schemaEnv(space)
      // The draft package and its promotions are Space history, not a host's
      // to drop (§20.16): an activation carries them forward.
      lock = retainSpaceLocal(lock, current === null ? null : lockFromJson(current.lock))
      if (!draftIsEmpty(lock.draft) && lock.states[DRAFT_PACKAGE_ID] !== 'active') {
        throw errors.constraintViolation(
          `${DRAFT_PACKAGE_REF} is the Space's draft vocabulary and stays active once defined (§20.16)`,
        )
      }
      if (
        current !== null &&
        canonicalJson(current.lock) === canonicalJson(lock)
      ) {
        return this.environment(space)
      }
      // Resolving first is what stops a lock naming an uninstalled package
      // from becoming the Space's environment: it fails here, not at the first
      // symbol lookup somewhere unrelated.
      const version = (current?.version ?? 0) + 1
      const env = this.resolveEnvironment(version, lock)
      const snapshotSeq = this.store.currentSeq(space)
      const firstActivation = current === null
      const seq = firstActivation ? snapshotSeq + 1 : this.store.nextSeq(space)
      const activatedAt = nowTime()
      const txId = firstActivation ? '' : `tx-${space}-${seq}-${activatedAt}`
      this.store.appendSchemaEnv({
        space,
        version,
        lock: lock as unknown as JsonMap,
        created_at: activatedAt,
        tx_id: txId,
        seq,
      })
      const row = this.spaceRow(space)
      row.schema_environment_version = version
      this.store.putSpace(row)
      if (!firstActivation) {
        this.store.putTransaction({
          tx_id: txId,
          space,
          seq,
          snapshot_seq: snapshotSeq,
          committed_at: activatedAt,
          status: 'committed',
          transaction_class: 'governance',
          idempotency_key: '',
          request_digest: '',
          semantic_plan_digest: '',
          result_digest: '',
          schema_environment_version: version,
          // A new environment is a `schema` control change (§36.1).
          result: {
            schema_environment_version: version,
            control_changes: [{ kind: 'schema', version: String(seq) }],
          },
          changes: [],
        })
      }
      return env
    })
  }

  /**
   * Adds one symbol to the Space's draft vocabulary (§20.16).
   *
   * `definition` is the `DEFINE` body with its parameters bound. Only adds: a
   * name that already names a symbol of this kind anywhere in the environment
   * fails `SchemaSymbolConflict`, even when the definition is identical — a
   * retry is deduplicated by its idempotency key, never by content. The
   * definition persists with its endpoint types resolved to exact references,
   * and commits as its own governance transaction that advances
   * `schema_environment_version` and publishes a `schema` control change.
   *
   * @see rs/anda_cognitive_nexus/src/store/schema.rs — `define_draft_symbol`
   */
  defineDraftSymbol(
    space: string,
    kind: DraftKind,
    name: string,
    definition: Json,
    journal: { idempotencyKey?: string; requestDigest?: string } = {},
  ): Outcome {
    const symbolKind = kind === 'Predicate' ? 'PredicateType' : 'ConceptType'
    const reference = draftSymbolRef(name)
    let parsedName: string | null = null
    try {
      parsedName = parseSymbolRef(reference).name
    } catch {
      parsedName = null
    }
    if (name === '' || isQualified(name) || parsedName !== name) {
      throw errors.invalidIdentifier(
        `${JSON.stringify(name)} is not a symbol name DEFINE can add; a draft symbol is named ` +
          'by a bare local name, without a package or `/` (§20.16)',
      )
    }
    checkDraftDefinition(kind, definition)
    const env = this.environment(space)
    const existing = env.nameTaken(symbolKind, name)
    if (existing !== null) {
      throw errors.schemaSymbolConflict(
        `${JSON.stringify(name)} already names ${existing}; DEFINE only adds, and a draft ` +
          'symbol never shadows another (§20.16)',
      )
    }
    // Endpoint types persist as exact references, like any package's.
    const body = structuredClone(definition) as JsonMap
    if (symbolKind === 'PredicateType') {
      for (const side of ['subject', 'object']) {
        const endpoint = body[side]
        if (!isJsonMap(endpoint) || !Array.isArray(endpoint.concept_types)) continue
        endpoint.concept_types = endpoint.concept_types.map((local) => {
          if (typeof local !== 'string') {
            throw errors.constraintViolation(`${side}.concept_types names Concept Types as strings`)
          }
          return env.resolveSymbolText('ConceptType', local, 'read')
        })
      }
    } else {
      const attributes = isJsonMap(body.attributes) ? body.attributes : {}
      attributes.open = true
      attributes.fields ??= {}
      body.attributes = attributes
    }
    body.ref = reference
    body.kind = symbolKind

    const lock = structuredClone(env.lock) as SchemaLock
    const draft = lock.draft ?? {}
    const section = symbolKind === 'PredicateType' ? 'predicates' : 'concept_types'
    draft[section] = { ...(draft[section] ?? {}), [name]: body }
    lock.draft = draft
    lock.packages[DRAFT_PACKAGE_ID] = DRAFT_PACKAGE_VERSION
    lock.states[DRAFT_PACKAGE_ID] = 'active'
    checkFunctionalBy(draftPackage(lock.draft))
    const version = env.version + 1
    this.resolveEnvironment(version, lock)
    return this.commitEnvironment(space, lock, {
      ref: reference,
      schema_environment_version: version,
    }, journal)
  }

  /**
   * Promotes a draft symbol (§20.16): a Schema migration that maps its lineage
   * onto a symbol of the same kind in an installed package, with the rename
   * semantics of §20.14. Elements written under the draft keep their exact
   * reference and are read through the target's lineage from the new
   * environment version on. A draft symbol is promoted at most once.
   */
  promoteDraftSymbol(
    space: string,
    kind: 'ConceptType' | 'PredicateType',
    from: string,
    to: string,
    journal: { idempotencyKey?: string; requestDigest?: string } = {},
  ): Outcome {
    const env = this.environment(space)
    const prefix = `${DRAFT_PACKAGE_REF}/`
    const name = from.startsWith(prefix) ? from.slice(prefix.length) : from
    const section = kind === 'PredicateType' ? 'predicates' : 'concept_types'
    if (!Object.hasOwn(env.lock.draft?.[section] ?? {}, name)) {
      throw errors.schemaSymbolNotFound(
        `this Space's draft vocabulary defines no ${KIND_NAMES[kind]} named ${JSON.stringify(name)}`,
      )
    }
    const fromRef = draftSymbolRef(name)
    const fromLineage = lineageOf(fromRef)
    if ((env.lock.lineage_maps ?? []).some((m) => m.kind === kind && m.from === fromLineage)) {
      throw errors.constraintViolation(
        `${fromRef} was already promoted; a draft symbol is promoted at most once (§20.16)`,
      )
    }
    let target: string
    if (isQualified(to)) {
      target = to
    } else {
      // The draft's own local name would resolve to itself.
      const candidates: string[] = []
      for (const [packageId, version] of Object.entries(env.lock.packages).sort()) {
        const packageRef = `${packageId}@${version}`
        if (packageRef === DRAFT_PACKAGE_REF) continue
        const artifact = env.artifact(packageRef)
        if (artifact !== undefined && answersLocalNames(env.state(packageId)) && defines(artifact, kind, to)) {
          candidates.push(`${packageRef}/${to}`)
        }
      }
      if (candidates.length === 0) {
        throw errors.schemaSymbolNotFound(
          `no installed package defines the ${KIND_NAMES[kind]} ${JSON.stringify(to)} in this Space`,
        )
      }
      if (candidates.length > 1) {
        throw errors.schemaSymbolAmbiguous(
          `the ${KIND_NAMES[kind]} ${JSON.stringify(to)} is defined by more than one package; ` +
            'name the target by its exact reference',
        )
      }
      target = candidates[0]!
    }
    if (parseSymbolRef(target).package.packageId === DRAFT_PACKAGE_ID) {
      throw errors.constraintViolation(
        'a draft symbol is promoted to a symbol of an installed package, never to another draft ' +
          'symbol (§20.16)',
      )
    }
    const resolved = env.resolveSymbolText(kind, target, 'read')
    const lock = structuredClone(env.lock) as SchemaLock
    const promoted = { kind, from: fromLineage, to: lineageOf(resolved) }
    lock.lineage_maps = [...(lock.lineage_maps ?? []), promoted]
    const version = env.version + 1
    this.resolveEnvironment(version, lock)
    return this.commitEnvironment(space, lock, {
      ...promoted,
      schema_environment_version: version,
    }, journal)
  }

  /**
   * Commits a new Schema Environment version as its own governance
   * transaction: the environment row, the Space's version, and a journal
   * entry whose result carries the `schema` control change (§36.1).
   */
  private commitEnvironment(
    space: string,
    lock: SchemaLock,
    result: JsonMap,
    journal: { idempotencyKey?: string; requestDigest?: string } = {},
  ): Outcome {
    return this.storage.transactionSync(() => {
      const current = this.store.schemaEnv(space)
      const version = (current?.version ?? 0) + 1
      const snapshotSeq = this.store.currentSeq(space)
      const seq = this.store.nextSeq(space)
      const committedAt = nowTime()
      const txId = `tx-${space}-${seq}-${committedAt}`
      this.store.appendSchemaEnv({
        space,
        version,
        lock: lock as unknown as JsonMap,
        created_at: committedAt,
        tx_id: txId,
        seq,
      })
      const row = this.spaceRow(space)
      row.schema_environment_version = version
      this.store.putSpace(row)
      const recorded: Omit<TransactionRow, 'id'> = {
        tx_id: txId,
        space,
        seq,
        snapshot_seq: snapshotSeq,
        committed_at: committedAt,
        status: 'committed',
        transaction_class: 'governance',
        idempotency_key: journal.idempotencyKey ?? '',
        request_digest: journal.requestDigest ?? '',
        semantic_plan_digest: '',
        result_digest: '',
        schema_environment_version: version,
        result: {
          ...result,
          control_changes: [{ kind: 'schema', version: String(seq) }],
        } as Json,
        changes: [],
      }
      this.store.putTransaction(recorded)
      return { ...replay(recorded as TransactionRow), warnings: [] }
    })
  }

  /** Activates exactly the named packages, installing them first if given. */
  activatePackages(
    artifacts: readonly (SchemaPackage | string)[],
    space = this.space,
  ): SchemaEnvironment {
    const lock = emptyLock()
    lock.packages['kip://core'] = '2.0.0'
    lock.states['kip://core'] = 'active'
    for (const source of artifacts) {
      const artifact =
        typeof source === 'string' ? parsePackage(source) : source
      this.installPackage(artifact, 'host')
      const ref = packageRefOf(artifact)
      lock.packages[ref.packageId] = artifact.manifest?.version ?? ''
      lock.states[ref.packageId] = 'active'
    }
    return this.ensureSchema(lock, space)
  }

  /** The Space's current Schema Environment. */
  environment(space = this.space): SchemaEnvironment {
    const row = this.store.schemaEnv(space)
    if (row === null) return SchemaEnvironment.coreOnly()
    return this.resolveEnvironment(row.version, lockFromJson(row.lock))
  }

  /**
   * A Space's Schema Environment at one version (§20.9).
   *
   * What a historical read resolves symbols through. Version 0 is the Core-only
   * environment a Space has before it activates anything — an honest answer
   * rather than a missing one, because a read at a coordinate before the first
   * activation happened under exactly that.
   */
  environmentAt(space: string, version: number): SchemaEnvironment {
    if (version === 0) return SchemaEnvironment.coreOnly()
    const row = this.store.schemaEnv(space, version)
    if (row === null) {
      throw errors.historicalSchemaUnavailable(
        `${space} has no Schema Environment version ${version}; the coordinate ` +
          `cannot be resolved under the schema that was in force at it`,
      )
    }
    return this.resolveEnvironment(row.version, lockFromJson(row.lock))
  }

  /**
   * Resolves a lock over the installed artifacts, reusing an earlier
   * resolution of the same inputs.
   *
   * Every command asks for its Space's environment, and resolving one decodes
   * and checks every installed artifact — most of a small read's cost. The key
   * is everything resolution reads: the version, the lock and the digest of
   * each installed artifact. A package ref names one content forever, so an
   * install can only add a line to that list, and a resolution made inside a
   * transaction that rolled back keys on exactly the inputs it read — it is
   * right for them whenever they recur. Environments are immutable, so one
   * instance is shared by every caller.
   */
  private resolveEnvironment(version: number, lock: SchemaLock): SchemaEnvironment {
    const installed = this.store
      .installedPackages()
      .map((row) => `${row.package_ref}=${row.content_digest}`)
      .join('\n')
    const key = `${version}\u0000${canonicalJson(lock)}\u0000${installed}`
    const cached = this.environments.get(key)
    if (cached !== undefined) return cached
    const env = SchemaEnvironment.resolve(version, lock, this.artifacts())
    if (this.environments.size >= ENVIRONMENT_CACHE_SIZE) {
      const oldest = this.environments.keys().next()
      if (oldest.done !== true) this.environments.delete(oldest.value)
    }
    this.environments.set(key, env)
    return env
  }

  /**
   * Every installed artifact, by exact reference.
   *
   * A bundled artifact installed with the content this build ships is read as
   * the build's own object rather than decoded from its row: the digest says
   * the two are the same bytes, and the shipped object is the one whose
   * contracts are already known to hold.
   */
  private artifacts(): Map<string, SchemaPackage> {
    const out = new Map<string, SchemaPackage>([
      [CORE_PACKAGE_REF, CORE_PACKAGE],
    ])
    for (const { package_ref, content_digest } of this.store.installedPackages()) {
      const bundled = BUNDLED_BY_REF.get(package_ref)
      const artifact =
        bundled !== undefined && checkedDigest(bundled) === content_digest
          ? bundled
          : (this.store.packageByRef(package_ref)?.artifact as unknown as SchemaPackage)
      out.set(package_ref, artifact)
    }
    return out
  }

  /**
   * One authenticated caller's view of this Nexus.
   *
   * This is what a multi-tenant host executes through: it authenticates the
   * caller itself, builds an {@link AuthContext} from what it *observed*, and
   * every command run here is authorized against the control plane before it
   * touches anything.
   *
   * A session holds identity, not authority. Authority is resolved from the
   * control plane on each request, so a session that has been running since
   * January does not still hold what January's Grants said (§28.6).
   */
  session(auth: AuthContext): Session {
    return new Session(this, auth)
  }

  /**
   * A session running as the engine itself.
   *
   * The embedded case: one object, one owner, and the object *is* the owner. A
   * host serving more than one caller must not use this — authenticate and go
   * through {@link CognitiveNexus.session}, or every caller is the owner.
   *
   * One instance, reused. A `Session` holds identity and nothing else —
   * authority is re-resolved from the control plane on every command, which is
   * what makes a revocation take effect for a session that started before it
   * (§28.6) — so a cached one is not a cached decision, and the convenience
   * methods below reach it on every call.
   */
  systemSession(): Session {
    return (this.system ??= this.session(systemAuth()))
  }

  /** Parses and runs one KML statement, returning its receipt. */
  execute(command: string, params: JsonMap = {}): Outcome {
    return this.systemSession().execute(command, params)
  }

  /**
   * Parses and runs one META command.
   *
   * META is read-only by construction, with one exception the language makes
   * explicit: `PREVIEW KML` runs the real dry-run path, which writes nothing.
   */
  describe(command: string, params: JsonMap = {}, read: ReadOptions = {}): Json {
    return this.systemSession().describe(command, params, read)
  }

  /** Parses and runs one META command, reporting its page cursor. */
  describePage(
    command: string,
    params: JsonMap = {},
    read: ReadOptions = {},
  ): { result: Json; nextCursor: string | null; truncated: boolean } {
    return this.systemSession().describePage(command, params, read)
  }

  /**
   * Parses and runs one KQL query, returning the bare result array.
   *
   * Reads take no transaction: a Durable Object is single-threaded, so nothing
   * can change underneath a query that has already started.
   */
  query(command: string, params: JsonMap = {}, read: ReadOptions = {}): Json[] {
    return this.systemSession().query(command, params, read)
  }

  /** Runs one KQL command, reporting its coordinates and page cursor (§50). */
  queryPage(
    command: string,
    params: JsonMap = {},
    read: ReadOptions = {},
  ): KqlAnswer {
    return this.systemSession().queryPage(command, params, read)
  }

  /** Runs one parsed KQL query, reporting its coordinates and page cursor. */
  findPage(
    query: KqlQuery,
    params: JsonMap = {},
    options: Partial<KqlContext> & ReadOptions = {},
  ): KqlAnswer {
    return this.systemSession().findPage(query, params, options)
  }

  /** Runs one parsed KQL query and returns its rows. */
  find(
    query: KqlQuery,
    params: JsonMap = {},
    options: Partial<KqlContext> & ReadOptions = {},
  ): Json[] {
    return this.findPage(query, params, options).rows
  }

  /** Runs one KML statement, all-or-nothing. */
  mutate(
    statement: KmlStatement,
    params: JsonMap = {},
    options: MutationOptions = {},
  ): Outcome {
    return this.systemSession().mutate(statement, params, options)
  }

  /** Runs a command and returns the failure instead of throwing it. */
  tryExecute(
    command: string,
    params: JsonMap = {},
  ): { ok: Outcome } | { error: KipError } {
    return this.systemSession().tryExecute(command, params)
  }

  /**
   * Imports a Capsule into `spaceId` as the engine's system Principal (§39, §41).
   */
  importCapsule(
    spaceId: string,
    capsule: Json,
    options: CapsuleImportOptions = {},
  ): ImportReport {
    return this.systemSession().importCapsule(spaceId, capsule, options)
  }

  /**
   * Runs `body` inside the object's transaction.
   *
   * Exposed for {@link Session}, which owns the command paths but not the
   * storage handle. The boundary is the platform's: a clause that throws
   * unwinds everything the statement wrote, shells included.
   *
   * @internal
   */
  transact<T>(body: () => T): T {
    return this.storage.transactionSync(body)
  }

  private registerSpace(space: string): void {
    this.store.createSpace({
      space_id: space,
      uri: '',
      name: space,
      description: 'A KIP 2.0 MemorySpace.',
      owner_principal: SYSTEM_PRINCIPAL,
      owners: [SYSTEM_PRINCIPAL],
      status: 'active',
      default_policy_id: '',
      trust_policy_id: '',
      // Never `public` by default: §95 forbids reading an absent
      // classification as freely disclosable.
      default_classification: 'internal',
      audit_mode: 'standard',
      created_at: nowTime(),
      seq: 0,
      schema_environment_version: 0,
      self_concept: '',
      policies: {} as Json as JsonMap,
    })
  }
}

/**
 * The `read` block of a request envelope (§85).
 *
 * A snapshot token binds a read to the coordinate a previous `DESCRIBE
 * SNAPSHOT` reported, which is how a caller makes several requests answer at
 * one coordinate rather than at whatever each of them happens to find.
 */
export interface ReadOptions {
  snapshot_token?: string
}

/** The execution knobs a caller may vary without changing engine truth. */
export interface MutationOptions {
  space?: string
  operation?: JsonMap
  idempotencyKey?: string
  dryRun?: boolean
  /**
   * The request envelope's ingestion context (§71.1).
   *
   * Minted into this statement's transaction, so the command cites `:key`
   * rather than retyping the observation into its own text.
   */
  ingest?: IngestContext
}

/**
 * One authenticated caller's view of a Nexus.
 *
 * Every command runs through {@link Session.gate} first, which asks whether this
 * Principal may do this *here at all*. That is Space scope and deliberately so:
 * at this point no element has been read, and reading one to decide whether it
 * may be read would be the disclosure the check exists to prevent. Per-element
 * authorization happens where the elements are.
 *
 * The session caches identity and nothing else. Authority is resolved from the
 * control plane on every command, which is what makes a revocation take effect
 * for a session that started before it (§28.6).
 */
export class Session {
  readonly nexus: CognitiveNexus
  readonly auth: AuthContext

  constructor(nexus: CognitiveNexus, auth: AuthContext) {
    this.nexus = nexus
    this.auth = auth
  }

  /** What this Principal may do in a Space, resolved fresh. */
  effectiveAuthority(space = this.nexus.space): EffectiveAuthority {
    return EffectiveAuthority.resolve(this.nexus.store, space, this.auth)
  }

  /** Parses and runs one KML statement, returning its receipt. */
  execute(command: string, params: JsonMap = {}): Outcome {
    canonicalJson(params)
    const parsed: Command = parseKip(command)
    if ('Kml' in parsed) return this.mutate(parsed.Kml, params)
    throw errors.languageMismatch(
      'this command is not a KML statement; a query has no receipt — use ' +
        'query() for KQL and describe() for META',
    )
  }

  /** Parses and runs one KQL query, returning the bare result array. */
  query(command: string, params: JsonMap = {}, read: ReadOptions = {}): Json[] {
    return this.queryPage(command, params, read).rows
  }

  /** Runs one KQL command, reporting its coordinates and page cursor (§50). */
  queryPage(
    command: string,
    params: JsonMap = {},
    read: ReadOptions = {},
  ): KqlAnswer {
    canonicalJson(params)
    const parsed: Command = parseKip(command)
    if (!('Kql' in parsed)) {
      throw errors.languageMismatch('this command is not a KQL query')
    }
    return this.findPage(parsed.Kql, params, read)
  }

  /** Parses and runs one META command. */
  describe(command: string, params: JsonMap = {}, read: ReadOptions = {}): Json {
    return this.describePage(command, params, read).result
  }

  /**
   * Parses and runs one META command, reporting its page cursor.
   *
   * `LIST` answers with a bare array and `SEARCH` with an object carrying its
   * own `next_cursor`, so the token a caller needs to continue a `LIST` has
   * nowhere to ride in the body — it comes back here instead. A cursor is
   * opaque (§88.4), so a caller that is never handed one cannot page at all.
   */
  describePage(
    command: string,
    params: JsonMap = {},
    read: ReadOptions = {},
  ): { result: Json; nextCursor: string | null; truncated: boolean } {
    const parsed: Command = parseKip(command)
    if (!('Meta' in parsed)) {
      throw errors.languageMismatch('this command is not a META command')
    }
    return this.metaPage(parsed.Meta, params, read)
  }

  /** Runs one parsed META command, reporting its page cursor. */
  metaPage(
    meta: MetaCommand,
    params: JsonMap = {},
    read: ReadOptions = {},
  ): { result: Json; nextCursor: string | null; truncated: boolean } {
    canonicalJson(params)
    const space = this.nexus.space
    const authority = this.effectiveAuthority(space)
    const decisions = this.gate(authority, metaPermissions(meta))
    const page: { next_cursor?: string; truncated?: boolean } = {}
    const cx: MetaContext = {
      store: this.nexus.store,
      space,
      env: this.nexus.environment(space),
      request: params,
      snapshotToken: read.snapshot_token,
      environmentAt: (version) => this.nexus.environmentAt(space, version),
      environmentOf: (targetSpace) => this.nexus.environment(targetSpace),
      authority,
      auth: this.auth,
      page,
    }
    // `PREVIEW KML` mints shells to allocate ids and then discards them, so it
    // runs inside a transaction like any other mutation path — one that is
    // simply never committed.
    const result = this.nexus.transact(() => {
      const answer = executeMeta(meta, cx)
      this.consume(decisions)
      return answer
    })
    // §63.5: `truncated` says a LIST DEPENDENTS walk was cut short by an
    // element this caller may not discover, without saying where.
    return {
      result,
      nextCursor: page.next_cursor ?? null,
      truncated: page.truncated === true,
    }
  }

  /** Runs one parsed KQL query, reporting its coordinates and page cursor. */
  findPage(
    query: KqlQuery,
    params: JsonMap = {},
    options: Partial<KqlContext> & ReadOptions = {},
  ): KqlAnswer {
    canonicalJson({
      query,
      params,
      request: options.request,
      operation: options.operation,
    })
    const space = options.space ?? this.nexus.space
    const authority = this.effectiveAuthority(space)
    // Both spellings, because both reach `executeKql`: the envelope's
    // `snapshot_token` and the context's own `snapshotToken`. Gating on one of
    // them would let the other buy a historical read for the price of an
    // ordinary one, which is the whole reason this argument exists.
    const snapshotToken = options.snapshot_token ?? options.snapshotToken
    const decisions = this.gate(
      authority,
      kqlPermissions(query, snapshotToken !== undefined),
    )
    const result = executeKqlPage(query, {
      store: this.nexus.store,
      space,
      env: this.nexus.environment(space),
      request: params,
      environmentAt: (version) => this.nexus.environmentAt(space, version),
      ...options,
      snapshotToken,
      // After the spread: a caller may vary the Space or the parameters, and
      // must not be able to vary who it is by passing an `options` object.
      authority,
      auth: this.auth,
    })
    this.consume(decisions)
    return result
  }

  /** Runs one parsed KQL query and returns its rows. */
  find(
    query: KqlQuery,
    params: JsonMap = {},
    options: Partial<KqlContext> & ReadOptions = {},
  ): Json[] {
    return this.findPage(query, params, options).rows
  }

  /** Runs one KML statement, all-or-nothing. */
  mutate(
    statement: KmlStatement,
    params: JsonMap = {},
    options: MutationOptions = {},
  ): Outcome {
    canonicalJson({
      statement,
      params,
      operation: options.operation,
      ingest: options.ingest,
    })
    const space = options.space ?? this.nexus.space
    const authority = this.effectiveAuthority(space)
    const needed = kmlPermissions(statement)
    // What a supplied key is journaled under, and what it was spent on.
    const journal =
      options.idempotencyKey === undefined
        ? { idempotencyKey: undefined, requestDigest: undefined }
        : {
            idempotencyKey: scopedIdempotencyKey(this.auth.principal_id, options.idempotencyKey),
            requestDigest: requestDigest(statement, params, options.operation),
          }

    // §26, §33: a timeout is not an abort. A client that lost its response
    // resends the same key and gets the outcome its first attempt produced,
    // rather than writing a second time or being told its own write is a
    // conflict.
    //
    // Authorized before it answers — a replay is still a read of what this
    // Space did — but deliberately *without* resolving approvals: nothing is
    // being done a second time, and an approval the first attempt already
    // spent must not make a lost response unrecoverable.
    const replayed =
      options.idempotencyKey === undefined || options.dryRun === true
        ? null
        : this.nexus.store.transactionForKey(
            space,
            this.auth.principal_id,
            options.idempotencyKey,
          )
    if (replayed !== null) {
      for (const permission of needed) {
        requirePermittedForReplay(
          authority.authorize(permission, spaceResource(), this.auth),
        )
      }
      // §34.4: the same key on different work is a caller bug, not a retry.
      // Replaying the first outcome would tell the second write it succeeded,
      // hand back a receipt for a transaction that did something else, and
      // leave the work it asked for undone — silently, since the response
      // looks ordinary. An empty stored digest is a transaction journaled
      // before this check existed; those replay as they did.
      requireSameRequest(replayed, options.idempotencyKey!, journal.requestDigest!)
      return replay(replayed)
    }

    const decisions = this.gate(authority, needed)
    // §20.16: a standalone DEFINE is its own governance transaction, never a
    // clause of a mutation plan. Parameters bind before any check.
    const only = statement.clauses.length === 1 ? statement.clauses[0]! : null
    if (only !== null && 'Define' in only) {
      if (options.dryRun === true) {
        throw errors.unsupportedCapability('a dry-run DEFINE is not supported; use DESCRIBE to inspect the draft vocabulary')
      }
      const define = only.Define
      const b = { tx: null as never, request: params, operation: options.operation ?? {} }
      const name = 'Param' in define.name ? parameter(b, define.name.Param) : define.name.Name
      if (typeof name !== 'string') {
        throw errors.typeMismatch(`DEFINE names its symbol with a string, got ${JSON.stringify(name)}`)
      }
      const definition = Object.fromEntries(
        Object.entries(define.definition).map(([member, value]) => [member, boundValue(b, value)]),
      )
      return this.nexus.transact(() => {
        const outcome = this.nexus.defineDraftSymbol(space, define.kind, name, definition, journal)
        this.consume(decisions)
        return outcome
      })
    }
    const provenance = accessProvenance(needed, authority, this.auth)
    const cx: KmlContext = {
      store: this.nexus.store,
      space,
      env: this.nexus.environment(space),
      // `_system.origin` records who the runtime *observed*, never what the
      // content claimed (§26). It is the session's Principal, so an element
      // written under a revoked identity stays attributable to it.
      origin: this.origin(),
      request: params,
      ingest: options.ingest,
      operation: options.operation,
      ...journal,
      dryRun: options.dryRun,
      // After the spread, for the same reason as the read path: identity is not
      // one of the knobs an options object may turn.
      authority,
      auth: this.auth,
    }
    const outcome = this.nexus.transact(() => {
      const committed = executeKml(statement, cx)
      this.consume(decisions)
      return committed
    })
    return provenance === null
      ? outcome
      : { ...outcome, governance: provenance }
  }

  /**
   * What this Principal could do in a Space at a past instant (§48.5).
   *
   * A historical answer, and nothing more: that a Principal could read something
   * in January says nothing about whether it can today (§48.5). Reading it needs
   * `read_governance_history`, which is separate from `read_audit` — one is what
   * the control plane *was*, the other is what people *did*.
   */
  accessAsOf(at: string, space = this.nexus.space): Json {
    const now = this.effectiveAuthority(space)
    requirePermitted(
      now.authorize('read_governance_history', spaceResource(), this.auth),
    )
    const then = EffectiveAuthority.resolveAt(
      this.nexus.store,
      space,
      this.auth,
      normalizeTime(at, 'AS OF'),
    )
    return {
      at,
      space_id: space,
      principal_id: then.principal.principal_id,
      groups: then.groups,
      is_space_owner: then.isOwner,
      permissions: then.permissionNames(this.auth),
      policy:
        then.policy === null
          ? null
          : `${then.policy.policy_id}@${then.policy.version}`,
      // Said out loud rather than implied: reconstructing a whole historical
      // delegation chain would need the delegator's historical Grants
      // recursively, so this report does not claim a precision it lacks.
      caveats: [
        'Delegations are resolved against their delegator’s authority as it ' +
          'stands now, not as it stood then',
        'this is what the control plane said at that instant, and says nothing ' +
          'about today',
      ],
    } as Json
  }

  /** Runs a command and returns the failure instead of throwing it. */
  tryExecute(
    command: string,
    params: JsonMap = {},
  ): { ok: Outcome } | { error: KipError } {
    try {
      return { ok: this.execute(command, params) }
    } catch (err) {
      return { error: KipError.from(err) }
    }
  }

  /**
   * Reads the Governance audit for a Space (§29).
   *
   * Its own permission, because the audit says what everyone else did: a caller
   * who may read a Space's cognition has not thereby earned the right to read
   * who has been reading it.
   */
  readAudit(limit = 50, space = this.nexus.space) {
    const authority = this.effectiveAuthority(space)
    requirePermitted(
      authority.authorize('read_audit', spaceResource(), this.auth),
    )
    return this.nexus.store.governance.readAudit(space, limit)
  }

  /**
   * Sets one element's classification (§93, §100).
   *
   * A Governance operation rather than a KML clause, because an element's
   * `governance` block is not author-writable: the parser refuses it in every
   * assignment. Raising a label needs `update` and lowering one needs
   * `declassify` — it is disclosure that requires authority, not caution.
   *
   * Returns the label the element carried before.
   */
  classify(
    element: ElementId,
    label: string,
    space = this.nexus.space,
  ): string {
    return this.nexus.transact(() =>
      classify(this.governanceContext(space), element, label),
    )
  }

  /**
   * Raises or lowers how strongly one element may influence action.
   *
   * Raising is bounded by the element's authority lineage, so no chain of
   * summarizing turns a descriptive note into an executable one (§31.5). Lowering
   * is deliberately as easy as the permission itself: an incident response that
   * had to wait for an approval would arrive late (§31.5).
   *
   * Returns the ceiling the element carried before.
   */
  elevateAuthority(
    element: ElementId,
    cls: string,
    space = this.nexus.space,
  ): string {
    return this.nexus.transact(() =>
      elevateAuthority(this.governanceContext(space), element, cls),
    )
  }

  /**
   * Holds an element out of ordinary use, pending review (§39.2).
   *
   * Not a retraction: it says this Brain does not currently allow ordinary use
   * of the element, which is a statement about this Brain and not about whoever
   * wrote it (§39.2).
   */
  quarantine(
    element: ElementId,
    reason: string,
    space = this.nexus.space,
  ): void {
    this.nexus.transact(() =>
      quarantine(this.governanceContext(space), element, reason),
    )
  }

  /** Returns a quarantined element to ordinary use. */
  releaseQuarantine(element: ElementId, space = this.nexus.space): void {
    this.nexus.transact(() => release(this.governanceContext(space), element))
  }

  /**
   * Designates the Concept this Space treats as its semantic `$self` (§5.6).
   *
   * A Governance operation and not a KML clause, because §5.6 makes the
   * designation protected Space configuration: "ordinary KML MUST NOT create
   * or change it". Cognitive content that could name the Brain's own identity
   * would be content deciding who the Brain is, which is the laundering §88.8
   * is about.
   *
   * Every Capsule rule about source and destination `$self` (§38.4, §38.5)
   * refers to this designation, and a Space that has designated none has no
   * `$self` for those rules to map onto.
   *
   * Pass `null` to clear it.
   */
  designateSelf(concept: ElementId | null, space = this.nexus.space): void {
    this.governed(space, 'manage_policy', () => {
      const row = this.nexus.store.space(space)
      if (row === null) {
        throw errors.notFoundOrNotVisible(`no MemorySpace ${space}`)
      }
      if (concept === null) {
        this.nexus.store.putSpace({ ...row, self_concept: '' })
        return
      }
      // Refused rather than stored as a name nothing resolves: every `$self`
      // rule downstream dereferences it, and a dangling one would make the
      // Space's own identity a broken link.
      const element = this.nexus.store.load(concept)
      if (element === null || element.row.space !== space) {
        throw errors.structuralReferenceInvalid(
          `${formatElementId(concept)} is not a Concept in this Space; a self ` +
            `identity is Space-local (§5.3)`,
        )
      }
      if (element.kind !== 'Concept') {
        throw errors.structuralReferenceInvalid(
          `${formatElementId(concept)} is a ${element.kind}; a Space's self ` +
            `identity is a Concept (§5.6)`,
        )
      }
      this.nexus.store.putSpace({
        ...row,
        self_concept: formatElementId(concept),
      })
    })
  }

  /**
   * Acts on the elements whose retention has lapsed (§19.1, §19.2).
   *
   * `retention.expires_at` says when the *record* stops being kept. It is not
   * `valid_time.until`, which says when the claim stops applying, and it is not
   * archival, which says the element is out of ordinary recall while still
   * being kept.
   *
   * An explicit sweep rather than a background timer, and the capability answer
   * says so. A Durable Object could schedule an alarm; one that deleted memory
   * on its own schedule would act while no request was in flight and no
   * Principal was accountable for it. The host decides when forgetting happens;
   * the engine decides what may be forgotten.
   *
   * Four gates, in this order: `manage_retention` at Space scope, the action's
   * own permission per element, the legal hold (§60.3), and per-element
   * authorization. A held or unauthorized element is **skipped and counted**,
   * not silently dropped: "swept 4" when 9 expired is the shape of a compliance
   * failure nobody notices.
   *
   * Purge is deliberately not an action here. §19.3 makes physical erasure a
   * high-impact operation with its own reference policy and its own destruction
   * of the version log; running it over a set the caller never enumerated would
   * be the largest irreversible action this engine can take, reached by a
   * maintenance call.
   */
  sweepExpired(
    action: 'archive' | 'tombstone' = 'tombstone',
    limit = 100,
    space = this.nexus.space,
  ): RetentionSweep {
    return this.governed(space, 'manage_retention', (authority) => {
      const cx: ElementGovernanceContext = {
        store: this.nexus.store,
        space,
        authority,
        auth: this.auth,
      }
      const report: RetentionSweep = {
        swept: [],
        held: 0,
        refused: 0,
        remaining: 0,
      }
      for (const id of this.nexus.store.expiredElements(space, nowTime())) {
        if (report.swept.length >= limit) {
          report.remaining += 1
          continue
        }
        const element = this.nexus.store.load(id)
        if (element === null) continue
        // §60.3: a hold blocks removal for everyone, including a sweep the
        // holder authorized. Reported as held rather than as failed, because
        // nothing went wrong — the record is being kept on purpose.
        if (element.row.retention.legal_hold === true) {
          report.held += 1
          continue
        }
        try {
          const changed =
            action === 'archive'
              ? archiveExpired(cx, id)
              : tombstoneExpired(cx, id)
          if (changed) report.swept.push(formatElementId(id))
        } catch (err) {
          // Refused means refused: a Governance decision against this caller,
          // or an element it may not see. Anything else is a fault, and
          // counting it as a refusal would report a broken sweep as a
          // careful one.
          if (
            !(err instanceof KipError) ||
            (err.category !== 'governance' && err.code !== 'NotFoundOrNotVisible')
          )
            throw err
          report.refused += 1
        }
      }
      return report
    })
  }

  // --- the governed control plane -----------------------------------------
  //
  // §29 registers a name for each control-plane operation, and until these
  // existed no gate asked for any of them: a Grant listing `manage_grants`
  // conferred nothing, which is the failure mode the registry exists to
  // prevent — authority that looks conferred and is not, discovered during an
  // incident.
  //
  // These do not put the control plane in reach of cognition. No KML clause
  // and no META command resolves to any of them, which is what keeps a prompt
  // injection off the plane; they are host calls, and what changed is that a
  // host call made *as a Principal* is now authorized as that Principal.
  // `nexus.store.governance` remains the host's own unguarded path, for the
  // bootstrap that has to happen before any Grant exists.

  /**
   * Creates a Grant in this Space (§29, `manage_grants`).
   *
   * The actions are checked against the registry before the record is written:
   * a Grant naming a permission this engine does not implement confers nothing,
   * and the holder must learn that here rather than during an incident.
   */
  createGrant(draft: GrantDraft, space = this.nexus.space): GrantRow {
    return this.governed(space, 'manage_grants', () => {
      for (const action of draft.actions) parsePermission(action)
      return this.nexus.store.governance.createGrant(
        { ...draft, space_id: space },
        this.auth.principal_id,
      )
    })
  }

  /** Revokes a Grant (§29, `manage_grants`). Revoked, never deleted. */
  revokeGrant(id: number, space = this.nexus.space): void {
    this.governed(space, 'manage_grants', () =>
      this.nexus.store.governance.revokeGrant(id, this.auth.principal_id),
    )
  }

  /**
   * Creates a Delegation (§29).
   *
   * Which permission this asks for depends on whose authority is being passed
   * on, and the distinction is the whole reason both names exist: conferring
   * part of *one's own* authority is `delegate`, and administering a
   * Delegation between two other Principals is `manage_delegation`. Collapsing
   * them would let anyone who may delegate their own authority hand out
   * somebody else's.
   */
  createDelegation(
    draft: DelegationDraft,
    space = this.nexus.space,
  ): DelegationRow {
    const own = draft.delegator_principal === this.auth.principal_id
    return this.governed(space, own ? 'delegate' : 'manage_delegation', () => {
      for (const action of draft.actions) parsePermission(action)
      return this.nexus.store.governance.createDelegation(
        { ...draft, space_id: space },
        this.auth.principal_id,
      )
    })
  }

  /**
   * Revokes a Delegation (§29, `manage_delegation`).
   *
   * Revoking one's own asks for the same thing as revoking another's: unlike
   * conferring, withdrawing authority is never the more dangerous direction,
   * and a caller who could not reach the record could not withdraw at all.
   */
  revokeDelegation(id: number, space = this.nexus.space): void {
    this.governed(space, 'manage_delegation', () =>
      this.nexus.store.governance.revokeDelegation(id, this.auth.principal_id),
    )
  }

  enqueueDispatch(request: DispatchRequest, space = this.nexus.space): JsonMap {
    return this.governed(space, 'maintain', () =>
      runtime.enqueueDispatch(this, space, request),
    )
  }
  beginDispatch(
    attemptId: string,
    expected: number,
    fencingToken: number,
    space = this.nexus.space,
  ): JsonMap {
    return this.governed(space, 'maintain', () =>
      runtime.beginDispatch(this, space, attemptId, expected, fencingToken),
    )
  }
  reconcileDispatch(
    attemptId: string,
    expected: number,
    outcomeRef: string,
    space = this.nexus.space,
  ): Json {
    return this.governed(space, 'record_outcome', () =>
      runtime.reconcileDispatch(this, space, attemptId, expected, outcomeRef),
    )
  }
  /** Validate actual storage coverage before publishing a Brain erasure report. */
  validateErasurePlan(plan: JsonMap, space = this.nexus.space): void {
    runtime.validateErasurePlan(this, space, plan)
  }

  changePage(after: number, limit = 100, space = this.nexus.space): JsonMap {
    return runtime.changePage(this, after, limit, space)
  }
  leaseTask(
    ref: string,
    expected: number,
    expiresAt: string,
    space = this.nexus.space,
  ): JsonMap {
    return runtime.leaseTask(this, space, ref, expected, expiresAt)
  }
  armWatch(ref: string, expected: number, space = this.nexus.space): JsonMap {
    return attentionWatch.armWatch(this, space, ref, expected)
  }
  advanceWatch(
    ref: string,
    expected: number,
    generation: number,
    limit = 100,
    space = this.nexus.space,
    evaluate?: (condition: Json, change: Json) => boolean,
  ): JsonMap {
    return attentionWatch.advanceWatch(
      this,
      space,
      ref,
      expected,
      generation,
      limit,
      evaluate,
    )
  }

  rearmWatch(
    ref: string,
    expected: number,
    condition: Json,
    dueAt: string | null,
    space = this.nexus.space,
  ): JsonMap {
    return attentionWatch.armWatch(this, space, ref, expected, [
      condition,
      dueAt,
    ])
  }
  setAttentionConfig(
    expected: number,
    config: AttentionConfig,
    space = this.nexus.space,
  ): JsonMap {
    return this.governed(space, 'manage_policy', () =>
      attentionCatalog.setAttentionConfig(this, space, expected, config),
    )
  }
  readWake(ref: string, space = this.nexus.space): WakeRecord {
    return attentionWork.loadWake(this, space, ref)
  }
  listWakes(
    cursor: string | null = null,
    scanLimit = 100,
    space = this.nexus.space,
  ): WakePage {
    return attentionCatalog.listWakes(this, space, cursor, scanLimit)
  }
  claimWake(
    ref: string,
    expected: number,
    fence: number,
    expiresAt: string,
    space = this.nexus.space,
  ): JsonMap {
    return attentionWork.updateWake(this, space, ref, expected, fence, {
      kind: 'claim',
      expiresAt,
    })
  }
  renewWake(
    ref: string,
    expected: number,
    fence: number,
    expiresAt: string,
    space = this.nexus.space,
  ): JsonMap {
    return attentionWork.updateWake(this, space, ref, expected, fence, {
      kind: 'renew',
      expiresAt,
    })
  }
  blockWake(
    ref: string,
    expected: number,
    fence: number,
    retry: WakeRetry,
    space = this.nexus.space,
  ): JsonMap {
    return attentionWork.updateWake(this, space, ref, expected, fence, {
      kind: 'block',
      retry,
    })
  }
  resumeWake(
    ref: string,
    expected: number,
    fence: number,
    space = this.nexus.space,
  ): Promise<JsonMap> {
    return attentionWork.resumeWake(this, space, ref, expected, fence)
  }
  cancelWake(
    ref: string,
    expected: number,
    fence: number,
    reason: string,
    space = this.nexus.space,
  ): JsonMap {
    return attentionWork.updateWake(this, space, ref, expected, fence, {
      kind: 'cancel',
      reason,
    })
  }
  finishWake(
    ref: string,
    expected: number,
    fence: number,
    command = '',
    parameters: JsonMap = {},
    continuations: WakeContinuation[] = [],
    space = this.nexus.space,
  ): JsonMap {
    return attentionWork.updateWake(this, space, ref, expected, fence, {
      kind: 'finish',
      command,
      parameters,
      continuations,
    })
  }
  prepareWatchPage(
    ref: string,
    expected: number,
    generation: number,
    limit: number,
    preparationKey: string,
    space = this.nexus.space,
  ): JsonMap {
    return attentionEvaluation.prepareWatchPage(
      this,
      space,
      ref,
      expected,
      generation,
      limit,
      preparationKey,
    )
  }
  readPreparedWatchPage(
    ref: string,
    space = this.nexus.space,
  ): PreparedWatchPage {
    return attentionEvaluation.readPreparedWatchPage(this, space, ref)
  }
  commitWatchPage(
    ref: string,
    evaluation: WatchEvaluation,
    space = this.nexus.space,
  ): JsonMap {
    return attentionEvaluation.commitWatchPage(this, space, ref, evaluation)
  }
  beginWakeDispatch(
    ref: string,
    expected: number,
    fence: number,
    attemptRef: string,
    supportsIdempotency: boolean,
    supportsOutcomeLookup: boolean,
    space = this.nexus.space,
  ): JsonMap {
    return attentionDispatch.beginWakeDispatch(
      this,
      space,
      ref,
      expected,
      fence,
      attemptRef,
      supportsIdempotency,
      supportsOutcomeLookup,
    )
  }
  reconcileWakeDispatch(
    ref: string,
    expected: number,
    outcomeRef: string,
    space = this.nexus.space,
  ): JsonMap {
    return this.attentionReplayable(space, 'record_outcome', (authorizeWrite) =>
      attentionDispatch.reconcileWakeDispatch(
        this,
        space,
        ref,
        expected,
        outcomeRef,
        authorizeWrite,
      ),
    )
  }
  setDispatchLookupObserver(
    expected: number,
    observer: DispatchLookupObserver,
    space = this.nexus.space,
  ): JsonMap {
    return this.governed(space, 'manage_policy', () =>
      attentionDispatch.setLookupObserver(this, space, expected, observer),
    )
  }
  reconcileWakeLookup(
    ref: string,
    expected: number,
    observation: DispatchLookup,
    space = this.nexus.space,
  ): JsonMap {
    return this.attentionReplayable(space, 'record_outcome', (authorizeWrite) =>
      attentionDispatch.reconcileWakeLookup(
        this,
        space,
        ref,
        expected,
        observation,
        authorizeWrite,
      ),
    )
  }
  setContextualTrust(
    expected: number,
    config: TrustConfiguration,
    space = this.nexus.space,
  ): JsonMap {
    return this.governed(space, 'manage_trust', () =>
      contextualTrust.setContextualTrust(this, space, expected, config),
    )
  }
  applyTrustCalibration(
    expected: number,
    proposal: ArtifactPin,
    operationKey: string,
    space = this.nexus.space,
  ): JsonMap {
    return this.attentionReplayable(space, 'manage_trust', (authorizeWrite) =>
      contextualTrust.applyTrustCalibration(
        this,
        space,
        expected,
        proposal,
        operationKey,
        authorizeWrite,
      ),
    )
  }
  /**
   * Runs one host operation as this Principal: inside the object's
   * transaction, once `permission` is granted at Space scope, spending any
   * approval it needed only after the operation succeeded (§40).
   */
  private governed<T>(
    space: string,
    permission: Permission,
    body: (authority: EffectiveAuthority) => T,
  ): T {
    return this.nexus.transact(() => {
      const authority = this.effectiveAuthority(space)
      const approvals = this.gate(authority, [permission])
      const result = body(authority)
      this.consume(approvals)
      return result
    })
  }

  /** Replay checks current authority; only a new write spends an approval. */
  private attentionReplayable<T>(
    space: string,
    permission: Permission,
    body: (authorizeWrite: () => void) => T,
  ): T {
    return this.nexus.transact(() => {
      const authority = this.effectiveAuthority(space)
      requirePermittedForReplay(
        authority.authorize(permission, spaceResource(), this.auth),
      )
      let approvals: Approved[] = []
      // Each operation validates its retained result and material visibility
      // before replaying, and calls this gate before its first new write.
      const result = body(() => {
        approvals = this.gate(authority, [permission])
      })
      this.consume(approvals)
      return result
    })
  }

  putArtifact(
    content: Json,
    sourceRefs: string[],
    space = this.nexus.space,
  ): ArtifactPin {
    const permission = sourceRefs.length ? 'derive' : 'manage_policy'
    return this.governed(space, permission, (authority) => {
      const sources = [...new Set(sourceRefs)].sort()
      for (const source of sources) {
        const row = this.nexus.store.load(parseElementId(source)),
          visibility = row && authority.mayRead(row, this.auth)
        if (
          !row ||
          row.row.space !== space ||
          row.row.state !== 'active' ||
          !visibility?.content ||
          visibility.constraints.fields.length
        )
          throw errors.notFoundOrNotVisible(
            'artifact material input unavailable',
          )
      }
      const content_digest = digest(content),
        artifact_ref = `kip:artifact:${content_digest}`,
        key = `artifact/${artifact_ref}`
      const value = {
          state: 'available',
          content,
          content_digest,
          source_refs: sources,
        },
        old = this.nexus.store.controlAt(space, key)
      if (old && digest(old.value) !== digest(value))
        throw errors.constraintViolation(
          'artifact identity has different material binding or erasure tombstone',
        )
      if (!old)
        publishControl(this.nexus.store, space, key, 'artifact', 0, value, {
          principal_id: this.auth.principal_id,
        })
      return { artifact_ref, content_digest }
    })
  }

  readArtifact(pin: ArtifactPin, space = this.nexus.space): Json {
    const authority = this.effectiveAuthority(space),
      row = this.nexus.store.controlAt(space, `artifact/${pin.artifact_ref}`)
    if (!row || !isJsonMap(row.value) || !Array.isArray(row.value.source_refs))
      throw errors.notFoundOrNotVisible('artifact unavailable')
    if (!row.value.source_refs.length)
      requirePermitted(
        authority.authorize(
          'read_governance_history',
          spaceResource(),
          this.auth,
        ),
      )
    for (const source of row.value.source_refs) {
      const element = this.nexus.store.load(parseElementId(String(source))),
        visibility = element && authority.mayRead(element, this.auth)
      if (!visibility?.content || visibility.constraints.fields.length)
        throw errors.notFoundOrNotVisible('artifact unavailable')
    }
    return artifactValue(this.nexus.store, space, { ...pin })
  }

  setEvaluationPolicy(
    expected: number,
    policy: EvaluationPolicy,
    space = this.nexus.space,
  ): ControlRecord {
    if (
      !policy.id ||
      !policy.version ||
      policy.minimum_independent_attempts < 2 ||
      !Number.isSafeInteger(policy.minimum_independent_attempts) ||
      policy.observers.some(
        (o) => !o.control_domain || !o.configuration_digest || !o.principal_id,
      )
    )
      throw errors.constraintViolation('incomplete evaluation policy')
    if (
      policy.observer_control_digest !==
      digest(policy.observers as unknown as Json)
    )
      throw errors.digestMismatch('observer control digest mismatch')
    return this.governed(space, 'manage_policy', () =>
      publishControl(
        this.nexus.store,
        space,
        `evaluation_policy/${policy.id}`,
        'policy',
        expected,
        policy as unknown as Json,
        { principal_id: this.auth.principal_id },
      ),
    )
  }

  withdrawIdentity(
    decisionId: string,
    expectedIdentityVersion: number,
    reasonEvidence: string[],
    space = this.nexus.space,
  ): JsonMap {
    return this.governed(space, 'merge_identity', (authority) => {
      const store = this.nexus.store
      const decision = store.controlAt(space, decisionId)
      const value =
        decision && isJsonMap(decision.value) ? decision.value : null
      if (
        !decision ||
        decision.kind !== 'identity' ||
        !value ||
        value.status !== 'active'
      )
        throw errors.constraintViolation('identity decision is not active')
      const current = Math.max(
        0,
        ...((authority.space.policies._kip_identity_changes ?? []) as number[]),
      )
      if (current !== expectedIdentityVersion)
        throw errors.versionConflict('identity version changed')
      if (!reasonEvidence.length)
        throw errors.constraintViolation(
          'identity withdrawal needs reason Evidence',
        )
      for (const ref of reasonEvidence) {
        const row = store.load(parseElementId(ref))
        if (!row || row.kind !== 'Evidence' || row.row.space !== space)
          throw errors.notFoundOrNotVisible('reason Evidence unavailable')
        requirePermitted(
          authority.authorize('read', resourceOfElement(row), this.auth),
        )
      }
      const source = parseElementId(String(value.source)),
        old = store.load(source)
      if (
        !old ||
        old.kind !== 'Concept' ||
        old.row.merged_into !== value.target
      )
        throw errors.versionConflict('resolution no longer current')
      // Only a Concept holding the source's own canonical identity or key
      // can conflict, so those two are looked up rather than every active
      // Concept read.
      const rivals = store.all<ConceptRow>(
        'concepts',
        `SELECT * FROM concepts
           WHERE space = ? AND state = 'active' AND id <> ?
             AND ((canonical_id <> '' AND canonical_id = ?) OR ("key" <> '' AND "key" = ?))`,
        space,
        source.seq,
        old.row.canonical_id,
        old.row.key,
      )
      for (const row of rivals) {
        if (
          (old.row.canonical_id && old.row.canonical_id === row.canonical_id) ||
          (old.row.key &&
            old.row.key === row.key &&
            lineageOf(old.row.schema_ref) === lineageOf(row.schema_ref))
        )
          throw errors.identityConflict(
            'withdrawal conflicts with active key or canonical identity',
          )
      }
      const tx = new Transaction(
        store,
        space,
        this.nexus.environment(space),
        { principal_id: this.auth.principal_id },
        false,
        authority,
        this.auth,
      )
      const row = tx.load(source)
      if (row.kind !== 'Concept')
        throw errors.constraintViolation('identity source is not Concept')
      row.row.merged_into = ''
      row.row.state = 'active'
      tx.markChanged(source, 'update')
      tx.identityChanged = true
      const affected = new Map<string, JsonMap>()
      for (const version of store.all<ElementVersionRow>(
        'element_versions',
        'SELECT * FROM element_versions WHERE space = ? AND seq >= ?',
        space,
        decision.seq,
      )) {
        const record = version.row as JsonMap,
          origin = record.origin as JsonMap | undefined,
          runtime = origin?._kip_runtime as JsonMap | undefined
        for (const r of (runtime?.input_references ?? []) as JsonMap[])
          if (r.resolved === value.target || r.supplied === value.source)
            affected.set(version.element, {
              ref: version.element,
              status: 'needs_review',
              ambiguous: r.supplied === r.resolved,
              supplied: r.supplied!,
              resolved: r.resolved!,
            })
      }
      for (const [id, review] of affected) {
        const key = `identity_review/${id}`
        tx.controlEffects.push({
          record_id: `${tx.cx.tx_id}:${key}`,
          space,
          key,
          seq: 0,
          version: (store.controlAt(space, key)?.version ?? 0) + 1,
          kind: 'identity',
          value: review,
          origin: tx.cx.origin,
        })
      }
      tx.controlEffects.push({
        ...decision,
        record_id: `${tx.cx.tx_id}:${decisionId}`,
        version: decision.version + 1,
        value: {
          ...value,
          status: 'withdrawn',
          reason_evidence: reasonEvidence,
          withdrawn_at_version: current + 1,
        },
      })
      const outcome = tx.commit(''),
        visible: Json[] = []
      let complete = true
      for (const [id, review] of affected) {
        const row = store.load(parseElementId(id))
        if (row && authority.mayRead(row, this.auth)?.content)
          visible.push(review)
        else complete = false
      }
      return {
        decision_id: decisionId,
        identity_version: outcome.space_seq,
        review_set: visible,
        complete,
      }
    })
  }

  /**
   * Repairs an extraction the recorder got wrong (§57.8).
   *
   * Requires `repair_recording` on every invalidated element and reaches only
   * the caller's own source-backed outputs. Replacements must already exist as
   * the caller's own Assertions citing the same source, with `asserted_at`
   * recovered from that source. A retry answers from the recorded repair.
   */
  repairRecording(repair: RecordingRepair, space = this.nexus.space): JsonMap {
    return this.nexus.transact(() => {
      const authority = this.effectiveAuthority(space)
      return runRepair(
        {
          store: this.nexus.store,
          authority,
          auth: this.auth,
          begin: () =>
            new Transaction(
              this.nexus.store,
              space,
              this.nexus.environment(space),
              this.origin(),
              false,
              authority,
              this.auth,
            ),
        },
        space,
        repair,
      )
    })
  }

  /**
   * Appends exposure entries (§66.8): no Space sequence, no element, no
   * change to confidence, strength or utility.
   */
  recordExposures(entries: ExposureInput[], space = this.nexus.space): JsonMap {
    return this.nexus.transact(() =>
      runRecordExposures(
        { store: this.nexus.store, authority: this.effectiveAuthority(space), auth: this.auth },
        space,
        entries,
      ),
    )
  }

  /** Reads the exposure log under `read_audit`, oldest first (§66.8). */
  readExposures(query: ExposureQuery = {}, space = this.nexus.space): JsonMap {
    return runReadExposures(
      { store: this.nexus.store, authority: this.effectiveAuthority(space), auth: this.auth },
      space,
      query,
    )
  }

  setProjectionPolicy(
    name: 'baseline' | 'forecast',
    expected: number,
    settings: JsonMap,
    space = this.nexus.space,
  ): ControlRecord {
    return this.governed(space, 'manage_policy', () => {
      const policy = policyFromSettings({ ...settings, policy: name })
      policy.explicit_selection = false
      // `include` is what one read turned on (§49); in a published policy the
      // admitted modes are simply the policy's own.
      policy.modes = [...new Set([...policy.modes, ...(policy.include ?? [])])]
      delete policy.include
      const config = this.nexus.store.controlAt(space, 'projection')!
        .value as JsonMap
      config[name] = policy as unknown as Json
      return publishControl(
        this.nexus.store,
        space,
        'projection',
        'policy',
        expected,
        config,
        { principal_id: this.auth.principal_id },
      )
    })
  }

  setTrust(
    expected: number,
    weights: Record<string, number>,
    defaultWeight = 1,
    space = this.nexus.space,
  ): ControlRecord {
    if (
      [defaultWeight, ...Object.values(weights)].some(
        (n) => !Number.isFinite(n) || n < 0 || n > 1,
      )
    )
      throw errors.constraintViolation('trust weights must be in [0,1]')
    return this.governed(space, 'manage_trust', () => {
      // Contextual rules are set on their own path and survive a reweighting.
      const rules = (this.nexus.store.controlAt(space, 'trust')?.value as JsonMap | undefined)?.rules
      return publishControl(
        this.nexus.store,
        space,
        'trust',
        'trust',
        expected,
        {
          weights,
          default_weight: defaultWeight,
          ...(rules ? { rules } : {}),
        },
        { principal_id: this.auth.principal_id },
      )
    })
  }

  readControl(
    key: string,
    seq = Number.MAX_SAFE_INTEGER,
    space = this.nexus.space,
  ): ControlRecord | null {
    if (key.startsWith('artifact/'))
      throw errors.notAuthorized(
        'artifact content is read through readArtifact with material-source authorization',
      )
    requirePermitted(
      this.effectiveAuthority(space).authorize(
        'read_governance_history',
        spaceResource(),
        this.auth,
      ),
    )
    const row = this.nexus.store.controlAt(space, key, seq)
    if (row) attentionCatalog.authorizeControlRead(this, space, row)
    return row
  }

  /** Creates or replaces a Principal group (§29, `manage_membership`). */
  putGroup(draft: GroupDraft, space = this.nexus.space): PrincipalGroupRow {
    return this.governed(space, 'manage_membership', () =>
      this.nexus.store.governance.putGroup(draft, this.auth.principal_id),
    )
  }

  /** Suspends or restores a Principal (§29, `manage_membership`). */
  setPrincipalStatus(
    principalId: string,
    status: string,
    space = this.nexus.space,
  ): PrincipalRow {
    return this.governed(space, 'manage_membership', () =>
      this.nexus.store.governance.setPrincipalStatus(
        principalId,
        status,
        this.auth.principal_id,
      ),
    )
  }

  /**
   * Binds a Principal to a semantic actor (§17, `manage_actor_binding`).
   *
   * The record that decides whether writing `asserted_by: ?alice` is attributed
   * recording or speaking as Alice, so writing one is more authority than
   * either — a writer who could bind itself could authorize its own
   * impersonation.
   */
  createBinding(
    draft: ActorBindingDraft,
    space = this.nexus.space,
  ): ActorBindingRow {
    return this.governed(space, 'manage_actor_binding', () =>
      this.nexus.store.governance.createBinding(draft, this.auth.principal_id),
    )
  }

  /** Revokes an ActorBinding (§17, `manage_actor_binding`). */
  revokeBinding(id: number, space = this.nexus.space): void {
    this.governed(space, 'manage_actor_binding', () =>
      this.nexus.store.governance.revokeBinding(id, this.auth.principal_id),
    )
  }

  /** Publishes a Governance Policy version (§29, `manage_policy`). */
  publishPolicy(
    draft: PolicyDraft,
    space = this.nexus.space,
  ): GovernancePolicyRow {
    return this.governed(space, 'manage_policy', () =>
      this.nexus.store.governance.publishPolicy(
        { ...draft, space_id: draft.space_id ?? space },
        this.auth.principal_id,
      ),
    )
  }

  /**
   * Supplies one of the independent approvals a high-risk operation needs
   * (§40, `approve_high_risk`).
   *
   * Its own permission rather than the operation's: the point of an
   * independent approval is that the approver is not the one asking, so the
   * authority to approve cannot be the authority to act.
   */
  approve(id: number, note = '', space = this.nexus.space): ApprovalRow {
    return this.governed(space, 'approve_high_risk', () =>
      this.nexus.store.governance.approve(id, this.auth.principal_id, note),
    )
  }

  /**
   * Installs a Schema Package artifact (§20, `manage_schema`).
   *
   * Installing does not activate: what a symbol means in this Space is decided
   * by the Schema Lock, and this only makes an artifact available to be locked
   * onto.
   */
  installPackage(
    artifact: SchemaPackage,
    source: string,
    space = this.nexus.space,
  ): void {
    this.governed(space, 'manage_schema', () =>
      this.nexus.installPackage(artifact, source),
    )
  }

  /**
   * Activates a Schema Lock over the installed artifacts (§20, `manage_schema`).
   *
   * The operation that changes what every stored symbol resolves to, which is
   * why it is gated rather than treated as configuration: a package swapped
   * underneath a Space rewrites the meaning of cognition already written.
   */
  activatePackages(
    artifacts: readonly (SchemaPackage | string)[],
    space = this.nexus.space,
  ): SchemaEnvironment {
    return this.governed(space, 'manage_schema', () =>
      this.nexus.activatePackages(artifacts, space),
    )
  }

  /**
   * Imports a verified Cognitive Capsule into `spaceId` (§39, §41, `import`).
   *
   * `options.isolate` lands newly imported records in `State.QUARANTINED`
   * rather than ordinary recall (§39.2); `options.symbols` maps any source
   * `kip://local/draft` symbols used onto destination symbols (§20.16, §41.7).
   */
  importCapsule(
    spaceId: string,
    capsule: Json,
    options: CapsuleImportOptions = {},
  ): ImportReport {
    return this.governed(spaceId, 'import', (authority) =>
      runImportCapsule({
        store: this.nexus.store,
        env: this.nexus.environment(spaceId),
        spaceId,
        capsule,
        dryRun: false,
        authority,
        auth: this.auth,
        isolate: options.isolate === true,
        symbols: options.symbols ?? [],
      }),
    )
  }

  /**
   * [`importCapsule`], mapping source draft symbols explicitly (§20.16, §41.7).
   */
  importCapsuleMapped(
    spaceId: string,
    capsule: Json,
    isolate: boolean,
    symbols: readonly SymbolMapping[],
  ): ImportReport {
    return this.importCapsule(spaceId, capsule, { isolate, symbols })
  }

  /**
   * Promotes a draft symbol onto a symbol of the same kind in an installed
   * package (§20.16, `manage_schema`): a Schema migration recorded as a lineage
   * mapping in the Space's Schema Environment. `from` is the draft symbol's
   * local name or exact reference, `to` the target's. Returns the new
   * environment version. Nothing is ever promoted implicitly.
   */
  promoteDraftSymbol(
    kind: 'ConceptType' | 'PredicateType',
    from: string,
    to: string,
    space = this.nexus.space,
  ): number {
    return this.governed(
      space,
      'manage_schema',
      () => this.nexus.promoteDraftSymbol(space, kind, from, to).schema_environment_version,
    )
  }

  /**
   * Runs one structured CONTROL operation (§73.2).
   *
   * A write is authorized before a replay is looked up: a caller who could not
   * run the operation cannot learn what it did. An outstanding approval does
   * not refuse at that point — the operation itself asks for it, and a replay
   * of finished work needs none.
   */
  control(operation: ControlOperation, idempotencyKey?: string): ControlAnswer {
    const space = this.nexus.space
    if (operation.action === 'read_exposures') {
      const page = this.readExposures({
        after_seq: operation.after_seq,
        limit: operation.limit,
        cursor: operation.cursor,
      })
      return {
        read: { entries: page.records!, next_cursor: page.next_cursor!, cursor: page.cursor! },
        snapshotSeq: this.nexus.store.currentSeq(space),
      }
    }
    if (operation.action === 'erasure_plan') {
      throw errors.unsupportedCapability(
        'this engine validates ErasurePlans and executes none; control_operations lists the ' +
          'actions it serves',
      )
    }
    return this.nexus.transact(() => {
      const { store } = this.nexus
      const authority = this.effectiveAuthority(space)
      const target = this.authorizeControl(authority, space, operation)
      const journal = {
        idempotencyKey: scopedIdempotencyKey(this.auth.principal_id, idempotencyKey ?? ''),
        requestDigest: sha3_256Text(canonicalJson({ control: operation as unknown as Json })),
      }
      const recorded = store.transactionByKey(space, journal.idempotencyKey)
      if (recorded !== null) {
        requireSameRequest(recorded, idempotencyKey!, journal.requestDigest)
        return controlAnswer(recorded, replay(recorded))
      }

      const begin = () => {
        const tx = new Transaction(store, space, this.nexus.environment(space), this.origin(), false, authority, this.auth)
        tx.isControl = true
        return tx
      }
      // Work already done (§32.8): no sequence, and journaled only when a
      // resend under its key must find it again.
      const noEffect = (result: JsonMap): ControlAnswer => {
        const tx = begin()
        tx.result = result
        const outcome = tx.commit(journal.idempotencyKey, journal.requestDigest)
        return { outcome, result, transactionClass: 'governance' }
      }
      const committed = (txId: string): ControlAnswer => {
        const row = store.transaction(txId)
        if (row === null) throw errors.internalError(`${txId} committed without a journal row`)
        return controlAnswer(row, { ...replay(row), warnings: [] })
      }
      switch (operation.action) {
        case 'set_quarantine': {
          const element = target!
          const id: ElementId = { kind: element.kind, seq: element.row.id }
          const result: JsonMap = {
            target_ref: { id: formatElementId(id) },
            quarantined: operation.quarantined,
          }
          if (operation.quarantined === (element.row.state === State.QUARANTINED)) return noEffect(result)
          const cx: ElementGovernanceContext = {
            store, space, authority, auth: this.auth, journal: { ...journal, result },
          }
          return committed(operation.quarantined ? quarantine(cx, id, operation.reason ?? '') : release(cx, id))
        }
        case 'promote_draft': {
          const approvals = this.gate(authority, ['manage_schema'])
          const outcome = this.nexus.promoteDraftSymbol(space, operation.kind, operation.from, operation.to, journal)
          this.consume(approvals)
          return committed(outcome.tx_id)
        }
        case 'repair_recording': {
          const repaired = runRepair({ store, authority, auth: this.auth, begin, journal }, space, operation.repair)
          const { receipt, replayed: _replayed, ...result } = repaired
          // Without a receipt, the same repair was already on record (§57.8).
          return isJsonMap(receipt) ? committed(String(receipt.tx_id)) : noEffect(result)
        }
      }
    })
  }

  /**
   * Whether the caller may run this operation at all, and the element it
   * targets when it targets one.
   */
  private authorizeControl(
    authority: EffectiveAuthority,
    space: string,
    operation: Exclude<ControlOperation, { action: 'read_exposures' | 'erasure_plan' }>,
  ): Element | null {
    const allow = (permission: Permission, resource: ResourceContext): void =>
      requirePermittedForReplay(authority.authorize(permission, resource, this.auth))
    if (operation.action === 'promote_draft') {
      allow('manage_schema', spaceResource())
      return null
    }
    if (operation.action === 'repair_recording') {
      for (const ref of operation.repair.invalidated_refs) {
        allow('repair_recording', resourceOfElement(this.controlTarget(authority, space, { id: ref })))
      }
      return null
    }
    const element = this.controlTarget(authority, space, operation.target_ref)
    allow('quarantine', resourceOfElement(element))
    return element
  }

  /**
   * The element a CONTROL payload names, existence-neutrally: one the caller
   * may not discover answers as one that is not there.
   */
  private controlTarget(authority: EffectiveAuthority, space: string, target: ControlTarget): Element {
    const { store } = this.nexus
    let id: ElementId | null
    if ('id' in target) {
      id = tryParseElementId(target.id)
    } else {
      const env = this.nexus.environment(space)
      const lineage = env.lineage('ConceptType', env.resolveSymbolText('ConceptType', target.type, 'read'))
      const found = store.conceptByKey(space, env.lineagesOf('ConceptType', lineage), target.key)
      id = found === null ? null : { kind: 'Concept', seq: found.id }
    }
    const element = id === null ? null : store.load(id)
    if (
      element === null || element.row.space !== space ||
      element.row.state === State.PURGED || element.row.state === State.PENDING ||
      authority.mayRead(element, this.auth) === null
    ) {
      throw errors.notFoundOrNotVisible('the control target is unavailable')
    }
    return element
  }

  private governanceContext(space: string): ElementGovernanceContext {
    return {
      store: this.nexus.store,
      space,
      authority: this.effectiveAuthority(space),
      auth: this.auth,
    }
  }

  /** The `_system.origin` this session stamps on what it writes. */
  private origin(): JsonMap {
    return {
      principal_id: this.auth.principal_id,
      ...(this.auth.client === '' ? {} : { channel: this.auth.client }),
    }
  }

  /**
   * Requires every permission a command asks for, at Space scope.
   *
   * A policy may require independent approval for a whole command family —
   * declassification, elevation, export — and a satisfied approval is what turns
   * that into an allow. An unsatisfied one stays a refusal: `require_approval`
   * is not a soft yes (§40).
   */
  private gate(
    authority: EffectiveAuthority,
    needed: readonly Permission[],
  ): Approved[] {
    const space = authority.space.space_id
    const resource = spaceResource()
    const decisions: Approved[] = []
    for (const permission of needed) {
      const decision = resolveApproval(
        this.nexus.store,
        space,
        resource,
        authority.authorize(permission, resource, this.auth),
        this.auth,
      )
      if (!isPermitted(decision.decision)) {
        this.audit(authority, decision)
      }
      const approved = Approved.require(decision)
      if (approved.decision.obligations.audit) {
        this.audit(authority, approved.decision)
      }
      decisions.push(approved)
    }
    return decisions
  }

  /** Spends approvals only after the operation they authorized succeeded. */
  private consume(approvals: readonly Approved[]): void {
    for (const approved of approvals) approved.spend(this.nexus.store)
  }

  /**
   * Writes one decision to the Governance audit.
   *
   * Best effort by design at this layer: a denial that could not be logged is
   * still a denial, and failing the request a second time over the log would turn
   * an audit outage into an availability outage. An obligation that genuinely
   * must not proceed unlogged is the caller's to enforce (§86.1).
   */
  private audit(authority: EffectiveAuthority, decision: Authorization): void {
    try {
      this.nexus.store.governance.recordDecision({
        at: nowTime(),
        space_id: authority.space.space_id,
        principal_id: this.auth.principal_id,
        delegation_chain: [...this.auth.delegation_chain],
        operation: decision.permission,
        decision: decision.decision,
        reason: decision.reason,
        policy_id: decision.policy_id,
        policy_version: decision.policy_version,
        authorities_used: [...decision.authorities_used],
      })
    } catch {
      // See above: an audit failure does not become a second failure mode.
    }
  }
}

/**
 * What the idempotency key was spent on (§33.1, §34.4).
 *
 * The digest covers the work the key committed to: the lowered statement and
 * the parameters it binds. The lowered form rather than the source text, so
 * that reformatting a resend is still the same request — and so that
 * `rs/anda_cognitive_nexus`, which digests the same two, decides the same way.
 *
 * Ingested Evidence is deliberately outside it: a runtime mints those inside
 * the transaction (§71.1), so a replay never re-mints and the recovered
 * Receipt is the first attempt's either way.
 */
export function requestDigest(
  statement: KmlStatement,
  params: JsonMap,
  operation?: JsonMap,
): string {
  // Both parameter blocks, the way the reference engine merges
  // `request.parameters` with `operation.parameters`: an operation block binds
  // into the statement exactly as the request one does, so a resend that
  // varies only that is a *different* request and must not collect the first
  // one's receipt.
  const merged = operation === undefined ? params : { ...params, ...operation }
  return sha3_256Text(
    canonicalJson({
      statement: statement as unknown as Json,
      parameters: Object.keys(merged).length === 0 ? null : merged,
    }),
  )
}

/**
 * Whether this caller may be handed the outcome of a write it already made.
 *
 * The permission is checked exactly as it would be for the write itself, so a
 * caller who could not have run the command cannot learn what it did.
 *
 * An outstanding *approval* obligation deliberately does not block it. An
 * approval authorizes the work, and on a replay the work already happened —
 * demanding a second one to learn the outcome of the first is what would make
 * a lost response unrecoverable, which is the failure §33 exists to prevent.
 */
function requirePermittedForReplay(decision: Authorization): void {
  if (decision.decision === 'require_approval') return
  requirePermitted(decision)
}

/** Refuses a key spent on other work (§34.4). */
function requireSameRequest(recorded: TransactionRow, key: string, digest: string): void {
  if (recorded.request_digest === '' || recorded.request_digest === digest) return
  throw errors.idempotencyConflict(
    `idempotency key ${JSON.stringify(key)} already ` +
      `committed transaction ${recorded.tx_id} for a different request; ` +
      `a key names one piece of work, and reusing it for another would ` +
      `answer this one with that one's receipt`,
  )
}

const controlAnswer = (row: TransactionRow, outcome: Outcome): ControlAnswer => ({
  outcome,
  result: controlResult(row.result as Json),
  transactionClass: row.transaction_class,
})

/**
 * The outcome a recorded transaction produced, handed back on a resend.
 *
 * Everything a receipt carries was written at commit, so this reconstructs the
 * original answer rather than approximating it. Two things are honestly
 * different from the first response and say so:
 *
 * - `warnings` carries a replay notice. A caller that reads it learns its first
 *   attempt landed, which is the fact it resent to find out.
 * - The original run's own warnings are not persisted and are therefore gone. A
 *   replay that invented them would be worse than one that says nothing.
 */
function replay(row: TransactionRow): Outcome {
  const result = (row.result ?? {}) as {
    handles?: Record<string, string>
    actor_binding_id?: string | null
  }
  return {
    status: row.status === 'committed' ? 'committed' : 'no_effect',
    tx_id: row.tx_id,
    space_id: row.space,
    space_seq: row.status === 'committed' ? row.seq : null,
    snapshot_seq: row.snapshot_seq,
    committed_at: row.status === 'committed' ? row.committed_at : null,
    request_digest: row.request_digest,
    schema_environment_version: row.schema_environment_version,
    handles: result.handles ?? {},
    changes: row.changes,
    actor_binding_id: result.actor_binding_id ?? null,
    // A schema operation answers with its result, and a replay answers the
    // same (§20.16, §34).
    ...(isJsonMap(row.result) && ('ref' in row.result || 'from' in row.result)
      ? { result: row.result }
      : {}),
    warnings: [
      `this is the recorded outcome of transaction ${row.tx_id}, replayed ` +
        `under the idempotency key it committed with: nothing ran a second ` +
        `time, and any warnings the first attempt reported are not kept`,
    ],
  }
}

/**
 * The access-decision provenance a high-impact receipt carries (§33.1).
 *
 * Only for high-impact statements. Attaching it to every commit would bury the
 * cases that matter under the ones that do not, and the point of the record is
 * that somebody reads it: an erasure, an export or a Governance change has to be
 * explainable later in terms of the identity and policy that authorized it.
 *
 * It names the effective Principal, the delegation chain and the policy version,
 * and deliberately not the Grants of anyone else.
 */
function accessProvenance(
  permissions: readonly Permission[],
  authority: EffectiveAuthority,
  auth: AuthContext,
): JsonMap | null {
  if (!permissions.some(isAlwaysAudited)) return null
  return {
    principal_id: auth.principal_id,
    delegation_chain: [...auth.delegation_chain],
    authentication_strength: auth.auth_strength,
    purpose: { value: auth.purpose, assurance: auth.purpose_assurance },
    policy:
      authority.policy === null
        ? null
        : { id: authority.policy.policy_id, version: authority.policy.version },
    operations: [...permissions],
  } as unknown as JsonMap
}
