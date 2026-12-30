/**
 * # The semantic merge
 *
 * Turning a verified Capsule's records into destination elements.
 *
 * An element's id is Nexus-local (Spec §7.1), so every reference in a Capsule
 * points at an identity that does not exist here. Import resolves a destination
 * identity for every record first, rewrites every reference onto those ids, and
 * commits atomically.
 *
 * ## Identity resolution (§38.2)
 *
 * ```text
 * 1  a prior import of this element from this Capsule   client_key
 * 2  a trusted canonical_id already in this Space       cross-system identity
 * 3  the structural identity of a Proposition           one tuple, one Proposition
 * 4  otherwise, a new element
 * ```
 *
 * @see rs/anda_cognitive_nexus/src/capsule/merge.rs
 */

import { errors } from '../errors.js'
import {
  SYSTEM_PRINCIPAL,
  type AuthContext,
  type EffectiveAuthority,
} from '../governance/index.js'
import {
  formatElementId,
  tryParseElementId,
  type ElementId,
  type ElementKind,
} from '../id.js'
import {
  compareCodePoints,
  isJsonMap,
  type Json,
  type JsonMap,
} from '../json.js'
import {
  ACTIVITY_STATUS,
  ASSERTION_LIFECYCLE,
  ASSERTION_MODES,
  EVIDENCE_LIFECYCLE,
  EVIDENCE_ROLES,
  STANCES,
} from '../kip/semantics.js'
import { NO_CONFIDENCE, checkRegistry } from '../kml/clauses.js'
import { lineageText, type SchemaEnvironment } from '../schema/index.js'
import { PROFILE_PREFIX } from '../schema/profile-ref.js'
import {
  State,
  blankEnvelope,
  type ActivityRow,
  type AssertionRow,
  type ConceptRow,
  type Element,
  type EvidenceRef,
  type EvidenceRow,
  type PropositionRow,
  type Store,
} from '../store/index.js'
import {
  endpointFromJson,
  endpointKey,
  endpointToJson,
  tupleKey,
  type Endpoint,
} from '../term.js'
import {
  TIME_MAX,
  TIME_MIN,
  normalizeTime,
  readTimePoint,
  storeTimePoint,
  timePointRange,
} from '../time.js'
import { Transaction } from '../tx.js'

/** What a Capsule import did, or would do on preview. */
export interface ImportReport {
  /** `false` for `PREVIEW IMPORT CAPSULE` / dry runs, `true` when committed. */
  imported: boolean
  /** Elements written (or that would be written), keyed by wire kind. */
  counts: Record<string, number>
  /** Source element id → destination element id (or `"<new element>"` on preview). */
  identity_map: Record<string, string>
  /** Non-fatal caveats. */
  warnings: string[]
}

/** The `client_key` an imported element carries. */
function importKey(digest: string, sourceId: string): string {
  return `kip:import:${digest}:${sourceId}`
}

type WireKind = 'concept' | 'proposition' | 'assertion' | 'evidence' | 'activity'

const KIND_ORDER: readonly [ElementKind, WireKind][] = [
  ['Concept', 'concept'],
  ['Proposition', 'proposition'],
  ['Evidence', 'evidence'],
  ['Activity', 'activity'],
  ['Assertion', 'assertion'],
]

const WIRE_KINDS = new Set<string>(KIND_ORDER.map(([, wire]) => wire))

interface IncomingRecord {
  kind: ElementKind
  wireKind: WireKind
  sourceId: string
  view: JsonMap
}

/** Every record the Capsule carries, ordered for resolution, with frame checks. */
function collect(payload: JsonMap): IncomingRecord[] {
  const rawRecords = payload.records
  if (!Array.isArray(rawRecords)) {
    throw errors.capsuleValidationFailed('a Capsule `payload.records` must be an array')
  }
  for (const item of rawRecords) {
    if (!isJsonMap(item) || typeof item.kind !== 'string' || !WIRE_KINDS.has(item.kind)) {
      throw errors.capsuleValidationFailed('every Capsule record needs a Core `kind`')
    }
  }

  const out: IncomingRecord[] = []
  const ids = new Set<string>()
  for (const [kind, wireKind] of KIND_ORDER) {
    for (const item of rawRecords) {
      const view = item as JsonMap
      if (view.kind !== wireKind) continue
      const sourceId = view.id
      if (typeof sourceId !== 'string' || sourceId === '') {
        throw errors.capsuleValidationFailed(
          'a Capsule record carries no `id`, so nothing else in the artifact can refer to it',
        )
      }
      if (ids.has(sourceId)) {
        throw errors.capsuleValidationFailed('duplicate capsule-local record id')
      }
      ids.add(sourceId)
      out.push({ kind, wireKind, sourceId, view })
    }
  }

  const roots =
    isJsonMap(payload.manifest) && Array.isArray(payload.manifest.roots)
      ? payload.manifest.roots
      : []
  for (const root of roots) {
    if (typeof root !== 'string' || !ids.has(root)) {
      throw errors.capsuleValidationFailed(
        'a selected Capsule root is unavailable or redacted; resolve it explicitly before import',
      )
    }
  }

  return out
}

/** Steps 1 and 2 of the §38.2 identity resolution order. */
function resolveExisting(
  store: Store,
  spaceId: string,
  digest: string,
  record: IncomingRecord,
): ElementId | null {
  const key = importKey(digest, record.sourceId)
  const prior = store.byClientKey(record.kind, spaceId, key)
  if (prior !== null) {
    return { kind: record.kind, seq: prior.row.id }
  }
  if (record.kind === 'Concept') {
    const canonical = record.view.canonical_id
    if (typeof canonical === 'string' && canonical !== '') {
      const found = store.conceptByCanonicalId(spaceId, canonical)
      if (found !== null) return { kind: 'Concept', seq: found.id }
    }
  }
  return null
}

/** All lineage-aware tuple keys for a Proposition (§12.3, §20.14, §20.16). */
function tupleKeys(
  env: SchemaEnvironment,
  spaceId: string,
  subject: Endpoint,
  predicateRef: string,
  object: Endpoint,
): string[] {
  return env
    .identityLineages('PredicateType', predicateRef)
    .map((lineage) => tupleKey(spaceId, subject, lineage, object))
}

/**
 * Step 3: resolves a Proposition onto the destination's existing tuple once
 * its endpoints have destination identities.
 */
function resolveTuple(
  store: Store,
  env: SchemaEnvironment,
  spaceId: string,
  view: JsonMap,
  mapping: ReadonlyMap<string, ElementId>,
  stagedTuples?: ReadonlyMap<string, ElementId>,
): ElementId | null {
  let subject: Endpoint
  let object: Endpoint
  try {
    subject = endpoint(view.subject, mapping, 'subject')
    object = endpoint(view.object, mapping, 'object')
  } catch {
    // An endpoint that has no destination identity yet cannot belong to an
    // existing destination tuple; the strict path runs during `build`.
    return null
  }
  const predicateRef = text(view, 'predicate_ref')
  for (const key of tupleKeys(env, spaceId, subject, predicateRef, object)) {
    const staged = stagedTuples?.get(key)
    if (staged !== undefined) return staged
    const found = store.propositionByTuple(key)
    if (found !== null) return { kind: 'Proposition', seq: found.id }
  }
  return null
}

/** Previews what an import would do, without reserving ids or writing state. */
export function previewImport(
  store: Store,
  env: SchemaEnvironment,
  payload: JsonMap,
  spaceId: string,
  digest: string,
  warnings: string[],
): ImportReport {
  const records = collect(payload)
  const counts: Record<string, number> = {}
  const mapping = new Map<string, ElementId>()
  const claimedCanonicals = new Set<string>()
  let reused = 0

  let unresolved: IncomingRecord[] = []
  for (const record of records) {
    const existing = resolveExisting(store, spaceId, digest, record)
    if (existing !== null) {
      mapping.set(record.sourceId, existing)
      reused += 1
    } else {
      if (record.kind === 'Concept') {
        const canonical = text(record.view, 'canonical_id')
        if (canonical !== '') {
          if (claimedCanonicals.has(canonical)) {
            throw errors.identityConflict(
              `duplicate canonical_id ${JSON.stringify(canonical)} in Capsule records`,
            )
          }
          claimedCanonicals.add(canonical)
        }
      }
      unresolved.push(record)
    }
  }

  // Loop until fixpoint in case a Proposition references another Proposition
  // that resolves onto an existing tuple in the destination Space.
  let progress = true
  while (progress) {
    progress = false
    const next: IncomingRecord[] = []
    for (const record of unresolved) {
      if (record.kind === 'Proposition') {
        const existing = resolveTuple(store, env, spaceId, record.view, mapping)
        if (existing !== null) {
          mapping.set(record.sourceId, existing)
          reused += 1
          progress = true
          continue
        }
      }
      next.push(record)
    }
    unresolved = next
  }

  for (const record of unresolved) {
    counts[record.wireKind] = (counts[record.wireKind] ?? 0) + 1
  }

  const entries: [string, string][] = records.map((record) => {
    const resolved = mapping.get(record.sourceId)
    return [
      record.sourceId,
      resolved === undefined ? '<new element>' : formatElementId(resolved),
    ]
  })
  entries.sort(([a], [b]) => compareCodePoints(a, b))

  const outWarnings = [...warnings]
  if (reused > 0) {
    outWarnings.push(
      `${reused} record(s) already resolve to elements in this Space and would not be written again`,
    )
  }
  outWarnings.push(
    'preview only: no identity was reserved and no durable state was established',
  )

  return {
    imported: false,
    counts,
    identity_map: Object.fromEntries(entries),
    warnings: outWarnings,
  }
}

/** Writes a verified Capsule's records into a Space atomically. */
export function mergeImport(
  store: Store,
  env: SchemaEnvironment,
  payload: JsonMap,
  spaceId: string,
  digest: string,
  warnings: string[],
  authority: EffectiveAuthority,
  auth: AuthContext,
  isolate: boolean,
): ImportReport {
  const records = collect(payload)
  const mapping = new Map<string, ElementId>()
  const claimedCanonicals = new Set<string>()
  let reused = 0

  // Phase 1a: prior imports of this Capsule and cross-system `canonical_id`s.
  let fresh: IncomingRecord[] = []
  for (const record of records) {
    const existing = resolveExisting(store, spaceId, digest, record)
    if (existing !== null) {
      mapping.set(record.sourceId, existing)
      reused += 1
    } else {
      if (record.kind === 'Concept') {
        const canonical = text(record.view, 'canonical_id')
        if (canonical !== '') {
          if (claimedCanonicals.has(canonical)) {
            throw errors.identityConflict(
              `duplicate canonical_id ${JSON.stringify(canonical)} in Capsule records`,
            )
          }
          claimedCanonicals.add(canonical)
        }
      }
      fresh.push(record)
    }
  }

  // Phase 1b: Propositions whose endpoints already exist in this Space resolve
  // before any shells are minted, so re-imports allocate zero shells and
  // references from any kind see the existing Proposition id.
  let progress = true
  while (progress) {
    progress = false
    const next: IncomingRecord[] = []
    for (const record of fresh) {
      if (record.kind === 'Proposition') {
        const existing = resolveTuple(store, env, spaceId, record.view, mapping)
        if (existing !== null) {
          mapping.set(record.sourceId, existing)
          reused += 1
          progress = true
          continue
        }
      }
      next.push(record)
    }
    fresh = next
  }

  const source = isJsonMap(payload.source) ? payload.source : {}
  // The import's own origin (§15.7, §41.6), beside the engine's record of what
  // was imported.
  const origin: JsonMap = {
    principal_id: auth.principal_id === '' ? SYSTEM_PRINCIPAL : auth.principal_id,
    channel: auth.client === '' ? 'import' : auth.client,
    import_id: digest,
    import: {
      capsule_digest: digest,
      source_space:
        typeof source.space_id === 'string'
          ? source.space_id
          : typeof source.space_ref === 'string'
            ? source.space_ref
            : null,
      source_snapshot_seq:
        typeof source.snapshot_seq === 'number' ? source.snapshot_seq : null,
    },
  }

  const tx = new Transaction(store, spaceId, env, origin, false, authority, auth)

  // Phase 2: mint destination ids for genuinely new records. Non-Propositions
  // mint first so that Propositions whose endpoints are newly minted records
  // can also deduplicate within the batch.
  const stagedTuples = new Map<string, ElementId>()
  const toBuild: IncomingRecord[] = []
  for (const record of fresh) {
    if (record.kind === 'Proposition') continue
    const id = tx.mint(record.kind)
    mapping.set(record.sourceId, id)
    toBuild.push(record)
  }
  for (const record of fresh) {
    if (record.kind !== 'Proposition') continue
    const existing = resolveTuple(store, env, spaceId, record.view, mapping, stagedTuples)
    if (existing !== null) {
      mapping.set(record.sourceId, existing)
      reused += 1
      continue
    }
    const id = tx.mint('Proposition')
    mapping.set(record.sourceId, id)
    try {
      const subject = endpoint(record.view.subject, mapping, 'subject')
      const object = endpoint(record.view.object, mapping, 'object')
      const predicateRef = text(record.view, 'predicate_ref')
      for (const key of tupleKeys(env, spaceId, subject, predicateRef, object)) {
        stagedTuples.set(key, id)
      }
    } catch {
      // Forward reference to a later Proposition in the batch; `build` checks strictly.
    }
    toBuild.push(record)
  }

  // Phase 3: rewrite all local references, build rows and stage.
  const counts: Record<string, number> = {}
  for (const record of toBuild) {
    const id = mapping.get(record.sourceId)!
    const element = build(env, record, id, spaceId, digest, mapping)
    if (isolate) {
      element.row.state = State.QUARANTINED
    }
    tx.authorizeCreated(element, 'import')
    tx.stageNew(id, element, 'create')
    counts[record.wireKind] = (counts[record.wireKind] ?? 0) + 1
  }

  const idempotencyKey = `kip:import:${digest}`
  const journalKey =
    store.transactionByKey(spaceId, idempotencyKey) === null ? idempotencyKey : ''
  tx.commit(journalKey)

  const entries: [string, string][] = [...mapping.entries()].map(([src, dst]) => [
    src,
    formatElementId(dst),
  ])
  entries.sort(([a], [b]) => compareCodePoints(a, b))

  const outWarnings = [...warnings]
  if (reused > 0) {
    outWarnings.push(
      `${reused} record(s) resolved to elements this Space already had, and were not written again`,
    )
  }

  return {
    imported: true,
    counts,
    identity_map: Object.fromEntries(entries),
    warnings: outWarnings,
  }
}

/** Builds the destination storage row for one imported record. */
function build(
  env: SchemaEnvironment,
  record: IncomingRecord,
  id: ElementId,
  spaceId: string,
  digest: string,
  mapping: ReadonlyMap<string, ElementId>,
): Element {
  const { view } = record
  const clientKey = importKey(digest, record.sourceId)
  const facets = mapOf(view, 'facets')
  const attributes = mapOf(view, 'attributes')
  const rawStructural = mapOf(view, 'structural')

  // Standing does not transfer: an imported Skill enters `proposed` with no
  // `current_trial` or `current_evaluation` (Profile §9).
  if (view.schema_ref === `${PROFILE_PREFIX}Skill`) {
    attributes.status = 'proposed'
    for (const name of Object.keys(rawStructural)) {
      if (name.endsWith('/current_trial') || name.endsWith('/current_evaluation')) {
        delete rawStructural[name]
      }
    }
  }
  const structural = rewriteStructural(rawStructural, mapping)
  const retention = isJsonMap(view.retention) ? structuredClone(view.retention) : {}
  const expiresAt =
    retention.expires_at === undefined || retention.expires_at === null
      ? ''
      : normalizeTime(retention.expires_at, 'retention.expires_at')

  const base = {
    ...blankEnvelope(id.seq),
    facets,
    structural,
    retention,
    expires_at: expiresAt,
  }

  switch (record.kind) {
    case 'Concept': {
      const schemaRef = text(view, 'schema_ref')
      const mergedInto =
        view.merged_into === undefined || view.merged_into === null || view.merged_into === ''
          ? ''
          : formatElementId(referenceId(view.merged_into, mapping, 'merged_into'))
      const row: ConceptRow = {
        ...base,
        state: mergedInto === '' ? base.state : 'merged',
        client_key: clientKey,
        schema_ref: schemaRef,
        lineage: schemaRef === '' ? '' : lineageText(schemaRef),
        // The source's Space-local key stays at the source (§5.3).
        key: '',
        name: text(view, 'name'),
        canonical_id: text(view, 'canonical_id'),
        aliases: strings(view, 'aliases'),
        attributes,
        merged_into: mergedInto,
      }
      return { kind: 'Concept', row }
    }
    case 'Proposition': {
      const subject = endpoint(view.subject, mapping, 'subject')
      const object = endpoint(view.object, mapping, 'object')
      const predicateRef = text(view, 'predicate_ref')
      const row: PropositionRow = {
        ...base,
        subject: endpointToJson(subject),
        subject_key: endpointKey(subject),
        predicate_ref: predicateRef,
        predicate_lineage: predicateRef === '' ? '' : lineageText(predicateRef),
        object: endpointToJson(object),
        object_key: endpointKey(object),
        tuple_key: tupleKeys(env, spaceId, subject, predicateRef, object)[0] ?? '',
      }
      return { kind: 'Proposition', row }
    }
    case 'Assertion': {
      const proposition = referenceId(view.proposition, mapping, 'proposition')
      if (proposition.kind !== 'Proposition') {
        throw errors.capsuleValidationFailed(
          `an Assertion's \`proposition\` must reference a Proposition, got ${formatElementId(proposition)}`,
        )
      }
      const assertedBy = endpoint(view.asserted_by, mapping, 'asserted_by')
      const rewrittenEvidence = rewriteRefs(view.evidence, mapping, 'evidence')
      const evidenceRefs: EvidenceRef[] = rewrittenEvidence.map((item) => {
        if (typeof item === 'string') return { id: item }
        if (!isJsonMap(item) || typeof item.id !== 'string') {
          throw errors.capsuleValidationFailed(
            'an imported Evidence citation must carry an `id`',
          )
        }
        if (item.role !== undefined && item.role !== null) {
          if (typeof item.role !== 'string') {
            throw errors.typeMismatch(
              `an imported Evidence citation \`role\` must be a string, got ${JSON.stringify(item.role)}`,
            )
          }
          checkRegistry(item.role, 'role', EVIDENCE_ROLES)
          return { id: item.id, role: item.role }
        }
        return { id: item.id }
      })
      const validTime = isJsonMap(view.valid_time) ? view.valid_time : {}
      if (Object.keys(validTime).some((k) => k !== 'from' && k !== 'until')) {
        throw errors.constraintViolation('valid_time has only `from` and `until` (§25.2)')
      }
      const from = readTimePoint(validTime.from, 'valid_time.from')
      const until = readTimePoint(validTime.until, 'valid_time.until')
      if (from !== null && until !== null) {
        const start = timePointRange(from).lo
        const end = timePointRange(until).hi
        if (start !== TIME_MIN && end !== TIME_MAX && start >= end) {
          throw errors.constraintViolation('valid_time requires from < until')
        }
      }
      const retractedAt = optionalTimestamp(
        isJsonMap(view.lifecycle) ? view.lifecycle.retracted_at : undefined,
        'lifecycle.retracted_at',
      )
      const row: AssertionRow = {
        ...base,
        client_key: clientKey,
        proposition_id: formatElementId(proposition),
        asserted_by: endpointToJson(assertedBy),
        asserted_by_key: endpointKey(assertedBy),
        stance: coreRegistry(view, 'stance', STANCES),
        mode: coreRegistry(view, 'mode', ASSERTION_MODES),
        confidence: confidenceOf(view),
        asserted_at: optionalTimestamp(view.asserted_at, 'asserted_at'),
        valid_from: storeTimePoint(from),
        valid_until: storeTimePoint(until),
        evidence_refs: evidenceRefs,
        context_refs: rewriteRefs(view.context_refs, mapping, 'context'),
        status: assertionLifecycleStatus(view),
        supersedes: rewriteIds(view, 'lifecycle', 'supersedes', mapping),
        superseded_by: rewriteIds(view, 'lifecycle', 'superseded_by', mapping),
        retracted_at: retractedAt,
      }
      return { kind: 'Assertion', row }
    }
    case 'Evidence': {
      const generatedTarget = referenceTarget(view.generated_by)
      const generatedBy =
        generatedTarget === null
          ? ''
          : formatElementId(resolveId(mapping, generatedTarget, 'generated_by'))
      const row: EvidenceRow = {
        ...base,
        client_key: clientKey,
        evidence_class: text(view, 'evidence_class'),
        payload_mode: nestedText(view, 'payload', 'mode'),
        payload_inline:
          isJsonMap(view.payload) && view.payload.inline !== undefined
            ? structuredClone(view.payload.inline)
            : null,
        content_ref: nestedText(view, 'payload', 'content_ref'),
        content_digest: text(view, 'content_digest'),
        media_type: text(view, 'media_type'),
        observed_at: optionalTimestamp(view.observed_at, 'observed_at'),
        source_refs: rewriteRefs(view.source, mapping, 'source'),
        generated_by: generatedBy,
        status: evidenceLifecycleStatus(view),
        corrects: rewriteIds(view, 'lifecycle', 'corrects', mapping),
        corrected_by: rewriteIds(view, 'lifecycle', 'corrected_by', mapping),
      }
      return { kind: 'Evidence', row }
    }
    case 'Activity': {
      const status = text(view, 'status')
      if (status !== '') checkRegistry(status, 'status', ACTIVITY_STATUS)
      const row: ActivityRow = {
        ...base,
        client_key: clientKey,
        activity_class: text(view, 'activity_class'),
        status: status === '' ? 'pending' : status,
        started_at: optionalTimestamp(view.started_at, 'started_at'),
        ended_at: optionalTimestamp(view.ended_at, 'ended_at'),
        inputs: rewriteRefs(view.inputs, mapping, 'inputs'),
        outputs: rewriteRefs(view.outputs, mapping, 'outputs'),
        associated_actors: rewriteRefs(
          view.associated_actors,
          mapping,
          'associated_actors',
        ),
        parameters_digest: text(view, 'parameters_digest'),
      }
      return { kind: 'Activity', row }
    }
  }
}

// --- reference rewriting ----------------------------------------------------

function resolveId(
  mapping: ReadonlyMap<string, ElementId>,
  source: string,
  what: string,
): ElementId {
  const found = mapping.get(source)
  if (found === undefined) {
    throw errors.capsuleValidationFailed(
      `a record's ${what} references ${source}, which this Capsule does not carry; ` +
        `export it with a referential closure, or the destination would hold an edge to nothing`,
    )
  }
  return found
}

function rewriteReference(
  value: Json,
  mapping: ReadonlyMap<string, ElementId>,
  what: string,
): Json {
  if (typeof value === 'string' && tryParseElementId(value) !== null) {
    return formatElementId(resolveId(mapping, value, what))
  }
  if (isJsonMap(value)) {
    if (typeof value.id === 'string') {
      return {
        ...structuredClone(value),
        id: formatElementId(resolveId(mapping, value.id, what)),
      }
    }
    return structuredClone(value)
  }
  return structuredClone(value)
}

function referenceTarget(value: Json | undefined): string | null {
  if (typeof value === 'string') return value
  if (isJsonMap(value) && typeof value.id === 'string') return value.id
  return null
}

function rewriteRefs(
  value: Json | undefined,
  mapping: ReadonlyMap<string, ElementId>,
  what: string,
): Json[] {
  if (!Array.isArray(value)) return []
  return value.map((item) => rewriteReference(item, mapping, what))
}

function rewriteIds(
  view: JsonMap,
  container: string,
  field: string,
  mapping: ReadonlyMap<string, ElementId>,
): string[] {
  const block = view[container]
  if (!isJsonMap(block) || !Array.isArray(block[field])) return []
  return (block[field] as Json[]).map((item) => {
    const source = referenceTarget(item)
    if (source === null || source === '') {
      throw errors.capsuleValidationFailed(
        `an imported \`${container}.${field}\` reference must carry an \`id\``,
      )
    }
    return formatElementId(resolveId(mapping, source, field))
  })
}

function rewriteStructural(
  structural: JsonMap,
  mapping: ReadonlyMap<string, ElementId>,
): JsonMap {
  const out: JsonMap = {}
  for (const [field, value] of Object.entries(structural)) {
    if (!Array.isArray(value)) continue
    out[field] = value.map((item) => rewriteReference(item, mapping, field))
  }
  return out
}

/**
 * Reads a tuple endpoint and rewrites it if it names a local element.
 *
 * A record spells a reference as an object (§8.1), so a bare scalar is a
 * Literal even when it reads like an element id: a ticket called "A-12" is not
 * Assertion 12.
 */
function endpoint(
  value: Json | undefined,
  mapping: ReadonlyMap<string, ElementId>,
  what: string,
): Endpoint {
  if (value === undefined) {
    throw errors.capsuleValidationFailed(`a record is missing its ${what}`)
  }
  return endpointFromJson(isJsonMap(value) ? rewriteReference(value, mapping, what) : value)
}

function referenceId(
  value: Json | undefined,
  mapping: ReadonlyMap<string, ElementId>,
  what: string,
): ElementId {
  const source = referenceTarget(value)
  if (source === null) {
    throw errors.capsuleValidationFailed(`a record is missing its ${what}`)
  }
  return resolveId(mapping, source, what)
}

// --- view readers -----------------------------------------------------------

function text(view: JsonMap, field: string): string {
  const value = view[field]
  return typeof value === 'string' ? value : ''
}

function nestedText(view: JsonMap, container: string, field: string): string {
  const block = view[container]
  if (!isJsonMap(block)) return ''
  const value = block[field]
  return typeof value === 'string' ? value : ''
}

function optionalTimestamp(value: Json | undefined, field: string): string {
  if (value === undefined || value === null || value === '') return ''
  return normalizeTime(value, field)
}

function coreRegistry(
  view: JsonMap,
  field: string,
  registry: readonly string[],
): string {
  const value = text(view, field)
  checkRegistry(value, field, registry)
  return value
}

function assertionLifecycleStatus(view: JsonMap): string {
  const status = nestedText(view, 'lifecycle', 'status')
  if (status === '') return 'active'
  checkRegistry(status, 'lifecycle.status', ASSERTION_LIFECYCLE)
  return status
}

function evidenceLifecycleStatus(view: JsonMap): string {
  const status = nestedText(view, 'lifecycle', 'status')
  if (status === '') return 'active'
  checkRegistry(status, 'lifecycle.status', EVIDENCE_LIFECYCLE)
  return status
}

function confidenceOf(view: JsonMap): number {
  const raw = view.confidence
  if (raw === undefined || raw === null) return NO_CONFIDENCE
  if (typeof raw !== 'number' || !Number.isFinite(raw)) {
    throw errors.typeMismatch(
      `an imported Assertion's \`confidence\` must be a number in [0, 1], got ${JSON.stringify(raw)}`,
    )
  }
  if (raw < 0 || raw > 1) {
    throw errors.constraintViolation(
      `an imported Assertion's \`confidence\` is epistemic support in [0, 1] (§13.6), got ${raw}`,
    )
  }
  return raw
}

function strings(view: JsonMap, field: string): string[] {
  const value = view[field]
  if (!Array.isArray(value)) return []
  return value.filter((item): item is string => typeof item === 'string')
}

function mapOf(view: JsonMap, field: string): JsonMap {
  const value = view[field]
  return isJsonMap(value) ? structuredClone(value) : {}
}
