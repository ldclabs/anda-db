import { parseCanonicalJson } from '@ldclabs/kip-lang'
/**
 * # Capsules
 *
 * A Capsule is a bounded, self-contained excerpt of a Space — the unit of
 * cognitive portability:
 *
 * ```text
 * EXPORT   write an excerpt, with the exact schema symbols it depends on
 * VERIFY   check the artifact is what it claims to be — never that it is true
 * IMPORT   resolve identities onto the destination Space and commit atomically
 * ```
 *
 * @see rs/anda_cognitive_nexus/src/capsule/mod.rs
 */

import { sha256Text } from '../digest.js'
import { KipError, errors } from '../errors.js'
import type { AuthContext, EffectiveAuthority } from '../governance/index.js'
import { formatElementId, type ElementId } from '../id.js'
import {
  canonicalJson,
  compareCodePoints,
  isJsonMap,
  type Json,
  type JsonMap,
} from '../json.js'
import type { ExportCapsuleCommand } from '../kip/ast.js'
import { boundValue } from '../kml/value.js'
import { Context } from '../kql/context.js'
import { solveAll, type ReadBindings } from '../kql/matching.js'
import type { MetaContext } from '../meta/index.js'
import { stripStrength } from '../projection/strength.js'
import { validateValue } from '../schema/contracts.js'
import { DRAFT_PACKAGE_ID, DRAFT_PACKAGE_REF } from '../schema/draft.js'
import type { SchemaEnvironment, SchemaPackage } from '../schema/index.js'
import { referencedIds, type Store } from '../store/index.js'
import { mergeImport, previewImport, type ImportReport } from './merge.js'

export type { ImportReport } from './merge.js'

/**
 * One source draft symbol an import maps (Capsule companion §41.7, Spec §20.16):
 * `from` is the source's exact reference, `to` a destination symbol of the same
 * `kind` (`ConceptType` or `PredicateType`).
 */
export interface SymbolMapping {
  kind: 'ConceptType' | 'PredicateType'
  from: string
  to: string
}

/** Options for {@link Session.importCapsule} and {@link CognitiveNexus.importCapsule}. */
export interface CapsuleImportOptions {
  /** When `true`, newly imported elements land in `State.QUARANTINED` (§39.2). */
  isolate?: boolean
  /** Explicit mappings for any source `kip://local/draft` symbols used (§41.7). */
  symbols?: readonly SymbolMapping[]
}

/** How far the provenance walk follows references out from the roots. */
const DEFAULT_DEPTH = 3

/**
 * `EXPORT CAPSULE :out WHERE { … }`.
 *
 * The `WHERE` block selects roots exactly as a query would, and the closure
 * follows their references outward. An unbounded selection is refused by the
 * grammar, which is where it belongs: an unbounded EXPORT is not a smaller
 * thing to hand somebody, it is the Brain.
 */
export function exportCapsule(
  command: ExportCapsuleCommand,
  cx: MetaContext,
  b: ReadBindings,
): Json {
  if (command.as_of !== null) {
    throw errors.unsupportedCapability(
      'EXPORT CAPSULE AS OF needs a historical read path, which this engine ' +
        'has not built',
    )
  }
  const options = evaluateOptions(command.options, cx)
  // §40.3's vocabulary, spelled the way §40.3 spells it.
  const closure = stringOption(options, 'closure', 'referential')
  if (!['closed', 'referential', 'selective'].includes(closure)) {
    throw errors.unsupportedCapability(
      `§40.3 declares a closure as "closed", "referential" or "selective"; ` +
        `this Capsule asks for ${JSON.stringify(closure)}`,
    )
  }
  // A proof profile promises a signature, and this engine holds no signing
  // keys. Emitting an unsigned Capsule under a profile that names one would put
  // the claim in the manifest and nothing behind it (§37.8).
  if (options.proof_profile !== undefined && options.proof_profile !== null) {
    throw errors.unsupportedCapability(
      `this engine signs nothing, so it cannot produce a Capsule under the ` +
        `proof profile ${JSON.stringify(options.proof_profile)}; an exported ` +
        `Capsule is unsigned and says so`,
    )
  }
  if (options.include_blobs === true) {
    throw errors.unsupportedCapability(
      'this engine stores no blobs, so it cannot include them in a Capsule',
    )
  }
  const depth =
    typeof options.provenance_depth === 'number'
      ? options.provenance_depth
      : DEFAULT_DEPTH
  const includeSchema = options.include_schema !== false

  // The same choke point a query uses, so an export cannot root on an element
  // the caller may not read (§78: export is a further permission over what a
  // read already reached, never a way around it).
  const context = new Context(cx.store, cx.env, cx.space, cx.authority, cx.auth)
  const roots = new Set<string>()
  for (const solution of solveAll(context, command.where_clauses, [new Map()], b)) {
    for (const binding of solution.values()) {
      if (binding.kind === 'element') roots.add(formatElementId(binding.id))
    }
  }

  const ids =
    closure === 'selective' ? [...roots] : expand(context, [...roots], depth)

  const records: Record<string, Json[]> = {
    concepts: [],
    propositions: [],
    assertions: [],
    evidence: [],
    activities: [],
  }
  const schemaRefs = new Set<string>()
  const omitted: JsonMap[] = []
  const included = new Set<string>()
  const sourceControl: JsonMap = {}
  const bucket: Record<string, string> = {
    Concept: 'concepts',
    Proposition: 'propositions',
    Assertion: 'assertions',
    Evidence: 'evidence',
    Activity: 'activities',
  }

  for (const text of ids.sort()) {
    const id = parse(text)
    const element = context.load(id)
    // The *redacted* view, not a fresh render: a field mask that applied to a
    // query and not to an export would make `EXPORT CAPSULE` the way around it,
    // and export is meant to be a further permission over what a read already
    // reached (§29.2).
    const view = context.view(id)
    if (element === null || view === null) continue
    collectSchemaRefs(view, schemaRefs)
    const { canonical_subject: _subject, canonical_object: _object, ...record } = view
    if (typeof record.merged_into === 'string') {
      if (record.merged_into === '') delete record.merged_into
      else record.merged_into = { id: record.merged_into }
    }
    if (isJsonMap(record.lifecycle)) {
      const normalizedLifecycle: JsonMap = { ...record.lifecycle }
      for (const field of ['supersedes', 'superseded_by', 'corrects', 'corrected_by']) {
        const list = normalizedLifecycle[field]
        if (Array.isArray(list)) {
          normalizedLifecycle[field] = list.map((item) =>
            typeof item === 'string' && item !== '' ? { id: item } : item,
          )
        }
      }
      record.lifecycle = normalizedLifecycle
    }
    // A computed member never leaves the read that evaluated it (§18.2).
    if (isJsonMap(record.facets)) {
      record.facets = structuredClone(record.facets)
      stripStrength(record)
    }
    if (isJsonMap(record.governance)) {
      const known = new Set(['classification', 'authority_class', 'policy_ref'])
      const extra = Object.fromEntries(
        Object.entries(record.governance).filter(([k]) => !known.has(k)),
      )
      record.governance = Object.fromEntries(
        Object.entries(record.governance).filter(([k]) => known.has(k)),
      )
      if (Object.keys(extra).length) sourceControl[text] = extra
    }
    // Wire `urn:kip:2.0:schema:element` models `_system.origin` as
    // `{principal_id, channel, import_id?}`; convert an imported element's
    // internal `{import: ...}` stamp into that wire form on re-export.
    if (
      isJsonMap(record._system) &&
      isJsonMap(record._system.origin) &&
      isJsonMap(record._system.origin.import)
    ) {
      const digest = record._system.origin.import.capsule_digest
      record._system = {
        ...record._system,
        origin: {
          principal_id:
            cx.auth.principal_id === '' ? 'kip:principal:system' : cx.auth.principal_id,
          channel: cx.auth.client === '' ? 'import' : cx.auth.client,
          import_id: typeof digest === 'string' && digest !== '' ? digest : null,
        },
      }
    }
    if (
      record.kind === 'evidence' &&
      record.content_digest === undefined &&
      isJsonMap(record.payload) &&
      record.payload.mode === 'inline' &&
      'inline' in record.payload
    ) {
      record.content_digest = `sha256:${sha256Text(canonicalJson(record.payload.inline))}`
    }
    try {
      validateValue({ $ref: 'urn:kip:2.0:schema:element' }, record)
    } catch {
      if (closure === 'closed') {
        throw errors.constraintViolation(
          'closed Capsule requires complete, visible canonical element fields',
        )
      }
      const origin = isJsonMap(record._system) ? record._system.origin : null
      omitted.push({
        id: text,
        kind:
          !isJsonMap(record._system) ||
          (isJsonMap(origin) && (origin.redacted === true || typeof origin.redacted === 'string'))
            ? 'redacted'
            : 'unavailable',
        locator: { id: text },
      })
      continue
    }
    included.add(text)
    records[bucket[element.kind] as string]?.push(record as Json)
  }

  const externalRefs: JsonMap[] = omitted
  const seenExternal = new Set<string>(omitted.map((r) => String(r.id)))
  for (const id of ids) {
    const element = context.load(parse(id))
    if (element === null) continue
    for (const referenced of referencedIds(element)) {
      if (included.has(referenced) || seenExternal.has(referenced)) continue
      seenExternal.add(referenced)
      externalRefs.push({
        id: referenced,
        kind: 'source_element',
        locator: { id: referenced },
      })
    }
  }
  externalRefs.sort((a, b2) => compareCodePoints(String(a.id), String(b2.id)))
  if (closure === 'closed' && externalRefs.length > 0) {
    throw errors.constraintViolation(
      `a "closed" Capsule carries everything it references, and this export ` +
        `would leave ${externalRefs.length} reference(s) outside it — the ` +
        `first is ${String(externalRefs[0]?.id)}. Raise ` +
        `\`provenance_depth\`, widen the roots, or ask for a "referential" ` +
        `closure, which declares what it does not carry`,
    )
  }

  const space = cx.store.space(cx.space)
  const payload: JsonMap = {
    manifest: { kind: 'snapshot', closure, roots: [...roots].sort() },
    source: { space_id: cx.space, snapshot_seq: space?.seq ?? 0 },
    schema_dependencies: includeSchema ? schemaDependencies(cx, schemaRefs) : [],
    records: Object.values(records).flat(),
    external_refs: externalRefs as unknown as Json,
    blobs: {},
    handling: Object.keys(sourceControl).length
      ? { 'anda/source_control': sourceControl }
      : {},
  }

  return {
    format: 'KIP-Cognitive-Capsule',
    format_version: '2.0-draft',
    payload,
    integrity: {
      content_digest: payloadDigest(payload),
      digest_profile: 'kip-jcs-safe-v1',
      signatures: [],
    },
  } as Json
}

/**
 * Parses a Capsule artifact (from JSON text or a JSON object) and validates
 * its frame against `urn:kip:2.0:schema:capsule`.
 */
export function parseCapsule(capsule: Json): {
  artifact: JsonMap
  payload: JsonMap
  integrity: JsonMap
} {
  const artifact = typeof capsule === 'string' ? parseJsonArtifact(capsule) : capsule
  if (!isJsonMap(artifact)) {
    throw errors.artifactParseError('a Capsule must be a JSON object')
  }
  const payload = artifact.payload
  const integrity = artifact.integrity
  if (!isJsonMap(payload) || !isJsonMap(integrity)) {
    throw errors.capsuleValidationFailed(
      'a Capsule needs a `payload` and an `integrity` block',
    )
  }
  if (
    artifact.format_version !== '2.0-draft' ||
    integrity.digest_profile !== 'kip-jcs-safe-v1'
  ) {
    throw errors.unsupportedCapability(
      'Capsule requires format_version 2.0-draft and kip-jcs-safe-v1; older drafts need explicit migration',
    )
  }
  if (artifact.format !== 'KIP-Cognitive-Capsule') {
    throw errors.capsuleValidationFailed(
      `expected format "KIP-Cognitive-Capsule", found ${JSON.stringify(artifact.format)}`,
    )
  }
  checkDigestProfile(integrity.content_digest)
  try {
    validateValue({ $ref: 'urn:kip:2.0:schema:capsule' }, artifact)
  } catch (err) {
    const failure = KipError.from(err)
    if (failure.code === 'UnsupportedCapability') throw failure
    throw errors.capsuleValidationFailed(failure.message, failure.details)
  }
  return { artifact, payload, integrity }
}

/**
 * Integrity, and only integrity.
 *
 * A matching digest says the artifact is intact. It says nothing about whether
 * its claims are true, and nothing about who wrote it — which is why `signed`
 * is reported separately rather than folded into `valid`.
 */
export function verifyCapsule(capsule: Json): Json {
  const { payload, integrity } = parseCapsule(capsule)
  const declared = integrity.content_digest
  const recomputed = payloadDigest(payload)
  if (declared !== recomputed) {
    throw errors.digestMismatch(
      `this Capsule declares the digest ${String(declared)} and its payload ` +
        `digests to ${recomputed}; it was modified after it was written`,
    )
  }

  const proofs = Array.isArray(integrity.signatures) ? integrity.signatures : []
  return {
    valid: true,
    content_digest: recomputed,
    digest_profile: integrity.digest_profile ?? null,
    signed: proofs.length > 0,
    records: countRecords(payload),
    note: 'a matching digest means the artifact is intact, not that its claims are true',
  } as Json
}

/**
 * Rewrites the source draft symbols a Capsule's records use onto the
 * destination symbols `symbols` maps them to, or `null` when it uses none.
 *
 * A source's `kip://local/draft...` vocabulary stays source-namespaced: it is
 * never matched by name against the destination's draft symbols, and an
 * unmapped one fails `SchemaPackageUnavailable` naming every unmapped symbol.
 */
function mapDraftSymbols(
  env: SchemaEnvironment,
  payload: JsonMap,
  symbols: readonly SymbolMapping[],
): JsonMap | null {
  const rawRecords = payload.records
  if (!Array.isArray(rawRecords)) return null
  const isDraftRef = (ref: string): boolean =>
    ref.startsWith(`${DRAFT_PACKAGE_REF}/`) || ref.startsWith(`${DRAFT_PACKAGE_ID}/`)
  const slots: readonly [string, 'ConceptType' | 'PredicateType'][] = [
    ['schema_ref', 'ConceptType'],
    ['predicate_ref', 'PredicateType'],
  ]

  let mappedPayload: JsonMap | null = null
  const unmapped = new Set<string>()
  for (let i = 0; i < rawRecords.length; i += 1) {
    const record = rawRecords[i]
    if (!isJsonMap(record)) continue
    for (const [field, kind] of slots) {
      const from = record[field]
      if (typeof from !== 'string' || !isDraftRef(from)) continue
      const entry = symbols.find((s) => s.kind === kind && s.from === from)
      if (entry === undefined) {
        unmapped.add(`${kind} ${from}`)
        continue
      }
      const to = env.resolveSymbolText(kind, entry.to, 'write')
      if (mappedPayload === null) {
        mappedPayload = structuredClone(payload)
      }
      const targetRecord = (mappedPayload.records as JsonMap[])[i]!
      targetRecord[field] = to
    }
  }

  if (unmapped.size > 0) {
    const listed = [...unmapped].sort(compareCodePoints).join(', ')
    throw errors.schemaPackageUnavailable(
      `this Capsule uses source draft symbols the import does not map: ${listed}; ` +
        `a source's draft vocabulary is never matched by name, so map each to a ` +
        `destination symbol of the same kind (§20.16, §41.7)`,
    )
  }

  return mappedPayload
}

/** Package digest excluding `integrity`, matching `EXPORT CAPSULE` (§20.11). */
function packageDigest(artifact: SchemaPackage): string {
  const { integrity: _integrity, ...covered } = artifact as unknown as JsonMap
  return `sha256:${sha256Text(canonicalJson(covered as Json))}`
}

/** Arguments to {@link importCapsule}. */
export type ImportCapsuleParams =
  | {
      store: Store
      env: SchemaEnvironment
      spaceId: string
      capsule: Json
      dryRun: true
      auth: AuthContext
      isolate?: boolean
      symbols?: readonly SymbolMapping[]
    }
  | {
      store: Store
      env: SchemaEnvironment
      spaceId: string
      capsule: Json
      dryRun: false
      authority: EffectiveAuthority
      auth: AuthContext
      isolate?: boolean
      symbols?: readonly SymbolMapping[]
    }

/**
 * Imports (or previews importing) a Capsule into a Space.
 *
 * Two-phase by necessity: integrity and every schema reference are verified
 * before anything is written (§41.2).
 */
export function importCapsule(params: ImportCapsuleParams): ImportReport {
  const { store, env, spaceId, capsule, dryRun } = params
  const symbols = params.symbols ?? []
  const isolate = params.isolate === true

  const { payload, integrity } = parseCapsule(capsule)
  const declared = integrity.content_digest
  const digest = payloadDigest(payload)
  if (digest !== declared) {
    throw errors.digestMismatch(
      `this Capsule declares the digest ${String(declared)} and its payload ` +
        `digests to ${digest}; it was modified after it was written, or written ` +
        `by an engine using a different canonicalization`,
    )
  }

  if (isJsonMap(payload.manifest) && payload.manifest.kind === 'delta') {
    throw errors.unsupportedCapability(
      'delta Capsule import is not implemented by this engine; export a snapshot Capsule',
    )
  }

  // Check `schema_dependencies` (also supporting `schema` if present).
  const rawDeps = Array.isArray(payload.schema_dependencies)
    ? payload.schema_dependencies
    : Array.isArray(payload.schema)
      ? payload.schema
      : []
  for (const dep of rawDeps) {
    if (!isJsonMap(dep)) continue
    const packageRef =
      typeof dep.package_ref === 'string'
        ? dep.package_ref
        : typeof dep.package === 'string' && typeof dep.version === 'string'
          ? `${dep.package}@${dep.version}`
          : ''
    if (packageRef === '') continue
    // Source draft vocabulary is source-namespaced; its symbols are mapped below (§20.16).
    if (
      packageRef === DRAFT_PACKAGE_REF ||
      packageRef === DRAFT_PACKAGE_ID ||
      packageRef.startsWith(`${DRAFT_PACKAGE_ID}@`)
    ) {
      continue
    }
    const artifact = env.artifact(packageRef)
    if (artifact === undefined) {
      throw errors.schemaPackageUnavailable(
        `this Capsule's records are bound to ${packageRef}, which is not in this ` +
          `Space's Schema Environment; install and activate it first — an import ` +
          `cannot activate schema on the artifact's own say-so`,
      )
    }
    const declaredPkgDigest =
      typeof dep.content_digest === 'string'
        ? dep.content_digest
        : typeof dep.digest === 'string'
          ? dep.digest
          : undefined
    if (declaredPkgDigest !== undefined) {
      const installedDigest = packageDigest(artifact)
      if (declaredPkgDigest !== installedDigest) {
        throw errors.digestMismatch(
          `this Capsule was written against a ${packageRef} whose digest was ` +
            `${declaredPkgDigest}, and this Space has ${installedDigest}; the same ` +
            `version means the same content, so one of them is not what it claims`,
        )
      }
    }
  }

  const mappedPayload = mapDraftSymbols(env, payload, symbols) ?? payload

  const warnings: string[] = []
  const proofs = Array.isArray(integrity.signatures) ? integrity.signatures : []
  if (proofs.length === 0) {
    warnings.push(
      'this Capsule is unsigned: its stated source is a claim the destination cannot check',
    )
  }
  warnings.push(
    'imported records carry no source trust or local standing; destination policies govern their use',
  )

  if (dryRun) {
    return previewImport(store, env, mappedPayload, spaceId, digest, warnings)
  }
  return mergeImport(
    store,
    env,
    mappedPayload,
    spaceId,
    digest,
    warnings,
    params.authority,
    params.auth,
    isolate,
  )
}

// --- helpers ----------------------------------------------------------------

function parse(text: string): ElementId {
  const [tag, seq] = [text.charAt(0), Number(text.slice(2))]
  const kind = {
    C: 'Concept',
    P: 'Proposition',
    A: 'Assertion',
    E: 'Evidence',
    X: 'Activity',
  }[tag]
  if (kind === undefined) throw errors.internalError(`unreadable element id ${text}`)
  return { kind: kind as ElementId['kind'], seq }
}

/** Walks the referential closure out from the roots. */
function expand(cx: Context, roots: string[], depth: number): string[] {
  const seen = new Set(roots)
  let frontier = [...roots]
  for (let step = 0; step < depth; step++) {
    const next: string[] = []
    for (const text of frontier) {
      const element = cx.load(parse(text))
      if (element === null) continue
      for (const referenced of referencedIds(element)) {
        if (!seen.has(referenced)) {
          seen.add(referenced)
          next.push(referenced)
        }
      }
    }
    if (next.length === 0) break
    frontier = next
  }
  return [...seen]
}

/** Every exact schema symbol the exported records mention. */
function collectSchemaRefs(view: Json, into: Set<string>): void {
  if (Array.isArray(view)) {
    for (const item of view) collectSchemaRefs(item, into)
    return
  }
  if (!isJsonMap(view)) return
  for (const [key, value] of Object.entries(view)) {
    if (
      (key === 'schema_ref' || key === 'predicate_ref') &&
      typeof value === 'string'
    ) {
      into.add(value)
    }
    if (key === 'facets' || key === 'structural') {
      if (isJsonMap(value)) for (const symbol of Object.keys(value)) into.add(symbol)
    }
    collectSchemaRefs(value as Json, into)
  }
}

/** The packages those symbols come from, with the digests this Nexus computed. */
function schemaDependencies(cx: MetaContext, refs: ReadonlySet<string>): Json {
  const packages = new Set<string>()
  for (const symbol of refs) {
    const at = symbol.lastIndexOf('@')
    const slash = at === -1 ? -1 : symbol.indexOf('/', at)
    if (slash !== -1) packages.add(symbol.slice(0, slash))
  }
  return [...packages].sort().map((reference) => {
    if (reference === DRAFT_PACKAGE_REF) {
      const digest = cx.env.artifact(reference)?.integrity?.content_digest
      if (!digest) throw errors.schemaPackageUnavailable(reference)
      return { package_ref: reference, content_digest: digest }
    }
    const row = cx.store.packageByRef(reference)
    if (row === null) {
      if (reference === 'kip://core@2.0.0') return { package_ref: reference }
      throw errors.schemaPackageUnavailable(reference)
    }
    const { integrity: _integrity, ...covered } = row.artifact
    return {
      package_ref: reference,
      content_digest: 'sha256:' + sha256Text(canonicalJson(covered)),
    }
  }) as Json
}

/** The digest algorithm a Capsule content digest uses. */
export const DIGEST_PROFILE = 'sha256'

export function payloadDigest(payload: Json): string {
  return `${DIGEST_PROFILE}:${sha256Text(
    canonicalJson({
      format: 'KIP-Cognitive-Capsule',
      format_version: '2.0-draft',
      payload,
    }),
  )}`
}

function checkDigestProfile(declared: unknown): void {
  if (typeof declared !== 'string' || !declared.includes(':')) {
    throw errors.capsuleValidationFailed(
      `this Capsule's content digest ${JSON.stringify(declared)} names no ` +
        `algorithm; a digest whose profile is unstated cannot be checked`,
    )
  }
  const profile = declared.slice(0, declared.indexOf(':'))
  if (profile !== DIGEST_PROFILE) {
    throw errors.unsupportedCapability(
      `this Capsule is digested under ${JSON.stringify(profile)} and this ` +
        `engine computes ${JSON.stringify(DIGEST_PROFILE)} over RFC 8785 ` +
        `canonical JSON; it cannot check the artifact's integrity, which is ` +
        `not the same as finding it corrupt`,
    )
  }
}

function countRecords(payload: JsonMap): number {
  const records = payload.records
  return Array.isArray(records) ? records.length : 0
}

function parseJsonArtifact(source: string): Json {
  try {
    return parseCanonicalJson(source) as Json
  } catch (err) {
    throw errors.artifactParseError(
      `this is not a readable Capsule artifact: ${String(err)}`,
    )
  }
}

function evaluateOptions(
  options: ExportCapsuleCommand['options'],
  cx: MetaContext,
): JsonMap {
  if (options === null) return {}
  const b = {
    tx: null as never,
    request: cx.request ?? {},
    operation: cx.operation ?? {},
  }
  return Object.fromEntries(
    Object.entries(options).map(([key, value]) => [key, boundValue(b, value)]),
  )
}

function stringOption(options: JsonMap, name: string, fallback: string): string {
  const value = options[name]
  return typeof value === 'string' ? value : fallback
}

/**
 * Reports what a Capsule artifact contains, without importing it (§63.3).
 */
export function describeCapsule(source: string): Json {
  const { artifact, payload, integrity } = parseCapsule(source)
  const rawRecords = Array.isArray(payload.records) ? payload.records : []
  const countKind = (wireKind: string): number =>
    rawRecords.filter((r) => isJsonMap(r) && r.kind === wireKind).length
  const proofs = Array.isArray(integrity.signatures) ? integrity.signatures : []
  const externalRefs = Array.isArray(payload.external_refs)
    ? payload.external_refs.length
    : 0
  const blobs = isJsonMap(payload.blobs)
    ? Object.keys(payload.blobs).length
    : Array.isArray(payload.blobs)
      ? payload.blobs.length
      : 0
  return {
    format: artifact.format ?? null,
    manifest: payload.manifest ?? null,
    source: payload.source ?? null,
    schema: payload.schema_dependencies ?? payload.schema ?? [],
    counts: {
      concept: countKind('concept'),
      proposition: countKind('proposition'),
      assertion: countKind('assertion'),
      evidence: countKind('evidence'),
      activity: countKind('activity'),
    },
    external_refs: externalRefs,
    blobs,
    integrity: {
      content_digest: integrity.content_digest ?? null,
      signed: proofs.length > 0,
    },
    note:
      'this describes the artifact; VERIFY CAPSULE checks its digest, and ' +
      'neither makes its claims true',
  } as Json
}
