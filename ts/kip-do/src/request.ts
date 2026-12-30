import { canonicalJson, isJsonMap } from './json.js'
/**
 * The request envelope (§71), and every invariant of it this engine checks
 * before anything runs.
 *
 * Fail-fast and whole-request: each of these decides what the operations
 * *mean*, so running half a batch and then discovering the envelope was
 * malformed would leave durable writes behind a request that was never valid.
 * A pure function over the envelope and the Space it names, so the rules can
 * be read and tested without a Durable Object around them — the reference
 * engine keeps the same rules in `anda_kip::Request::validate`.
 */
import { KipError } from './errors.js'
import type { RequestContext } from './governance/index.js'
import type { JsonMap } from './json.js'
import { controlMutates, parseControl, type ControlOperation } from './control-operation.js'
import type { Command } from './kip/ast.js'
import { parseAst, parseKip } from './kip/parser.js'
import { checkIngest, type IngestContext } from './kml/index.js'
import { capabilityState, KIP_VERSION } from './meta/capabilities.js'
import type { HostCapabilities } from './meta/host.js'
import type { ReadOptions } from './nexus.js'

/** The Space a request runs in, as the check needs it. */
export interface EnvelopeSpace {
  id: string
  row(): { seq: number; schema_environment_version: number }
  /** Whether this caller has a retained outcome for the operation's key. */
  hasOutcome?(operation: KipOperation, index: number): boolean
  /** What the host declares around this Nexus (§67.4); empty when omitted. */
  host?: HostCapabilities
}

/** The execution modes §75 names. */
const EXECUTION_MODES = ['independent', 'sequence', 'atomic'] as const
/**
 * Exported because {@link KipDatabase.executeKipBatch} takes one.
 *
 * A public method whose argument type has no name is a method a host can only
 * call with an inline literal, which is the kind of gap a published surface is
 * supposed to close rather than create.
 */
export type ExecutionMode = (typeof EXECUTION_MODES)[number]

/** The `on_error` values §75.2 names. */
const ON_ERRORS = ['stop', 'continue'] as const
/** Exported for the same reason as {@link ExecutionMode}. */
export type OnError = (typeof ON_ERRORS)[number]

/** The language families an operation may declare (§73.1). */
const LANGUAGES = ['KQL', 'KML', 'META', 'CONTROL'] as const
export type KipLanguage = (typeof LANGUAGES)[number]

/**
 * What one operation runs: exactly one of command text, an executable AST and a
 * structured CONTROL payload (§73.2).
 */
export interface KipPayload {
  /** Optional declared language. What was sent decides; a label that disagrees is refused. */
  language?: KipLanguage
  command?: string
  /** The executable AST `@ldclabs/kip-lang` lowers a command to. */
  ast?: Command
  control?: ControlOperation
}

/** One operation of a request (§73). */
export interface KipOperation extends KipPayload {
  op_id?: string
  parameters?: JsonMap
  idempotency_key?: string
  extensions?: JsonMap
  options?: { extensions?: JsonMap }
}

/** What an operation turned out to be. */
export type ParsedOperation = Command | { Control: ControlOperation }

/**
 * Reads one operation's payload, whichever form it came in.
 *
 * The parsed semantics decide what runs, never the caller's `language` label:
 * a declared language that disagrees with them is an error rather than a hint
 * (§73.1).
 */
export function parseOperation(operation: KipPayload): ParsedOperation {
  const control = checkPayload(operation)
  const parsed: ParsedOperation =
    control !== undefined
      ? { Control: control }
      : operation.ast !== undefined
        ? parseAst(operation.ast)
        : parseKip(operation.command ?? '')
  const actual: KipLanguage =
    'Control' in parsed ? 'CONTROL' : 'Kql' in parsed ? 'KQL' : 'Kml' in parsed ? 'KML' : 'META'
  if (operation.language !== undefined && operation.language !== actual) {
    throw new KipError(
      'LanguageMismatch',
      `the operation declares ${operation.language} but the command is ${actual}`,
    )
  }
  return parsed
}

/** Checks which payload an operation carries, before any is parsed (§73.2). */
function checkPayload(operation: KipPayload): ControlOperation | undefined {
  if (!isJsonMap(operation as unknown)) {
    throw new KipError('InvalidRequestEnvelope', 'an operation is an object')
  }
  const carried = (['command', 'ast', 'control'] as const).filter((name) => operation[name] !== undefined)
  if (carried.length !== 1) {
    throw new KipError(
      'InvalidRequestEnvelope',
      carried.length === 0
        ? 'an operation must carry `command` text, a pre-parsed `ast` or a `control` payload'
        : 'an operation carries exactly one of `command`, `ast` and `control`',
    )
  }
  if (operation.command !== undefined && (typeof operation.command !== 'string' || operation.command.trim() === '')) {
    throw new KipError('InvalidRequestEnvelope', "an operation's command must not be empty")
  }
  if (operation.ast !== undefined && !isJsonMap(operation.ast)) {
    throw new KipError('InvalidRequestEnvelope', "an operation's ast must be a JSON object")
  }
  if (operation.language !== undefined && !LANGUAGES.includes(operation.language)) {
    throw new KipError(
      'InvalidRequestEnvelope',
      `operation.language is one of ${LANGUAGES.join(', ')}, not ${JSON.stringify(operation.language)}`,
    )
  }
  // A malformed structured payload is a malformed request, as the wire schema
  // has it: no operation of the batch runs beside it.
  return operation.control === undefined ? undefined : parseControl(operation.control)
}

/** The request envelope this object reads (Spec §71). */
export interface KipRequestEnvelope {
  kip?: string
  request_id?: string
  space?: { id?: string }
  compatibility_profile?: string
  execution?: {
    mode?: string
    on_error?: OnError
    isolation?: string
    idempotency_key?: string
  }
  read?: ReadOptions
  ingest?: IngestContext
  preconditions?: { space_seq?: number; schema_environment_version?: number }
  operations?: KipOperation[]
  parameters?: JsonMap
  context?: RequestContext
  requires?: Record<string, boolean>
  options?: { deadline_ms?: number; dry_run?: boolean }
  extensions?: JsonMap
}

/**
 * The namespaced extensions a request marks `critical`, across every block
 * that may carry an `extensions` map: the envelope, `execution`, `read`,
 * `preconditions`, `context`, `options`, `ingest`, and each operation.
 */
function criticalExtensions(envelope: KipRequestEnvelope): string[] {
  const blocks: unknown[] = [
    envelope,
    envelope.execution,
    envelope.read,
    envelope.preconditions,
    envelope.context,
    envelope.options,
    envelope.ingest,
    ...(envelope.operations ?? []),
    ...(envelope.operations ?? []).map(operation => operation.options),
    ...(envelope.ingest?.evidence ?? []),
  ]
  const names = new Set<string>()
  for (const block of blocks) {
    if (block === null || typeof block !== 'object') continue
    const extensions = (block as { extensions?: unknown }).extensions
    if (extensions === undefined) continue
    if (!isJsonMap(extensions)) throw new KipError('InvalidRequestEnvelope', 'extensions must be an object')
    for (const [name, value] of Object.entries(extensions as Record<string, unknown>)) {
      if (!/^[A-Za-z0-9][A-Za-z0-9._-]*\/[A-Za-z0-9][A-Za-z0-9._/-]*$/.test(name)) {
        throw new KipError('InvalidIdentifier', `extension ${name} must be namespaced`)
      }
      if (!isJsonMap(value) || ('critical' in value && typeof value.critical !== 'boolean')) {
        throw new KipError('InvalidRequestEnvelope', `extension ${name} must be an object with a boolean critical flag when present`)
      }
      if (value.critical === true) names.add(name)
    }
  }
  return [...names].sort()
}

/**
 * Whether a command opens a memory write transaction: a KML statement other
 * than a standalone `DEFINE`, which commits to the Schema Environment instead
 * (§20.16). It is what an ingestion context mints into (§71.1); the Rust
 * engine's `Command::opens_write_transaction`.
 */
function opensWriteTransaction(command: ParsedOperation): boolean {
  if (!('Kml' in command)) return false
  const clauses = command.Kml.clauses
  return !(clauses.length === 1 && 'Define' in clauses[0]!)
}

/**
 * Every envelope invariant this engine can check before anything runs.
 *
 * Fail-fast and whole-request: each of these decides what the operations
 * *mean*, so running half a batch and then discovering the envelope was
 * malformed would leave durable writes behind a request that was never
 * valid.
 */
export function checkEnvelope(envelope: KipRequestEnvelope, space: EnvelopeSpace): void {
  try { canonicalJson(envelope) } catch (error) {
    throw new KipError('InvalidRequestEnvelope', String(error))
  }

  // §87.1. Silently executing a request that declared another protocol
  // version is the failure this code exists for: the caller believes it is
  // talking to the version it named.
  // Required, not merely checked when present: `kip` is in the normative
  // request schema's `required` list, and a request that names no version
  // gets run under whichever one the engine happens to be — which is the
  // same silent mismatch, minus the evidence.
  if (envelope.kip !== KIP_VERSION) {
    throw new KipError(
      'UnsupportedProtocolVersion',
      envelope.kip === undefined
        ? `this runtime speaks KIP ${KIP_VERSION}, and a request must say ` +
          `which version it speaks: set "kip": "${KIP_VERSION}"`
        : `this runtime speaks KIP ${KIP_VERSION}, the request declares ` +
          JSON.stringify(envelope.kip),
    )
  }

  if (
    envelope.compatibility_profile !== undefined &&
    (typeof envelope.compatibility_profile !== 'string' ||
      envelope.compatibility_profile === '')
  ) {
    throw new KipError(
      'InvalidRequestEnvelope',
      '`compatibility_profile` names a profile, so it is a non-empty string when given',
    )
  }
  const operations = envelope.operations ?? []
  if (operations.length === 0) {
    throw new KipError(
      'InvalidRequestEnvelope',
      'a request needs at least one operation',
    )
  }
  // §75: whether earlier commits survive a later failure is not a detail to
  // leave to an engine default, so a multi-operation request declares it.
  if (operations.length > 1 && envelope.execution === undefined) {
    throw new KipError(
      'InvalidRequestEnvelope',
      'a multi-operation request must declare execution.mode: independent, ' +
        'sequence or atomic — operations[] is a batch, not a transaction',
    )
  }
  operations.forEach(checkPayload)
  const seen = new Set<string>()
  for (const operation of operations) {
    if (operation.op_id === undefined) continue
    if (seen.has(operation.op_id)) {
      throw new KipError(
        'InvalidRequestEnvelope',
        `op_id ${JSON.stringify(operation.op_id)} appears twice; it is ` +
          `request-local and is how a caller pairs an answer with its operation`,
      )
    }
    seen.add(operation.op_id)
  }

  const mode = envelope.execution?.mode
  if (mode !== undefined && !EXECUTION_MODES.includes(mode as ExecutionMode)) {
    throw new KipError(
      'InvalidRequestEnvelope',
      `execution.mode is one of ${EXECUTION_MODES.join(', ')}, not ` +
        JSON.stringify(mode),
    )
  }
  // §75.2 gives `on_error` two values. An unrecognized one has to be refused
  // rather than defaulted, because the default it would fall into is
  // `continue`: a sequence meant to stop would run its remaining operations
  // and commit writes the caller asked to have skipped.
  const onError = envelope.execution?.on_error
  if (onError !== undefined && !ON_ERRORS.includes(onError)) {
    throw new KipError(
      'InvalidRequestEnvelope',
      `execution.on_error is one of ${ON_ERRORS.join(', ')}, not ` +
        JSON.stringify(onError),
    )
  }
  // §75.3, §75.4 and §32.1. `atomic` is the `atomic_batch` capability,
  // which this engine does not advertise, so the request is refused with
  // `UnsupportedCapability` — as the Rust engine refuses it — rather than run
  // as a sequence: a batch that committed operation by operation while the
  // caller asked for all-or-none is the one failure `atomic` exists to
  // prevent. (The §75.3 rule that atomic cannot pair with `on_error:
  // continue` needs no check here, because no atomic request gets past this
  // line.)
  if (mode === 'atomic') {
    throw new KipError(
      'UnsupportedCapability',
      'this engine has no atomic batch: one transaction across several ' +
        'operations is not implemented, and running them as a sequence ' +
        'would look like one',
    )
  }

  // §32.2: a weaker guarantee must not silently satisfy a request for a
  // stronger one. A Durable Object serializes its own callers, so this
  // engine can honour `serializable` for one operation and nothing beyond it.
  const isolation = envelope.execution?.isolation
  if (isolation !== undefined && isolation !== 'serializable') {
    throw new KipError(
      'UnsupportedIsolation',
      `this engine runs each operation serializably inside one Durable ` +
        `Object and offers no other isolation; it will not accept ` +
        `${JSON.stringify(isolation)} by ignoring it`,
    )
  }

  // §5.5: the Space is never inferred. One object is one Space, so an
  // envelope naming a different one is refused rather than answered from
  // this one.
  const named = envelope.space?.id
  if (named !== undefined && named !== space.id) {
    throw new KipError(
      'NotFoundOrNotVisible',
      `this object holds ${space.id}; it does not resolve ` +
        `${JSON.stringify(named)}`,
    )
  }

  // A retry can be stale because its own first attempt committed (§34.3).
  // Only defer to CONTROL replay if every operation has a retained outcome.
  // Session.control still checks authority and the request digest.
  const preconditions = envelope.preconditions
  if (preconditions !== undefined) {
    const row = space.row()
    const staleSeq = preconditions.space_seq !== undefined && row.seq !== preconditions.space_seq
    const staleSchema = preconditions.schema_environment_version !== undefined &&
      row.schema_environment_version !== preconditions.schema_environment_version
    const replay = (staleSeq || staleSchema) && operations.every((op, index) =>
      op.control !== undefined && controlMutates(op.control) && space.hasOutcome?.(op, index),
    )
    if (staleSeq && !replay) {
      throw new KipError(
        'PreconditionFailed',
        `this request expects ${space.id} at sequence ` +
          `${preconditions.space_seq}, and it is at ${row.seq}`,
      )
    }
    if (staleSchema && !replay) {
      throw new KipError(
        'PreconditionFailed',
        `this request expects Schema Environment version ` +
          `${preconditions.schema_environment_version}, and ` +
          `${space.id} is on version ` +
          `${row.schema_environment_version}`,
      )
    }
  }

  // A `critical` extension is a precondition, not a hint (request schema,
  // `extensions`): this engine implements no request extensions, so one it
  // is told it must honor fails the request rather than being ignored.
  const critical = criticalExtensions(envelope)
  if (critical.length > 0) {
    throw new KipError(
      'UnsupportedCapability',
      `this request marks the extension(s) ${JSON.stringify(critical)} critical, ` +
        `and this engine implements no request extensions; a critical extension ` +
        `it cannot honor fails the request rather than being silently ignored`,
    )
  }

  // §67: a fail-fast capability check. Running a command that needed
  // ingestion and answering it from re-typed command text is a wrong answer
  // wearing a success status — and a requirement nobody recognized must not
  // pass, because the caller believes it ran.
  for (const [name, wanted] of Object.entries(envelope.requires ?? {})) {
    const have = capabilityState(name, space.host)
    if (have === undefined) {
      throw new KipError(
        'UnsupportedCapability',
        `this request requires the capability ${JSON.stringify(name)}, ` +
          `which this engine does not recognize; it will not report an ` +
          `unknown requirement as satisfied`,
      )
    }
    if (have !== wanted) {
      throw new KipError(
        'UnsupportedCapability',
        `this request requires the capability ${JSON.stringify(name)} to ` +
          `be ${JSON.stringify(wanted)}, and this engine reports ${have}; ` +
          `DESCRIBE CAPABILITIES lists what it does and does not implement`,
      )
    }
  }

  // A preview request must never reach the committing mutation path (§69.4).
  // Hosts can use PREVIEW KML; envelope-wide preview is not implemented.
  if (envelope.options?.dry_run !== undefined) {
    if (typeof envelope.options.dry_run !== 'boolean') {
      throw new KipError('InvalidRequestEnvelope', 'options.dry_run must be a boolean')
    }
    if (envelope.options.dry_run) {
      throw new KipError('UnsupportedCapability', 'options.dry_run is not supported; use PREVIEW KML')
    }
  }

  // §80.1/§80.2. A Durable Object runs a statement to completion; accepting
  // a deadline would promise a cancellation that never happens.
  if (envelope.options?.deadline_ms !== undefined) {
    throw new KipError(
      'UnsupportedCapability',
      'this engine does not enforce `options.deadline_ms`: a statement runs ' +
        'to completion inside the object, and §80.2 is explicit that a ' +
        'client timeout is not an abort',
    )
  }

  // §71.1. Checked here rather than at mint time, because the block decides
  // what every operation of the batch can cite: discovering it malformed
  // after the first statement committed would leave durable writes behind a
  // request that was never valid.
  if (envelope.ingest !== undefined) {
    const entries = checkIngest(envelope.ingest)
    // §71.1: an entry is one Evidence per request, minted inside the
    // request's write transactions — here one per KML operation other than a
    // standalone `DEFINE`, which commits to the Schema Environment and mints
    // nothing (§20.16). (No atomic request reaches this line.)
    //
    // None, and the Evidence would be minted nowhere while the request still
    // answered `succeeded` — the caller would go on believing the observation
    // was recorded, the fidelity failure §88.12 has ingestion exist to
    // prevent. Only refused once every operation parsed: a command that does
    // not parse still reports its own syntax error.
    let allParsed = true
    let writes = 0
    for (const operation of operations) {
      try {
        if (opensWriteTransaction(parseOperation(operation))) writes += 1
      } catch {
        allParsed = false
      }
    }
    if (writes === 0 && allParsed) {
      throw new KipError(
        'InvalidRequestEnvelope',
        'an `ingest` block needs a KML operation other than a standalone ' +
          'DEFINE: its Evidence is minted inside that operation\'s ' +
          'transaction, and a request without one would drop the ' +
          'observation while reporting success',
      )
    }
    // More than one, and each transaction would mint its own copy of one
    // observation — copies nothing could tell apart from separate
    // observations — unless every entry carries the client_key through which
    // each transaction resolves the same Evidence (§52.1).
    const keyless = writes > 1 ? entries.find((entry) => entry.client_key === undefined) : undefined
    if (keyless !== undefined) {
      throw new KipError(
        'InvalidRequestEnvelope',
        `this request opens ${writes} write transactions and the ingest ` +
          `entry ${JSON.stringify(keyless.key)} has no client_key: each would ` +
          `mint its own copy of one observation. Give every entry a ` +
          `client_key, through which each transaction resolves the same ` +
          `Evidence (§71.1)`,
      )
    }
  }
}
