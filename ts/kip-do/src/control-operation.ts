/**
 * Structured CONTROL operations (Spec §73.2).
 *
 * The wire form of host operations that stay outside model-authored KML:
 * recording repair, the exposure log, draft promotion and quarantine. They have
 * no textual form, so no text a model writes can become one. Each runs the path
 * of the {@link Session} method it names, under the envelope rules every other
 * operation has: authorization before anything is said, replay by idempotency
 * key, one commit with a Receipt.
 *
 * `erasure_plan` is not served. This engine validates an ErasurePlan and
 * refuses to complete one whose copies it cannot verify, but it executes none,
 * and the value it advertises for `control_operations` says so.
 *
 * Mirrors `rs/anda_kip/src/control.rs` and
 * `rs/anda_cognitive_nexus/src/control_operation.rs`.
 */
import { KipError } from './errors.js'
import { canonicalJson, isJsonMap, type Json, type JsonMap } from './json.js'
import type { RecordingRepair } from './repair.js'
import { validateValue } from './schema/contracts.js'
import type { Outcome } from './tx.js'

/** The actions this engine serves, as `control_operations` advertises them. */
export const CONTROL_ACTIONS = ['repair_recording', 'read_exposures', 'promote_draft', 'set_quarantine'] as const

/** An element named by id, or by type and key. */
export type ControlTarget = { id: string } | { type: string; key: string }

/** One structured operation (`kip-request.schema.json#/$defs/ControlOperation`). */
export type ControlOperation =
  | { action: 'repair_recording'; repair: RecordingRepair }
  | {
      action: 'read_exposures'
      /** Keep entries whose `snapshot_seq` is greater. A page is resumed with `cursor`. */
      after_seq?: number
      /** `1..=1024`; default 100. */
      limit?: number
      cursor?: string
    }
  | { action: 'promote_draft'; kind: 'ConceptType' | 'PredicateType'; from: string; to: string }
  | { action: 'set_quarantine'; target_ref: ControlTarget; quarantined: boolean; reason?: string }
  | { action: 'erasure_plan'; plan: JsonMap }

/** What one CONTROL operation answered. */
export type ControlAnswer =
  | { read: JsonMap; snapshotSeq: number }
  | { outcome: Outcome; result: Json; transactionClass: string }

/** Checks a payload against its schema. */
export function parseControl(value: unknown): ControlOperation {
  // An action this engine does not serve is an unsupported capability once its
  // outer envelope members (`action` and `plan` object) are structurally valid.
  if (isJsonMap(value) && value.action === 'erasure_plan') {
    if (Object.keys(value).length !== 2 || !isJsonMap(value.plan)) {
      throw new KipError('InvalidRequestEnvelope', 'invalid control payload: control.plan is an ErasurePlan object')
    }
    try {
      canonicalJson(value.plan)
    } catch (error) {
      throw new KipError('InvalidRequestEnvelope', `invalid control payload: ${String(error)}`)
    }
    return value as unknown as ControlOperation
  }
  try {
    validateValue({ $ref: 'urn:kip:2.0:schema:request#/$defs/ControlOperation' }, value as Json)
  } catch (error) {
    throw new KipError('InvalidRequestEnvelope', `invalid control payload: ${KipError.from(error).message}`)
  }
  return value as unknown as ControlOperation
}

/** Whether the action changes durable state: every one but `read_exposures`. */
export const controlMutates = (operation: ControlOperation): boolean => operation.action !== 'read_exposures'

/**
 * The answer a journaled operation gives, the first time and on every resend.
 *
 * The row's result also holds what the change stream reports and what a KML
 * replay needs; the operation's own answer is the shape §73.2 fixes.
 */
export function controlResult(result: Json): Json {
  if (!isJsonMap(result)) return result
  const { control_changes: _changes, handles: _handles, actor_binding_id: _binding, runtime: _runtime, ...answer } = result
  return answer
}
