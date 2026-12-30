/** Cognitive Consistency §3: computed validity, never an author-written flag. */
import type { Context } from '../kql/context.js'
import { evaluateSelector } from '../kql/index.js'
import { parseKip } from '../kip/parser.js'
import { isPermitted, spaceResource } from '../governance/index.js'
import { isInvalidated } from '../recording.js'
import { tryParseElementId, formatElementId } from '../id.js'
import { canonicalJson, isJsonMap, type Json, type JsonMap } from '../json.js'
import { referenceText, State, type ActivityRow, type Element } from '../store/index.js'
import { digest, validateValue, pinnedPlane } from '../schema/contracts.js'
import { normalizeTime } from '../time.js'
import { projectionBasis } from './index.js'
import type { Policy } from './policy.js'

/**
 * An element's DependencyBasis Facet, whichever package version declared it,
 * or `undefined` when it carries none.
 */
export function dependencyBasisOf(row: { facets: JsonMap }): JsonMap | undefined {
  const found = Object.entries(row.facets).find(([name]) => name.endsWith('/DependencyBasis'))?.[1]
  return isJsonMap(found) ? found : undefined
}

export function isDerived(element: Element): boolean {
  if (element.kind === 'Assertion') return element.row.mode === 'inferred'
  if (element.kind !== 'Concept') return false
  return ['SkillRevision', 'Insight', 'WorkingState'].some((name) => element.row.schema_ref.endsWith('/' + name)) ||
    Object.keys(element.row.structural).some((name) => name.endsWith('/derived_from'))
}
interface Validity { state: number; reasons: string[]; next: string | null }
const issue = (state: number, reason: string): Validity => ({ state, reasons: [reason], next: null })
const absorb = (into: Validity, other: Validity): void => {
  into.state = Math.max(into.state, other.state)
  into.reasons.push(...other.reasons)
  into.next = [into.next, other.next].filter((v): v is string => v !== null).sort()[0] ?? null
}

export function dependencyValidity(cx: Context, element: Element, policy: Policy, at: string): JsonMap {
  if (!policy.trust_version || policy.trust_version === 'unavailable') return {status:'unverifiable',action_eligible:false,reasons:['historical projection control state unavailable'],basis:projectionBasis(cx,policy,at)}
  function check(element: Element, path: string[]): Validity {
    const id = formatElementId({ kind: element.kind, seq: element.row.id })
    if (path.includes(id) || path.length >= 64) return issue(2, 'dependency cycle or traversal limit')
    const visibility = cx.authority.mayRead(element, cx.auth)
    if (!visibility?.content || visibility.constraints.fields.length) return issue(2, 'dependency source unavailable')
    if (element.row.state !== State.ACTIVE && element.row.state !== State.MERGED) return issue(1, 'dependency lifecycle changed')
    if (isInvalidated(element)) return issue(1, 'dependency extraction repaired')
    const result: Validity = { state: 0, reasons: [], next: null }
    if (element.kind === 'Evidence' && element.row.status === 'corrected') return issue(1, 'dependency evidence corrected')
    if (element.kind === 'Assertion') {
      const row = element.row
      if (row.status !== 'active' || (row.valid_from && row.valid_from > at) || (row.valid_until && row.valid_until <= at)) return issue(1, 'dependency no longer eligible')
      result.next = [row.valid_from, row.valid_until].filter((t) => t > at).sort()[0] ?? null
    }
    if (cx.underIdentityReview(id)) return issue(1, 'identity interpretation requires review')
    if (!isDerived(element)) return result
    // Only an Activity that lists this element among its outputs can have
    // produced it, so the candidates come from the reverse index rather than
    // from every Activity in the Space.
    const activities = cx.asOf !== null
      ? cx.reconstruct('Activity').map((e) => e.row as ActivityRow)
        .filter((a) => a.outputs.some((ref) => referenceText(ref) === id))
      : cx.store.activitiesWithOutput(cx.space, { kind: element.kind, seq: element.row.id }).map((e) => {
        cx.remember(e)
        return e.row as ActivityRow
      })
    cx.spend('scans', activities.length)
    let producer: { seq: number; contract: JsonMap } | null = null
    for (const activity of activities) {
      const readable = cx.load({ kind: 'Activity', seq: activity.id }, false)
      if (!readable || !cx.authority.mayRead(readable, cx.auth)?.content) continue
      if (activity.activity_class !== 'dependency_validation' && activity.created_tx !== element.row.created_tx && activity.updated_tx !== element.row.updated_tx) continue
      if (activity.status !== 'completed' || activity.state !== State.ACTIVE) continue
      const runtime = activity.origin._kip_runtime as JsonMap | undefined
      if (!runtime || (runtime.output_versions as JsonMap)?.[id] !== element.row.version) continue
      if (!activity.outputs.some((ref) => referenceText(ref) === id)) continue
      const contract = dependencyBasisOf(activity)
      if (contract !== undefined && (!producer || activity.seq > producer.seq)) producer = { seq: activity.seq, contract }
    }
    if (!producer) return issue(2, 'exact producing DependencyBasis unavailable')
    const { contract } = producer
    try { validateValue({ $ref: 'urn:kip:2.0:schema:cognitive-records#/$defs/DependencyBasis' }, contract) }
    catch { return issue(2, 'dependency contract is invalid') }
    const basis = projectionBasis(cx, policy, at)
    const old = contract.policy_basis as JsonMap
    for (const coordinate of ['schema_environment_version', 'identity_version', 'policy', 'trust_version', 'purpose', 'risk']) {
      if (canonicalJson(old[coordinate]) !== canonicalJson(basis[coordinate])) absorb(result, issue(1, 'dependency computation policy changed'))
    }
    if (!(old.context_refs as string[]).every((r) => (basis.context_refs as string[]).includes(r))) absorb(result, issue(1, 'dependency context mismatch'))
    // What the derivation admitted, this read has to admit too: otherwise a conclusion over imports
    // or hypotheses reads as one without them (§21.12).
    const options = (basis.include ?? []) as string[]
    if (!((old.include ?? []) as string[]).every((option) => options.includes(option))) absorb(result, issue(1, 'dependency admits claims this read leaves out'))
    if (typeof old.next_invalid_at === 'string') {
      try {
        const boundary = normalizeTime(old.next_invalid_at, 'next_invalid_at')
        if (at >= boundary) absorb(result, issue(1, 'dependency temporal boundary passed'))
        else result.next = [result.next, boundary].filter((v): v is string => v !== null).sort()[0] ?? null
      } catch {
        absorb(result, issue(2, 'dependency temporal boundary invalid'))
      }
    }
    const groups = Array.isArray(contract.groups) ? (contract.groups as JsonMap[]) : []
    const queries = Array.isArray(contract.queries) ? (contract.queries as JsonMap[]) : []
    const hasNonContextGroup = groups.some((g) => g.role !== 'context' && Array.isArray(g.pins) && g.pins.length > 0)
    if (!hasNonContextGroup && !queries.length) return issue(2, 'dependency contract has no verifiable premises')
    for (const group of groups) {
      const members = (group.pins as JsonMap[]).map((pin): Validity => {
        const source = tryParseElementId(String(pin.id))
        const row = source && cx.load(source, false)
        if (!row || !cx.authority.mayRead(row, cx.auth)?.content) return issue(2, 'dependency source unavailable')
        const planes = isJsonMap(pin.planes) && Object.keys(pin.planes).length ? pin.planes : null
        const changed = planes ? Object.entries(planes).some(([name, version]) => pinnedPlane(row.row.plane_versions as unknown as JsonMap, name) !== version) : row.row.version !== pin.version
        return changed ? issue(1, 'dependency source version changed') : check(row, [...path, id])
      })
      if (group.role === 'context') {
        if (members.some((m) => m.state)) result.reasons.push('context dependency changed')
      } else if (group.role === 'any_of' && members.some((m) => m.state === 0)) {
        members.filter((m) => m.state === 0).forEach((m) => absorb(result, m))
      } else members.forEach((m) => absorb(result, m))
    }
    for (const qpin of queries) {
      absorb(result, checkQueryDependency(cx, qpin, basis, policy, at))
    }
    return result
  }
  const checked = check(element, [])
  return { status: ['current', 'needs_review', 'unverifiable'][checked.state]!, action_eligible: checked.state === 0, reasons: [...new Set(checked.reasons)].sort(), basis: projectionBasis(cx, policy, at, checked.next) }
}

function rowIsAccepted(row: Json): boolean {
  if (row === 'accepted') return true
  if (isJsonMap(row) && row.status === 'accepted') return true
  if (Array.isArray(row) && row.length > 0) {
    const hasAccepted = row.some((c) => c === 'accepted' || (isJsonMap(c) && c.status === 'accepted'))
    const hasOther = row.some((c) => {
      const s = typeof c === 'string' ? c : isJsonMap(c) && typeof c.status === 'string' ? c.status : null
      return s === 'rejected' || s === 'contested' || s === 'uncertain' || s === 'insufficient'
    })
    return hasAccepted && !hasOther
  }
  return false
}

function checkQueryDependency(cx: Context, qpin: JsonMap, basis: JsonMap, policy: Policy, at: string): Validity {
  if (qpin.authorization_view !== basis.authorization_view) return issue(2, 'query dependency authorization view mismatch')
  const selector = isJsonMap(qpin.selector) ? qpin.selector : null
  const selectorRef = typeof selector?.artifact_ref === 'string' ? selector.artifact_ref : null
  const selectorDigest = typeof selector?.content_digest === 'string' ? selector.content_digest : null
  const expectedDigest = typeof qpin.result_digest === 'string' ? qpin.result_digest : null
  const expectation = typeof qpin.expectation === 'string' ? qpin.expectation : null
  if (!selectorRef || !selectorDigest || !expectedDigest || !expectation) return issue(2, 'query dependency contract incomplete')
  const artifact = cx.store.controlAt(cx.space, `artifact/${selectorRef}`, cx.snapshotSeq)
  const value = artifact && isJsonMap(artifact.value) ? artifact.value : null
  if (!value || value.state !== 'available' || value.content_digest !== selectorDigest) return issue(2, 'query dependency selector unavailable')
  if (digest(value.content!) !== selectorDigest) return issue(2, 'query dependency selector digest mismatch')
  if (!Array.isArray(value.source_refs)) return issue(2, 'query dependency selector unavailable')
  if (value.source_refs.length === 0) {
    if (!isPermitted(cx.authority.authorize('read_governance_history', spaceResource(), cx.auth).decision)) {
      return issue(2, 'query dependency selector unavailable')
    }
  } else {
    for (const ref of value.source_refs) {
      const parsed = typeof ref === 'string' ? tryParseElementId(ref) : null
      const row = parsed && cx.load(parsed, false)
      const vis = row && cx.authority.mayRead(row, cx.auth)
      if (!vis?.content || vis.constraints.fields.length) return issue(2, 'query dependency selector unavailable')
    }
  }
  const content = value.content
  let commandStr: string | null = null
  let parameters: JsonMap | undefined
  if (typeof content === 'string') {
    commandStr = content
  } else if (isJsonMap(content) && typeof content.command === 'string') {
    commandStr = content.command
    if (content.parameters !== undefined && content.parameters !== null) {
      if (!isJsonMap(content.parameters)) return issue(2, 'query dependency selector invalid')
      parameters = content.parameters
    }
  } else {
    return issue(2, 'query dependency selector invalid')
  }
  let answer
  try {
    const cmd = parseKip(commandStr)
    if (!('Kql' in cmd)) return issue(2, 'query dependency selector invalid')
    answer = evaluateSelector(cx, cmd.Kql, parameters, policy, at)
  } catch {
    return issue(2, 'query dependency evaluation failed')
  }
  if (answer.nextCursor !== null) return issue(2, 'query dependency evaluation truncated')
  const nowDigest = digest(answer.rows)
  const expectationHolds =
    expectation === 'empty'
      ? answer.rows.length === 0
      : expectation === 'accepted'
        ? answer.rows.length > 0 && answer.rows.every(rowIsAccepted)
        : expectation === 'snapshot' || expectation === 'complete'
  if (nowDigest !== expectedDigest || !expectationHolds) return issue(1, 'selection dependency changed')
  return { state: 0, reasons: [], next: null }
}
