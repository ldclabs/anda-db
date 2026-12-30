import { parseElementId } from '../id.js'
import { repairRef } from '../recording.js'
import { trustWeight } from '../trust.js'
import { errors, KipError } from '../errors.js'
import { dependencyValidity } from './dependency.js'
import { sha256Text } from '../digest.js'
import { canonicalJson } from '../json.js'
/**
 * # The Epistemic Projection
 *
 * Belief is **projected from the Assertions on record**, never stored. That is
 * the whole reason KIP 2.0 separates a Proposition from an Assertion about it:
 * the tuple is truth-neutral, and what this Brain currently holds is a function
 * of the claims, the policy and the moment you ask.
 *
 * Three rules do most of the work, and each of them is a way of not lying:
 *
 * **Silence is insufficient, never rejection.** Nobody having said anything is
 * the open-world state (§21.5). Reporting it as `rejected` would turn an absence
 * of records into a claim about the world.
 *
 * **Repetition is not corroboration.** One actor asserting the same thing five
 * times is one source. Claims are grouped by actor *and* by the Evidence they
 * cite, each group contributes its strongest claim once, and independent groups
 * accumulate with diminishing returns.
 *
 * **Shared Evidence merges groups.** Two people relaying the same observation
 * are one observation, and a third claim citing both collapses two apparently
 * independent groups into one — which is exactly the shape manufactured
 * corroboration takes.
 *
 * ## What is deliberately not here
 *
 * Trust evaluation and evidence-quality assessment. Every eligible group counts
 * equally, and **every projection says so in its warnings**. Do not remove that
 * warning without implementing the stages: a score that silently assumes all
 * sources are equally trustworthy, without saying so, is worse than one that
 * refuses — the caller cannot tell the difference from a calibrated answer.
 */

import { formatElementId, tryParseElementId, type ElementId } from '../id.js'
import { isJsonMap, jsonEquals, type Json, type JsonMap } from '../json.js'
import { boundariesAfter, place, succeed, timed, type Placement, type Timed } from './world.js'
import {
  conceptTypeDef,
  formatSymbolRef,
  lineageText,
  parseSymbolRef,
  predicateDef,
  predicateRules,
  type PredicateRules,
} from '../schema/index.js'
import { endpointFromJson, endpointKey, endpointToJson, referencedElement } from '../term.js'
import {
  State,
  type AssertionRow,
  type PropositionRow,
} from '../store/index.js'
import type { Context } from '../kql/context.js'
import { admits, modeExclusion, type Policy } from './policy.js'

/** One Assertion, reduced to what the projection scores. */
interface Candidate {
  id: string
  /** The actor's equality key, or a per-Assertion sentinel when it has none. */
  actor: string
  evidence: string[]
  stance: string
  confidence: number
  /** The actor as a reader can follow it, for the ledger. */
  actorRef: Json
  /** Whether this claim supports a *rival* value of a functional slot. */
  opposesTarget: boolean
}

/**
 * One corroboration group: the independent root §23.3 counts once.
 *
 * Reported rather than merely counted, because §27.2 asks a side for its
 * `root_groups` and §27.4 lists corroboration groups among what an Epistemic
 * Ledger contains. A count says two sources agreed; the groups say *which*
 * two, which is what lets a reader check they were really independent.
 */
interface Group {
  /** The semantic actors behind this root, as references. */
  actors: Json[]
  /** The Evidence records it rests on. */
  evidence: string[]
  assertion_ids: string[]
  contribution: number
}

/** The Assertions on each side, and the ones left out. */
interface Ledger {
  supporting: string[]
  opposing: string[]
  uncertain: string[]
  /** Eligible, but indeterminate at the instant (§25.5). */
  indeterminate: string[]
  excluded: { assertion_id: string; reason: string }[]
  supportGroups: Group[]
  oppositionGroups: Group[]
  warnings: string[]
  /** §27.2 uncertainty reasons: `temporal_indeterminate`, `outranked`. */
  reasons: string[]
}

/** A projected belief, as a query binds and projects it. */
export interface Belief {
  basis: JsonMap
  candidateStatus: string
  conflictRefs: string[]
  conflictReasons: string[]
  /**
   * The Proposition projected, when one durably exists.
   *
   * `null` is a real answer rather than a missing field: a fully grounded
   * `BELIEF` over a tuple no Proposition has been created for answers
   * `insufficient` with no id (§46.4), and a read must not create the
   * Proposition just to have something to point at.
   */
  proposition: ElementId | null
  status: string
  support: number
  opposition: number
  ledger: Ledger
  /** The precedence rule that decided this candidate, when one did (§21.13). */
  precedence: JsonMap | null
  /** `leading` recomputed over a slot's final conflict set (§21.11). */
  slotLeading: 'support' | 'opposition' | 'none' | null
  /** The summary over the slot this candidate competes in (§47.3). */
  slotStatus: string
  /** Inferred support without a verified dependency basis. */
  unverified: boolean
  policy: Policy
  validAt: string
  /** The cognitive coordinate it read, when the read was bound to one. */
  asOf: number | null
}

/**
 * The warnings every projection carries while stages 9 and 10 are missing.
 *
 * They are not decoration. A caller that reads `accepted` without them would
 * believe the engine weighed who said it and how good the evidence was.
 */
const MISSING_STAGE_WARNINGS = [
  'protected actor trust weights are applied; evidence quality is not automatically graded',
  'no evidence-quality evaluation is applied: a cited Evidence record is counted ' +
    'for its independence, never for how good it is',
]

/** The Propositions projected together, and how their values relate. */
interface Frame {
  /**
   * Every candidate value, the target included: the whole slot when the
   * predicate constrains one (§20.15).
   */
  members: ElementId[]
  /** Each member's `functional_by` partition. */
  partitions: Map<string, Partition>
  /**
   * Each member's canonical object. Candidates holding one value never conflict
   * with, nor outrank, one another (§21.13): the same option recorded under two
   * identities since merged is one value.
   */
  values: Map<string, string>
  /** Functional or `functional_by` without `complete`: a conflict set (§21.11). */
  conflict: boolean
  /** Slot lines take part in temporal succession (§25.4). */
  slotLines: boolean
  /** For each member, the rivals whose support opposes it (§25). */
  opposing: Map<string, ElementId[]>
  /** The slot subject's equality key, for first-person testimony (§21.13). */
  subjectKeys: string[]
  /** Which constraint a standing conflict names. */
  reason: string
  rules: PredicateRules
}

/**
 * A `functional_by` partition (§20.15): the object's Concept Type lineage and,
 * under `"object_kind"`, the immutable `kind` it carries.
 */
interface Partition {
  lineage: string
  kind: string | null
}

const partitionKey = (partition: Partition | undefined): string =>
  partition === undefined ? '' : partition.kind === null ? partition.lineage : `${partition.lineage}\u001f${partition.kind}`

const partitionOf = (frame: Frame, member: ElementId): string =>
  partitionKey(frame.partitions.get(formatElementId(member)))

/**
 * The partition an object falls in under `functional_by` (§20.15).
 *
 * Read from the canonical Concept, so an option recorded under two identities
 * since merged stays one value of one partition. Only a `kind` the Concept Type
 * declares `mutable: false` partitions: an edit to an ordinary attribute must
 * not decide which claims compete.
 */
function objectPartition(cx: Context, by: PredicateRules['functional_by'], value: Json): Partition {
  const none: Partition = { lineage: '', kind: null }
  if (by === null) return none
  const object = endpointFromJson(cx.canonicalEndpoint(value))
  if (object.kind !== 'local') return none
  const concept = cx.load(object.id)
  if (concept === null || concept.kind !== 'Concept') return none
  const row = concept.row
  const kind = isJsonMap(row.attributes) ? row.attributes.kind : undefined
  return {
    lineage: cx.env.lineage('ConceptType', row.schema_ref),
    kind: by === 'object_kind' && typeof kind === 'string' && kind !== '' && kindIsImmutable(cx, row.schema_ref) ? kind : null,
  }
}

function kindIsImmutable(cx: Context, schemaRef: string): boolean {
  try {
    const symbol = parseSymbolRef(schemaRef)
    const definition = cx.env.definitionPackage(symbol)
    if (definition === undefined) return false
    return conceptTypeDef(definition, symbol.name)?.attributes?.fields?.kind?.mutable === false
  } catch {
    // A type this environment cannot resolve declares nothing.
    return false
  }
}

/** The third `BELIEF SLOT` argument, resolved (§47.1). */
export interface PartitionSelector {
  /** The argument as written, echoed in the answer. */
  text: string
  /** The Concept Type lineage it names, when it names one. */
  lineage: string | null
  /** Whether it also selects by `kind` (`"object_kind"`). */
  byKind: boolean
}

/** Resolves a partition argument against the Predicate's `functional_by`. */
export function partitionSelector(cx: Context, predicate: string, text: string): PartitionSelector {
  const symbol = cx.env.resolveSymbol('PredicateType', predicate, 'read')
  const definition = cx.env.definitionPackage(symbol)
  const by = predicateRules(definition === undefined ? undefined : predicateDef(definition, symbol.name)).functional_by
  if (by === null) {
    throw errors.constraintViolation(
      `${formatSymbolRef(symbol)} declares no functional_by, so its slot has no partition to ` +
        'select; write BELIEF SLOT (subject, predicate) (§47.1)',
    )
  }
  const byKind = by === 'object_kind'
  let lineage: string | null = null
  try {
    lineage = cx.env.lineage('ConceptType', formatSymbolRef(cx.env.resolveSymbol('ConceptType', text, 'read')))
  } catch (error) {
    // A string that names no Concept Type is simply a kind.
    if (!byKind || KipError.from(error).name === 'SchemaSymbolAmbiguous') throw error
  }
  return { text, lineage, byKind }
}

const selects = (selector: PartitionSelector, partition: Partition): boolean =>
  (selector.lineage !== null && selector.lineage === partition.lineage) ||
  (selector.byKind && partition.kind === selector.text)

/**
 * The four-word summary of a slot over the final statuses it covers (§47.1),
 * first match first. A slot is not a claim, so it is never `rejected`: material
 * that only rules values out leaves it `uncertain` (§47.3).
 */
function summarize(statuses: readonly string[]): string {
  if (statuses.includes('contested')) return 'contested'
  if (statuses.includes('accepted')) return 'accepted'
  return statuses.some((status) => status !== 'insufficient') ? 'uncertain' : 'insufficient'
}

/** The Propositions projected together with `target` (§20.15). */
function frameOf(cx: Context, target: ElementId): Frame {
  const rules = predicateRulesOf(cx, target)
  const frame: Frame = {
    members: [target], partitions: new Map(), values: new Map(), conflict: false, slotLines: false,
    opposing: new Map(), subjectKeys: [], reason: 'functional_value', rules,
  }
  const element = cx.load(target)
  // §20.15, §25.2: values that never conflict on time form no slot.
  if (element === null || element.kind !== 'Proposition' || rules.temporal_conflict === 'none') return frame
  const slot = rules.functional || rules.functional_by !== null
  if (!slot && !rules.boolean_completeness) return frame
  const row = element.row
  frame.members = slotPropositions(cx, [row.subject_key], cx.env.lineage('PredicateType', row.predicate_ref))
  if (!frame.members.some((id) => id.seq === target.seq)) frame.members.push(target)
  frame.subjectKeys = [row.subject_key]
  frame.slotLines = slot
  // `complete` makes a functional slot's values exclusive: accepting one
  // rejects the others. Without it, competing values are a conflict set and
  // never opposition (§21.11, §25).
  frame.conflict = slot && !rules.complete
  frame.reason = slot ? 'functional_value' : 'exclusive_value'
  const objects = new Map<string, Json>()
  for (const member of frame.members) {
    const value = cx.load(member)
    if (value === null || value.kind !== 'Proposition') continue
    if (rules.functional_by !== null) {
      frame.partitions.set(formatElementId(member), objectPartition(cx, rules.functional_by, value.row.object as Json))
    }
    frame.values.set(
      formatElementId(member),
      endpointKey(endpointFromJson(cx.canonicalEndpoint(value.row.object as Json))),
    )
    objects.set(formatElementId(member), value.row.object as Json)
  }
  for (const [member, object] of objects) {
    // §12.7, §20.15: under `boolean_completeness`, object `false` is the
    // negation of object `true`, so each opposes the other.
    const flag = booleanObject(object)
    const rivals: ElementId[] = []
    for (const [other, value] of objects) {
      if (other === member) continue
      const otherId = parseElementId(other)
      const exclusive =
        (slot &&
          rules.complete &&
          partitionOf(frame, otherId) === partitionOf(frame, parseElementId(member)) &&
          (frame.values.get(other) ?? other) !== (frame.values.get(member) ?? member)) ||
        (rules.boolean_completeness && flag !== null && booleanObject(value) === !flag)
      if (exclusive) rivals.push(otherId)
    }
    if (rivals.length > 0) frame.opposing.set(member, rivals)
  }
  return frame
}

function booleanObject(object: Json): boolean | null {
  const value = isJsonMap(object) ? object.value : object
  return typeof value === 'boolean' ? value : null
}

/** One eligible Assertion with its world-time placement. */
interface Row {
  timed: Timed
  candidate: Candidate
  source: AssertionRow
  contexts: string[]
  placement: Placement
}

/** One eligible, inside support of a candidate, as §21.13's rules read it. */
interface Support {
  contexts: string[]
  firstPerson: boolean
  bySubject: boolean
  observed: boolean
  startKey: string
}

/** How the precedence rules left one conflict set. */
interface Resolution {
  /**
   * The rule that left one value standing, when one did; the frontier is then
   * the candidates holding it.
   */
  decidedBy: string | null
  /** The rival candidates eliminated at `decidedBy` (§21.13). */
  prevailedOver: number[]
  /** The candidates no rule eliminated. */
  frontier: number[]
  /** Each eliminated candidate, with the rule and what prevailed over it. */
  eliminated: Map<number, { rule: string; by: number[] }>
}

/**
 * `kip:memory-default` precedence (§21.13): materially supported candidates
 * sharing a canonical object value pool their eligible support as one value
 * group; each rule in turn eliminates every surviving value group strictly
 * prevailed over by another surviving value group, and only the undominated
 * value frontier meets the next rule. Once the frontier holds one value it
 * prevails, recording only the rivals eliminated at that deciding rule in
 * `prevailed_over`; two or more values surviving the last rule stay in
 * conflict.
 */
function precedence(
  set: number[],
  valueOf: (i: number) => string,
  supportOf: (i: number) => Support[],
): Resolution {
  const supports = new Map(set.map((i) => [i, supportOf(i)]))
  interface ValueGroup {
    key: string
    members: number[]
    supports: Support[]
  }
  const groupMap = new Map<string, ValueGroup>()
  for (const i of set) {
    const key = valueOf(i)
    let group = groupMap.get(key)
    if (group === undefined) {
      group = { key, members: [], supports: [] }
      groupMap.set(key, group)
    }
    group.members.push(i)
    group.supports.push(...supports.get(i)!)
  }
  const strictSuperset = (a: string[], b: string[]): boolean =>
    a.length > b.length && b.every((value) => a.includes(value))
  const newest = (rows: readonly Support[]): string =>
    rows.map((s) => s.startKey).reduce((a, b) => (a > b ? a : b), '')
  const rules: [string, (a: readonly Support[], b: readonly Support[]) => boolean][] = [
    ['context_specificity', (a, b) =>
      a.some((x) => b.every((y) => strictSuperset(x.contexts, y.contexts)))],
    ['first_person_testimony', (a, b) =>
      a.some((x) => x.firstPerson) && !b.some((y) => y.bySubject || y.observed)],
    // Recency compares start keys — when values were claimed to hold, never
    // when they were recorded (§13.2).
    ['recency', (a, b) => newest(a) > newest(b)],
  ]
  const eliminated: Resolution['eliminated'] = new Map()
  let frontierGroups = [...groupMap.values()]
  for (const [rule, prevails] of rules) {
    const standing = frontierGroups
    frontierGroups = []
    const eliminatedHere: number[] = []
    for (const target of standing) {
      const dominatorGroups = standing.filter(
        (other) => other !== target && prevails(other.supports, target.supports),
      )
      if (dominatorGroups.length === 0) {
        frontierGroups.push(target)
      } else {
        const by = dominatorGroups.flatMap((other) => {
          const direct = other.members.filter((m) => prevails(supports.get(m)!, target.supports))
          return direct.length > 0 ? direct : other.members
        })
        for (const member of target.members) eliminated.set(member, { rule, by })
        eliminatedHere.push(...target.members)
      }
    }
    if (frontierGroups.length === 1) {
      return {
        decidedBy: rule,
        prevailedOver: eliminatedHere,
        frontier: frontierGroups[0]!.members,
        eliminated,
      }
    }
  }
  return {
    decidedBy: null,
    prevailedOver: [],
    frontier: frontierGroups.flatMap((g) => g.members),
    eliminated,
  }
}

/** Projects the belief about one Proposition, together with its slot. */
export function project(
  cx: Context,
  proposition: ElementId,
  policy: Policy,
  validAt: string = cx.validAt,
): Belief {
  checkProjectionHistory(cx, policy)
  const frame = frameOf(cx, proposition)
  const beliefs = projectFrame(cx, frame, policy, validAt)
  return beliefs.find((b) => b.proposition?.seq === proposition.seq) ?? beliefs[0]!
}

/**
 * Projects every candidate of one slot at one basis (§21.11): a single
 * `BELIEF` and a `BELIEF SLOT` at one basis agree.
 *
 * A selector narrows the answer to the `functional_by` partitions it names
 * (§47.1). The slot is decided whole and narrowed afterwards, which is what
 * keeps the two answers in agreement.
 */
export function projectSlot(
  cx: Context,
  members: ElementId[],
  policy: Policy,
  validAt: string = cx.validAt,
  selector: PartitionSelector | null = null,
): Belief[] {
  checkProjectionHistory(cx, policy)
  if (members.length === 0) return []
  const frame = frameOf(cx, members[0]!)
  // An unconstrained slot projects every value on its own.
  if (frame.members.length < members.length) frame.members = members
  const beliefs = projectFrame(cx, frame, policy, validAt)
  if (selector === null) return beliefs
  return beliefs.filter((belief) => {
    const element = belief.proposition === null ? null : cx.load(belief.proposition)
    if (element === null || element.kind !== 'Proposition') return false
    return selects(selector, objectPartition(cx, frame.rules.functional_by, element.row.object as Json))
  })
}

/**
 * Eligibility, then world time over the eligible set — succession narrows
 * intervals, and each Assertion is inside, outside or indeterminate at the
 * instant (§25.4, §25.5) — then candidate status from what is inside, then the
 * slot stage: a conflict set stands `contested` unless the policy's precedence
 * rules resolve it (§21.11, §21.13).
 */
function projectFrame(cx: Context, frame: Frame, policy: Policy, validAt: string): Belief[] {
  const rows: Row[] = []
  const excluded = new Map<string, { assertion_id: string; reason: string }[]>()
  for (const member of frame.members) {
    const key = formatElementId(member)
    for (const row of assertionsAbout(cx, member)) {
      const admitted = admit(cx, row, policy)
      if (typeof admitted === 'string') {
        const list = excluded.get(key) ?? []
        list.push({ assertion_id: formatElementId({ kind: 'Assertion', seq: row.id }), reason: admitted })
        excluded.set(key, list)
        continue
      }
      // Lines and precedence compare the actor and the context set as they
      // are now, merge-resolved: a context merged after the claim was written
      // is still the same scope (§25.4).
      const contexts = [...new Set(row.context_refs.map((ref) =>
        endpointKey(endpointFromJson(cx.canonicalEndpoint(ref as Json)))))].sort()
      const line = timed(row, key, partitionOf(frame, member))
      line.value = frame.values.get(key) ?? key
      line.context = contexts.join('\u001f')
      const actor = referencedElement(row.asserted_by as Json)
      if (actor !== null && actor.kind === 'Concept') {
        line.actor = endpointKey({ kind: 'local', id: cx.canonicalOf(actor) })
      }
      rows.push({
        timed: line,
        candidate: admitted,
        source: row,
        contexts,
        placement: 'outside',
      })
    }
  }
  const timedRows = rows.map((r) => r.timed)
  succeed(timedRows, frame.slotLines)
  let nextInvalid: string | null = null
  for (const row of rows) {
    row.placement = place(row.timed, validAt)
    for (const t of boundariesAfter(row.timed, validAt)) if (nextInvalid === null || t < nextInvalid) nextInvalid = t
  }
  const weigh = (candidate: Candidate): Candidate =>
    policy.structural === true ? { ...candidate, confidence: 1 } : candidate

  const beliefs: Belief[] = []
  for (const member of frame.members) {
    const key = formatElementId(member)
    const ledger: Ledger = {
      supporting: [], opposing: [], uncertain: [], indeterminate: [],
      excluded: excluded.get(key) ?? [], supportGroups: [], oppositionGroups: [],
      warnings: [...MISSING_STAGE_WARNINGS], reasons: [],
    }
    let next = nextInvalid
    let unverified = false
    const candidates: Candidate[] = []
    for (const row of rows.filter((r) => r.timed.proposition === key)) {
      const id = row.candidate.id
      if (row.placement === 'outside') { ledger.excluded.push({ assertion_id: id, reason: 'outside_valid_time' }); continue }
      // Material, but it cannot decide a status (§25.5).
      if (row.placement === 'indeterminate') { ledger.indeterminate.push(id); continue }
      if (row.source.mode === 'inferred' || cx.underIdentityReview(`A-${row.source.id}`)) {
        const checked = dependencyValidity(cx, { kind: 'Assertion', row: row.source }, policy, validAt)
        if (checked.action_eligible !== true && row.candidate.stance === 'support') unverified = true
        const t = (checked.basis as JsonMap).next_invalid_at
        if (typeof t === 'string' && (next === null || t < next)) next = t
      }
      // An `uncertain` stance engages the question without taking a side: it
      // keeps the belief out of `insufficient` without pushing it either way.
      if (row.candidate.stance === 'uncertain') { ledger.uncertain.push(id); continue }
      ;(row.candidate.stance === 'reject' ? ledger.opposing : ledger.supporting).push(id)
      candidates.push(weigh(row.candidate))
    }
    const [localSupport, localGroups] = aggregate(candidates, false)
    const [localOpposition, localOpposingGroups] = aggregate(candidates, true)
    let candidateStatus = classify(localSupport, localOpposition, ledger, policy)
    // A candidate whose only material at the instant is indeterminate is
    // `uncertain`, and says why (§25.5); beside material that is inside it
    // decides nothing and is only listed.
    if (candidateStatus === 'insufficient' && ledger.indeterminate.length > 0) {
      candidateStatus = 'uncertain'
      ledger.reasons.push('temporal_indeterminate')
    }
    ledger.supportGroups = localGroups
    ledger.oppositionGroups = localOpposingGroups

    // Exclusive values (§25, `complete`, boolean negation): a rival's support
    // opposes this value.
    const conflictRefs: string[] = []
    if (policy.expand_conflicts) {
      for (const rival of frame.opposing.get(key) ?? []) {
        const rivalKey = formatElementId(rival)
        const rivalCandidates = rows
          .filter((r) => r.timed.proposition === rivalKey && r.placement === 'inside' && r.candidate.stance === 'support')
          .map((r) => weigh(r.candidate))
        const [rivalSupport] = aggregate(rivalCandidates, false)
        if (localSupport >= policy.material && rivalSupport >= policy.material) conflictRefs.push(rivalKey)
        for (const candidate of rivalCandidates) {
          ledger.opposing.push(candidate.id)
          candidates.push({ ...candidate, opposesTarget: true })
        }
      }
    }
    const [support, supportGroups] = aggregate(candidates, false)
    const [opposition, oppositionGroups] = aggregate(candidates, true)
    ledger.supportGroups = supportGroups
    ledger.oppositionGroups = oppositionGroups
    if (!frame.rules.open_world) {
      ledger.warnings.push(
        'the Predicate is declared closed-world (§24.2): an absence of ' +
          'Propositions may be read as closed-world, but this projection still ' +
          'reports insufficient rather than inferring rejection from silence',
      )
    }
    const engaged = ledger.supporting.length + ledger.opposing.length + ledger.uncertain.length > 0
    let status = conflictRefs.length ? 'contested' : engaged ? classify(support, opposition, ledger, policy) : candidateStatus
    if (unverified && status === 'accepted') {
      status = 'uncertain'
      ledger.warnings.push('inferred support has no verified recursive dependency basis')
    }
    beliefs.push({
      proposition: member,
      status,
      basis: projectionBasis(cx, policy, validAt, next),
      candidateStatus,
      conflictRefs,
      conflictReasons: conflictRefs.length ? ['exclusive_value'] : [],
      precedence: null,
      slotLeading: null,
      slotStatus: 'insufficient',
      unverified,
      support,
      opposition,
      ledger,
      policy,
      validAt,
      asOf: cx.asOf ?? null,
    })
  }

  // The slot stage (§21.11): materially supported values of one functional
  // slot — per partition under `functional_by` — conflict.
  if (frame.conflict) {
    const partitions = [...new Set(frame.members.map((m) => partitionOf(frame, m)))].sort()
    for (const partition of partitions) {
      const supported = beliefs
        .map((b, i) => [b, i] as const)
        .filter(([b, i]) => partitionOf(frame, frame.members[i]!) === partition &&
          b.support >= policy.material && !b.unverified)
        .map(([, i]) => i)
      const valueOf = (i: number): string => {
        const key = formatElementId(frame.members[i]!)
        return frame.values.get(key) ?? key
      }
      if (new Set(supported.map(valueOf)).size < 2) continue
      const supportRows = (i: number): Support[] => {
        const key = formatElementId(frame.members[i]!)
        return rows
          .filter((r) => r.timed.proposition === key && r.placement === 'inside' && r.candidate.stance === 'support')
          .map((r) => ({
            contexts: r.contexts,
            firstPerson: frame.subjectKeys.includes(r.timed.actor) && (r.source.mode === 'stated' || r.source.mode === 'observed'),
            bySubject: frame.subjectKeys.includes(r.timed.actor),
            observed: r.source.mode === 'observed',
            startKey: r.timed.startKey,
          }))
      }
      const resolution: Resolution = policy.precedence === true
        ? precedence(supported, valueOf, supportRows)
        : { decidedBy: null, prevailedOver: [], frontier: supported, eliminated: new Map() }
      const idOf = (i: number): string => formatElementId(frame.members[i]!)
      // Leading compares eligible independent roots (§27.2), never the numeric
      // support a structural policy does not have.
      const roots = beliefs.map((b) => b.ledger.supportGroups.length)
      for (const i of supported) {
        const belief = beliefs[i]!
        const lost = resolution.eliminated.get(i)
        if (lost !== undefined) {
          // Never `rejected`: no opposition was asserted.
          belief.status = 'uncertain'
          belief.ledger.reasons.push('outranked')
          belief.precedence = { rule: lost.rule, outranked_by: lost.by.length === 1 ? idOf(lost.by[0]!) : lost.by.map(idOf) }
        } else if (resolution.decidedBy !== null) {
          // One value is left, so no conflict is: every candidate holding it
          // keeps its own status.
          belief.precedence = {
            rule: resolution.decidedBy,
            prevailed_over: resolution.prevailedOver.map(idOf),
          }
        } else {
          // Leading over the final conflict set: a tie between the values is
          // `none` (§21.11).
          const rivals = resolution.frontier.filter((j) => valueOf(j) !== valueOf(i))
          const best = Math.max(0, ...rivals.map((j) => roots[j]!))
          const mine = roots[i]!
          belief.slotLeading = mine > best ? 'support' : mine < best ? 'opposition' : 'none'
          belief.status = 'contested'
          belief.conflictRefs = rivals.map(idOf)
          belief.conflictReasons = [frame.reason]
        }
      }
    }
  }
  // Each candidate names the slot it competes in: its partition under
  // `functional_by`, and itself where the predicate keeps no slot (§47.3).
  if (!frame.slotLines) {
    for (const belief of beliefs) belief.slotStatus = summarize([belief.status])
    return beliefs
  }
  // A rival's dependency can expire before this candidate's own.
  const slots = new Map<string, { status: string; next: string | null }>()
  beliefs.forEach((belief, i) => {
    const key = partitionOf(frame, frame.members[i]!)
    const slot = slots.get(key) ?? { status: 'insufficient', next: null }
    slot.status = summarize([slot.status, belief.status])
    const at = belief.basis.next_invalid_at
    if (typeof at === 'string' && (slot.next === null || at < slot.next)) slot.next = at
    slots.set(key, slot)
  })
  beliefs.forEach((belief, i) => {
    const slot = slots.get(partitionOf(frame, frame.members[i]!))!
    belief.slotStatus = slot.status
    belief.basis.next_invalid_at = slot.next
  })
  return beliefs
}

/**
 * The answer for a fully grounded `BELIEF` whose Proposition does not exist
 * (§46.4).
 *
 * Nobody has asserted a tuple nobody has created, so the honest answer is
 * `insufficient` with a null id — not an empty result set. Returning no row
 * would make the Agent infer "unknown" from "the pattern did not match", which
 * is the inference §24 exists to prevent, and it is indistinguishable from a
 * query that was simply written wrong.
 *
 * A read must not create the Proposition to have something to point at. The
 * value competes in its slot all the same, so `slot_status` answers for the
 * candidates that do exist there (§47.3).
 */
export function ungroundedBelief(
  cx: Context,
  members: ElementId[],
  object: Json,
  policy: Policy,
  validAt: string,
): Belief {
  checkProjectionHistory(cx, policy)
  const rules = members.length === 0 ? null : predicateRulesOf(cx, members[0]!)
  const keepsSlot = rules !== null && rules.temporal_conflict !== 'none' &&
    (rules.functional || rules.functional_by !== null)
  let slotStatus = 'insufficient'
  let next: string | null = null
  if (keepsSlot) {
    const mine = partitionKey(objectPartition(cx, rules.functional_by, object))
    for (const belief of projectSlot(cx, members, policy, validAt)) {
      const element = belief.proposition === null ? null : cx.load(belief.proposition)
      if (element?.kind !== 'Proposition') continue
      if (partitionKey(objectPartition(cx, rules.functional_by, element.row.object)) !== mine) continue
      slotStatus = belief.slotStatus
      const at = belief.basis.next_invalid_at
      if (typeof at === 'string') next = at
      break
    }
  }
  return {
    proposition: null,
    basis: projectionBasis(cx, policy, validAt, next),
    candidateStatus: 'insufficient', conflictRefs: [], conflictReasons: [],
    status: 'insufficient',
    support: 0,
    opposition: 0,
    ledger: {
      supporting: [],
      opposing: [],
      uncertain: [],
      indeterminate: [],
      excluded: [],
      supportGroups: [],
      oppositionGroups: [],
      warnings: [
        'no Proposition exists for this tuple in this Space, so nothing has ' +
          'been asserted about it; that is an open-world absence, not a denial',
      ],
      reasons: [],
    },
    precedence: null,
    slotLeading: null,
    slotStatus,
    unverified: false,
    policy,
    validAt,
    asOf: cx.asOf ?? null,
  }
}

/**
 * Lifecycle, visibility, context, Evidence and mode eligibility: the
 * Candidate, or the reason it was left out. World time is decided over the
 * eligible set afterwards, because succession needs every eligible Assertion
 * of the slot (§25.4).
 */
function admit(cx: Context, row: AssertionRow, policy: Policy): Candidate | string {
  const id = formatElementId({ kind: 'Assertion', seq: row.id })
  // A retracted claim was withdrawn and a superseded one was revised: both are
  // history, and history is not what this Brain currently holds (§59).
  // `expired` is computed from world time and never stored (§14.3); a row an
  // earlier draft stored it on is read as active.
  if (row.status !== 'active' && row.status !== 'expired') return `lifecycle_${row.status}`
  if (row.state !== State.ACTIVE) return `record_${row.state}`
  // §57.8: an extraction a recording repair invalidated is not a claim anyone
  // made; it keeps its payload and history, and stays out.
  if (repairRef(row.governance) !== null) return 'recording_invalidated'
  for (const reference of row.context_refs) {
    const canonical = cx.canonicalEndpoint(reference as Json) as JsonMap
    if (!policy.context_refs.includes(String(canonical.id))) return 'context_mismatch'
  }
  for (const reference of row.evidence_refs) {
    const eid = tryParseElementId(reference.id)
    const root = eid === null ? null : cx.load(eid)
    if (!root || root.kind !== 'Evidence') return 'evidence_unavailable'
    if (root.row.status === 'corrected') return 'corrected_evidence'
  }
  if (!admits(policy, row.mode)) return modeExclusion(row.mode)

  const actor =
    typeof row.asserted_by === 'string'
      ? row.asserted_by
      : (((row.asserted_by as JsonMap)?.id as string) ?? '')
  let trust = policy.trust_weights[actor] ?? policy.default_trust_weight
  if (policy.contextual_trust_rules?.length) {
    const proposition = cx.load(parseElementId(row.proposition_id))
    if (!proposition || proposition.kind !== 'Proposition') return 'proposition_unavailable'
    trust = trustWeight(
      policy.contextual_trust_rules,
      trust,
      actor,
      proposition.row.predicate_ref,
      policy.context_refs,
    )
  }
  return {
    id,
    // An Assertion with no recorded actor cannot be grouped with anything, so
    // it is its own group rather than joining a nameless one with every other
    // unattributed claim.
    actor: row.asserted_by_key === '' ? `anonymous:${id}` : row.asserted_by_key,
    // The equality key is internal — it carries separators no reader should
    // have to parse — so the reference travels alongside it for the ledger.
    actorRef: (row.asserted_by ?? null) as Json,
    evidence: row.evidence_refs.map((ref) => ref.id),
    stance: row.stance,
    confidence:
      (row.confidence < 0 ? policy.unstated_confidence : row.confidence) *
      trust,
    opposesTarget: false,
  }
}

/**
 * Groups one side by independence and scores it.
 *
 * Union-find over actor and Evidence keys: a claim joins every group it shares
 * a key with, and joining two of them merges them, because a claim bridging two
 * apparently independent groups proves they were not.
 */
function aggregate(
  candidates: readonly Candidate[],
  opposing: boolean,
): [number, Group[]] {
  const side = candidates.filter((candidate) =>
    opposing
      ? candidate.opposesTarget || candidate.stance === 'reject'
      : !candidate.opposesTarget && candidate.stance === 'support',
  )
  if (side.length === 0) return [0, []]

  interface Bucket {
    keys: Set<string>
    actors: Json[]
    evidence: Set<string>
    assertions: Set<string>
    confidence: number
  }
  const absorb = (into: Bucket, other: Bucket): void => {
    for (const key of other.keys) into.keys.add(key)
    for (const id of other.evidence) into.evidence.add(id)
    for (const id of other.assertions) into.assertions.add(id)
    for (const actor of other.actors) {
      if (!into.actors.some((held) => jsonEquals(held, actor))) into.actors.push(actor)
    }
    into.confidence = Math.max(into.confidence, other.confidence)
  }
  const groups: Bucket[] = []
  for (const candidate of side) {
    const keys = new Set<string>([`actor:${candidate.actor}`])
    for (const id of candidate.evidence) keys.add(`evidence:${id}`)
    const arriving: Bucket = {
      keys,
      actors: [candidate.actorRef],
      evidence: new Set(candidate.evidence),
      assertions: new Set([candidate.id]),
      confidence: candidate.confidence,
    }

    const overlapping = groups.filter((group) =>
      [...keys].some((key) => group.keys.has(key)),
    )
    if (overlapping.length === 0) {
      groups.push(arriving)
      continue
    }
    const merged = overlapping[0] as Bucket
    absorb(merged, arriving)
    for (const other of overlapping.slice(1)) {
      absorb(merged, other)
      groups.splice(groups.indexOf(other), 1)
    }
  }

  // Independent groups accumulate with diminishing returns: two moderate
  // independent sources say more than either alone. Nothing here is a
  // calibrated probability, which is why the score is declared as normalized
  // strength rather than reported as one.
  const score =
    1 -
    groups.reduce(
      (acc, group) => acc * (1 - Math.min(Math.max(group.confidence, 0), 1)),
      1,
    )
  return [
    score,
    groups.map((group) => ({
      actors: group.actors,
      evidence: [...group.evidence].sort(),
      assertion_ids: [...group.assertions].sort(),
      contribution: group.confidence,
    })),
  ]
}

/** Belief-state classification (§68–§73). */
function classify(
  support: number,
  opposition: number,
  ledger: Ledger,
  policy: Policy,
): string {
  const engaged =
    ledger.supporting.length > 0 ||
    ledger.opposing.length > 0 ||
    ledger.uncertain.length > 0
  // The open-world state. Nobody has spoken, which is not a denial.
  if (!engaged) return 'insufficient'
  if (support >= policy.accept && opposition < policy.material) return 'accepted'
  // Rejection needs positive opposition, and is never inferred from an absence
  // of support (§21.5).
  if (opposition >= policy.accept && support < policy.material) return 'rejected'
  if (support >= policy.material && opposition >= policy.material) {
    return 'contested'
  }
  return 'uncertain'
}

/**
 * The side the policy would favor if forced to choose (§27.2, §21.6).
 *
 * `support` under `accepted`, `opposition` under `rejected`, and under
 * `contested` the side with more eligible independent roots — the
 * corroboration groups §23 counts once each — with an exact tie, `uncertain`
 * and `insufficient` reporting `none`. Disclosure for a consumer that must act
 * anyway; it never changes `status`.
 */
export function leadingSide(belief: Belief): 'support' | 'opposition' | 'none' {
  if (belief.slotLeading !== null) return belief.slotLeading
  switch (belief.status) {
    case 'accepted':
      return 'support'
    case 'rejected':
      return 'opposition'
    case 'contested': {
      const support = belief.ledger.supportGroups.length
      const opposition = belief.ledger.oppositionGroups.length
      if (support === opposition) return 'none'
      return support > opposition ? 'support' : 'opposition'
    }
    default:
      return 'none'
  }
}

/** The projection output a query binds and projects (§27.2). */
export function beliefToJson(belief: Belief): JsonMap {
  return {
    proposition_id:
      belief.proposition === null ? null : formatElementId(belief.proposition),
    status: belief.status,
    basis: belief.basis,
    candidate_status: belief.candidateStatus,
    slot_status: belief.slotStatus,
    conflict_refs: belief.conflictRefs,
    conflict_reasons: belief.conflictReasons,
    leading: leadingSide(belief),
    // The Assertion ids and the corroboration groups *are* the ledger: they
    // name who said it and which observations stood behind them. A caller that
    // asked for no explanation is not handed them under another key (§49.2).
    support: side(belief, belief.support, belief.ledger.supporting, belief.ledger.supportGroups),
    opposition: side(
      belief,
      belief.opposition,
      belief.ledger.opposing,
      belief.ledger.oppositionGroups,
    ),
    uncertainty: {
      level: uncertaintyLevel(belief),
      // Uncertainty is not `1 - confidence`: it has causes, and naming them is
      // what makes it actionable.
      reasons: uncertaintyReasons(belief),
    },
    ...(belief.precedence === null ? {} : { precedence: belief.precedence }),
    // §49.1, §49.2: `none` returns no ledger at all rather than an empty one.
    // An empty object reads as "we looked and found nothing to explain", and
    // what happened is that the caller declined to be told.
    ...(belief.policy.explanation === 'none'
      ? {}
      : belief.policy.explanation === 'summary'
        ? {
            explanation: {
              excluded_count: belief.ledger.excluded.length,
              uncertain_count: belief.ledger.uncertain.length,
              warnings: belief.ledger.warnings,
            },
          }
        : {
            explanation: {
              excluded: belief.ledger.excluded as unknown as Json,
              uncertain_assertions: belief.ledger.uncertain,
              indeterminate_assertions: belief.ledger.indeterminate,
              warnings: belief.ledger.warnings,
            },
          }),
  }
}

/** One side of the projection, with the roots its score came from (§27.2). */
function side(
  belief: Belief,
  score: number,
  assertionIds: string[],
  groups: Group[],
): JsonMap {
  const disclosed = belief.policy.explanation === 'ledger'
  // A structural policy weighs nothing and outputs no number (§21.10).
  const weighted = belief.policy.structural !== true
  return {
    score: weighted ? score : null,
    // Said out loud, because a number between 0 and 1 looks like a probability
    // and this one is not calibrated as one.
    score_semantics: weighted ? 'normalized_support_not_probability' : null,
    assertion_ids: disclosed ? assertionIds : [],
    root_groups: (disclosed ? groups : []) as unknown as Json,
  }
}

function uncertaintyLevel(belief: Belief): string {
  switch (belief.status) {
    case 'insufficient':
      return 'total'
    case 'contested':
    case 'uncertain':
      return 'high'
    default:
      return 'low'
  }
}

/**
 * Why the answer is as uncertain as it is (§27.2): the machine codes a caller
 * can act on — `temporal_indeterminate` (§25.5) and `outranked` (§21.13). The
 * prose behind them is the Epistemic Ledger.
 */
function uncertaintyReasons(belief: Belief): string[] {
  return [...belief.ledger.reasons]
}

/**
 * Renders a slot projection: the conflict set, not a winner (§47.3).
 *
 * `accepted_values` is a *list* because a predicate that keeps several values,
 * or a `functional_by` slot with several partitions, has several accepted ones,
 * and reporting one of them would be picking a side the record does not.
 *
 * `status` leads, because §47.4 asks a grounded empty slot to answer
 * `insufficient` with an empty `accepted_values` rather than force the Agent
 * to infer unknown from zero raw rows — and an Agent that has to derive the
 * slot's state by scanning `candidate_projections` is doing exactly that.
 * The slot's `basis` carries the policy, `valid_at` and snapshot it *ran* under
 * (§47.3), so an empty slot still says what it was computed against. Which
 * side leads is each candidate projection's own `leading`.
 */
export function slotToJson(
  subject: Json,
  predicateRef: string,
  slot: Slot,
): JsonMap {
  const beliefs = slot.candidates
  const status = summarize(beliefs.map((belief) => belief.status))

  return {
    status,
    basis: { ...slot.basis, next_invalid_at: beliefs.map((b) => b.basis.next_invalid_at).filter((t): t is string => typeof t === 'string').sort()[0] ?? null },
    subject,
    predicate_ref: predicateRef,
    ...(slot.partition === null ? {} : { partition: slot.partition }),
    accepted_values: slot.acceptedValues,
    candidate_projections: beliefs.map(beliefToJson) as unknown as Json,
    uncertainty: {
      level:
        status === 'insufficient'
          ? 'total'
          : status === 'contested' || status === 'uncertain'
            ? 'high'
            : 'low',
      reasons: [...new Set(beliefs.flatMap(uncertaintyReasons))].sort(),
    },
    // §47.3 lists an explanation on the slot too. A slot's own explanation is
    // about the *set*: how many candidates competed for it, and what this
    // engine could not weigh between them.
    explanation: {
      candidate_count: beliefs.length,
      accepted_count: slot.acceptedValues.length,
      warnings: slot.warnings,
    },
  }
}

/**
 * One subject-predicate slot, projected (§47.2).
 *
 * Carries the coordinates the projection ran under, so the slot can report
 * them whether or not any candidate exists.
 */
export interface Slot {
  /** The coordinates it ran under, reported whether or not any candidate exists. */
  basis: JsonMap
  /** The partition argument the query wrote, echoed (§47.1). */
  partition: string | null
  /** The object of each accepted candidate (§47.3). */
  acceptedValues: Json[]
  candidates: Belief[]
  warnings: string[]
}

/**
 * §47.3: the canonical object of each accepted candidate, deduplicated across
 * merged Propositions — the value itself for a Literal, a reference for a
 * Concept, never the Proposition.
 */
export function acceptedValues(cx: Context, beliefs: readonly Belief[]): Json[] {
  const seen = new Set<string>()
  const values: Json[] = []
  for (const belief of beliefs) {
    if (belief.status !== 'accepted' || belief.proposition === null) continue
    const element = cx.load(belief.proposition)
    if (element === null || element.kind !== 'Proposition') continue
    const object = endpointFromJson(cx.canonicalEndpoint(element.row.object as Json))
    const key = endpointKey(object)
    if (seen.has(key)) continue
    seen.add(key)
    values.push(object.kind === 'literal' ? object.literal.value : endpointToJson(object))
  }
  return values
}

// --- reads ------------------------------------------------------------------

/**
 * Every Assertion about one Proposition that this caller may read.
 *
 * Through `Context`'s choke point, which is what gives the projection its
 * governance-visibility stage for free: an Assertion outside the caller's query
 * universe must not contribute to a belief, because the belief's status and
 * score would then be derived from content the caller is not entitled to — a
 * number that answers the question the visibility rule refused.
 *
 * Silence and exclusion look the same to the projection, which is correct here:
 * a caller who cannot see the dissent gets `accepted` rather than `contested`,
 * exactly as it would if the dissent had never been written. Reporting
 * "contested, but you may not see why" would be the disclosure.
 */
function assertionsAbout(cx: Context, proposition: ElementId): AssertionRow[] {
  const target = formatElementId(proposition)
  // At a past coordinate the projection sees only the Assertions that existed
  // then: a belief computed from today's commitments and reported under a past
  // coordinate would be an answer to neither question.
  if (cx.historical) {
    return cx
      .reconstruct('Assertion')
      .map((element) => element.row as AssertionRow)
      .filter((row) => row.proposition_id === target)
  }
  const rows = cx.store.all<AssertionRow>(
    'assertions',
    `SELECT * FROM assertions WHERE space = ? AND proposition_id = ?
       ORDER BY id`,
    cx.space,
    target,
  )
  cx.spend('scans', rows.length)
  const visible: AssertionRow[] = []
  for (const decoded of rows) {
    const id = cx.remember({ kind: 'Assertion', row: decoded })
    if (cx.view(id) === null) continue
    visible.push(decoded)
  }
  return visible
}

/** The Predicate's declarations behind one Proposition, with §20.15's defaults. */
function predicateRulesOf(cx: Context, target: ElementId): PredicateRules {
  const element = cx.load(target)
  if (element === null || element.kind !== 'Proposition') return predicateRules(undefined)
  try {
    const symbol = parseSymbolRef(element.row.predicate_ref)
    const definition = cx.env.definitionPackage(symbol)
    return predicateRules(
      definition === undefined ? undefined : predicateDef(definition, symbol.name),
    )
  } catch {
    // A predicate this environment cannot resolve declares nothing, so it
    // declares no exclusivity either.
    return predicateRules(undefined)
  }
}

/**
 * Every active Proposition in one `(subject, predicate)` slot (§47.2).
 *
 * The subject is a set of endpoint keys — every merged spelling of one
 * canonical identity (§43.2) — and the predicate a lineage (§20.14), so the
 * slot sees every Assertion in it whichever version or spelling its
 * Proposition was created under.
 */
export function slotPropositions(
  cx: Context,
  subjectKeys: readonly string[],
  predicateLineage: string,
): ElementId[] {
  if (subjectKeys.length === 0) return []
  if (cx.historical) {
    return cx
      .reconstruct('Proposition')
      .filter((element) => {
        const row = element.row as PropositionRow
        return (
          row.state === State.ACTIVE &&
          subjectKeys.includes(row.subject_key) &&
          cx.env.lineage('PredicateType', row.predicate_lineage === '' ? lineageText(row.predicate_ref) : row.predicate_lineage) ===
            predicateLineage
        )
      })
      .map((element) => ({ kind: 'Proposition', seq: element.row.id }) as ElementId)
  }

  // The whole row, so each rival is remembered through the visibility check
  // rather than named by id alone. A rival this caller may not read must not
  // widen a functional predicate's conflict set: its Assertions would then be
  // read on the caller's behalf and reported as contest.
  const rows = cx.store.all<PropositionRow>(
    'propositions',
    `SELECT * FROM propositions
       WHERE space = ? AND state = ?
         AND subject_key IN (SELECT value FROM json_each(?))
         AND predicate_lineage IN (SELECT value FROM json_each(?))
       ORDER BY id`,
    cx.space,
    State.ACTIVE,
    JSON.stringify(subjectKeys),
    // A draft symbol promoted into the lineage is read as it (§20.16).
    JSON.stringify(cx.env.lineagesOf('PredicateType', predicateLineage)),
  )
  cx.spend('scans', rows.length)
  const visible: ElementId[] = []
  for (const row of rows) {
    const id = cx.remember({ kind: 'Proposition', row })
    if (cx.view(id) !== null) visible.push(id)
  }
  return visible
}

export {
  BASELINE_ID,
  BASELINE_VERSION,
  admits,
  baseline,
  forecast,
  modeExclusion,
  policyFromSettings,
  type Policy,
} from './policy.js'

/** Full computation basis. Opaque digests never expose grants or hidden counts. */
export function projectionBasis(cx: Context, policy: Policy, at: string, next: string | null = null): JsonMap {
  // The read's own coordinates are the same for every basis it reports, and
  // the authorization view digests the whole resolved authority: computed once
  // per read rather than once per projected element.
  const read = cx.memo('projection-basis', () => {
    const identityVersions = (cx.authority.space.policies._kip_identity_changes ?? []) as number[]
    const { _kip_identity_changes: _identity, ...policies } = cx.authority.space.policies
    const authorization = { ...cx.authority, space: { ...cx.authority.space, seq: 0, schema_environment_version: 0, policies }, auth: cx.auth }
    return {
      identity_version: Math.max(0, ...identityVersions.filter((v) => v <= cx.snapshotSeq)),
      authorization_view: sha256Text(canonicalJson(authorization)),
    }
  })

  return {
    space_id: cx.space, snapshot_seq: cx.snapshotSeq,
    schema_environment_version: cx.env.version, identity_version: read.identity_version,
    policy: { id: policy.id, version: `sha256:${sha256Text(canonicalJson([policy.version, policy.accept, policy.material, policy.modes, policy.expand_conflicts, policy.unstated_confidence]))}` },
    trust_version: policy.trust_version,
    authorization_view: read.authorization_view,
    context_refs: policy.context_refs, purpose: policy.purpose || cx.auth.purpose || 'unspecified', risk: policy.risk || cx.auth.risk || 'unspecified',
    valid_at: at, next_invalid_at: next,
    // §21.12: what the read turned on, absent when it turned on nothing.
    ...(policy.include?.length ? { include: policy.include } : {}),
  }
}

export function checkProjectionHistory(_cx: Context, policy: Policy): void {
  if (!policy.trust_version || policy.trust_version === 'unavailable') throw errors.historicalSnapshotUnavailable('projection control history unavailable')
}
