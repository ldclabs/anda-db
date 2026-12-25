import type { ContextualTrustRule } from '../trust.js'
/**
 * The Epistemic Policy a projection runs under.
 *
 * A policy is named and versioned, and every projection reports which one it
 * used (Spec §54): "accepted" with no policy attached is not an auditable
 * statement, because the next reader cannot tell what "accepted" meant.
 *
 * Overriding a threshold therefore produces a policy that is no longer the
 * baseline, and its identity changes with it. An answer reporting
 * `kip:policy:baseline` while running on different numbers would be a false
 * audit trail — worse than no trail, because it looks like one.
 */

import { errors } from '../errors.js'
import type { JsonMap } from '../json.js'

export const BASELINE_ID = 'kip:policy:baseline'

/**
 * The baseline's version.
 *
 * Bumped whenever its numbers move, because that changes what a past
 * "accepted" would have meant. 3: an unstated confidence is weighed by its
 * stance alone (§13.6 — missing confidence is not 0.5), and world time
 * follows temporal succession and time bounds (§25.4, §25.5). 4: `imported` is
 * no longer eligible by default; `include_imported: true` admits it (§49).
 */
export const BASELINE_VERSION = 4

/** The structural projection baseline (§21.10): no weights, no precedence. */
export const STRUCTURAL_ID = 'kip:policy:structural'
/** 2: `imported` needs `include_imported` (§49). */
export const STRUCTURAL_VERSION = 2
/** The standard memory policy (§21.13, `profiles/policy-memory-default.json`). */
export const MEMORY_DEFAULT_ID = 'kip:memory-default'
export const MEMORY_DEFAULT_VERSION = 1

export interface Policy {
  trust_weights: Record<string, number>
  default_trust_weight: number
  contextual_trust_rules?: ContextualTrustRule[]
  trust_version: string
  context_refs: string[]
  purpose: string
  risk: string
  explicit_selection: boolean
  id: string
  version: number
  /** The Assertion modes this policy admits as answers. */
  modes: string[]
  /**
   * The modes the query's own `include_*` options admitted beside them (§49),
   * reported as `basis.include`. They widen one read and leave the policy's
   * identity alone.
   */
  include?: string[]
  /** Support at or above which a claim is accepted. */
  accept: number
  /** Support below which a side is not material to the outcome. */
  material: number
  /** What an Assertion that stated no confidence contributes. */
  unstated_confidence: number
  /** Whether support for a rival value of a functional slot opposes this one. */
  expand_conflicts: boolean
  /**
   * Structural classification (§21.10): every eligible root group counts
   * once, and no confidence or trust weight enters the arithmetic.
   */
  structural?: boolean
  /**
   * The `kip:memory-default` precedence rules resolve slot conflicts
   * (§21.13): context specificity, first-person testimony, recency.
   */
  precedence?: boolean
  /** How much of the Epistemic Ledger the answer carries (§49.1). */
  explanation: Explanation
}

/**
 * How much explanation a projection returns (§49.1).
 *
 * A caller that asked for `none` and got the full ledger has been handed the
 * Assertion ids, the actors and the exclusion reasons it declined — which §49.2
 * treats as a disclosure decision rather than a formatting one.
 */
export type Explanation = 'none' | 'summary' | 'ledger'

/** The `include_*` options that admit an Assertion mode, in name order. */
const INCLUDE_MODES = ['hypothetical', 'imported', 'predicted'] as const

/** Every member `WITH EPISTEMIC` accepts.
 *
 * Checked exhaustively, because the alternative is what this block used to do:
 * parse `explanation: "none"`, return the whole ledger anyway, and report
 * success. A setting that is accepted and ignored is indistinguishable from one
 * that was honored.
 */
const EPISTEMIC_SETTINGS = [
  'policy',
  'accept',
  'material',
  'modes',
  'include_hypothetical',
  'include_imported',
  'include_predicted',
  'include_historical',
  'explanation',
  'purpose',
  'risk',
  'context_refs',
] as const

/**
 * Ordinary factual recall: what somebody observed, said or inferred.
 *
 * `hypothetical` is entertained without commitment and `predicted` is about the
 * future, so neither is an answer to "what is the case" (§38, §39); `imported`
 * is another Brain's claim nobody here has reviewed, so it becomes local belief
 * only when the read asks for it (§49).
 */
export function baseline(): Policy {
  return {
    id: BASELINE_ID,
    trust_weights: {}, default_trust_weight: 1, trust_version: '',
    explicit_selection: false,
    context_refs: [],
    purpose: '',
    risk: '',
    version: BASELINE_VERSION,
    modes: ['observed', 'stated', 'inferred'],
    accept: 0.7,
    material: 0.3,
    unstated_confidence: 1,
    expand_conflicts: true,
    structural: false,
    precedence: false,
    explanation: 'ledger',
  }
}

/**
 * The structural projection baseline (§21.10): lifecycle, world time,
 * visibility, mode, stance and root independence, and nothing weighed — every
 * eligible root group counts once, no score is output, and a slot conflict
 * stands. Runnable by name so a caller can ask for the floor.
 */
export function structural(): Policy {
  return { ...baseline(), id: STRUCTURAL_ID, version: STRUCTURAL_VERSION, structural: true }
}

/**
 * `kip:memory-default` (§21.13): the structural baseline plus three ordered
 * precedence rules. Deterministic and unweighted, so two engines given the
 * same visible state answer the same.
 */
export function memoryDefault(): Policy {
  return {
    ...baseline(),
    id: MEMORY_DEFAULT_ID,
    version: MEMORY_DEFAULT_VERSION,
    structural: true,
    precedence: true,
  }
}

/**
 * Predictions instead of observations.
 *
 * A separate policy rather than a flag, because "what is the case" and "what is
 * expected" are different questions and an answer must say which one it
 * answered.
 */
export function forecast(): Policy {
  return { ...baseline(), id: 'kip:policy:forecast', modes: ['predicted', 'inferred'] }
}

/** Reads a `WITH EPISTEMIC { … }` block. */
export function policyFromSettings(settings: JsonMap): Policy {
  const named = settings.policy
  let policy: Policy
  if (named === undefined || named === null) {
    policy = baseline()
  } else if (typeof named !== 'string') {
    throw errors.typeMismatch('`policy` must be a policy identifier')
  } else if (named === BASELINE_ID || named === 'baseline') {
    policy = baseline()
  } else if (named === 'forecast' || named === 'kip:policy:forecast') {
    policy = forecast()
  } else if (named === MEMORY_DEFAULT_ID || named === 'memory-default') {
    policy = memoryDefault()
  } else if (named === STRUCTURAL_ID || named === 'structural') {
    policy = structural()
  } else {
    // Naming the policy rather than defaulting to the baseline: a caller that
    // asked for a stricter reading and silently got the ordinary one would act
    // on an answer it did not request.
    throw errors.projectionPolicyUnavailable(
      `no Epistemic Policy named ${JSON.stringify(named)} is available here; ` +
        `LIST EPISTEMIC POLICIES shows the ones that are`,
    )
  }

  policy.explicit_selection = typeof settings.policy === 'string'
  let overridden = false
  for (const key of ['accept', 'material'] as const) {
    const value = settings[key]
    if (value === undefined || value === null) continue
    if (typeof value !== 'number' || value < 0 || value > 1) {
      throw errors.typeMismatch(`\`${key}\` must be a number in [0, 1]`)
    }
    policy[key] = value
    overridden = true
  }
  if (policy.accept < policy.material) {
    throw errors.constraintViolation(
      'an acceptance threshold below the materiality threshold would accept ' +
        'claims it had already called immaterial',
    )
  }

  const modes = settings.modes
  if (modes !== undefined && modes !== null) {
    if (!Array.isArray(modes) || modes.some((m) => typeof m !== 'string')) {
      throw errors.typeMismatch('`modes` must be a list of Assertion modes')
    }
    policy.modes = modes as string[]
    overridden = true
  }

  // §49's own vocabulary. These name eligibility, not weighting: a
  // hypothetical admitted here is still a hypothetical. The policy keeps its
  // name, and `basis.include` says what the read turned on; `false` is the
  // default, so writing it changes nothing.
  const include: string[] = []
  for (const mode of INCLUDE_MODES) {
    const key = `include_${mode}`
    const value = settings[key]
    if (value === undefined || value === null) continue
    if (typeof value !== 'boolean') {
      throw errors.typeMismatch(`\`${key}\` is a boolean`)
    }
    if (value) include.push(mode)
  }
  if (include.length > 0) policy.include = include
  const historical = settings.include_historical
  if (historical !== undefined && historical !== null) {
    if (typeof historical !== 'boolean') {
      throw errors.typeMismatch('`include_historical` is a boolean')
    }
    // Retracted and superseded Assertions are history, and history is not what
    // this Brain currently holds (§14). Admitting them into a projection would
    // let a withdrawn claim decide a present belief, which is the one thing
    // retraction is for.
    if (historical) {
      throw errors.unsupportedCapability(
        '`include_historical` would let retracted and superseded Assertions ' +
          'decide a present belief; read the history with FIND ... AS OF, ' +
          'which answers at a coordinate where those claims still stood',
      )
    }
  }
  const explanation = settings.explanation
  if (explanation !== undefined) {
    if (
      typeof explanation !== 'string' ||
      !['none', 'summary', 'ledger'].includes(explanation)
    ) {
      throw errors.constraintViolation(
        '`explanation` is one of "none" | "summary" | "ledger" (§49.1), got ' +
          JSON.stringify(explanation),
      )
    }
    policy.explanation = explanation as Explanation
    overridden = true
  }
  if (settings.context_refs !== undefined) {
    const refs = settings.context_refs
    if (!Array.isArray(refs) || refs.some((r) => typeof r !== 'string' || !r)) {
      throw errors.typeMismatch('context_refs must be exact reference strings')
    }
    policy.context_refs = [...new Set(refs as string[])].sort()
  }
  for (const name of ['purpose', 'risk'] as const) {
    if (settings[name] !== undefined) {
      const value = settings[name]
      if (typeof value !== 'string' || !value) throw errors.typeMismatch(`${name} must be a nonempty string`)
      policy[name] = value
    }
  }
  for (const name of Object.keys(settings)) {
    if (!(EPISTEMIC_SETTINGS as readonly string[]).includes(name)) {
      throw errors.schemaFieldNotFound(
        `\`WITH EPISTEMIC\` has no setting named \`${name}\`; it takes ` +
          EPISTEMIC_SETTINGS.join(', '),
      )
    }
  }

  if (overridden) {
    policy.id = `${policy.id}+custom`
  }
  return policy
}

/** Whether a policy admits an Assertion's mode as an answer. */
export const admits = (policy: Policy, mode: string): boolean =>
  policy.modes.includes(mode) || policy.include?.includes(mode) === true

/** Why a mode was excluded, in words a caller can act on. */
export function modeExclusion(mode: string): string {
  switch (mode) {
    case 'hypothetical':
      return 'hypothetical_not_requested'
    case 'predicted':
      return 'prediction_not_requested'
    case '':
      return 'invalid_schema'
    default:
      return 'policy_excluded'
  }
}

