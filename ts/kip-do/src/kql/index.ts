/**
 * # Executing KQL
 *
 * `FIND` projects; `WHERE` decides which solutions there are to project. The
 * result is a **bare array**, and its shape follows the projection: one
 * expression gives one value per row, several give an array per row. Never an
 * object — a caller reads by position, which is what keeps a rename of an
 * internal field from being a wire change.
 */

import { projectionPolicyAt } from '../control.js'
import { parseElementId } from '../id.js'
import { detailed, errors } from '../errors.js'
import type { AuthContext, EffectiveAuthority } from '../governance/index.js'
import { canonicalJson, compareCodePoints, compareLiteralStrings, type Json, type JsonMap } from '../json.js'
import type {
  AsOf,
  AggregationFunction,
  BoundValue,
  FindExpression,
  KqlQuery,
  OrderByItem,
  PathStep,
  Scalar,
} from '../kip/ast.js'
import type { SchemaEnvironment } from '../schema/index.js'
import type { Store } from '../store/index.js'
import { Context } from './context.js'
import { validateQuery } from './validation.js'
import {
  coordinateFromToken,
  pageCursorFromToken,
  pageToken,
  traversalOf,
  type PageCursor,
} from '../store/index.js'
import { normalizeTime } from '../time.js'
import {
  readCount,
  scalarValue,
  readVariable,
  solveAll,
  type ReadBindings,
} from './matching.js'
import { bindingKey, compareSolutions, type Solution } from './solution.js'
import { policyFromSettings, type Policy } from '../projection/index.js'
import { placeWritten } from '../projection/world.js'
import { boundValue } from '../kml/value.js'

/** What one KQL execution needs from its caller. */
export interface KqlContext {
  store: Store
  space: string
  env: SchemaEnvironment
  request?: JsonMap
  operation?: JsonMap
  /**
   * What the caller may see here, resolved once for the whole read.
   *
   * Required rather than optional. A default would have to be either "everything"
   * or "nothing", and both are wrong in a way that is invisible: the first turns
   * a forgotten argument into an unauthorized read, and the second turns it into
   * an empty answer that reads as an empty world.
   */
  authority: EffectiveAuthority
  /** Who the caller is. */
  auth: AuthContext
  /**
   * The `read.snapshot_token` the request envelope carried, if it carried one.
   *
   * A second way to name the same coordinate, and the two may not disagree —
   * see {@link bindCoordinate}.
   */
  snapshotToken?: string
  /**
   * The Schema Environment of a past coordinate (§20.9).
   *
   * A historical read resolves symbols through the environment that was in
   * force *then*, never today's: reconstructing the past under today's schema
   * answers a question nobody asked, and does it silently — a symbol that
   * resolves differently now returns different elements rather than an error.
   *
   * Supplied as a resolver because only the Nexus can build an environment: it
   * owns the installed package artifacts a lock resolves against. Required
   * rather than defaulted to `env`, because that default would be the silent
   * wrong answer above and nothing would report it.
   */
  environmentAt: (version: number) => SchemaEnvironment
}

/** One KQL answer, with the coordinates it was produced under (§50). */
export interface KqlAnswer {
  rows: Json[]
  /** The coordinate this read answered at. */
  snapshotSeq: number
  /** The world-time basis, when `FOR TIME` named one. */
  validAt: string | null
  /** The cursor for the next page, when one remains. */
  nextCursor: string | null
}

/** Runs one KQL query and returns the result array. */
export function executeKql(query: KqlQuery, cx: KqlContext): Json[] {
  return executeKqlPage(query, cx).rows
}

/**
 * Re-evaluates a `DependencyBasis.queries` selector at the enclosing read's
 * coordinate, policy, world time, and authorization view (Spec §57.7).
 */
export function evaluateSelector(
  parent: Context,
  query: KqlQuery,
  parameters: JsonMap | undefined,
  policy: Policy,
  at: string,
): KqlAnswer {
  if (parent.selectorDepth >= 16) {
    throw errors.constraintViolation(
      'query dependency evaluation exceeded recursion depth',
    )
  }
  if (query.cursor !== null || query.as_of !== null) {
    throw errors.constraintViolation(
      'query dependency selector must evaluate at the current read basis without CURSOR or AS OF',
    )
  }
  const sub = new Context(
    parent.store,
    parent.env,
    parent.space,
    parent.authority,
    parent.auth,
    parent.asOf,
    parent.selectorDepth + 1,
    parent.budget,
  )
  const settings = query.epistemic
    ? epistemicSettings(query.epistemic, {
        store: parent.store,
        space: parent.space,
        env: parent.env,
        request: parameters,
        authority: parent.authority,
        auth: parent.auth,
        environmentAt: () => parent.env,
      })
    : {}
  const activePolicy = Object.keys(settings).length
    ? projectionPolicyAt(parent.store, parent.space, parent.snapshotSeq, settings)
    : structuredClone(policy)
  const b: ReadBindings = {
    request: parameters ?? {},
    operation: {},
    policy: activePolicy,
  }
  const validAt = query.for_time === null ? null : time(query.for_time, b)
  sub.validAt = validAt ?? at
  sub.projectionPolicy = b.policy
  if (Object.keys(settings).length) {
    b.policy.context_refs = [
      ...new Set(
        b.policy.context_refs.map((id) => {
          const parsed = parseElementId(id)
          if (parsed.kind !== 'Concept' || sub.load(parsed, false) === null)
            throw errors.notFoundOrNotVisible('projection context is unavailable')
          const ref = sub.canonicalEndpoint({ id }) as JsonMap
          return String(ref.id)
        }),
      ),
    ].sort()
  }
  validateQuery(sub, query, b)
  const solutions =
    validAt === null
      ? solveAll(sub, query.where_clauses, [new Map()], b)
      : restrictToValidTime(
          sub,
          solveAll(sub, query.where_clauses, [new Map()], b),
          validAt,
        )
  const expressions = query.find_clause.expressions
  const grouped =
    expressions.some((e) => 'Aggregation' in e) ||
    (query.order_by ?? []).some((item) => item.aggregation !== null)
  const kqlCx: KqlContext = {
    store: parent.store,
    space: parent.space,
    env: parent.env,
    request: parameters,
    authority: parent.authority,
    auth: parent.auth,
    environmentAt: () => parent.env,
  }
  return grouped
    ? answer(
        kqlCx,
        '',
        parent.snapshotSeq,
        validAt,
        page(
          aggregate(sub, expressions, solutions, query.order_by),
          query,
          b,
          sub.resultLimit(),
          null,
        ),
        (group) => group,
      )
    : answer(
        kqlCx,
        '',
        parent.snapshotSeq,
        validAt,
        page(
          sort(sub, solutions, query.order_by),
          query,
          b,
          sub.resultLimit(),
          null,
        ),
        (solution) => project(sub, expressions, solution),
      )
}

/** Runs one KQL query, reporting its coordinates and page cursor. */
export function executeKqlPage(query: KqlQuery, cx: KqlContext): KqlAnswer {
  const settings = epistemicSettings(query.epistemic, cx)
  const b: ReadBindings = {
    request: cx.request ?? {},
    operation: cx.operation ?? {},
    // Resolved before anything runs: a query that projected half its beliefs
    // under one policy and then failed on the settings would have reported an
    // answer nobody asked for.
    policy: policyFromSettings(settings),
  }

  // The cursor is read before the coordinate is bound, because it *is* one of
  // the things that decides the coordinate.
  const traversal = traversalOf(query, b.request, b.operation)
  const cursor =
    query.cursor === null ? null : readCursor(query.cursor, b, cx.space, traversal)
  const currentSeq = cx.store.currentSeq(cx.space)
  const named = bindCoordinate(query, cx, b)
  if (cursor !== null && named !== null && named !== cursor.snapshotSeq) {
    throw errors.invalidRequestEnvelope(
      `this cursor continues a traversal pinned to snapshot ` +
        `${cursor.snapshotSeq}, and this read names ${named}; one traversal ` +
        `answers at one coordinate`,
    )
  }
  // A continuation is pinned to the coordinate its own first page read at
  // (§44.8). Reconstruction is engaged only when the Space has moved on: at
  // the current coordinate the version log would rebuild exactly what the live
  // tables already hold.
  const asOf =
    named ??
    (cursor !== null && cursor.snapshotSeq < currentSeq ? cursor.snapshotSeq : null)
  const pinnedSeq = cursor?.snapshotSeq ?? named ?? currentSeq
  const env =
    asOf === null ? cx.env : cx.environmentAt(cx.store.schemaVersionAt(cx.space, asOf))
  const context = new Context(cx.store, env, cx.space, cx.authority, cx.auth, asOf)
  try {
    b.policy = projectionPolicyAt(cx.store, cx.space, pinnedSeq, settings)
  } catch (e) {
    // The projection controls of that coordinate are gone; the settings'
    // own policy stands, and says its trust basis is unavailable.
    if ((e as { code?: string }).code !== 'HistoricalSnapshotUnavailable') throw e
    b.policy.trust_version = 'unavailable'
  }

  // `FOR TIME` names the world time a claim has to apply at, so a projection in
  // the same query answers about that instant rather than about now. A different
  // axis from `AS OF` — what was *true* then, not what this Brain *held* then
  // (§36.1) — and the two never default from each other.
  const validAt = query.for_time === null ? null : time(query.for_time, b)

  context.validAt = validAt ?? context.validAt
  context.projectionPolicy = b.policy
  b.policy.context_refs = [...new Set(b.policy.context_refs.map((id) => {
    const parsed = parseElementId(id)
    if (parsed.kind !== 'Concept' || context.load(parsed, false) === null) throw errors.notFoundOrNotVisible('projection context is unavailable')
    const ref = context.canonicalEndpoint({ id }) as JsonMap
    return String(ref.id)
  }))].sort()

  validateQuery(context, query, b)
  const solutions = validAt === null
    ? solveAll(context, query.where_clauses, [new Map()], b)
    : restrictToValidTime(
        context,
        solveAll(context, query.where_clauses, [new Map()], b),
        validAt,
      )
  const expressions = query.find_clause.expressions

  // §44.6: an aggregate anywhere makes this a grouped projection, and the
  // non-aggregated `FIND` expressions are the grouping key. `ORDER BY
  // COUNT(?a)` counts too: it orders groups by an aggregate the caller did not
  // project, and sorting by the bare variable instead would answer a question
  // nobody asked.
  const grouped =
    expressions.some((e) => 'Aggregation' in e) ||
    (query.order_by ?? []).some((item) => item.aggregation !== null)
  // Groups page exactly as rows do — through the same window — so the cursor
  // carries the offset over the same canonical snapshot and page two of an
  // aggregate continues page one rather than repeating it. That is the whole
  // difference between the two branches: what a row *is*, and nothing about
  // how a page ends.
  return grouped
    ? answer(
        cx,
        traversal,
        pinnedSeq,
        validAt,
        page(
          aggregate(context, expressions, solutions, query.order_by),
          query,
          b,
          context.resultLimit(),
          cursor,
        ),
        (group) => group,
      )
    : answer(
        cx,
        traversal,
        pinnedSeq,
        validAt,
        page(
          sort(context, solutions, query.order_by),
          query,
          b,
          context.resultLimit(),
          cursor,
        ),
        (solution) => project(context, expressions, solution),
      )
}

/**
 * One page of an answer, with the coordinates it was produced under.
 *
 * The cursor rule lives here and only here. Grouped projections and row ones
 * used to carry a copy each, which is two chances to disagree about when a
 * traversal is finished — and a `nextCursor` that goes `null` one page too
 * early silently truncates an answer rather than failing.
 *
 * The token carries the coordinate this page was read at, so the next page
 * continues over the same canonical snapshot rather than over whatever the
 * Space holds by then (§44.8).
 */
function answer<T>(
  cx: KqlContext,
  /** The identity the cursor was read under, so the token issued continues it. */
  traversal: string,
  pinnedSeq: number,
  validAt: string | null,
  paged: { rows: readonly T[]; total: number; offset: number },
  render: (row: T) => Json,
): KqlAnswer {
  const consumed = paged.offset + paged.rows.length
  return {
    rows: paged.rows.map(render),
    snapshotSeq: pinnedSeq,
    validAt,
    nextCursor:
      paged.rows.length > 0 && consumed < paged.total
        ? pageToken(cx.space, {
            family: 'kql',
            snapshotSeq: pinnedSeq,
            offset: consumed,
            traversal,
          })
        : null,
  }
}

/**
 * Resolves the one coordinate this read answers at.
 *
 * `AS OF` names one and the request envelope may carry a snapshot token. Both
 * resolve to a Space sequence, and they may not disagree: a request pinned to
 * one coordinate whose command named another would leave the answer's own
 * `snapshot_seq` unable to say which it meant.
 *
 * A coordinate the Space has not reached is refused rather than rounded to the
 * present. Rounding would answer a different question and say nothing about
 * having done so, which is the worst available behaviour for a read whose whole
 * point is *when*.
 */
export function bindCoordinate(
  query: { as_of: AsOf | null },
  cx: KqlContext,
  b: ReadBindings,
): number | null {
  const fromToken =
    cx.snapshotToken === undefined
      ? null
      : coordinateFromToken(cx.snapshotToken, cx.space).seq
  const fromCommand = query.as_of === null ? null : resolveAsOf(query.as_of, b)
  if (fromToken !== null && fromCommand !== null && fromToken !== fromCommand) {
    throw errors.invalidRequestEnvelope(
      `this request is bound to snapshot ${fromToken} and its command reads ` +
        `AS OF ${fromCommand}; one read answers at one coordinate`,
    )
  }
  const seq = fromCommand ?? fromToken
  if (seq === null) return null
  const current = cx.store.currentSeq(cx.space)
  if (seq > current) {
    throw errors.historicalSnapshotUnavailable(
      `this Space has reached sequence ${current}, so ${seq} names no ` +
        `coordinate it can answer at; a future coordinate is refused rather ` +
        `than rounded to the present`,
    )
  }
  return seq
}

/**
 * Resolves an `AS OF` coordinate to a Space sequence.
 *
 * `AS OF SEQ` is the only historical axis (§48.1). A transaction id resolves
 * to its sequence through `DESCRIBE TRANSACTION`, and a wall-clock instant
 * through `DESCRIBE SNAPSHOT AT TIME` (§68) — the engine never guesses which
 * of several sequences an instant means, and a historical read always names
 * the exact coordinate it was served from.
 */
function resolveAsOf(asOf: AsOf, b: ReadBindings): number {
  const value = scalarValue(asOf.Seq, b)
  if (typeof value !== 'number' || !Number.isInteger(value) || value < 0) {
    throw errors.typeMismatch('AS OF SEQ takes a non-negative sequence')
  }
  return value
}

function time(scalar: Scalar, b: ReadBindings): string {
  const value = scalarValue(scalar, b)
  if (typeof value !== 'string') {
    throw errors.typeMismatch('FOR TIME takes an RFC 3339 timestamp')
  }
  return normalizeTime(value, 'FOR TIME')
}

/**
 * Keeps only the solutions whose Assertions applied at a world time.
 *
 * `FOR TIME` filters on `valid_time`, the axis that says when a claim *applies*
 * — never the engine sequence, which says when this Brain recorded it (§36). A
 * row is kept unless its written interval lies outside the instant (§25.5): a
 * missing `from` is {latest: asserted_at} (§25.2), and an indeterminate
 * interval may hold. Succession is a projection rule over a slot's line and
 * does not narrow a raw row. A solution binding no Assertion is untouched.
 */
function restrictToValidTime(
  cx: Context,
  solutions: readonly Solution[],
  at: string,
): Solution[] {
  return solutions.filter((solution) =>
    [...solution.values()].every((binding) => {
      if (binding.kind !== 'element' || binding.id.kind !== 'Assertion') return true
      const view = cx.view(binding.id)
      if (view === null) return true
      const assertedAt = typeof view.asserted_at === 'string' ? view.asserted_at : ''
      return placeWritten(view.valid_time, assertedAt, at) !== 'outside'
    }),
  )
}

/**
 * The `WITH EPISTEMIC { … }` block, with its parameters filled in.
 *
 * Evaluated through the same bound-value path a mutation uses, so a policy
 * named by `:parameter` means the same thing on both sides of the language.
 */
function epistemicSettings(
  epistemic: Record<string, BoundValue> | null,
  cx: KqlContext,
): JsonMap {
  if (epistemic === null) return {}
  const b = {
    tx: null as never,
    request: cx.request ?? {},
    operation: cx.operation ?? {},
  }
  return Object.fromEntries(
    Object.entries(epistemic).map(([key, value]) => [key, boundValue(b, value)]),
  )
}

/** One row of the result: a scalar for one expression, an array for several. */
function project(
  cx: Context,
  expressions: readonly FindExpression[],
  solution: Solution,
): Json {
  const values = expressions.map((expression) => {
    if ('Aggregation' in expression) return null
    return readVariable(
      cx,
      solution,
      expression.Variable.var,
      expression.Variable.path,
    )
  })
  return values.length === 1 ? (values[0] as Json) : values
}

/**
 * Grouped aggregation (§44.6).
 *
 * Grouping is implicit: the non-aggregated projected expressions are the
 * grouping key, and a `FIND` of aggregates alone is one global group — which is
 * why `COUNT` over an empty result is a row carrying `0` rather than no row at
 * all. The group order is the key's own ascending order unless `ORDER BY` says
 * otherwise, so a paged aggregate reads the same way twice.
 *
 * `ORDER BY` may name an aggregate the caller did not project; it is computed
 * for the sort and dropped from the row.
 *
 * @see rs/anda_cognitive_nexus/src/kql/project.rs — `project_grouped`
 */
function aggregate(
  cx: Context,
  expressions: readonly FindExpression[],
  solutions: readonly Solution[],
  orderBy: readonly OrderByItem[] | null,
): Json[] {
  const keys = expressions.flatMap((e) =>
    'Aggregation' in e ? [] : [e.Variable],
  )

  // One group per distinct key tuple, in first-appearance order until the sort
  // below fixes it.
  const groups: { key: Json[]; rows: Solution[] }[] = []
  const index = new Map<string, { key: Json[]; rows: Solution[] }>()
  for (const solution of solutions) {
    const key = keys.map((path) =>
      readVariable(cx, solution, path.var, path.path),
    )
    const token = canonicalJson(key.map((value) => typeof value === 'string' ? value.normalize('NFC') : value))
    const seen = index.get(token)
    if (seen === undefined) {
      const group = { key, rows: [solution] }
      index.set(token, group)
      groups.push(group)
    } else {
      seen.rows.push(solution)
    }
  }
  if (groups.length === 0 && keys.length === 0) {
    groups.push({ key: [], rows: [] })
  }

  // Every aggregate this projection needs: the projected ones, then the ones
  // only `ORDER BY` asks for.
  const plan = expressions.flatMap((e) =>
    'Aggregation' in e ? [e.Aggregation] : [],
  )
  for (const item of orderBy ?? []) {
    if (item.aggregation === null) continue
    // `!distinct`, so `ORDER BY COUNT(?x)` beside a projected
    // `COUNT(DISTINCT ?x)` gets its own count: the two name different
    // numbers, and sorting by the distinct one answers a question nobody
    // asked.
    const already = plan.some(
      (entry) =>
        entry.func === item.aggregation &&
        entry.distinct === (item.distinct ?? false) &&
        samePath(entry.var, item.variable),
    )
    if (!already) {
      plan.push({ func: item.aggregation, var: item.variable, distinct: item.distinct ?? false })
    }
  }

  const resolved = groups.map((group) => ({
    key: group.key,
    aggregates: plan.map(({ func, var: variable, distinct: isDistinct }) => {
      let inputs = group.rows.map((solution) => ({
        value: readVariable(cx, solution, variable.var, variable.path),
        binding: variable.path.length === 0 ? solution.get(variable.var) : undefined,
      })).filter(({ value }) => value !== null)
      if (isDistinct) {
        const seen = new Set<string>()
        inputs = inputs.filter(({ value, binding }) => {
          const token = binding === undefined ? canonicalJson(typeof value === 'string' ? value.normalize('NFC') : value) : bindingKey(binding)
          if (seen.has(token)) return false
          seen.add(token)
          return true
        })
      }
      const read = inputs.map(({ value }) => value)
      return reduce(func, read)
    }),
  }))

  sortGroups(resolved, plan, keys, orderBy)

  return resolved.map(({ key, aggregates }) => {
    // Back into the order the caller wrote them in.
    let keyAt = 0
    let aggregateAt = 0
    const values = expressions.map((expression) =>
      'Aggregation' in expression
        ? (aggregates[aggregateAt++] ?? null)
        : (key[keyAt++] ?? null),
    )
    return values.length === 1 ? (values[0] as Json) : values
  })
}

/** Whether two projected paths name the same value. */
function samePath(
  left: { var: string; path: readonly PathStep[] },
  right: { var: string; path: readonly PathStep[] },
): boolean {
  return (
    left.var === right.var &&
    JSON.stringify(left.path) === JSON.stringify(right.path)
  )
}

/**
 * Orders groups by the projected columns `ORDER BY` names (§44.7).
 *
 * A key that is neither a projected variable nor a projected aggregate has no
 * value per group — it varies *inside* one — so it is refused rather than
 * resolved to whichever row happened to come first.
 */
function sortGroups(
  groups: { key: Json[]; aggregates: Json[] }[],
  plan: readonly {
    func: AggregationFunction
    var: { var: string; path: readonly PathStep[] }
    distinct: boolean
  }[],
  keys: readonly { var: string; path: readonly PathStep[] }[],
  orderBy: readonly OrderByItem[] | null,
): void {
  const sortPlan: { index: number; isAggregate: boolean; direction: string }[] = []
  if (orderBy === null || orderBy.length === 0) {
    // The grouping key's own ascending order, so a paged aggregate reads the
    // same way twice.
    keys.forEach((_, index) =>
      sortPlan.push({ index, isAggregate: false, direction: 'Asc' }),
    )
  } else {
    for (const item of orderBy) {
      const position =
        item.aggregation === null
          ? {
              index: keys.findIndex((path) => samePath(path, item.variable)),
              isAggregate: false,
            }
          : {
              index: plan.findIndex(
                (entry) =>
                  entry.func === item.aggregation &&
                  entry.distinct === (item.distinct ?? false) &&
                  samePath(entry.var, item.variable),
              ),
              isAggregate: true,
            }
      if (position.index < 0) {
        throw errors.constraintViolation(
          `ORDER BY ?${item.variable.var} is not one of the projected ` +
            `columns; grouping makes the projected expressions the only ` +
            `values a group has, so a sort key that varies inside a group has ` +
            `no value to sort by`,
        )
      }
      sortPlan.push({ ...position, direction: item.direction })
    }
    // The tie-breaker that makes a paged aggregate safe, for the same reason
    // `sort` falls back to `compareSolutions`: without a total order, two
    // pages of one query overlap or skip. The grouping key is unique per
    // group, so appending it ascending is one — and where `ORDER BY` already
    // decided, it changes nothing.
    keys.forEach((_, index) => {
      if (!sortPlan.some((at) => !at.isAggregate && at.index === index)) {
        sortPlan.push({ index, isAggregate: false, direction: 'Asc' })
      }
    })
  }

  groups.sort((a, b) => {
    for (const { index, isAggregate, direction } of sortPlan) {
      const left = isAggregate ? a.aggregates[index] : a.key[index]
      const right = isAggregate ? b.aggregates[index] : b.key[index]
      const nulls = nullOrder(left as Json, right as Json)
      if (nulls !== null) {
        if (nulls !== 0) return nulls
        continue
      }
      const sign = compareValues(left as Json, right as Json)
      if (sign !== 0) return direction === 'Desc' ? -sign : sign
    }
    return 0
  })
}

function reduce(func: AggregationFunction, values: readonly Json[]): Json {
  switch (func) {
    case 'Count':
      // COUNT over nothing is zero, and zero is not a falsehood: it is the
      // honest answer to "how many", not a claim that nothing exists.
      return values.length // Aggregate inputs have already been filtered for null.
    case 'Sum':
    case 'Avg': {
      if (values.length === 0) return null
      if (values.some((value) => typeof value !== 'number')) throw errors.typeMismatch(`${func.toUpperCase()} requires numeric inputs`)
      const sum = (values as number[]).reduce((a, b) => a + b, 0)
      const result = func === 'Sum' ? sum : sum / values.length
      if (!Number.isFinite(result) || (Number.isInteger(result) && !Number.isSafeInteger(result))) throw errors.typeMismatch('aggregate result is outside the portable numeric domain')
      return result
    }
    case 'Min':
    case 'Max': {
      if (values.length === 0) return null
      let best: Json = values[0]!
      const type = typeof best
      if (!['number', 'string', 'boolean'].includes(type) || values.some(value => typeof value !== type)) {
        throw errors.typeMismatch(`${func.toUpperCase()} requires mutually comparable scalar inputs`)
      }
      for (const value of values) {
        const order = compareValues(value, best)
        if (func === 'Min' ? order < 0 : order > 0) best = value
      }
      return best
    }
  }
}

/**
 * Orders solutions, with nulls last whichever direction was asked for.
 *
 * A null is an absent value, not a small one: sorting it to the front under
 * `ASC` would put the rows that answered nothing above the rows that answered.
 */
function sort(
  cx: Context,
  solutions: readonly Solution[],
  orderBy: readonly OrderByItem[] | null,
): Solution[] {
  if (orderBy === null || orderBy.length === 0) {
    // Documented rather than incidental: a bounded read has to be repeatable,
    // so the fallback order is the same total order the mutation sweeps use.
    return [...solutions].sort(compareSolutions)
  }
  // Each sort key is read once per solution, not twice per comparison.
  const keyed = solutions.map((solution) => ({
    solution,
    keys: orderBy.map((item) => {
      const value = readVariable(cx, solution, item.variable.var, item.variable.path)
      if (value !== null && typeof value === 'object') {
        throw errors.typeMismatch('ORDER BY requires comparable scalar values; use an Element field path')
      }
      return value
    }),
  }))
  keyed.sort((a, b) => {
    for (let i = 0; i < orderBy.length; i++) {
      const left = a.keys[i] as Json
      const right = b.keys[i] as Json
      const nulls = nullOrder(left, right)
      if (nulls !== null) {
        if (nulls !== 0) return nulls
        continue
      }
      const sign = compareValues(left, right)
      if (sign !== 0) return orderBy[i]!.direction === 'Desc' ? -sign : sign
    }
    return compareSolutions(a.solution, b.solution)
  })
  return keyed.map((entry) => entry.solution)
}

/** `null` when neither side is null, otherwise the order between them. */
function nullOrder(left: Json, right: Json): number | null {
  const leftNull = left === null || left === undefined
  const rightNull = right === null || right === undefined
  if (!leftNull && !rightNull) return null
  if (leftNull && rightNull) return 0
  return leftNull ? 1 : -1
}

/** Scalar order shared with the Rust engine. Null placement is direction-independent. */
function compareValues(left: Json, right: Json): number {
  if (typeof left === 'number' && typeof right === 'number') {
    return left === right ? 0 : left < right ? -1 : 1
  }
  if (typeof left === 'string' && typeof right === 'string') {
    return compareLiteralStrings(left, right)
  }
  if (typeof left === 'boolean' && typeof right === 'boolean') {
    return left === right ? 0 : left ? 1 : -1
  }
  const rank = typeRank(left) - typeRank(right)
  return rank || compareCodePoints(canonicalJson(left), canonicalJson(right))
}

function typeRank(value: Json): number {
  if (typeof value === 'boolean') return 0
  if (typeof value === 'number') return 1
  if (typeof value === 'string') return 2
  if (Array.isArray(value)) return 3
  return value === null ? 5 : 4
}

/**
 * Applies `LIMIT` and `CURSOR`.
 *
 * The cursor is the opaque token this engine issued (§88.4), carrying the
 * coordinate the traversal began at so the next page continues over the same
 * canonical snapshot (§44.8) and the family that produced it so a `HISTORY`
 * cursor cannot resume a `FIND` (§102.28).
 */
function page<T>(
  solutions: readonly T[],
  query: KqlQuery,
  b: ReadBindings,
  governedLimit: number | null,
  cursor: PageCursor | null,
): { rows: T[]; total: number; offset: number } {
  const offset = cursor?.offset ?? 0
  const requested = query.limit === null ? null : readCount(query.limit, b, 'LIMIT')
  const limit =
    requested === null
      ? governedLimit
      : governedLimit === null
        ? requested
        : Math.min(requested, governedLimit)
  const from = solutions.slice(offset)
  return {
    rows: limit === null ? from : from.slice(0, limit),
    total: solutions.length,
    offset,
  }
}

/** Reads a `CURSOR` slot as the opaque token this engine issues. */
function readCursor(
  cursor: Scalar,
  b: ReadBindings,
  space: string,
  traversal: string,
): PageCursor {
  const value = scalarValue(cursor, b)
  if (typeof value !== 'string') {
    // Malformed, not a cross-family reuse: §87's `CursorTypeMismatch` is "the
    // cursor is for a different result kind", and a value that is not a token
    // at all is `CursorInvalid` with `details.reason: malformed` — which is
    // what the reference engine answers and what the retry class needs.
    throw detailed.cursorInvalid(
      'kql',
      'malformed',
      `a CURSOR is the opaque token this engine issued, got ` +
        `${JSON.stringify(value)}`,
    )
  }
  return pageCursorFromToken(value, space, 'kql', traversal)
}

export { Context, LIMITS } from './context.js'
export { evaluateFilter } from './filter.js'
export {
  parameterValue,
  readVariable,
  scalarValue,
  solveAll,
  type ReadBindings,
} from './matching.js'
export {
  compareSolutions,
  distinct,
  elementBinding,
  literalBinding,
  symbolBinding,
  type Binding,
  type Solution,
} from './solution.js'
