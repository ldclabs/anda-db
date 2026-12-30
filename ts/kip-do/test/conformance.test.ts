import { env, runInDurableObject } from 'cloudflare:test'
import { describe, expect, it } from 'vitest'
import type { Json, JsonMap } from '../src/json.js'
import { isJsonMap } from '../src/json.js'
import type { SchemaPackage } from '../src/schema/index.js'
import type { ConformanceKipDatabase } from './worker.js'
import { CASE_COUNT, FIXTURES, type Case, type Fixture } from './conformance/fixtures.generated.js'
import { checkResultOrder, sameResult } from './conformance/normalize.js'

class FixtureSetupError extends Error {}

/**
 * The KIP 2.0 engine suite.
 *
 * KIP's `conformance/engine-suite/`, copied byte for byte into
 * `fixtures/kip-conformance-2.0/` — the same fixtures
 * `rs/anda_cognitive_nexus/tests/conformance.rs` runs, compared the way KIP's
 * own runner compares them. A case that passes in one engine and fails in the
 * other is a divergence report, which is the whole reason the fixtures are
 * plain data rather than either engine's tests.
 *
 * Every case goes through the **request envelope**, the same way the reference
 * harness builds a `Request` and hands it to the `Executor`. An earlier version
 * of this file called `nexus.find` and `nexus.mutate` directly, which proved
 * the two engines agreed about everything except the layer a client actually
 * talks to — and the envelope is where this engine's own gaps turned out to be.
 *
 * Cases that exercise something this engine has not built are **reported, not
 * silently skipped**: the summary below names them, so the gap has a size. A
 * suite that quietly passed by skipping would say the two engines agree.
 */
async function runFixture(fixture: Fixture): Promise<Outcome[]> {
  const stub = env.KIP_CONFORMANCE_DB.getByName(`conf-${fixture.name}`)

  // A fixture may declare packages of its own, which is how it names the
  // vocabulary its cases need without depending on what some other fixture
  // installed. Installing one is a host decision, so it does not go through
  // the envelope: no command can install a Schema Package, by design.
  const packages = (fixture.packages ?? []) as SchemaPackage[]
  const principals = fixture.principals ?? []
  await runInDurableObject(stub, (instance: ConformanceKipDatabase) =>
    instance.activateFixturePackages(packages, principals),
  )

  // A setup step may capture raw result values into parameters for later
  // steps and every case: actual ids, versions and bases, never invented ones.
  const captured: JsonMap = Object.create(null)
  for (const setup of fixture.setup ?? []) {
    if (typeof setup === 'object' && setup !== null && 'record_exposures' in setup) {
      const entries = setup.record_exposures.map((entry) => ({
        element_id: String(bindSetupScalar(entry.element_id, captured)),
        exposure: entry.exposure,
        snapshot_seq: Number(bindSetupScalar(entry.snapshot_seq, captured)),
        ...(entry.decision_ref !== undefined
          ? { decision_ref: String(bindSetupScalar(entry.decision_ref, captured)) }
          : {}),
        ...(entry.recall_ref !== undefined
          ? { recall_ref: String(bindSetupScalar(entry.recall_ref, captured)) }
          : {}),
      }))
      await runInDurableObject(stub, (instance: ConformanceKipDatabase) =>
        instance.recordFixtureExposures(entries, setup.principal),
      )
      continue
    }
    const step = typeof setup === 'string' ? { command: setup } : setup
    const outcome = await post(
      stub,
      step.command,
      { ...captured, ...(step.params ?? {}) } as JsonMap,
      {},
      step.principal,
    )
    if ('error' in outcome) {
      throw new FixtureSetupError(
        `${fixture.name}: setup failed with ${outcome.error.code}: ${outcome.error.message}\n${step.command}`,
      )
    }
    for (const [name, path] of Object.entries('capture' in step ? step.capture ?? {} : {})) {
      const value = pointer(outcome.result, path)
      if (value === undefined) throw new FixtureSetupError(`${fixture.name}: setup result is missing ${path}`)
      captured[name] = value
    }
  }

  let capabilities: JsonMap = {}
  if (
    fixture.cases.some(
      (c) =>
        c.envelope?.requires !== undefined ||
        c.control !== undefined ||
        c.operations?.some((op) => op.control !== undefined) === true,
    )
  ) {
    const about = await post(stub, 'DESCRIBE CAPABILITIES', {})
    if ('error' in about || !isJsonMap(about.result) || !isJsonMap(about.result.supported) ||
        !isJsonMap(about.result.supported.registry)) throw new Error('missing capability declaration')
    capabilities = { ...about.result.supported, ...about.result.supported.registry }
  }
  const outcomes: Outcome[] = []
  for (const testCase of fixture.cases) outcomes.push(await runCase(stub, testCase, captured, capabilities))
  return outcomes
}

function bindSetupScalar(value: unknown, parameters: JsonMap): Json {
  if (typeof value === 'string' && /^:[A-Za-z_][A-Za-z0-9_]*$/.test(value)) {
    const key = value.slice(1)
    if (!Object.hasOwn(parameters, key)) {
      throw new FixtureSetupError(`unbound setup parameter ${value}`)
    }
    return parameters[key]!
  }
  return value as Json
}

/** A JSON Pointer into a raw result; `undefined` when the path is missing. */
function pointer(value: Json, path: string): Json | undefined {
  if (path === '') return value
  if (!path.startsWith('/')) throw new FixtureSetupError('capture requires a JSON Pointer')
  let current: Json | undefined = value
  for (const segment of path.slice(1).split('/')) {
    const key = segment.replace(/~1/g, '/').replace(/~0/g, '~')
    if (current === null || typeof current !== 'object' || !Object.hasOwn(current, key)) return undefined
    current = (current as JsonMap)[key]
  }
  return current
}

/**
 * `expect.result_contains` (KIP runner): objects match member by member, an
 * expected array needs a matching actual row per expected row, and scalars
 * match exactly. Extra members and rows are allowed.
 */
function contains(actual: unknown, expected: unknown): boolean {
  if (Array.isArray(expected)) {
    return Array.isArray(actual) && expected.every((row) => actual.some((a) => contains(a, row)))
  }
  if (expected !== null && typeof expected === 'object') {
    return actual !== null && typeof actual === 'object' && !Array.isArray(actual) &&
      Object.entries(expected).every(([key, value]) =>
        Object.hasOwn(actual, key) && contains((actual as Record<string, unknown>)[key], value))
  }
  return actual === expected
}

type Outcome =
  | { kind: 'pass'; name: string }
  | { kind: 'fail'; name: string; detail: string }
  | { kind: 'unbuilt'; name: string; detail: string }

type Flat =
  | { result: Json; statuses: ('succeeded' | 'no_effect')[] }
  | { error: { code: string; message: string } }

/**
 * Sends one command as a single-operation KIP request and flattens the answer.
 *
 * A KML operation answers with a receipt rather than a result; no fixture
 * asserts on a receipt's contents (they are engine truth — ids, sequences,
 * timestamps), so it flattens to `null`, and what the case is really pinning is
 * that the mutation was accepted at all.
 */
async function post(
  stub: DurableObjectStub<ConformanceKipDatabase>,
  command: string,
  params: JsonMap,
  extra: Record<string, unknown> = {},
  principal?: string,
): Promise<Flat> {
  return postBatch(stub, [{ command, parameters: params }], extra, principal)
}

type WireOperation = { command?: string; ast?: unknown; control?: unknown; language?: string; parameters?: JsonMap }

/** One case or batch member as the operation the wire carries. */
function wire(op: NonNullable<Case['operations']>[number], captured: JsonMap): WireOperation {
  if ([op.command, op.ast, op.control].filter((payload) => payload !== undefined).length !== 1) {
    throw new Error('an operation carries exactly one of command, ast and control')
  }
  const { params, ...payload } = op
  // A structured CONTROL payload binds no parameters.
  return payload.control !== undefined
    ? payload
    : { ...payload, parameters: { ...captured, ...params } as JsonMap }
}

/**
 * Sends operations as one KIP request and flattens the answer as KIP's runner
 * does: the top-level error, else the first operation error in order, else
 * the first result. A batch case therefore passes only when every operation
 * succeeded or the error it expects came first.
 */
async function postBatch(
  stub: DurableObjectStub<ConformanceKipDatabase>,
  operations: WireOperation[],
  extra: Record<string, unknown> = {},
  principal?: string,
): Promise<Flat> {
  const body = { kip: '2.0', operations, ...extra }
  const headers: Record<string, string> = { 'content-type': 'application/json' }
  if (principal !== undefined) headers['x-kip-principal'] = principal
  const response = await stub.fetch('https://kip-conformance/', {
    method: 'POST',
    headers,
    body: JSON.stringify(body),
  })
  return flatten(await response.json(), body.operations.length)
}

function flatten(envelope: unknown, count: number): Flat {
  if (!isJsonMap(envelope) || envelope.kip !== '2.0' || !Array.isArray(envelope.results))
    throw new Error('invalid KIP response envelope')
  const { status, results } = envelope
  if (status === 'outcome_unknown') throw new Error('execution outcome_unknown')
  if (!envelope.error && (results.length === 0 || results.length !== count))
    throw new Error(`expected ${count} operation results, got ${results.length}`)
  if (!results.every(isJsonMap)) throw new Error('invalid KIP operation result')
  const failed = results.find(op => op.error != null)
  const error = envelope.error ?? failed?.error
  if ((status === 'failed' || status === 'partial') && isJsonMap(error) && typeof error.code === 'string' &&
      (envelope.error || failed?.status === 'failed' || failed?.status === 'skipped' || failed?.status === 'rolled_back')) {
    return { error: { code: error.code, message: typeof error.message === 'string' ? error.message : '' } }
  }
  const statuses = results.map(op => op.status)
  if (status !== 'succeeded' || error || !statuses.every(s => s === 'succeeded' || s === 'no_effect')) {
    throw new Error('response did not establish success for every operation or return a KIP error')
  }
  return { result: results[0]!.result ?? null, statuses }
}

async function runCase(
  stub: DurableObjectStub<ConformanceKipDatabase>,
  testCase: Case,
  captured: JsonMap,
  capabilities: JsonMap,
): Promise<Outcome> {
  const { command, ast, control, language, params } = testCase
  const single = command !== undefined || ast !== undefined || control !== undefined
  if (single === (testCase.operations !== undefined)) {
    throw new Error('a case carries one operation or one operations batch')
  }
  checkResultOrder(testCase.expect.result as Json | undefined, testCase.ordered === true)
  const requires = testCase.envelope?.requires
  const required = Object.entries(isJsonMap(requires) ? requires : {}).filter(([, value]) => value === true)
  if (testCase.expect.check_requires && required.length === 0)
    throw new Error('check_requires needs a true request requirement')
  const missingRequires = required.some(([name]) => !Object.hasOwn(capabilities, name) || capabilities[name] === false)
  const servedControl = isJsonMap(capabilities.control_operations) && Array.isArray(capabilities.control_operations.actions)
    ? capabilities.control_operations.actions
    : null
  const controlUnserved = (payload: unknown): boolean => {
    const action = isJsonMap(payload) && typeof payload.action === 'string' && payload.action.length > 0 ? payload.action : null
    if (action === null) return false
    if (capabilities.control_operations === false) return true
    return servedControl !== null && !servedControl.includes(action)
  }
  const missingControl =
    controlUnserved(control) || (testCase.operations?.some((op) => controlUnserved(op.control)) ?? false)
  const missing = missingRequires || missingControl
  const expectedError = testCase.expect.check_requires && missing ? 'UnsupportedCapability' : testCase.expect.error
  const alternatives = testCase.expect.alternative_errors ?? []
  if (testCase.expect.alternative_errors !== undefined &&
      (!testCase.expect.error || testCase.expect.check_requires || !Array.isArray(alternatives) ||
       !alternatives.every(code => typeof code === 'string' && code.length > 0))) {
    throw new Error('alternative_errors requires an explicit expected error and a list of codes')
  }
  const shapes = testCase.expect.result_contains_any
  if (shapes !== undefined && (!Array.isArray(shapes) || shapes.length === 0)) {
    throw new Error('result_contains_any requires a nonempty list of partial results')
  }
  const operations = testCase.operations ?? [{ command, ast, control, language, params }]
  const expectedStatuses = testCase.expect.operation_statuses
  if (expectedStatuses !== undefined && (!Array.isArray(expectedStatuses) ||
      expectedStatuses.length !== operations.length || testCase.expect.error !== undefined ||
      expectedStatuses.some(s => s !== 'succeeded' && s !== 'no_effect'))) {
    throw new Error('operation_statuses needs one success status per operation and no expected error')
  }
  const outcome = await postBatch(
    stub,
    operations.map((op) => wire(op, captured)),
    testCase.envelope,
    testCase.principal,
  )

  if ('error' in outcome) {
    if (outcome.error.code === expectedError || alternatives.includes(outcome.error.code)) {
      return { kind: 'pass', name: testCase.name }
    }
    // A capability this engine has not built is a different fact from a wrong
    // answer, and the summary keeps them apart.
    if (
      outcome.error.code === 'UnsupportedCapability' &&
      expectedError !== 'UnsupportedCapability' && missing
    ) {
      return {
        kind: 'unbuilt',
        name: testCase.name,
        detail: outcome.error.message,
      }
    }
    if (expectedError === undefined) {
      return {
        kind: 'fail',
        name: testCase.name,
        detail: `expected a result, got ${outcome.error.code}: ${outcome.error.message}`,
      }
    }
    return {
      kind: 'fail',
      name: testCase.name,
      detail: `expected ${[expectedError, ...alternatives].join(' or ')}, got ${outcome.error.code}: ${outcome.error.message}`,
    }
  }

  if (expectedError !== undefined) {
    return {
      kind: 'fail',
      name: testCase.name,
      detail: `expected ${expectedError}, got a result: ${JSON.stringify(outcome.result)}`,
    }
  }
  if (expectedStatuses?.some((s, i) => outcome.statuses[i] !== s)) {
    return { kind: 'fail', name: testCase.name,
      detail: `expected operation statuses ${JSON.stringify(expectedStatuses)}, got ${JSON.stringify(outcome.statuses)}` }
  }
  const pass =
    (testCase.expect.result === undefined ||
      sameResult(outcome.result, testCase.expect.result as Json, testCase.ordered === true)) &&
    (testCase.expect.result_contains === undefined ||
      contains(outcome.result, testCase.expect.result_contains)) &&
    (shapes === undefined || shapes.some(shape => contains(outcome.result, shape)))
  return pass
    ? { kind: 'pass', name: testCase.name }
    : {
        kind: 'fail',
        name: testCase.name,
        detail: `expected ${JSON.stringify(testCase.expect)}, got ${JSON.stringify(outcome.result)}`,
      }
}

/**
 * Outcomes accumulated across the per-fixture tests.
 *
 * Each fixture runs exactly once: its cases share one accumulating database
 * (a mutation case sets up state a later read case queries), so running a
 * fixture twice would replay its setup against a Space that already has it.
 */
const UNBUILT: string[] = []
const PENDING: string[] = []
let PASSED = 0
let stopped = false

describe.sequential('KIP 2.0 conformance', () => {
  it('requires a confirmed outcome for every operation in a successful batch', () => {
    const first = { status: 'succeeded', result: [1] }
    const envelope = { kip: '2.0', status: 'succeeded', results: [first, { status: 'no_effect' }] }
    expect(flatten(envelope, 2)).toEqual({ result: [1], statuses: ['succeeded', 'no_effect'] })
    expect(() => flatten({ ...envelope, results: [first] }, 2)).toThrow('expected 2 operation results')
    expect(() => flatten({ ...envelope, status: 'outcome_unknown' }, 2)).toThrow('outcome_unknown')
    expect(() => flatten({ ...envelope, results: [first, { status: 'skipped' }] }, 2)).toThrow('every operation')
  })

  it('runs the same fixtures the reference engine runs', () => {
    // A shrinking suite is a silent loss of coverage; the generator reads the
    // fixture directory, so a bad path shows up here first.
    expect(FIXTURES.length).toBeGreaterThanOrEqual(30)
    expect(CASE_COUNT).toBeGreaterThanOrEqual(491)
  })

  for (const fixture of FIXTURES) {
    it(fixture.name, async (ctx) => {
      if (stopped) ctx.skip('an earlier fixture received an uncertain response or was invalid')
      let outcomes: Outcome[]
      try {
        outcomes = await runFixture(fixture)
      } catch (error) {
        stopped = !(error instanceof FixtureSetupError)
        throw error
      }
      for (const outcome of outcomes) {
        if (outcome.kind === 'pass') PASSED += 1
        else if (outcome.kind === 'unbuilt') {
          UNBUILT.push(`${fixture.name} / ${outcome.name}`)
        }
      }
      const failures = outcomes
        .filter((o) => o.kind === 'fail')
        .map((f) => `${f.name}: ${'detail' in f ? f.detail : ''}`)
      // A pending fixture has been verified by no engine yet (KIP engine-suite
      // README): its failures are reported, and its passes are new evidence.
      if (fixture.status === 'pending_engine') {
        PENDING.push(...failures.map((f) => `${fixture.name} / ${f}`))
        return
      }
      expect(failures, `${fixture.name} disagrees with the reference engine`).toEqual([])
    })
  }

  it('accounts for every case, as passed or as not built', () => {
    // Nothing falls between the two: a case that fails for a reason other than
    // "not built" already failed its fixture above, so reaching here means the
    // whole suite is accounted for.
    expect(PASSED + UNBUILT.length + PENDING.length).toBe(CASE_COUNT)
    expect(PENDING, 'pending-engine fixtures this engine does not pass yet').toEqual([])

    // The list rather than a count, so a *new* gap cannot hide inside a number
    // that happens to match.
    expect(UNBUILT).toEqual([])
  })
})
