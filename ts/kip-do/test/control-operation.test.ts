import { env, runInDurableObject } from 'cloudflare:test'
import { describe, expect, it } from 'vitest'
import type { CognitiveNexus, Session } from '../src/nexus.js'
import type { KipDatabase, KipResponse, KipResult } from '../src/durable-object.js'
import type { ControlOperation } from '../src/control-operation.js'
import { KipError } from '../src/errors.js'
import { SYSTEM_PRINCIPAL, principalAuth } from '../src/governance/index.js'
import type { JsonMap } from '../src/json.js'

/**
 * Structured CONTROL operations (Spec §73.2) as a host sends them.
 *
 * @see rs/anda_cognitive_nexus/tests/control_operation.rs — the same cases
 */

type Stub = DurableObjectStub<KipDatabase>
const db = (name: string): Stub => env.KIP_DB.getByName(`control-${name}`) as unknown as Stub

async function send(stub: Stub, operation: object, extra: object = {}, path = ''): Promise<KipResponse> {
  const response = await stub.fetch(`https://kip-control/${path}`, {
    method: 'POST',
    body: JSON.stringify({ kip: '2.0', operations: [operation], ...extra }),
  })
  return (await response.json()) as KipResponse
}

const control = (stub: Stub, payload: object, extra: object = {}, path = '') =>
  send(stub, { language: 'CONTROL', control: payload }, extra, path)

async function ok(stub: Stub, command: string, parameters: JsonMap = {}): Promise<KipResult> {
  const response = await send(stub, { command, parameters })
  expect(response.status, JSON.stringify(response)).toBe('succeeded')
  return response.results[0]!
}

const refused = (response: KipResponse): string | undefined =>
  (response.error ?? response.results.find((op) => op.error !== undefined)?.error)?.code

const seq = async (stub: Stub) => ((await ok(stub, 'DESCRIBE SPACE')).result as JsonMap).seq as number

async function person(stub: Stub, key: string): Promise<string> {
  const result = await ok(
    stub,
    'UPSERT CONCEPT ?p { MATCH {type: "Person", key: :key} SET FIELDS {name: :key} }',
    { key },
  )
  return result.extensions!['kip-do/outcome']!.handles.p!
}

const quarantine = (key: string, quarantined: boolean) => ({
  action: 'set_quarantine' as const,
  target_ref: { type: 'Person', key },
  quarantined,
})
const keyed = (key: string) => ({ execution: { mode: 'independent', idempotency_key: key } })

const inside = (stub: Stub, body: (nexus: CognitiveNexus) => void) =>
  runInDurableObject(stub, (instance) => body((instance as unknown as { nexus: CognitiveNexus }).nexus))

function agent(nexus: CognitiveNexus, id: string, actions: string[]): Session {
  const gov = nexus.store.governance
  gov.ensurePrincipal({ principal_id: id })
  gov.createGrant({ space_id: nexus.space, grantee_principal: id, actions }, SYSTEM_PRINCIPAL)
  return nexus.session(principalAuth(id))
}

function codeOf(run: () => unknown): string {
  try {
    run()
  } catch (err) {
    return KipError.from(err).code
  }
  return 'no error'
}

describe('structured CONTROL operations', () => {
  it('answers a resend from the first commit and writes nothing again', async () => {
    const stub = db('replay')
    const alice = await person(stub, 'alice')
    const before = await seq(stub)
    const guarded = { ...keyed('hold-1'), preconditions: { space_seq: before } }
    const first = await control(stub, quarantine('alice', true), guarded)
    expect(first.results[0]).toMatchObject({
      status: 'succeeded',
      result: { target_ref: { id: alice }, quarantined: true },
      receipt: { status: 'committed', transaction_class: 'governance', space_seq: before + 1 },
    })
    expect(first.results[0]!.result).toEqual({ target_ref: { id: alice }, quarantined: true })

    const after = await seq(stub)
    const replay = await control(stub, quarantine('alice', true), guarded)
    expect(replay.status, JSON.stringify(replay)).toBe('succeeded')
    expect(replay.results[0]!.result).toEqual(first.results[0]!.result)
    expect(replay.results[0]!.receipt).toEqual(first.results[0]!.receipt)
    expect(refused(await control(stub, quarantine('alice', false), {
      ...guarded, ...keyed('release-1'),
    }))).toBe('PreconditionFailed')
    expect(await seq(stub)).toBe(after)

    // The key names one intent. Another payload under it is a different one.
    expect(refused(await control(stub, quarantine('alice', false), guarded))).toBe('IdempotencyConflict')
  })

  it('reports work already done as no_effect and takes no sequence', async () => {
    const stub = db('no-effect')
    await person(stub, 'alice')
    await person(stub, 'bob')
    await control(stub, quarantine('alice', true))
    const held = await seq(stub)
    const receipts = []
    for (const extra of [{}, keyed('again'), keyed('again')]) {
      const again = await control(stub, quarantine('alice', true), extra)
      expect(again.results[0]!.status).toBe('no_effect')
      expect(again.results[0]!.receipt!.transaction_class).toBe('governance')
      expect(again.results[0]!.receipt!.space_seq).toBeUndefined()
      receipts.push(again.results[0]!.receipt)
    }
    expect(receipts[2]).toEqual(receipts[1])
    // Releasing what is not held is done already, whatever else it is.
    expect((await control(stub, quarantine('bob', false))).results[0]!.status).toBe('no_effect')
    expect(await seq(stub)).toBe(held)
  })

  it('needs its own permission and says nothing of hidden elements', async () => {
    const stub = db('permission')
    await person(stub, 'alice')
    await control(stub, quarantine('alice', true), keyed('hold-1'))
    await inside(stub, (nexus) => {
      const reader = agent(nexus, 'kip:principal:reader', ['read', 'archive'])
      // Not even as a replay of someone else's hold.
      expect(codeOf(() => reader.control(quarantine('alice', true), 'hold-1'))).toBe('NotAuthorized')
      expect(codeOf(() => reader.control({ action: 'read_exposures' }))).toBe('NotAuthorized')
      expect(
        codeOf(() => reader.control({ action: 'promote_draft', kind: 'ConceptType', from: 'A', to: 'B' })),
      ).toBe('NotAuthorized')

      const blind = agent(nexus, 'kip:principal:blind', ['quarantine'])
      expect(codeOf(() => blind.control(quarantine('alice', true)))).toBe('NotFoundOrNotVisible')
      expect(codeOf(() => blind.control(quarantine('nobody', true)))).toBe('NotFoundOrNotVisible')
    })
  })

  it('honours preconditions and the read-only path', async () => {
    const stub = db('preconditions')
    await person(stub, 'alice')
    expect(refused(await control(stub, quarantine('alice', true), { preconditions: { space_seq: 0 } }))).toBe(
      'PreconditionFailed',
    )
    expect(refused(await control(stub, quarantine('alice', true), {}, 'readonly'))).toBe('ReadonlyViolation')
    expect((await control(stub, { action: 'read_exposures' }, {}, 'readonly')).results[0]!.result).toEqual({
      entries: [],
      next_cursor: null,
      cursor: null,
    })
  })

  it('refuses an action it does not serve as an unsupported capability', async () => {
    const stub = db('unserved')
    const { supported } = (await ok(stub, 'DESCRIBE CAPABILITIES')).result as { supported: { registry: JsonMap } }
    expect(supported.registry.exec_ast).toBe(true)
    expect(supported.registry.control_operations).toEqual({
      actions: ['repair_recording', 'read_exposures', 'promote_draft', 'set_quarantine'],
    })
    expect(refused(await control(stub, { action: 'erasure_plan', plan: { plan_id: 'p' } }))).toBe(
      'UnsupportedCapability',
    )
  })

  it('rejects ambiguous RPC payloads before running a control operation', async () => {
    const stub = db('rpc-payload')
    await person(stub, 'alice')
    const before = await seq(stub)
    const mixed = { command: 'DESCRIBE SPACE', control: quarantine('alice', true) }
    await runInDurableObject(stub, (database: KipDatabase) => {
      expect(database.executeKip(mixed).error?.code).toBe('InvalidRequestEnvelope')
      expect(database.executeKipBatch([mixed])[0]!.error?.code).toBe('InvalidRequestEnvelope')
      expect(database.executeKip({}).error?.code).toBe('InvalidRequestEnvelope')
    })
    expect(await seq(stub)).toBe(before)
  })

  it('refuses a malformed payload with the request, before anything runs', async () => {
    const stub = db('envelope')
    const before = await seq(stub)
    const read = { action: 'read_exposures' }
    for (const operation of [
      {},
      { command: 'DESCRIBE PRIMER', control: read },
      { command: '  ' },
      { ast: null },
      { ast: 'not-an-object' },
      { control: { action: 'grant_everything' } },
      { control: { ...read, limit: 0 } },
      { control: { ...read, surprise: 1 } },
      { control: { action: 'erasure_plan', plan: 'all' } },
      { control: { action: 'erasure_plan', plan: {}, surprise: 1 } },
      { control: { ...quarantine('alice', true), target_ref: { type: 'Person' } } },
      { language: 'SQL', command: 'DESCRIBE PRIMER' },
    ]) {
      const response = await send(stub, operation)
      expect(refused(response), JSON.stringify(operation)).toBe('InvalidRequestEnvelope')
      expect(response.results).toEqual([])
    }
    // §73.1: what was sent decides; a label that disagrees is an error.
    expect(refused(await send(stub, { language: 'KQL', control: read }))).toBe('LanguageMismatch')
    expect(refused(await send(stub, { language: 'CONTROL', command: 'DESCRIBE PRIMER' }))).toBe('LanguageMismatch')
    expect(await seq(stub)).toBe(before)
  })

  it('reads exposures in pages from a sequence', async () => {
    const stub = db('exposures')
    const alice = await person(stub, 'alice')
    for (const key of ['bob', 'carol', 'dave']) await person(stub, key)
    await inside(stub, (nexus) => {
      for (const snapshot_seq of [1, 2, 3, 4]) {
        nexus.systemSession().recordExposures([{ element_id: alice, exposure: 'retrieved', snapshot_seq }])
      }
    })
    const seen: unknown[] = []
    let cursor: string | null = null
    do {
      const payload: ControlOperation = {
        action: 'read_exposures',
        after_seq: 1,
        limit: 2,
        ...(cursor === null ? {} : { cursor }),
      }
      const page = (await control(stub, payload)).results[0]!.result as JsonMap
      seen.push(...(page.entries as JsonMap[]).map((entry) => entry.snapshot_seq))
      cursor = page.next_cursor as string | null
    } while (cursor !== null)
    expect(seen).toEqual([2, 3, 4])
  })

  it('replays a recording repair by key and by content', async () => {
    const stub = db('repair')
    await ok(stub, 'DEFINE PREDICATE "diet" {description: "What the subject eats."}')
    const digest = `sha256:${'5ca1ab1e'.repeat(8)}`
    const seeded = await ok(
      stub,
      `MUTATE {
        CREATE CONCEPT ?alice { TYPE "Person" NAME "Alice" }
        CREATE EVIDENCE ?msg { SET FIELDS {evidence_class: "message", payload: "I am not vegetarian.",
          content_digest: :digest, observed_at: "2026-01-01T00:00:00.000Z"} }
        ASSERT ?wrong (?alice, "diet", "vegetarian") {
          by: ?alice, mode: "stated", at: "2026-01-01T00:00:00.000Z", evidence: ?msg
        }
      }`,
      { digest },
    )
    const { msg, wrong } = seeded.extensions!['kip-do/outcome']!.handles as { msg: string; wrong: string }
    const [version] = (await ok(stub, 'FIND(?a._system.version) WHERE { ?a ASSERTION {id: :id} }', { id: wrong }))
      .result as number[]
    const payload = {
      action: 'repair_recording',
      repair: {
        source_ref: msg,
        source_digest: digest,
        source_locator: 'bytes=0-19',
        reason: 'extraction_error',
        expected_versions: { [wrong]: version },
        invalidated_refs: [wrong],
        replacement_refs: [],
      },
    }
    const first = await control(stub, payload, keyed('repair-1'))
    expect(first.status, JSON.stringify(first)).toBe('succeeded')
    expect(first.results[0]!.receipt!.transaction_class).toBe('governance')
    expect(first.results[0]!.result).toEqual({
      repair_ref: expect.any(String),
      invalidated_refs: [wrong],
      replacement_refs: [],
    })
    const after = await seq(stub)
    const replay = await control(stub, payload, keyed('repair-1'))
    expect(replay.results[0]!.result).toEqual(first.results[0]!.result)
    expect(replay.results[0]!.receipt!.tx_id).toBe(first.results[0]!.receipt!.tx_id)
    // The same repair under another key is already on record (§57.8).
    const again = await control(stub, payload, keyed('repair-2'))
    expect(again.results[0]).toMatchObject({ status: 'no_effect', result: first.results[0]!.result })
    expect(await seq(stub)).toBe(after)
  })
})

describe('an executable AST in place of text', () => {
  it('writes once under a key whichever form the resend takes', async () => {
    const stub = db('ast')
    const { parseKip } = await import('../src/kip/parser.js')
    const text = 'MUTATE { CREATE CONCEPT ?a { TYPE "Person" NAME "Alice" } CREATE CONCEPT ?b { TYPE "Person" NAME :name } }'
    const ast = parseKip(text)
    const parameters = { name: 'Bob' }
    const first = await send(stub, { language: 'KML', ast, parameters }, keyed('write-1'))
    expect(first.status, JSON.stringify(first)).toBe('succeeded')
    const replay = await send(stub, { command: text, parameters }, keyed('write-1'))
    expect(replay.results[0]!.receipt!.tx_id).toBe(first.results[0]!.receipt!.tx_id)
    expect((await ok(stub, 'FIND(?p.name) WHERE { ?p {type: "Person"} } ORDER BY ?p.name ASC')).result).toEqual([
      'Alice',
      'Bob',
    ])
    expect(refused(await send(stub, { language: 'KQL', ast, parameters }))).toBe('LanguageMismatch')
    expect(refused(await send(stub, { ast, parameters }, {}, 'readonly'))).toBe('ReadonlyViolation')
  })
})
