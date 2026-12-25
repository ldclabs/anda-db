import { describe, expect, it } from 'vitest'
import {
  initSync,
  parse as wasmParse,
  error_catalog as wasmErrorCatalog,
} from '../vendor/anda_kip_wasm/anda_kip_wasm.js'
import wasmModule from '../vendor/anda_kip_wasm/anda_kip_wasm_bg.wasm'
import CORPUS from './oracle/corpus.generated.js'
import { parseAst, parseKip } from '../src/kip/parser.js'
import {
  KIP_ERROR_CODES,
  KIP_ERROR_REGISTRY,
} from '../src/errors.generated.js'

/**
 * Differential test against the reference grammar.
 *
 * This engine parses with `@ldclabs/kip-lang`; `rs/anda_cognitive_nexus`
 * parses with `anda_kip`. Nothing structural forces those two to agree on what
 * a command means anymore — this test is what does. `rs/anda_kip` compiled to
 * WebAssembly is the oracle: it is not shipped, it is a devDependency of this
 * file, rebuilt with `pnpm run build:oracle-wasm`.
 *
 * A failure here is a divergence between the two KIP engines, which is the
 * most expensive kind of bug this project can have: the same command would
 * succeed on one deployment and fail on the other, or worse, mean two
 * different things.
 */

initSync({ module: wasmModule as WebAssembly.Module })

type Outcome =
  | { ok: unknown }
  | { error: { code: string; message: string } }

function reference(source: string): Outcome {
  try {
    return JSON.parse(wasmParse(source)) as Outcome
  } catch (err) {
    return { error: { code: 'THROW', message: String(err) } }
  }
}

/**
 * Structural equality, ignoring object key order.
 *
 * serde emits fields alphabetically and `lower` emits them in declaration
 * order; both are the same AST. Key *presence* still matters — an omitted
 * `expect_version` is not the same command as one set to `undefined`.
 */
function sameShape(a: unknown, b: unknown): boolean {
  if (a === b) return true
  if (typeof a !== typeof b) return false
  if (a === null || b === null) return false
  if (Array.isArray(a) || Array.isArray(b)) {
    if (!Array.isArray(a) || !Array.isArray(b) || a.length !== b.length) {
      return false
    }
    return a.every((item, i) => sameShape(item, b[i]))
  }
  if (typeof a !== 'object') return false
  const left = a as Record<string, unknown>
  const right = b as Record<string, unknown>
  const keys = Object.keys(left)
  if (keys.length !== Object.keys(right).length) return false
  return keys.every(
    (key) =>
      Object.prototype.hasOwnProperty.call(right, key) &&
      sameShape(left[key], right[key]),
  )
}

/** Key-sorted JSON, so a reported difference is readable. */
function canonical(value: unknown): string {
  return JSON.stringify(value, (_key, v) =>
    v && typeof v === 'object' && !Array.isArray(v)
      ? Object.fromEntries(Object.entries(v).sort(([x], [y]) => (x < y ? -1 : 1)))
      : v,
  )
}

function engine(source: string): Outcome {
  try {
    return { ok: parseKip(source) }
  } catch (err) {
    const e = err as { code?: string; message: string }
    return { error: { code: e.code ?? 'THROW', message: e.message } }
  }
}

describe('parser oracle', () => {
  it('has a corpus worth trusting', () => {
    // A shrinking corpus is a silent loss of coverage: the generator walks the
    // Rust sources and tests, so a bad path or a renamed directory shows up
    // here first.
    expect(CORPUS.length).toBeGreaterThan(500)
    const accepted = CORPUS.filter((c) => 'ok' in reference(c)).length
    expect(accepted).toBeGreaterThan(350)
    // Negative cases are the point of harvesting the Rust tests; without them
    // the oracle only proves the two parsers agree on valid input.
    expect(CORPUS.length - accepted).toBeGreaterThan(150)
  })

  it('agrees with the reference grammar on every command in the corpus', () => {
    const astDiffers: string[] = []
    const overAccepted: string[] = []
    const overRejected: string[] = []

    for (const source of CORPUS) {
      const expected = reference(source)
      const actual = engine(source)

      if ('ok' in expected && 'ok' in actual) {
        if (!sameShape(expected.ok, actual.ok)) {
          astDiffers.push(
            `${source}\n  reference: ${canonical(expected.ok)}\n  engine:    ${canonical(actual.ok)}`,
          )
        }
      } else if ('ok' in actual) {
        overAccepted.push(source)
      } else if ('ok' in expected) {
        overRejected.push(`${source}\n  engine: ${actual.error.message}`)
      }
    }

    expect(
      { astDiffers, overAccepted, overRejected },
      'the two KIP engines disagree about what these commands mean',
    ).toEqual({ astDiffers: [], overAccepted: [], overRejected: [] })
  })

  it('admits every executable AST the corpus lowers to, meaning what its text means', () => {
    // §73.2: `Operation.ast` is the tree a command lowers to. It is admitted by
    // spelling it as text again, so a construct the renderer cannot spell — or
    // spells as something else — shows up here.
    const differs: string[] = []
    let admitted = 0
    for (const source of CORPUS) {
      const parsed = engine(source)
      if (!('ok' in parsed)) continue
      // As it arrives over the wire: plain JSON.
      const supplied = JSON.parse(JSON.stringify(parsed.ok)) as unknown
      try {
        const again = parseAst(supplied)
        if (sameShape(again, supplied)) admitted += 1
        else differs.push(`${source}\n  supplied: ${canonical(supplied)}\n  admitted: ${canonical(again)}`)
      } catch (err) {
        differs.push(`${source}\n  refused: ${(err as Error).message}`)
      }
    }
    expect(differs).toEqual([])
    expect(admitted).toBeGreaterThan(350)
  })

  it('refuses an executable AST no text could have produced', () => {
    const kql = (over: object) => ({
      Kql: {
        ...(parseKip('FIND(?a) WHERE { ?a {type: "Person"} }') as { Kql: object }).Kql,
        ...over,
      },
    })
    const variable = (name: string) => ({ find_clause: { expressions: [{ Variable: { var: name, path: [] } }] } })
    for (const [what, ast] of Object.entries({
      'a name that closes the clause': kql(variable('a) WHERE { } TRANSITION')),
      'an unknown member': kql({ surprise: true }),
      'a missing member': { Kql: {} },
      'two commands': { ...kql({}), Meta: 'Protocol' },
      'a CONTROL operation': { Control: { action: 'read_exposures' } },
      'no command': null,
    })) {
      expect(() => parseAst(ast), what).toThrowError()
      try {
        parseAst(ast)
      } catch (err) {
        expect(KIP_ERROR_CODES, what).toContain((err as { code: string }).code)
        expect((err as { code: string }).code, what).not.toBe('InternalError')
      }
    }
  })

  it('rejects a parse failure with a KIP code, not a bare throw', () => {
    for (const source of CORPUS) {
      if ('ok' in reference(source)) continue
      const actual = engine(source)
      expect('error' in actual && actual.error.code).not.toBe('THROW')
      if ('error' in actual) {
        expect(KIP_ERROR_CODES).toContain(actual.error.code)
      }
    }
  })

  it('carries the reference registry verbatim', () => {
    // `src/errors.generated.ts` is produced from this same catalog, so on its
    // own this only proves the generator ran. What it does catch is a stale
    // checkout: the committed table against the grammar the suite actually
    // links, which is the pair that has to agree for `hint` and `retry` to
    // mean the same thing on both engines.
    const catalog = JSON.parse(wasmErrorCatalog()) as {
      code: string
      category: string
      retry: string
      hint: string
    }[]
    expect(catalog.map((e) => e.code)).toEqual([...KIP_ERROR_CODES])
    for (const entry of catalog) {
      expect(KIP_ERROR_REGISTRY[entry.code as never]).toEqual({
        category: entry.category,
        retry: entry.retry,
        hint: entry.hint,
      })
    }
  })
})
