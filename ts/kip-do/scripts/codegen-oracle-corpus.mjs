#!/usr/bin/env node
/**
 * Builds the differential corpus for `test/parser-oracle.test.ts`.
 *
 * The oracle is only as good as what it is fed, so the corpus is harvested
 * from everything in the repository that already encodes what a KIP command
 * means: the cross-engine conformance fixtures, and every KIP literal in the
 * Rust parser's and engine's own tests — which is where the negative cases
 * live, the malformed commands somebody once had to fix a bug for.
 *
 * Harvesting beats hand-writing here: a case added to the Rust tests joins the
 * TypeScript oracle on the next regeneration, with nobody remembering to do it.
 *
 * Tests run inside workerd, which has no filesystem, so the result is inlined
 * into TypeScript. Regenerate and commit whenever the Rust tests or the
 * fixtures change.
 */
import { readFileSync, readdirSync, writeFileSync } from 'node:fs'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'

const here = dirname(fileURLToPath(import.meta.url))
const pkgRoot = dirname(here)
const repoRoot = join(pkgRoot, '..', '..')

/**
 * What can begin a KIP 2.0 command.
 *
 * `SET` is qualified because it only starts a statement as `SET RETENTION`;
 * bare `SET FIELDS { … }` is a clause fragment, and admitting it would fill
 * the corpus with text that is *correctly* rejected by both parsers for a
 * reason the comparison is not about.
 */
const STARTS_A_COMMAND =
  /^\s*(FIND|MUTATE|CREATE|UPSERT|ENSURE|ASSERT|UPDATE|RETRACT|SUPERSEDE|CORRECT|TRANSITION|SET\s+RETENTION|ARCHIVE|TOMBSTONE|PURGE|MERGE|DESCRIBE|LIST|SEARCH|VERIFY|VALIDATE|PREVIEW|HISTORY|CHANGES|SNAPSHOT|EXPORT)\b/

const commands = new Set()

/** Every `*.rs` file under a directory, recursively. */
function rustFiles(dir) {
  const out = []
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const path = join(dir, entry.name)
    if (entry.isDirectory()) out.push(...rustFiles(path))
    else if (entry.name.endsWith('.rs')) out.push(path)
  }
  return out
}

for (const crate of ['anda_kip', 'anda_cognitive_nexus']) {
  const root = join(repoRoot, 'rs', crate)
  for (const dir of ['src', 'tests']) {
    let files
    try {
      files = rustFiles(join(root, dir))
    } catch {
      continue
    }
    for (const file of files) {
      const source = readFileSync(file, 'utf8')
      // Raw strings hold the multi-line commands; ordinary literals hold the
      // one-liners, mostly negative cases.
      for (const m of source.matchAll(/r#"([\s\S]*?)"#/g)) {
        if (STARTS_A_COMMAND.test(m[1])) commands.add(m[1].trim())
      }
      // Consume Rust's backslash-newline continuations too. Otherwise a
      // closing quote can swallow the opening quote of the next command.
      for (const m of source.matchAll(/"((?:[^"\\]|\\.)*)"/gs)) {
        let text
        try {
          text = JSON.parse(`"${m[1]}"`)
        } catch {
          continue
        }
        if (text.length > 12 && STARTS_A_COMMAND.test(text)) {
          commands.add(text.trim())
        }
      }
    }
  }
}

/** Adds one fixture command; a host step such as `record_exposures` has none. */
function harvest(command) {
  if (command) commands.add(command.trim())
}

const fixtureDir = join(repoRoot, 'fixtures', 'kip-conformance-2.0')
for (const name of readdirSync(fixtureDir).filter((f) => f.endsWith('.json') && f !== 'manifest.json')) {
  const fixture = JSON.parse(readFileSync(join(fixtureDir, name), 'utf8'))
  for (const setup of fixture.setup ?? []) harvest(typeof setup === 'string' ? setup : setup.command)
  for (const testCase of fixture.cases ?? []) {
    harvest(testCase.command)
    for (const operation of testCase.operations ?? []) harvest(operation.command)
  }
}

const sorted = [...commands].sort()

const out = `/**
 * Differential corpus — GENERATED FILE, DO NOT EDIT.
 *
 * Regenerate with \`pnpm run codegen:oracle-corpus\`.
 * Sources: the \`rs/anda_kip\` and \`rs/anda_cognitive_nexus\` sources and
 * tests, and fixtures/kip-conformance-2.0.
 */

const CORPUS: readonly string[] = [
${sorted.map((c) => `  ${JSON.stringify(c)},`).join('\n')}
]

export default CORPUS
`

const target = join(pkgRoot, 'test', 'oracle', 'corpus.generated.ts')
writeFileSync(target, out)
console.log(`wrote ${target} (${sorted.length} commands)`)
