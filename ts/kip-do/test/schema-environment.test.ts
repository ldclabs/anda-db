import releasedBundles from '../../../fixtures/kip-bundled-revisions.json'
import { env, runInDurableObject } from 'cloudflare:test'
import { describe, expect, it } from 'vitest'
import { CognitiveNexus } from '../src/nexus.js'
import {
  BUNDLED_PACKAGES,
  COGNITIVE_MEMORY,
  SchemaEnvironment,
  emptyLock,
  type SchemaPackage,
} from '../src/schema/index.js'

const PROFILE = 'kip://profiles/cognitive-memory'
const PACKAGE = `${PROFILE}@2.0.0`
const QUERY = 'FIND(?p.name) WHERE { ?p CONCEPT {type: "Human"} }'

/** Applies a JSON Merge Patch (RFC 7396): what differed in a released `definitions`. */
function mergePatch(target: Record<string, unknown>, patch: Record<string, unknown>): void {
  for (const [name, value] of Object.entries(patch)) {
    if (value === null) delete target[name]
    else if (typeof value === 'object' && !Array.isArray(value)) {
      mergePatch((target[name] ??= {}) as Record<string, unknown>, value as Record<string, unknown>)
    } else target[name] = value
  }
}

describe('immutable Schema Environments', () => {
  it('keeps caller edits out of cached queries until the lock is activated', async () => {
    await runInDurableObject(env.KIP_DB.getByName('schema-lock-ownership'), (_instance, state) => {
      const nexus = CognitiveNexus.connect(state.storage)
      nexus.activatePackages([COGNITIVE_MEMORY])
      nexus.execute('CREATE CONCEPT ?p { TYPE "Person" NAME "Ada" }')
      const lock = structuredClone(nexus.environment().lock)
      lock.aliases.Human = `${PACKAGE}/Person`
      const original = nexus.ensureSchema(lock)
      const seq = nexus.store.currentSeq(nexus.space)

      // Reuse the host's configuration object to prepare its next activation.
      // No Human lookup has warmed the symbol cache yet.
      lock.aliases.Human = `${PACKAGE}/Skill`
      expect(nexus.environment()).toBe(original)
      expect(nexus.query(QUERY)).toEqual(['Ada'])
      expect(nexus.store.currentSeq(nexus.space)).toBe(seq)
      expect(CognitiveNexus.connect(state.storage).query(QUERY)).toEqual(['Ada'])

      const next = nexus.ensureSchema(lock)
      expect(next.version).toBe(original.version + 1)
      expect(nexus.query(QUERY)).toEqual([])
      expect(nexus.environmentAt(nexus.space, original.version).resolveSymbolText('ConceptType', 'Human', 'read'))
        .toBe(`${PACKAGE}/Person`)
    })
  })

  it('protects nested values exposed by a cached environment', async () => {
    await runInDurableObject(env.KIP_DB.getByName('schema-environment-returns'), (_instance, state) => {
      const nexus = CognitiveNexus.connect(state.storage)
      const resolved = nexus.activatePackages([COGNITIVE_MEMORY])
      nexus.execute('CREATE CONCEPT ?p { TYPE "Person" NAME "Ada" }')

      expect(() => { resolved.lock.states[PROFILE] = 'quarantined' }).toThrow(TypeError)
      expect(() => { Object.assign(resolved, { lock: emptyLock() }) }).toThrow(TypeError)
      const artifact = resolved.artifact(PACKAGE)!
      expect(() => { delete artifact.definitions!.concept_types!.Person }).toThrow(TypeError)
      const symbol = resolved.resolveSymbol('ConceptType', 'Person', 'read')
      expect(() => { symbol.name = 'Skill' }).toThrow(TypeError)
      expect(() => { symbol.package.version.major = 99 }).toThrow(TypeError)
      expect(() => {
        resolved.definitionPackage(symbol)!.definitions!.concept_types!.Person!.description = 'changed'
      }).toThrow(TypeError)

      expect(nexus.environment()).toBe(resolved)
      expect(nexus.query('FIND(?p.name) WHERE { ?p CONCEPT {type: "Person"} }')).toEqual(['Ada'])
    })
  })

  it('owns package snapshots without freezing the host artifacts', () => {
    const artifact = structuredClone(COGNITIVE_MEMORY)
    const lock = emptyLock()
    lock.packages[PROFILE] = '2.0.0'
    lock.states[PROFILE] = 'active'
    const resolved = SchemaEnvironment.resolve(1, lock, new Map([[PACKAGE, artifact]]))

    delete artifact.definitions!.concept_types!.Person
    expect(resolved.resolveSymbolText('ConceptType', 'Person', 'read')).toBe(`${PACKAGE}/Person`)
    lock.states[PROFILE] = 'quarantined'
    expect(resolved.state(PROFILE)).toBe('active')
  })

  it.each(releasedBundles)('upgrades the bundled packages from KIP $kip', async (release) => {
    const GENERAL = BUNDLED_PACKAGES.find((p) => p.manifest?.package_id === 'kip://domains/general')!
    const releasedProfile = structuredClone(COGNITIVE_MEMORY)
    mergePatch(releasedProfile.definitions as unknown as Record<string, unknown>, release.definitions)
    const pins: Record<string, string | undefined> = release.schema_pins
    for (const pin of releasedProfile.manifest!.validation_schemas as { id: string; content_digest: string }[]) {
      pin.content_digest = pins[pin.id] ?? pin.content_digest
    }
    releasedProfile.integrity!.content_digest = release.memory
    const releasedGeneral = structuredClone(GENERAL)
    releasedGeneral.dependencies![1]!.content_digest = release.memory
    releasedGeneral.integrity!.content_digest = release.general

    await runInDurableObject(env.KIP_DB.getByName(`bundled-upgrade-${release.kip}`), (_instance, state) => {
      // The test object bootstrapped the current bundle on construction; put
      // the released rows in its place.
      const GENERAL_REF = 'kip://domains/general@1.0.0'
      for (const ref of [PACKAGE, GENERAL_REF]) {
        state.storage.sql.exec('DELETE FROM schema_packages WHERE package_ref = ?', ref)
      }
      const released = CognitiveNexus.connect(state.storage, { installBundled: false })
      // Installing verifies each declared digest against the bytes, so these
      // are the released revisions, not look-alikes.
      released.installPackage(releasedProfile as SchemaPackage, 'bundled')
      released.installPackage(releasedGeneral as SchemaPackage, 'bundled')
      expect(() => released.installPackage(COGNITIVE_MEMORY, 'bundled')).toThrowError(/different content/)

      const nexus = CognitiveNexus.connect(state.storage)
      nexus.activatePackages([COGNITIVE_MEMORY, GENERAL])
      expect(nexus.store.packageByRef(PACKAGE)?.declared_digest).toBe(COGNITIVE_MEMORY.integrity!.content_digest)
      expect(nexus.store.packageByRef(GENERAL_REF)?.declared_digest)
        .toBe(GENERAL.integrity!.content_digest)
    })
  })

  it('leaves an unlisted revision of a bundled reference refused', async () => {
    await runInDurableObject(env.KIP_DB.getByName('bundled-unlisted'), (_instance, state) => {
      const other = structuredClone(COGNITIVE_MEMORY)
      other.definitions!.predicates = {}
      delete other.integrity
      state.storage.sql.exec('DELETE FROM schema_packages WHERE package_ref = ?', PACKAGE)
      CognitiveNexus.connect(state.storage, { installBundled: false }).installPackage(other, 'test')
      expect(() => CognitiveNexus.connect(state.storage)).toThrowError(/different content/)
    })
  })
})
