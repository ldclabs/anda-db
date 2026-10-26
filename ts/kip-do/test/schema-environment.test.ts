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

  it('upgrades the bundled revisions an earlier release installed', async () => {
    // The draft revises the bundled packages without a version bump. An object
    // 0.14.0 bootstrapped holds the old bytes, and every construction installs
    // the bundle again, so without the upgrade that object never constructs.
    const GENERAL = BUNDLED_PACKAGES.find((p) => p.manifest?.package_id === 'kip://domains/general')!
    const RELEASED = 'sha256:734aa0fd93b6258d433a6f71915d9d5118552e2ea0458a3050d368dcfcc1d1b3'
    // 0.14.0's revision: the current bytes without three explicit
    // `temporal_conflict` defaults and with that revision's schema pins.
    const releasedProfile = JSON.parse(JSON.stringify(COGNITIVE_MEMORY))
    for (const name of ['prefers', 'caused_by', 'same_as']) {
      delete releasedProfile.definitions.predicates[name].temporal_conflict
    }
    const pins: Record<string, string> = {
      'urn:kip:2.0:schema:projection': 'sha256:e6db68772133abd5f5685b710d407a88cf11155c323db798378309f18fdfee68',
      'urn:kip:2.0:schema:cognitive-records': 'sha256:3a844f410f19f7cae6c81253d46260f0e17d7c4a097d1f40ed79cb2f95b7c8c1',
      'urn:kip:2.0:schema:schema-package': 'sha256:226e45427d6498bdeab706999688fbd13a7f2dc35fdc0c7873f4dbb9e2920fcd',
    }
    for (const pin of releasedProfile.manifest.validation_schemas) {
      pin.content_digest = pins[pin.id] ?? pin.content_digest
    }
    releasedProfile.integrity.content_digest = RELEASED
    const releasedGeneral = JSON.parse(JSON.stringify(GENERAL))
    releasedGeneral.dependencies[1].content_digest = RELEASED
    releasedGeneral.integrity.content_digest =
      'sha256:454f59b9d54dbeded59a24e167e5c5cbf880e015622ba7b713d43ab521e55b87'

    await runInDurableObject(env.KIP_DB.getByName('bundled-upgrade'), (_instance, state) => {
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
