import { env, runInDurableObject } from 'cloudflare:test'
import { describe, expect, it } from 'vitest'
import { payloadDigest } from '../src/capsule/index.js'
import { sha256Text } from '../src/digest.js'
import { KipError } from '../src/errors.js'
import { SYSTEM_PRINCIPAL, principalAuth } from '../src/governance/index.js'
import { parseElementId } from '../src/id.js'
import { canonicalJson, type Json, type JsonMap } from '../src/json.js'
import { CognitiveNexus, DEFAULT_SPACE } from '../src/nexus.js'
import {
  COGNITIVE_MEMORY,
  emptyLock,
  parsePackage,
  type SchemaLock,
} from '../src/schema/index.js'
import { State } from '../src/store/index.js'
import { OPTIONS } from './support/options.js'

const CM = 'kip://profiles/cognitive-memory@2.0.0'

const MUSIC = parsePackage(
  JSON.stringify({
    format: 'KIP-Schema-Package',
    format_version: '2.0-draft',
    manifest: { package_id: 'kip://test/music', version: '1.0.0' },
    definitions: {
      concept_types: {
        Instrument: {
          kind: 'ConceptType',
          description: 'A musical instrument.',
          attributes: { open: true, fields: {} },
        },
      },
      predicates: {
        mentors: {
          kind: 'PredicateType',
          description: 'The subject mentors the object.',
        },
      },
    },
  }),
)

const SEED = `MUTATE {
  CREATE CONCEPT ?alice { TYPE "Person" NAME "Alice" SET FIELDS {key: "person:alice"} }
  CREATE CONCEPT ?dark { TYPE "Option" NAME "Dark" SET FIELDS {key: "option:dark"} }
  ENSURE PROPOSITION ?p (?alice, "prefers", ?dark)
  CREATE EVIDENCE ?e {
    SET FIELDS {
      evidence_class: "user_statement",
      payload: "I prefer dark mode.",
      observed_at: "2026-09-07T00:00:00.000Z",
      content_digest: "sha256:202ae77786db17a262130d6b033af5fe53f18716053d94549c28e1b7b991e642"
    }
  }
  CREATE ASSERTION ?a {
    SET FIELDS {
      proposition: ?p,
      asserted_by: ?alice,
      stance: "support",
      mode: "stated",
      confidence: 0.9,
      asserted_at: "2026-09-07T00:00:00.000Z"
    }
    SET STRUCTURAL { ("evidence", ?e) {role: "support"} }
  }
}`

function codeOf(run: () => unknown): string {
  try {
    run()
  } catch (err) {
    return KipError.from(err).code
  }
  return 'no error'
}

function reseal(capsule: JsonMap): JsonMap {
  const copy = structuredClone(capsule)
  const integrity = copy.integrity as JsonMap
  integrity.content_digest = payloadDigest(copy.payload as Json)
  return copy
}

async function exportFrom(
  name: string,
  setup: (nexus: CognitiveNexus) => Json,
): Promise<JsonMap> {
  const stub = env.KIP_DB.getByName(`capsule-src-${name}`)
  let out: Json = {}
  await runInDurableObject(stub, (_instance, state) => {
    const nexus = CognitiveNexus.connect(state.storage)
    nexus.activatePackages([COGNITIVE_MEMORY, OPTIONS])
    out = setup(nexus)
  })
  return out as JsonMap
}

async function withDest(
  name: string,
  withSchema: boolean,
  body: (destination: CognitiveNexus) => void,
): Promise<void> {
  if (!withSchema) {
    const stub = env.KIP_CONFORMANCE_DB.getByName(`capsule-dst-${name}`)
    await runInDurableObject(stub, (_instance, state) => {
      const nexus = CognitiveNexus.connect(state.storage)
      body(nexus)
    })
    return
  }
  const stub = env.KIP_DB.getByName(`capsule-dst-${name}`)
  await runInDurableObject(stub, (_instance, state) => {
    const nexus = CognitiveNexus.connect(state.storage)
    nexus.activatePackages([COGNITIVE_MEMORY, OPTIONS])
    body(nexus)
  })
}

/** A session for a new Principal that holds exactly `actions`, and no client name. */
function holding(nexus: CognitiveNexus, id: string, actions: string[]) {
  const gov = nexus.store.governance
  gov.ensurePrincipal({ principal_id: id })
  gov.createGrant({ space_id: DEFAULT_SPACE, grantee_principal: id, actions }, SYSTEM_PRINCIPAL)
  return nexus.session(principalAuth(id))
}

describe('Capsule import and PREVIEW IMPORT CAPSULE', () => {
  it('round-trips EXPORT CAPSULE into another Space under destination identity', async () => {
    const capsule = await exportFrom('roundtrip', (source) => {
      source.execute(SEED)
      return source.describe('EXPORT CAPSULE ?a WHERE { ?a ASSERTION {} }')
    })

    await withDest('roundtrip', true, (destination) => {
      // Seed unrelated elements first so re-minted ids cannot coincide with source ids.
      destination.execute(`MUTATE {
        CREATE CONCEPT ?other { TYPE "Person" NAME "Someone else" }
        CREATE CONCEPT ?light { TYPE "Option" NAME "Light" }
        ENSURE PROPOSITION ?p (?other, "prefers", ?light)
        CREATE EVIDENCE ?e { SET FIELDS {evidence_class: "observation", payload: "unrelated"} }
        CREATE ASSERTION ?a {
          SET FIELDS {proposition: ?p, asserted_by: ?other, stance: "support", mode: "observed", confidence: 0.5}
        }
      }`)

      const report = destination.importCapsule(DEFAULT_SPACE, capsule)
      expect(report.imported).toBe(true)
      expect(report.counts).toEqual({
        concept: 2,
        proposition: 1,
        evidence: 1,
        assertion: 1,
      })

      for (const [sourceId, destId] of Object.entries(report.identity_map)) {
        expect(destId).not.toBe(sourceId)
      }

      // Graph reads back whole with rewritten references.
      const claim = destination.query(`FIND(?who.name, ?what.name, ?a.confidence, ?a.mode)
        WHERE {
          ?what CONCEPT {name: "Dark"}
          ?p PROPOSITION (?who, "prefers", ?what)
          ?a ASSERTION {proposition: ?p, asserted_by: ?who}
        }`)
      expect(claim).toEqual([['Alice', 'Dark', 0.9, 'stated']])

      // Source Space-local keys are never imported (§5.3), and `_system.origin`
      // records the import provenance rather than inheriting the source's origin.
      const [key, origin] = destination.query(
        'FIND(?c.key, ?c._system.origin) WHERE { ?c CONCEPT {name: "Alice"} }',
      )[0] as [string | null, JsonMap]
      expect(key).toBeNull()
      expect(origin.import).toEqual({
        capsule_digest: (capsule.integrity as JsonMap).content_digest,
        source_space: DEFAULT_SPACE,
        source_snapshot_seq: 1,
      })

      // Evidence citation points to the destination Evidence id.
      const destEvidence = Object.entries(report.identity_map).find(([src]) =>
        src.startsWith('E-'),
      )?.[1]
      const [citations] = destination.query(`FIND(?a.evidence)
        WHERE {
          ?what CONCEPT {name: "Dark"}
          ?p PROPOSITION (?who, "prefers", ?what)
          ?a ASSERTION {proposition: ?p}
        }`) as [{ id: string; role: string }[][]]
      expect(citations).toEqual([{ id: destEvidence!, role: 'support' }])

      // Imported records can also be re-exported cleanly in a multi-hop Capsule.
      const reexported = destination.describe(
        'EXPORT CAPSULE ?c WHERE { ?c CONCEPT {name: "Alice"} }',
      ) as JsonMap
      expect(
        (destination.describe('VERIFY CAPSULE :c', {
          c: JSON.stringify(reexported),
        }) as JsonMap).valid,
      ).toBe(true)
    })
  })

  it('is idempotent on re-import and updates PREVIEW IMPORT CAPSULE accordingly', async () => {
    const capsule = await exportFrom('idempotent', (source) => {
      source.execute(SEED)
      return source.describe('EXPORT CAPSULE ?a WHERE { ?a ASSERTION {} }')
    })
    const artifactText = JSON.stringify(capsule)

    await withDest('idempotent', true, (destination) => {
      const beforePreview = destination.describe(
        'PREVIEW IMPORT CAPSULE :capsule INTO :space',
        { capsule: artifactText, space: DEFAULT_SPACE },
      ) as JsonMap
      expect(beforePreview.imported).toBe(false)
      expect(beforePreview.counts).toEqual({
        concept: 2,
        proposition: 1,
        evidence: 1,
        assertion: 1,
      })
      expect(
        Object.values(beforePreview.identity_map as Record<string, string>).every(
          (v) => v === '<new element>',
        ),
      ).toBe(true)

      const first = destination.importCapsule(DEFAULT_SPACE, artifactText)
      const seqAfterFirst = destination.store.currentSeq(DEFAULT_SPACE)

      const second = destination.importCapsule(DEFAULT_SPACE, capsule)
      expect(second.imported).toBe(true)
      expect(second.counts).toEqual({})
      expect(second.identity_map).toEqual(first.identity_map)
      expect(
        second.warnings.some((w) => w.includes('resolved to elements this Space already had')),
      ).toBe(true)
      expect(destination.store.currentSeq(DEFAULT_SPACE)).toBe(seqAfterFirst)

      const afterPreview = destination.describe(
        'PREVIEW IMPORT CAPSULE :capsule INTO :space',
        { capsule: artifactText, space: DEFAULT_SPACE },
      ) as JsonMap
      expect(afterPreview.counts).toEqual({})
      expect(afterPreview.identity_map).toEqual(first.identity_map)
      expect(
        destination.query('FIND(COUNT(?a)) WHERE { ?a ASSERTION {} }'),
      ).toEqual([1])
    })
  })

  it('deduplicates Concepts by canonical_id and binds existing Proposition tuples', async () => {
    const capsule = await exportFrom('canonical-tuple', (source) => {
      source.execute(`MUTATE {
        CREATE CONCEPT ?alice {
          TYPE "Person"
          NAME "Alice Source"
          SET FIELDS {canonical_id: "urn:person:alice"}
        }
        CREATE CONCEPT ?dark {
          TYPE "Option"
          NAME "Dark Source"
          SET FIELDS {canonical_id: "urn:option:dark"}
        }
        ENSURE PROPOSITION ?p (?alice, "prefers", ?dark)
        CREATE ASSERTION ?a {
          SET FIELDS {
            proposition: ?p,
            asserted_by: ?alice,
            stance: "support",
            mode: "stated",
            confidence: 0.85,
            asserted_at: "2026-09-07T00:00:00.000Z"
          }
        }
      }`)
      return source.describe('EXPORT CAPSULE ?a WHERE { ?a ASSERTION {} }')
    })

    await withDest('canonical-tuple', true, (destination) => {
      const seeded = destination.execute(`MUTATE {
        CREATE CONCEPT ?alice {
          TYPE "Person"
          NAME "Alice Local"
          SET FIELDS {canonical_id: "urn:person:alice"}
        }
        CREATE CONCEPT ?dark {
          TYPE "Option"
          NAME "Dark Local"
          SET FIELDS {canonical_id: "urn:option:dark"}
        }
        ENSURE PROPOSITION ?p (?alice, "prefers", ?dark)
      }`)

      const report = destination.importCapsule(DEFAULT_SPACE, capsule)
      // Both Concepts and the Proposition resolve onto existing destination ids;
      // only the new Assertion is written.
      expect(report.counts).toEqual({ assertion: 1 })
      expect(Object.values(report.identity_map)).toContain(seeded.handles.alice)
      expect(Object.values(report.identity_map)).toContain(seeded.handles.dark)
      expect(Object.values(report.identity_map)).toContain(seeded.handles.p)

      expect(
        destination.query('FIND(COUNT(?c)) WHERE { ?c CONCEPT {} }'),
      ).toEqual([2])
      expect(
        destination.query('FIND(COUNT(?p)) WHERE { ?p PROPOSITION (?s, "prefers", ?o) }'),
      ).toEqual([1])
      expect(
        destination.query(
          'FIND(?who.name, ?a.confidence) WHERE { ?p PROPOSITION (?who, "prefers", ?what) ?a ASSERTION {proposition: ?p} }',
        ),
      ).toEqual([['Alice Local', 0.85]])
    })
  })

  it('resets imported Skill standing to proposed and strips trial/evaluation pointers', async () => {
    const behavior = {
      applicability: 'when importing a Capsule across Spaces',
      procedure: '1. Verify digest\n2. Preview import\n3. Commit atomically',
      task_family: 'capsule/import',
    }
    const behaviorDigest = `sha256:${sha256Text(canonicalJson(behavior))}`

    const exported = await exportFrom('skill-reset', (source) => {
      source.execute(
        `MUTATE {
          CREATE CONCEPT ?rev {
            TYPE "SkillRevision"
            NAME "Capsule Import v1"
            SET ATTRIBUTES {
              applicability: :applicability,
              behavior_digest: :digest,
              procedure: :procedure,
              task_family: :task_family
            }
            SET STRUCTURAL { ("revision_of", ?skill) }
          }
          CREATE CONCEPT ?skill {
            TYPE "Skill"
            NAME "Capsule Import Skill"
            SET ATTRIBUTES {
              skill_class: "workflow",
              status: "proposed",
              summary: "Verify and import a Cognitive Capsule"
            }
            SET STRUCTURAL { ("current_revision", ?rev) }
          }
          CREATE ACTIVITY ?trial {
            SET FIELDS { activity_class: "inference", status: "completed" }
          }
          CREATE ACTIVITY ?eval {
            SET FIELDS { activity_class: "human_review", status: "completed" }
          }
        }`,
        {
          applicability: behavior.applicability,
          digest: behaviorDigest,
          procedure: behavior.procedure,
          task_family: behavior.task_family,
        },
      )
      return source.describe('EXPORT CAPSULE ?c WHERE { ?c CONCEPT {} }')
    })

    // Simulate a source Brain where the Skill reached `adopted` with active
    // `current_trial` and `current_evaluation` pointers, plus the referenced Activities.
    const fullExport = await exportFrom('skill-reset', (source) =>
      source.describe('EXPORT CAPSULE ?e WHERE { UNION { ?e CONCEPT {} } UNION { ?e ACTIVITY {} } }'),
    )
    void exported
    const records = (fullExport.payload as JsonMap).records as JsonMap[]
    const skillRecord = records.find((r) => r.schema_ref === `${CM}/Skill`)!
    const activities = records.filter((r) => r.kind === 'activity')
    ;(skillRecord.attributes as JsonMap).status = 'adopted'
    const structural = skillRecord.structural as JsonMap
    structural[`${CM}/current_trial`] = [{ id: String(activities[0]!.id) }]
    structural[`${CM}/current_evaluation`] = [{ id: String(activities[1]!.id) }]
    const adoptedCapsule = reseal(fullExport)

    await withDest('skill-reset', true, (destination) => {
      const report = destination.importCapsule(DEFAULT_SPACE, adoptedCapsule)
      expect(report.counts.concept).toBe(2)

      const destSkillId = report.identity_map[String(skillRecord.id)]!
      const loaded = destination.store.load(parseElementId(destSkillId))!
      expect(loaded.kind).toBe('Concept')
      if (loaded.kind === 'Concept') {
        expect(loaded.row.attributes.status).toBe('proposed')
        expect(loaded.row.structural[`${CM}/current_trial`]).toBeUndefined()
        expect(loaded.row.structural[`${CM}/current_evaluation`]).toBeUndefined()
        expect(loaded.row.structural[`${CM}/current_revision`]).toHaveLength(1)
      }
    })
  })

  it('lands records in quarantine when isolate: true, excluding them from recall until released', async () => {
    const capsule = await exportFrom('isolate', (source) => {
      source.execute(SEED)
      return source.describe('EXPORT CAPSULE ?a WHERE { ?a ASSERTION {} }')
    })

    await withDest('isolate', true, (destination) => {
      const report = destination.importCapsule(DEFAULT_SPACE, capsule, {
        isolate: true,
      })
      expect(report.imported).toBe(true)
      expect(report.counts.concept).toBe(2)

      // Excluded from ordinary recall and BELIEF projection while quarantined.
      expect(destination.query('FIND(?c) WHERE { ?c CONCEPT {} }')).toEqual([])
      expect(
        destination.query('FIND(?b) WHERE { ?p PROPOSITION (?s, "prefers", ?o) ?b BELIEF (?p) }'),
      ).toEqual([])

      // Durable and auditable when explicitly querying `state: "quarantined"`.
      const quarantined = destination.query(
        'FIND(?c.name) WHERE { ?c CONCEPT {state: "quarantined"} } ORDER BY ?c.name ASC',
      )
      expect(quarantined).toEqual(['Alice', 'Dark'])

      for (const destId of Object.values(report.identity_map)) {
        const el = destination.store.load(parseElementId(destId))!
        expect(el.row.state).toBe(State.QUARANTINED)
        destination.systemSession().releaseQuarantine(parseElementId(destId))
      }

      expect(
        destination.query(
          'FIND(?b.status) WHERE { ?p PROPOSITION (?s, "prefers", ?o) ?b BELIEF (?p) }',
        ),
      ).toEqual(['accepted'])
    })
  })

  it('refuses unmapped foreign draft symbols and imports mapped draft symbols', async () => {
    const capsule = await exportFrom('draft-symbols', (source) => {
      source.execute(
        'DEFINE CONCEPT TYPE "Instrument" {description: "Source musical instrument."}',
      )
      source.execute(`DEFINE PREDICATE "plays_instrument" {
        description: "The person plays the instrument.",
        subject: {concept_types: ["Person"]},
        object: {concept_types: ["Instrument"]}
      }`)
      source.execute(`MUTATE {
        CREATE CONCEPT ?ada { TYPE "Person" NAME "Ada" }
        CREATE CONCEPT ?violin { TYPE "Instrument" NAME "Violin" }
        ENSURE PROPOSITION ?p (?ada, "plays_instrument", ?violin)
      }`)
      return source.describe(
        'EXPORT CAPSULE ?p WHERE { ?p PROPOSITION (?s, "plays_instrument", ?o) } WITH {include_schema: true}',
      )
    })

    await withDest('draft-symbols', true, (destination) => {
      // Destination defines a same-named draft ConceptType: foreign draft symbols
      // are NEVER matched by name (§20.16, §41.7).
      destination.execute(
        'DEFINE CONCEPT TYPE "Instrument" {description: "Destination instrument."}',
      )
      destination.activatePackages([COGNITIVE_MEMORY, OPTIONS, MUSIC])

      expect(codeOf(() => destination.importCapsule(DEFAULT_SPACE, capsule))).toBe(
        'SchemaPackageUnavailable',
      )
      expect(
        codeOf(() =>
          destination.describe('PREVIEW IMPORT CAPSULE :c INTO :s', {
            c: JSON.stringify(capsule),
            s: DEFAULT_SPACE,
          }),
        ),
      ).toBe('SchemaPackageUnavailable')
      // Destination draft vocabulary was not mutated by the failed import/preview.
      expect(
        codeOf(() => destination.describe('DESCRIBE PREDICATE "plays_instrument"')),
      ).toBe('SchemaSymbolNotFound')

      // Map the foreign draft ConceptType onto MUSIC's Instrument and the foreign
      // draft Predicate onto MUSIC's `mentors` (unconstrained endpoints).
      const report = destination.systemSession().importCapsule(DEFAULT_SPACE, capsule, {
        symbols: [
          {
            kind: 'ConceptType',
            from: 'kip://local/draft@0.0.0/Instrument',
            to: 'kip://test/music@1.0.0/Instrument',
          },
          {
            kind: 'PredicateType',
            from: 'kip://local/draft@0.0.0/plays_instrument',
            to: 'kip://test/music@1.0.0/mentors',
          },
        ],
      })
      expect(report.imported).toBe(true)
      expect(
        destination.query('FIND(?c.schema_ref) WHERE { ?c CONCEPT {name: "Violin"} }'),
      ).toEqual(['kip://test/music@1.0.0/Instrument'])
      expect(
        destination.query(
          'FIND(?p.predicate_ref) WHERE { ?s CONCEPT {name: "Ada"} ?p PROPOSITION (?s, "mentors", ?o) }',
        ),
      ).toEqual(['kip://test/music@1.0.0/mentors'])
    })
  })

  it('refuses unavailable packages, mismatched package digests, dangling edges and invalid records atomically', async () => {
    const fullCapsule = await exportFrom('refusals', (source) => {
      source.execute(SEED)
      return source.describe('EXPORT CAPSULE ?a WHERE { ?a ASSERTION {} }')
    })
    const selectiveCapsule = await exportFrom('refusals-selective', (source) => {
      source.execute(SEED)
      return source.describe(
        'EXPORT CAPSULE ?a WHERE { ?a ASSERTION {} } WITH {closure: "selective"}',
      )
    })

    // 1. Missing Schema Package in destination Space.
    await withDest('bare', false, (bare) => {
      expect(
        codeOf(() =>
          bare.describe('PREVIEW IMPORT CAPSULE :c INTO :s', {
            c: JSON.stringify(fullCapsule),
            s: DEFAULT_SPACE,
          }),
        ),
      ).toBe('SchemaPackageUnavailable')
      expect(codeOf(() => bare.importCapsule(DEFAULT_SPACE, fullCapsule))).toBe(
        'SchemaPackageUnavailable',
      )
    })

    await withDest('refusals', true, (destination) => {
      // 2. Tampered payload fails DigestMismatch.
      const tampered = structuredClone(fullCapsule)
      ;((tampered.payload as JsonMap).records as JsonMap[])[0]!.name = 'Mallory'
      expect(codeOf(() => destination.importCapsule(DEFAULT_SPACE, tampered))).toBe(
        'DigestMismatch',
      )

      // 3. Forged package digest fails DigestMismatch.
      const badDep = structuredClone(fullCapsule)
      ;(((badDep.payload as JsonMap).schema_dependencies as JsonMap[])[0]!).content_digest =
        `sha256:${'0'.repeat(64)}`
      const resealedBadDep = reseal(badDep)
      expect(
        codeOf(() => destination.importCapsule(DEFAULT_SPACE, resealedBadDep)),
      ).toBe('DigestMismatch')

      // 4. Dangling references in selective Capsule fail CapsuleValidationFailed atomically.
      expect(
        codeOf(() => destination.importCapsule(DEFAULT_SPACE, selectiveCapsule)),
      ).toBe('CapsuleValidationFailed')
      expect(destination.query('FIND(COUNT(?a)) WHERE { ?a ASSERTION {} }')).toEqual([0])

      // 5. Unknown ConceptType in an installed package fails SchemaSymbolNotFound atomically.
      const unknownType = structuredClone(fullCapsule)
      const concept = ((unknownType.payload as JsonMap).records as JsonMap[]).find(
        (r) => r.kind === 'concept',
      )!
      concept.schema_ref = `${CM}/NonexistentType`
      expect(
        codeOf(() => destination.importCapsule(DEFAULT_SPACE, reseal(unknownType))),
      ).toBe('SchemaSymbolNotFound')

      // 6. Invalid Facet value fails ConstraintViolation atomically.
      const badFacet = structuredClone(fullCapsule)
      const facetConcept = ((badFacet.payload as JsonMap).records as JsonMap[]).find(
        (r) => r.kind === 'concept',
      )!
      facetConcept.facets = {
        [`${CM}/MnemonicState`]: { memory_strength: 'strong' },
      }
      expect(
        codeOf(() => destination.importCapsule(DEFAULT_SPACE, reseal(badFacet))),
      ).toBe('ConstraintViolation')
      expect(destination.query('FIND(COUNT(?c)) WHERE { ?c CONCEPT {} }')).toEqual([0])
    })

    // 7. `validation_only` package admits isolated imports while refusing local CREATE.
    await withDest('validation-only', false, (destination) => {
      destination.installPackage(COGNITIVE_MEMORY, 'test')
      destination.installPackage(OPTIONS, 'test')
      const lock: SchemaLock = emptyLock()
      lock.packages['kip://core'] = '2.0.0'
      lock.states['kip://core'] = 'active'
      lock.packages['kip://profiles/cognitive-memory'] = '2.0.0'
      lock.states['kip://profiles/cognitive-memory'] = 'validation_only'
      lock.packages['kip://test/options'] = '1.0.0'
      lock.states['kip://test/options'] = 'active'
      destination.ensureSchema(lock)

      const report = destination.importCapsule(DEFAULT_SPACE, fullCapsule, {
        isolate: true,
      })
      expect(report.imported).toBe(true)
      expect(
        codeOf(() =>
          destination.execute(
            `CREATE CONCEPT ?p { TYPE "${CM}/Person" NAME "Local" }`,
          ),
        ),
      ).toBe('ProtectedSchemaState')
    })
  })

  it('requires the `import` permission and never transfers source authority or policies', async () => {
    const capsule = await exportFrom('governance', (source) => {
      source.execute(SEED)
      source
        .systemSession()
        .elevateAuthority(parseElementId('E-1'), 'executable')
      return source.describe('EXPORT CAPSULE ?a WHERE { ?a ASSERTION {} }')
    })

    await withDest('governance', true, (destination) => {
      const gov = destination.store.governance
      gov.ensurePrincipal({ principal_id: 'kip:principal:writer' })
      gov.createGrant(
        {
          space_id: DEFAULT_SPACE,
          grantee_principal: 'kip:principal:writer',
          actions: ['create', 'update', 'assert', 'record_attributed_assertion', 'read'],
        },
        SYSTEM_PRINCIPAL,
      )
      const writer = destination.session(principalAuth('kip:principal:writer'))

      // Ordinary write permissions do NOT authorize importing external cognition.
      expect(codeOf(() => writer.importCapsule(DEFAULT_SPACE, capsule))).toBe(
        'NotAuthorized',
      )

      // Granting `import` authorizes the import without needing `derive`.
      gov.ensurePrincipal({ principal_id: 'kip:principal:importer' })
      gov.createGrant(
        {
          space_id: DEFAULT_SPACE,
          grantee_principal: 'kip:principal:importer',
          actions: ['import'],
        },
        SYSTEM_PRINCIPAL,
      )
      const importer = destination.session(principalAuth('kip:principal:importer'))
      const report = importer.importCapsule(DEFAULT_SPACE, capsule)
      expect(report.imported).toBe(true)

      // Source `authority_class: "executable"` does not transfer (§31.4, §39.5).
      const destEvidenceId = Object.entries(report.identity_map).find(([src]) =>
        src.startsWith('E-'),
      )![1]
      const [authorityClass] = destination.query(
        'FIND(?e.governance.authority_class) WHERE { ?e EVIDENCE {id: :id} }',
        { id: destEvidenceId },
      )
      expect(authorityClass).toBe('descriptive')
      expect(destination.spaceRow().default_policy_id).toBe('')
    })
  })

  it('exports and imports superseded Assertions and merged Concepts losslessly', async () => {
      const capsule = await exportFrom('superseded-merged', (source) => {
        source.execute(`
          MUTATE {
            CREATE CONCEPT ?alice { TYPE "Person" NAME "Alice" }
            CREATE CONCEPT ?alice_dup { TYPE "Person" NAME "Alice D." }
            CREATE CONCEPT ?dark { TYPE "Option" NAME "Dark" }
            CREATE CONCEPT ?light { TYPE "Option" NAME "Light" }
            ENSURE PROPOSITION ?p1 (?alice_dup, "prefers", ?dark)
            ENSURE PROPOSITION ?p2 (?alice, "prefers", ?light)
            CREATE EVIDENCE ?e1 {
              SET FIELDS {
                evidence_class: "user_statement",
                payload: "Dark",
                observed_at: "2026-09-07T00:00:00.000Z",
                content_digest: "sha256:6b21e8800c9f58f979e5cb2cf0ee7eb45a9e2b4b2a9d0b4f82e68bb82a8e7f12"
              }
            }
            CREATE ASSERTION ?a1 {
              SET FIELDS {
                proposition: ?p1,
                asserted_by: ?alice,
                stance: "support",
                mode: "stated",
                confidence: 0.9,
                asserted_at: "2026-09-07T00:00:00.000Z"
              }
              SET STRUCTURAL { ("evidence", ?e1) {role: "support"} }
            }
            CREATE ASSERTION ?a2 {
              SET FIELDS {
                proposition: ?p2,
                asserted_by: ?alice,
                stance: "support",
                mode: "stated",
                confidence: 0.95,
                asserted_at: "2026-09-07T01:00:00.000Z"
              }
              SET STRUCTURAL { ("evidence", ?e1) {role: "support"} }
            }
            MERGE CONCEPT ?alice_dup INTO ?alice
          }
        `)
        const [a1Id, a2Id] = source.query(
          'FIND(?a.id) WHERE { ?a ASSERTION {} } ORDER BY ?a.asserted_at ASC',
        ) as [string, string]
        source.execute(`TRANSITION "${a1Id}" TO "superseded" BY "${a2Id}"`)
        return source.describe(`
          EXPORT CAPSULE ?x WHERE {
            ?x CONCEPT {}
            UNION { ?x PROPOSITION (?s, ?pred, ?o) }
            UNION { ?x ASSERTION {} }
            UNION { ?x EVIDENCE {} }
          } WITH { closure: "closed" }
        `)
      })

      await withDest('superseded-merged', true, (destination) => {
        const report = destination.importCapsule(DEFAULT_SPACE, capsule)
        expect(report.imported).toBe(true)
        expect(report.counts.assertion).toBe(2)

        const rows = destination.query(
          'FIND(?a.lifecycle.status, ?a.lifecycle.supersedes, ?a.lifecycle.superseded_by) WHERE { ?a ASSERTION {} } ORDER BY ?a.asserted_at ASC',
        ) as [string, string[], string[]][]
        expect(rows[0]![0]).toBe('superseded')
        expect(rows[0]![2]).toHaveLength(1)
        expect(rows[1]![0]).toBe('active')
        expect(rows[1]![1]).toHaveLength(1)

        const records = (capsule.payload as JsonMap).records as JsonMap[]
        const srcDupId = String(records.find((r) => r.name === 'Alice D.')!.id)
        const dstDupId = report.identity_map[srcDupId]!
        const srcAliceId = String(records.find((r) => r.name === 'Alice')!.id)
        const dstAliceId = report.identity_map[srcAliceId]!
        const mergedElem = destination.store.load(parseElementId(dstDupId))
        expect(mergedElem?.kind).toBe('Concept')
        if (mergedElem?.kind === 'Concept') {
          expect(mergedElem.row.state).toBe(State.MERGED)
          expect(mergedElem.row.merged_into).toBe(dstAliceId)
        }
        const canon = destination.query(
          'FIND(?p.subject.id, ?p.canonical_subject.id) WHERE { ?p (?s, "prefers", {type: "Option", name: "Dark"}) }',
        ) as [string, string][]
        expect(canon[0]![0]).toBe(dstDupId)
        expect(canon[0]![1]).toBe(dstAliceId)
      })
    })

  it('keeps a Literal that reads like an element id', async () => {
    const define = (nexus: CognitiveNexus) =>
      nexus.execute('DEFINE PREDICATE "ticket" {description: "The ticket the subject works on."}')
    const capsule = await exportFrom('id-like-literal', (source) => {
      define(source)
      source.execute(`MUTATE {
        CREATE CONCEPT ?alice { TYPE "Person" NAME "Alice" }
        ENSURE PROPOSITION ?p (?alice, "ticket", "A-12")
      }`)
      return source.describe('EXPORT CAPSULE ?p WHERE { ?p (?s, "ticket", ?o) }')
    })
    await withDest('id-like-literal', true, (destination) => {
      define(destination)
      const ticket = 'kip://local/draft@0.0.0/ticket'
      destination.systemSession().importCapsuleMapped(DEFAULT_SPACE, capsule, false, [
        { kind: 'PredicateType', from: ticket, to: ticket },
      ])
      expect(destination.query('FIND(?p.object) WHERE { ?p (?s, "ticket", ?o) }')).toEqual(['A-12'])
    })
  })

  it('names the importer as the origin, never as the author', async () => {
    const capsule = await exportFrom('origin', (source) => {
      source.execute(SEED)
      return source.describe('EXPORT CAPSULE ?a WHERE { ?a ASSERTION {} }')
    })
    for (const isolate of [false, true]) {
      await withDest(`origin-${isolate}`, true, (destination) => {
        const id = 'kip:principal:importer'
        const importer = holding(destination, id, ['import', 'read', 'update', 'retract_own', 'quarantine'])
        const report = importer.importCapsule(DEFAULT_SPACE, capsule, { isolate })
        // A release is a later write to the row, and no way around this.
        if (isolate) {
          for (const mapped of Object.values(report.identity_map)) importer.releaseQuarantine(parseElementId(mapped))
        }

        const origin = {
          principal_id: id,
          channel: isolate ? 'governance' : 'import',
          import_id: (capsule.integrity as JsonMap).content_digest,
        }
        const [stored] = destination.query('FIND(?a._system.origin) WHERE { ?a ASSERTION {} }')
        expect(stored).toMatchObject(origin)

        // Whoever exports it next did not import it.
        const again = destination.describe('EXPORT CAPSULE ?a WHERE { ?a ASSERTION {} }') as JsonMap
        const records = (again.payload as JsonMap).records as JsonMap[]
        expect(records).toHaveLength(5)
        for (const record of records) expect((record._system as JsonMap).origin).toEqual(origin)

        // §41.7: importing a claim is not making it, so it is not the importer's to withdraw.
        const [claim] = destination.query('FIND(?a.id) WHERE { ?a ASSERTION {} }')
        expect(codeOf(() => importer.execute('TRANSITION :a TO "retracted"', { a: claim! }))).toBe(
          'RetractionNotAuthorized',
        )
      })
    }
  })

  it('exports what a session without a client name wrote', async () => {
    await withDest('no-client', true, (nexus) => {
      const id = 'kip:principal:writer'
      holding(nexus, id, ['create']).execute('CREATE CONCEPT ?a { TYPE "Person" NAME "Alice" }')
      const capsule = nexus.describe('EXPORT CAPSULE ?a WHERE { ?a CONCEPT {} }') as JsonMap
      const [record] = (capsule.payload as JsonMap).records as JsonMap[]
      expect((record!._system as JsonMap).origin).toEqual({ principal_id: id, channel: 'unspecified' })
    })
  })

  it('releases a merged Concept from quarantine as merged', async () => {
    const capsule = await exportFrom('isolate-merged', (source) => {
      source.execute(`MUTATE {
        CREATE CONCEPT ?alice { TYPE "Person" NAME "Alice" }
        CREATE CONCEPT ?dup { TYPE "Person" NAME "Alice D." }
        CREATE CONCEPT ?dark { TYPE "Option" NAME "Dark" }
        ENSURE PROPOSITION ?p (?dup, "prefers", ?dark)
        MERGE CONCEPT ?dup INTO ?alice
      }`)
      return source.describe(
        'EXPORT CAPSULE ?p WHERE { ?p (?s, "prefers", ?o) } WITH { closure: "closed" }',
      )
    })
    await withDest('isolate-merged', true, (destination) => {
      const report = destination.importCapsule(DEFAULT_SPACE, capsule, { isolate: true })
      const records = (capsule.payload as JsonMap).records as JsonMap[]
      const dup = parseElementId(
        report.identity_map[String(records.find((r) => r.name === 'Alice D.')!.id)]!,
      )
      expect(destination.store.load(dup)!.row.state).toBe(State.QUARANTINED)
      destination.systemSession().releaseQuarantine(dup)
      expect(destination.store.load(dup)!.row.state).toBe(State.MERGED)
    })
  })

  it('keeps PREVIEW IMPORT CAPSULE INTO existence-neutral for unreadable Spaces', async () => {
    const capsule = await exportFrom('preview-hidden-space', (source) => {
      source.execute(SEED)
      return source.describe('EXPORT CAPSULE ?a WHERE { ?a ASSERTION {} }')
    })
    await withDest('preview-hidden-space', true, (nexus) => {
      nexus.store.createSpace({
        ...nexus.store.space(DEFAULT_SPACE)!,
        space_id: 'hidden-space',
        name: 'hidden-space',
        seq: 0,
        schema_environment_version: 0,
      })
      const caller = holding(nexus, 'kip:principal:caller', ['read', 'describe_meta'])
      const hidden = codeOf(() =>
        caller.describe('PREVIEW IMPORT CAPSULE :cap INTO "hidden-space"', {
          cap: JSON.stringify(capsule),
        }),
      )
      const missing = codeOf(() =>
        caller.describe('PREVIEW IMPORT CAPSULE :cap INTO "no-such-space"', {
          cap: JSON.stringify(capsule),
        }),
      )
      expect(hidden).toBe('NotFoundOrNotVisible')
      expect(hidden).toBe(missing)
    })
  })
})
