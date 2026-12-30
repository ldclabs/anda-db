import { env, runInDurableObject } from 'cloudflare:test'
import { describe, expect, it } from 'vitest'
import { CognitiveNexus } from '../src/nexus.js'
import { COGNITIVE_MEMORY, type SchemaPackage } from '../src/schema/index.js'
import { OPTIONS } from './support/options.js'

/**
 * The Epistemic Projection, against the cases the conformance suite pins.
 *
 * `fixtures/kip-conformance-2.0/epistemic-projection.json` is the contract both
 * engines owe. Its extra package is here for the same reason it is there: a
 * `functional` predicate is what makes support for one value opposition to
 * another, and the bundled profile declares none.
 */
const STATUS_PACKAGE: SchemaPackage = {
  format: 'KIP-Schema-Package',
  manifest: {
    package_id: 'kip://conformance/status',
    version: '1.0.0',
    package_ref: 'kip://conformance/status@1.0.0',
  },
  definitions: {
    concept_types: {
      Service: { kind: 'ConceptType', description: 'A service.' },
      Status: { kind: 'ConceptType', description: 'A status value.' },
    },
    predicates: {
      status: {
        kind: 'PredicateType',
        description: 'Single-valued current status.',
        functional: true,
      },
    },
  },
}

const SETUP = [
  `MUTATE {
     CREATE CONCEPT ?alice { TYPE "Person" NAME "Alice" }
     CREATE CONCEPT ?bob { TYPE "Person" NAME "Bob" }
     CREATE CONCEPT ?carol { TYPE "Person" NAME "Carol" }
     CREATE CONCEPT ?quiet { TYPE "Option" NAME "Quiet" }
     CREATE CONCEPT ?loud { TYPE "Option" NAME "Loud" }
     ENSURE PROPOSITION ?unspoken (?alice, "prefers", ?quiet)
     ENSURE PROPOSITION ?repeated (?alice, "prefers", ?loud)
   }`,
  `MUTATE {
     CREATE CONCEPT ?svc { TYPE "Service" NAME "api" }
     CREATE CONCEPT ?healthy { TYPE "Status" NAME "healthy" }
     CREATE CONCEPT ?degraded { TYPE "Status" NAME "degraded" }
     ENSURE PROPOSITION ?ok (?svc, "status", ?healthy)
     ENSURE PROPOSITION ?bad (?svc, "status", ?degraded)
   }`,
]

async function withNexus(
  name: string,
  body: (nexus: CognitiveNexus) => void,
): Promise<void> {
  const stub = env.KIP_DB.getByName(`proj-${name}`)
  await runInDurableObject(stub, (_instance, state) => {
    const nexus = CognitiveNexus.connect(state.storage)
    nexus.activatePackages([COGNITIVE_MEMORY, OPTIONS, STATUS_PACKAGE])
    for (const setup of SETUP) nexus.execute(setup)
    body(nexus)
  })
}

/** The belief about `(Alice, prefers, <name>)`. */
const BELIEF = (name: string) => `WHERE {
  ?s CONCEPT {name: "Alice"}
  ?o CONCEPT {name: "${name}"}
  ?p PROPOSITION (?s, "prefers", ?o)
  ?b BELIEF (?p)
}`

/**
 * How many independent corroboration groups support `(Alice, prefers, Loud)`.
 *
 * §27.2 asks a side for its `root_groups` — the groups themselves, not a count
 * — so the count is taken here rather than read off the wire. A reader that
 * only ever sees a number cannot check that the groups were really
 * independent, which is the whole question §23 is about.
 */
function rootGroups(nexus: CognitiveNexus): number {
  const [groups] = nexus.query(
    `FIND(?b.support.root_groups) ${BELIEF('Loud')}`,
  ) as unknown[][]
  return (groups ?? []).length
}

/** Adds one Assertion about a Proposition, by actor name. */
function assert_(
  nexus: CognitiveNexus,
  object: string,
  actor: string,
  stance: string,
  confidence: number,
  evidence?: string,
): string {
  const [pid] = nexus.query(
    `FIND(?p.id) WHERE {
       ?s CONCEPT {name: "Alice"} ?o CONCEPT {name: "${object}"}
       ?p PROPOSITION (?s, "prefers", ?o)
     }`,
  ) as string[]
  const [aid] = nexus.query(
    `FIND(?c.id) WHERE { ?c CONCEPT {name: "${actor}"} }`,
  ) as string[]
  const cite = evidence === undefined ? '' : `SET STRUCTURAL { ("evidence", :e) }`
  const out = nexus.execute(
    `CREATE ASSERTION ?a {
       SET FIELDS { proposition: :p, asserted_by: :who, stance: "${stance}", mode: "stated", confidence: ${confidence} }
       ${cite}
     }`,
    { p: pid!, who: { id: aid! }, ...(evidence === undefined ? {} : { e: evidence }) },
  )
  return out.handles.a as string
}

function newEvidence(nexus: CognitiveNexus, text: string): string {
  return nexus.execute(
    `CREATE EVIDENCE ?e {
       SET FIELDS { evidence_class: "observation", payload: {inline: "${text}"} }
     }`,
  ).handles.e as string
}

describe('the Epistemic Projection', () => {
  it('expires a missing tuple’s slot status with the value that decided it', async () => {
    await withNexus('missing-slot-expiry', (nexus) => {
      const { handles } = nexus.execute(`MUTATE {
        CREATE CONCEPT ?user { TYPE "Person" NAME "Alex" }
        CREATE CONCEPT ?dark { TYPE "Option" NAME "Dark mode" }
        CREATE CONCEPT ?light { TYPE "Option" NAME "Light mode" }
        ASSERT (?user, "prefers", ?light) {
          by: ?user, mode: "stated", confidence: 1, at: "2026-06-01T00:00:00.000Z",
          valid: {until: "2026-07-01T00:00:00.000Z"}
        }
      }`)
      expect(nexus.query(
        'FIND(?b.status, ?b.slot_status, ?b.basis.next_invalid_at) WHERE { ?b BELIEF (:a, "prefers", :d) } FOR TIME "2026-06-15T00:00:00.000Z"',
        { a: { id: handles.user! }, d: { id: handles.dark! } },
      )).toEqual([['insufficient', 'accepted', '2026-07-01T00:00:00.000Z']])
    })
  })

  it('reports nothing on record as insufficient, never as rejected', async () => {
    await withNexus('silence', (nexus) => {
      // The open-world state. Reporting it as `rejected` would turn an absence
      // of records into a claim about the world.
      expect(nexus.query(`FIND(?b.status) ${BELIEF('Quiet')}`)).toEqual([
        'insufficient',
      ])
      expect(
        nexus.query(`FIND(?b.support.score, ?b.opposition.score) ${BELIEF('Quiet')}`),
      ).toEqual([[0, 0]])
    })
  })

  it('declares that its score is not a probability', async () => {
    await withNexus('semantics', (nexus) => {
      // A number between 0 and 1 looks like a probability, and this one is not
      // calibrated as one — so it says so rather than letting a reader assume.
      expect(
        nexus.query(`FIND(?b.support.score_semantics) ${BELIEF('Quiet')}`),
      ).toEqual(['normalized_support_not_probability'])
    })
  })

  it('reports the policy it ran under', async () => {
    await withNexus('policy', (nexus) => {
      // "accepted" with no policy attached is not an auditable statement. The
      // basis is where a projection reports it (§27.2).
      expect(nexus.query(`FIND(?b.basis.policy.id) ${BELIEF('Quiet')}`)).toEqual([
        'kip:policy:baseline',
      ])
      expect(nexus.query(`FIND(?b.policy) ${BELIEF('Quiet')}`)).toEqual([null])
      const [version] = nexus.query(`FIND(?b.basis.policy.version) ${BELIEF('Quiet')}`)
      expect(String(version)).toMatch(/^sha256:/)
    })
  })

  it('names an unknown policy rather than defaulting to the baseline', async () => {
    await withNexus('unknown-policy', (nexus) => {
      // A caller that asked for a stricter reading and silently got the
      // ordinary one would act on an answer it did not request.
      expect(() =>
        nexus.query(`FIND(?b) ${BELIEF('Quiet')} WITH EPISTEMIC {policy: "strict"}`),
      ).toThrowError(/no Epistemic Policy named/)
    })
  })

  it('refuses to project over an unbound target rather than guessing', async () => {
    await withNexus('unbound', (nexus) => {
      // Projecting over every Proposition in the Space is a different question
      // from the one asked, not a slower version of it.
      expect(() =>
        nexus.query('FIND(?b) WHERE { ?b BELIEF (?nothing) }'),
      ).toThrowError(/not bound to a Proposition/)
      expect(() =>
        nexus.query('FIND(?slot) WHERE { ?slot BELIEF SLOT (?anything, "prefers") }'),
      ).toThrowError(/needs a bound subject/)
    })
  })

  it('does not count repetition as corroboration', async () => {
    await withNexus('repetition', (nexus) => {
      // One actor saying the same thing three times is one source.
      assert_(nexus, 'Loud', 'Alice', 'support', 0.6)
      assert_(nexus, 'Loud', 'Alice', 'support', 0.6)
      assert_(nexus, 'Loud', 'Alice', 'support', 0.6)
      expect(rootGroups(nexus)).toBe(1)
      expect(nexus.query(`FIND(?b.support.score) ${BELIEF('Loud')}`)).toEqual([0.6])
      // Three independent moderate sources say more than one, and still not
      // enough to be a probability.
      assert_(nexus, 'Loud', 'Bob', 'support', 0.6)
      assert_(nexus, 'Loud', 'Carol', 'support', 0.6)
      expect(rootGroups(nexus)).toBe(3)
      const [score] = nexus.query(`FIND(?b.support.score) ${BELIEF('Loud')}`) as number[]
      expect(score).toBeCloseTo(1 - 0.4 ** 3, 10)
      expect(nexus.query(`FIND(?b.status) ${BELIEF('Loud')}`)).toEqual(['accepted'])
    })
  })

  it('merges groups that share Evidence', async () => {
    await withNexus('shared-evidence', (nexus) => {
      // Two people relaying the same observation are one observation. The
      // third claim citing both is what collapses two apparently independent
      // groups into one — the shape manufactured corroboration takes.
      const seen = newEvidence(nexus, 'the same observation')
      assert_(nexus, 'Loud', 'Alice', 'support', 0.6, seen)
      assert_(nexus, 'Loud', 'Bob', 'support', 0.6, seen)
      expect(rootGroups(nexus)).toBe(1)
      expect(nexus.query(`FIND(?b.support.score) ${BELIEF('Loud')}`)).toEqual([0.6])
    })
  })

  it('holds a contested claim as contested rather than deciding it', async () => {
    await withNexus('contested', (nexus) => {
      assert_(nexus, 'Loud', 'Alice', 'support', 0.8)
      assert_(nexus, 'Loud', 'Bob', 'reject', 0.8)
      expect(nexus.query(`FIND(?b.status) ${BELIEF('Loud')}`)).toEqual(['contested'])
      expect(
        nexus.query(`FIND(?b.uncertainty.level) ${BELIEF('Loud')}`),
      ).toEqual(['high'])
    })
  })

  it('never infers rejection from an absence of support', async () => {
    await withNexus('rejection', (nexus) => {
      // Rejection needs positive opposition. Silence stays insufficient.
      assert_(nexus, 'Loud', 'Alice', 'reject', 0.9)
      expect(nexus.query(`FIND(?b.status) ${BELIEF('Loud')}`)).toEqual(['rejected'])
      expect(nexus.query(`FIND(?b.status) ${BELIEF('Quiet')}`)).toEqual([
        'insufficient',
      ])
    })
  })

  it('leaves a retracted claim out and says why', async () => {
    await withNexus('retracted', (nexus) => {
      const id = assert_(nexus, 'Loud', 'Alice', 'support', 0.9)
      expect(nexus.query(`FIND(?b.status) ${BELIEF('Loud')}`)).toEqual(['accepted'])
      nexus.execute(`TRANSITION "${id}" TO "retracted"`)
      // Withdrawn is history, and history is not what this Brain holds now.
      expect(nexus.query(`FIND(?b.status) ${BELIEF('Loud')}`)).toEqual([
        'insufficient',
      ])
      expect(
        nexus.query(`FIND(?b.explanation.excluded) ${BELIEF('Loud')}`),
      ).toEqual([[{ assertion_id: id, reason: 'lifecycle_retracted' }]])
    })
  })

  it('admits a mode by policy, and excludes one by naming the reason', async () => {
    await withNexus('modes', (nexus) => {
      const [pid] = nexus.query(
        `FIND(?p.id) WHERE {
           ?s CONCEPT {name: "Alice"} ?o CONCEPT {name: "Loud"}
           ?p PROPOSITION (?s, "prefers", ?o)
         }`,
      ) as string[]
      nexus.execute(
        `CREATE ASSERTION ?a {
           SET FIELDS { proposition: :p, asserted_by: "C-1", stance: "support", mode: "hypothetical", confidence: 0.95 }
         }`,
        { p: pid! },
      )
      // Entertained without commitment is not an answer to "what is the case".
      expect(nexus.query(`FIND(?b.status) ${BELIEF('Loud')}`)).toEqual([
        'insufficient',
      ])
      expect(
        nexus.query(`FIND(?b.explanation.excluded) ${BELIEF('Loud')}`),
      ).toEqual([[{ assertion_id: 'A-1', reason: 'hypothetical_not_requested' }]])
      // A policy that asks for predictions is a different question, and says so
      // by carrying a different identity.
      expect(
        nexus.query(
          `FIND(?b.basis.policy.id) ${BELIEF('Loud')} WITH EPISTEMIC {policy: "forecast"}`,
        ),
      ).toEqual(['kip:policy:forecast'])
    })
  })

  it('changes its identity when a threshold is overridden', async () => {
    await withNexus('custom-policy', (nexus) => {
      assert_(nexus, 'Loud', 'Alice', 'support', 0.6)
      expect(nexus.query(`FIND(?b.status) ${BELIEF('Loud')}`)).toEqual(['uncertain'])
      // An answer reporting `kip:policy:baseline` while running on different
      // numbers would be a false audit trail — worse than none, because it
      // looks like one.
      expect(
        nexus.query(
          `FIND(?b.status, ?b.basis.policy.id) ${BELIEF('Loud')} WITH EPISTEMIC {accept: 0.5}`,
        ),
      ).toEqual([['accepted', 'kip:policy:baseline+custom']])
    })
  })

  it('warns about the stages it does not have', async () => {
    await withNexus('warnings', (nexus) => {
      // A caller reading `accepted` without these would believe the engine
      // weighed who said it and how good the evidence was.
      const [warnings] = nexus.query(
        `FIND(?b.explanation.warnings) ${BELIEF('Quiet')}`,
      ) as string[][]
      expect(warnings).toHaveLength(2)
      expect(warnings?.join(' ')).toMatch(/protected actor trust weights/)
      expect(warnings?.join(' ')).toMatch(/no evidence-quality evaluation/)
    })
  })

  it('turns support for a rival value into opposition on a functional slot', async () => {
    await withNexus('functional', (nexus) => {
      // The schema says the slot holds one value, so claiming another value
      // *is* disagreeing — even though no Assertion anywhere says "not this".
      const pid = (
        nexus.query(
          `FIND(?p.id) WHERE {
             ?s CONCEPT {name: "api"} ?o CONCEPT {name: "healthy"}
             ?p PROPOSITION (?s, "status", ?o)
           }`,
        ) as string[]
      )[0]
      const rival = (
        nexus.query(
          `FIND(?p.id) WHERE {
             ?s CONCEPT {name: "api"} ?o CONCEPT {name: "degraded"}
             ?p PROPOSITION (?s, "status", ?o)
           }`,
        ) as string[]
      )[0]
      const alice = (
        nexus.query('FIND(?c.id) WHERE { ?c CONCEPT {name: "Alice"} }') as string[]
      )[0]
      const bob = (
        nexus.query('FIND(?c.id) WHERE { ?c CONCEPT {name: "Bob"} }') as string[]
      )[0]
      const claim = (p: string, who: string, confidence: number) =>
        nexus.execute(
          `CREATE ASSERTION ?a {
             SET FIELDS { proposition: :p, asserted_by: :who, stance: "support", mode: "stated", confidence: ${confidence} }
           }`,
          { p, who: { id: who } },
        )
      claim(pid!, alice!, 0.8)
      claim(rival!, bob!, 0.8)

      const status = nexus.query(
        `FIND(?b.status) WHERE {
           ?s CONCEPT {name: "api"} ?o CONCEPT {name: "healthy"}
           ?p PROPOSITION (?s, "status", ?o)
           ?b BELIEF (?p)
         }`,
      )
      expect(status).toEqual(['contested'])

      // BELIEF SLOT reports the conflict set, not a winner: naming one would
      // take a side the record does not take.
      const [slot] = nexus.query(
        `FIND(?slot) WHERE {
           ?s CONCEPT {name: "api"}
           ?slot BELIEF SLOT (?s, "status")
         }`,
      ) as {
        status: string
        candidate_projections: unknown[]
        accepted_values: string[]
        basis: { policy: { id: string } }
        uncertainty: { level: string }
      }[]
      expect(slot?.candidate_projections).toHaveLength(2)
      expect(slot?.accepted_values).toEqual([])
      // §47.3: the slot states its own status, so the Agent does not have to
      // derive it by scanning the candidates. Two candidates opposing each
      // other through a functional predicate is a contested slot.
      expect(slot?.status).toBe('contested')
      // And its basis names the policy and coordinate it ran under (§47.3),
      // which is what an empty slot would otherwise have nowhere to report.
      expect(typeof slot?.basis.policy.id).toBe('string')
      expect(slot).not.toHaveProperty('policy')
      expect(slot).not.toHaveProperty('temporal')
      expect(slot?.uncertainty.level).toBe('high')
    })
  })

  it('outputs no score under a structural policy and leads a slot by roots', async () => {
    await withNexus('structural-leading', (nexus) => {
      // §21.10: no confidence arithmetic and no numeric output; a slot's
      // `leading` compares independent roots, never numeric support.
      nexus.execute(`MUTATE {
        CREATE CONCEPT ?up { TYPE "Status" NAME "up" }
        CREATE CONCEPT ?down { TYPE "Status" NAME "down" }
      }`)
      for (const [by, value] of [['Alice', 'up'], ['Bob', 'up'], ['Carol', 'down']] as const) {
        nexus.execute(`MUTATE {
          ASSERT (:svc, "status", :value) { by: :by, mode: "observed", at: "2026-01-01T00:00:00.000Z" }
        }`, {
          svc: String(nexus.query('FIND(?s.id) WHERE { ?s CONCEPT {name: "api"} }')[0]),
          value: String(nexus.query(`FIND(?v.id) WHERE { ?v CONCEPT {name: "${value}"} }`)[0]),
          by: String(nexus.query(`FIND(?p.id) WHERE { ?p CONCEPT {name: "${by}"} }`)[0]),
        })
      }
      for (const policy of ['kip:policy:structural', 'kip:memory-default']) {
        expect(
          nexus.query(`FIND(?v.name, ?b.status, ?b.leading, ?b.support.score, ?b.support.score_semantics) WHERE {
            ?s CONCEPT {name: "api"}
            ?v CONCEPT {type: "Status"}
            FILTER(?v.name == "up" || ?v.name == "down")
            ?p PROPOSITION (?s, "status", ?v)
            ?b BELIEF (?p)
          } WITH EPISTEMIC {policy: "${policy}"} ORDER BY ?v.name ASC`),
        ).toEqual([
          ['down', 'contested', 'opposition', null, null],
          ['up', 'contested', 'support', null, null],
        ])
      }
    })
  })

  it('reads time bounds in FIND … FOR TIME as a projection does', async () => {
    await withNexus('for-time-bounds', (nexus) => {
      // §25.2, §25.5: a bound whose earliest is after the instant is outside it.
      nexus.execute(`MUTATE {
        CREATE CONCEPT ?up { TYPE "Status" NAME "later" }
        ASSERT (:svc, "status", ?up) {
          by: :svc, mode: "observed", at: "2026-01-01T00:00:00.000Z",
          valid: {from: {earliest: "2030-01-01T00:00:00.000Z"}, until: {latest: "2031-01-01T00:00:00.000Z"}}
        }
      }`, { svc: String(nexus.query('FIND(?s.id) WHERE { ?s CONCEPT {name: "api"} }')[0]) })
      const find = (at: string) =>
        nexus.query(`FIND(?a.id) WHERE { ?a ASSERTION {} } FOR TIME "${at}"`)
      expect(find('2026-06-01T00:00:00.000Z')).toEqual([])
      expect(find('2030-06-01T00:00:00.000Z')).toHaveLength(1)
      expect(find('2031-06-01T00:00:00.000Z')).toEqual([])
    })
  })

  it('matches an Activity by its top-level status', async () => {
    await withNexus('activity-status', (nexus) => {
      // An Activity's status is a top-level field (§16), not a lifecycle member.
      nexus.execute(`MUTATE {
        CREATE ACTIVITY ?run { SET FIELDS { activity_class: "inference", status: "completed" } }
      }`)
      expect(
        nexus.query('FIND(?a.status) WHERE { ?a ACTIVITY {status: "completed"} }'),
      ).toEqual(['completed'])
    })
  })

  it('treats merged Concepts as one value under complete slots and temporal succession', async () => {
    const completePkg: SchemaPackage = {
      format: 'KIP-Schema-Package',
      manifest: {
        package_id: 'kip://conformance/complete-slot',
        version: '1.0.0',
        package_ref: 'kip://conformance/complete-slot@1.0.0',
      },
      definitions: {
        predicates: {
          mode: {
            kind: 'PredicateType',
            description: 'Exhaustive single-valued mode.',
            functional: true,
            complete: true,
          },
        },
      },
    }
    const stub = env.KIP_DB.getByName('proj-merged-complete')
    await runInDurableObject(stub, (_instance, state) => {
      const nexus = CognitiveNexus.connect(state.storage)
      nexus.activatePackages([COGNITIVE_MEMORY, OPTIONS, STATUS_PACKAGE, completePkg])
      const created = nexus.execute(`MUTATE {
        CREATE CONCEPT ?svc { TYPE "Service" NAME "api" }
        CREATE CONCEPT ?old { TYPE "Status" NAME "primary" }
        CREATE CONCEPT ?new { TYPE "Status" NAME "active" }
        CREATE EVIDENCE ?e { SET FIELDS { evidence_class: "observation", payload: "ok", observed_at: "2026-09-01T00:00:00.000Z" } }
        ENSURE PROPOSITION ?p_old (?svc, "mode", ?old)
        ENSURE PROPOSITION ?p_new (?svc, "mode", ?new)
        CREATE ASSERTION ?a_old {
          SET FIELDS { proposition: ?p_old, asserted_by: ?svc, stance: "support", mode: "stated", confidence: 0.9, asserted_at: "2026-09-01T00:00:00.000Z" }
          SET STRUCTURAL { ("evidence", ?e) { role: "support" } }
        }
        CREATE ASSERTION ?a_new {
          SET FIELDS { proposition: ?p_new, asserted_by: ?svc, stance: "support", mode: "stated", confidence: 0.9, asserted_at: "2026-09-05T00:00:00.000Z" }
          SET STRUCTURAL { ("evidence", ?e) { role: "support" } }
        }
      }`).handles
      nexus.execute('MERGE CONCEPT :old INTO :new', { old: created.old!, new: created.new! })
      expect(
        nexus.query(
          `FIND(?b_old.status, ?b_new.status, ?slot.status, ?slot.accepted_values) WHERE {
            ?b_old BELIEF (id: :p_old)
            ?b_new BELIEF (id: :p_new)
            ?slot BELIEF SLOT (:svc, "mode")
          } FOR TIME "2026-09-20T00:00:00.000Z"`,
          { p_old: created.p_old!, p_new: created.p_new!, svc: { id: created.svc! } },
        ),
      ).toEqual([['accepted', 'accepted', 'accepted', [{ id: created.new! }]]])

      // A non-string predicate parameter on a partitioned BELIEF SLOT is TypeMismatch,
      // not SchemaSymbolNotFound.
      expect(() =>
        nexus.query('FIND(?slot.status) WHERE { ?slot BELIEF SLOT (:svc, :pred, "editor") }', {
          svc: { id: created.svc! },
          pred: 123,
        }),
      ).toThrowError(expect.objectContaining({ code: 'TypeMismatch' }))
    })
  })
})
