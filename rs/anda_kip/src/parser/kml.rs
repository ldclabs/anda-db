//! KML — the Cognitive Mutation Language (Spec §51–§62).
//!
//! Two things happen here that a plain grammar would not do:
//!
//! - `ASSERT` is desugared into exactly what §55.1 defines it as — `ENSURE
//!   PROPOSITION` + `CREATE ASSERTION` (+ `TRANSITION ... TO "superseded"`) —
//!   and nothing beyond those parts is fabricated;
//! - the mutation guards run, so a command that would ask an engine to rewrite
//!   immutable epistemic payload is rejected before it reaches one.

use std::collections::BTreeSet;

use super::common::{
    Flavor, KeyFault, assignments, bound_object, collect_bound_object_handles,
    collect_mutation_value_handles, collect_mutation_value_paths, collect_where_variables,
    element_ref, key_fault, mutation_value, object_matcher, proposition_matcher, scalar,
    symbol_ref, unset_field_set, variable, where_block,
};
use super::lexer::{
    Parsed, block, eat, eat_one_of, fail, first, map, opt_after, quoted_string, symbol, trivia,
    words,
};
use crate::ast::{
    Assignments, BoundValue, ConceptCreate, ConceptUpsert, DefineCommand, DefineKind, DotPathVar,
    ElementRef, EnsureProposition, ExpectVersion, FacetAssignment, FacetUnset, KipValue,
    KmlStatement, MatchValue, MergeConcept, MutationClause, MutationValue, ObjectMatcher, PredAtom,
    PredTerm, PropositionMatcher, PurgePayloadStatement, PurgeStatement, RecordCreate, Scalar,
    SetRetention, StructuralEdge, StructuralRemoval, SymbolRef, Term, Transition, UpdateAction,
    UpdateExpr, UpdateStatement, VersionPlane, WhereClause, transition_state,
};
use crate::error::KipError;

/// Assertion payload that is immutable after creation (Spec §13.7).
///
/// These are the field names §13.2 gives the slots, which is also what KML
/// source writes and what the wire view renders — one spelling per slot, so
/// there is no second name that reaches the same state unguarded.
const ASSERTION_IMMUTABLE: &[&str] = &[
    "proposition",
    "asserted_by",
    "stance",
    "mode",
    "confidence",
    "asserted_at",
    "valid_time",
    "context_refs",
    "evidence",
];

/// Evidence payload and observation identity are immutable (Spec §15.5).
const EVIDENCE_IMMUTABLE: &[&str] = &[
    "evidence_class",
    "payload",
    "content_digest",
    "media_type",
    "observed_at",
];

/// A Proposition tuple is immutable after creation (Spec §12.5).
const PROPOSITION_IMMUTABLE: &[&str] = &["subject", "predicate", "object"];

/// Every mutation that is one clause: its opening keywords, and the rule for
/// what follows. `ASSERT` is not here because it stands for several clauses.
type Rule<T> = for<'a> fn(&'a str) -> Parsed<'a, T>;
const MUTATIONS: &[(&[&str], Rule<MutationClause>)] = &[
    (&["CREATE", "CONCEPT"], |i| {
        map(create_concept(i), MutationClause::CreateConcept)
    }),
    (&["CREATE", "EVIDENCE"], |i| {
        map(create_record(i), MutationClause::CreateEvidence)
    }),
    (&["CREATE", "ASSERTION"], |i| {
        map(create_record(i), MutationClause::CreateAssertion)
    }),
    (&["CREATE", "ACTIVITY"], |i| {
        map(create_record(i), MutationClause::CreateActivity)
    }),
    (&["UPSERT", "CONCEPT"], |i| {
        map(upsert_concept(i), MutationClause::UpsertConcept)
    }),
    (&["ENSURE", "PROPOSITION"], |i| {
        map(ensure_proposition(i), MutationClause::EnsureProposition)
    }),
    (&["UPDATE"], |i| {
        map(update_statement(i), MutationClause::Update)
    }),
    (&["TRANSITION"], |i| {
        map(transition_statement(i), MutationClause::Transition)
    }),
    (&["SET", "RETENTION"], |i| {
        map(set_retention(i), MutationClause::SetRetention)
    }),
    // Before `PURGE`, whose target `PAYLOAD` would otherwise be read as.
    (&["PURGE", "PAYLOAD"], |i| {
        map(purge_payload_statement(i), MutationClause::PurgePayload)
    }),
    (&["PURGE"], |i| {
        map(purge_statement(i), MutationClause::Purge)
    }),
    (&["MERGE", "CONCEPT"], |i| {
        map(merge_concept(i), MutationClause::MergeConcept)
    }),
];

/// The KML statement `input` opens with — a `MUTATE` block, a single mutation
/// that is still a one-clause transaction, or a `DEFINE` — or `None` when it
/// opens with none.
pub(crate) fn statement(input: &str) -> Option<Parsed<'_, KmlStatement>> {
    // DEFINE changes the Schema Environment every later clause resolves
    // against, so it is a statement of its own (Spec §20.16).
    if let Some(rest) = eat(input, &["DEFINE"]) {
        return Some(map(define(rest), |define| KmlStatement {
            explicit_transaction: false,
            clauses: vec![MutationClause::Define(define)],
        }));
    }
    let mut clauses = Vec::new();
    let explicit_transaction = eat(input, &["MUTATE"]);
    let parsed = match explicit_transaction {
        Some(rest) => mutate_block(rest, &mut clauses),
        None => mutation(input, 0, &mut clauses)?,
    };
    Some(map(parsed, |()| KmlStatement {
        explicit_transaction: explicit_transaction.is_some(),
        clauses,
    }))
}

/// `"{" mutation { mutation } "}"`
fn mutate_block<'a>(input: &'a str, clauses: &mut Vec<MutationClause>) -> Parsed<'a, ()> {
    let mut seq = 0;
    let (rest, written) = block(input, |at| {
        let parsed = mutation(at, seq, clauses).unwrap_or_else(|| {
            if eat(at, &["DEFINE"]).is_some() {
                return fail(
                    at,
                    "a mutation: DEFINE is a standalone operation and cannot appear inside MUTATE",
                );
            }
            fail(
                at,
                "a mutation — CREATE, UPSERT CONCEPT, ENSURE PROPOSITION, ASSERT, UPDATE, \
                 TRANSITION, SET RETENTION, PURGE or MERGE CONCEPT — or `}`",
            )
        });
        seq += 1;
        parsed
    })?;
    if written.is_empty() {
        return fail(input, "at least one mutation inside MUTATE { ... }");
    }
    Ok((rest, ()))
}

/// Appends the clauses of the mutation `input` opens with, the `seq`-th of its
/// transaction, or returns `None` when it opens with none.
fn mutation<'a>(
    input: &'a str,
    seq: usize,
    clauses: &mut Vec<MutationClause>,
) -> Option<Parsed<'a, ()>> {
    if let Some(rest) = eat(input, &["ASSERT"]) {
        return Some(assert_statement(rest, seq, clauses));
    }
    let (rest, rule) = eat_one_of(input, MUTATIONS)?;
    Some(map(rule(rest), |clause| clauses.push(clause)))
}

/// `variable` used as a mutation-local handle.
fn handle(input: &str) -> Parsed<'_, String> {
    match first(input) {
        b'?' => variable(input),
        _ => fail(input, "a local handle such as ?name for what is created"),
    }
}

/// `[ handle ]`
fn opt_handle(input: &str) -> Parsed<'_, Option<String>> {
    match first(input) {
        b'?' => map(variable(input), Some),
        _ => Ok((input, None)),
    }
}

// ---------------------------------------------------------------------------
// Shared mutation clauses
// ---------------------------------------------------------------------------

/// One clause of a mutation: what identifies the element, or a change to it.
enum BodyClause {
    Type(SymbolRef),
    ClientKey(Scalar),
    Name(Scalar),
    Match(ObjectMatcher),
    Action(UpdateAction),
}

/// How one kind of clause is written. Each mutation lists the kinds it admits,
/// so a clause it does not admit is refused before anything in it is read.
type ClauseRule = (&'static [&'static str], Rule<BodyClause>);

const TYPE: ClauseRule = (&["TYPE"], |i| map(symbol_ref(i), BodyClause::Type));
const CLIENT_KEY: ClauseRule = (&["CLIENT", "KEY"], |i| {
    map(scalar(i), BodyClause::ClientKey)
});
const NAME: ClauseRule = (&["NAME"], |i| map(scalar(i), BodyClause::Name));
const MATCH: ClauseRule = (&["MATCH"], |i| {
    map(object_matcher(i, Flavor::Exact), BodyClause::Match)
});
const SET_FIELDS: ClauseRule = (&["SET", "FIELDS"], |i| {
    map(assignments(i), |values| {
        BodyClause::Action(UpdateAction::SetFields(values))
    })
});
const SET_ATTRIBUTES: ClauseRule = (&["SET", "ATTRIBUTES"], |i| {
    map(assignments(i), |values| {
        BodyClause::Action(UpdateAction::SetAttributes(values))
    })
});
const SET_FACET: ClauseRule = (&["SET", "FACET"], |i| {
    let (i, facet) = symbol_ref(i)?;
    map(assignments(i), |values| {
        BodyClause::Action(UpdateAction::SetFacet(FacetAssignment { facet, values }))
    })
});
const SET_STRUCTURAL: ClauseRule = (&["SET", "STRUCTURAL"], |i| {
    map(block(i, structural_edge), |edges| {
        BodyClause::Action(UpdateAction::SetStructural(edges))
    })
});
const UNSET_ATTRIBUTES: ClauseRule = (&["UNSET", "ATTRIBUTES"], |i| {
    map(unset_field_set(i), |fields| {
        BodyClause::Action(UpdateAction::UnsetAttributes(fields))
    })
});
const UNSET_FACET: ClauseRule = (&["UNSET", "FACET"], |i| {
    let (i, facet) = symbol_ref(i)?;
    map(unset_field_set(i), |fields| {
        BodyClause::Action(UpdateAction::UnsetFacet(FacetUnset { facet, fields }))
    })
});
const UNSET_STRUCTURAL: ClauseRule = (&["UNSET", "STRUCTURAL"], |i| {
    map(structural_removals(i), |removals| {
        BodyClause::Action(UpdateAction::UnsetStructural(removals))
    })
});

/// `( "field", target )`, the entry both structural clauses list.
fn structural_entry(input: &str) -> Parsed<'_, (SymbolRef, MutationValue)> {
    let (input, ()) = symbol(input, '(')?;
    let (input, field) = symbol_ref(input)?;
    let (input, ()) = symbol(input, ',')?;
    let (input, value) = mutation_value(input)?;
    let (input, ()) = symbol(input, ')')?;
    Ok((input, (field, value)))
}

/// `SET STRUCTURAL { ("field", target) {options} ... }`
fn structural_edge(input: &str) -> Parsed<'_, StructuralEdge> {
    let (input, (field, value)) = structural_entry(input)?;
    let (input, options) = match first(input) {
        b'{' => map(bound_object(input), Some)?,
        _ => (input, None),
    };
    Ok((
        input,
        StructuralEdge {
            field,
            value,
            options,
        },
    ))
}

/// `UNSET STRUCTURAL { ("field", target) ... }`
///
/// An entry is the `SET STRUCTURAL` entry without its options object: removal is
/// per reference, ordered fields re-densify, and cardinality is validated at
/// commit (Spec §17.5).
fn structural_removals(input: &str) -> Parsed<'_, Vec<StructuralRemoval>> {
    let (rest, removals) = block(input, |i| {
        map(structural_entry(i), |(field, value)| StructuralRemoval {
            field,
            value,
        })
    })?;
    if removals.is_empty() {
        return fail(
            input,
            "at least one (field, target) entry: UNSET STRUCTURAL removes named references",
        );
    }
    Ok((rest, removals))
}

/// `{ EXPECT VERSION n [OF ATTRIBUTES | STRUCTURAL | RETENTION | FACET "X"] }` —
/// the trailing guards every mutation ends with (Spec §52.8), at most one per
/// plane (§35.1).
fn expect_version_clauses(input: &str) -> Parsed<'_, Vec<ExpectVersion>> {
    let mut guards: Vec<ExpectVersion> = Vec::new();
    let mut input = trivia(input);
    while let Some(rest) = eat(input, &["EXPECT", "VERSION"]) {
        let (rest, version) = scalar(rest)?;
        let (rest, plane) = opt_after(rest, &["OF"], version_plane)?;
        let guard = ExpectVersion { version, plane };
        if guards.iter().any(|g| g.plane_key() == guard.plane_key()) {
            return fail(
                input,
                "one EXPECT VERSION guard per plane: two guards on one plane cannot both be meant",
            );
        }
        guards.push(guard);
        input = trivia(rest);
    }
    Ok((input, guards))
}

fn version_plane(input: &str) -> Parsed<'_, VersionPlane> {
    if let Some(input) = eat(input, &["ATTRIBUTES"]) {
        Ok((input, VersionPlane::Attributes))
    } else if let Some(input) = eat(input, &["STRUCTURAL"]) {
        Ok((input, VersionPlane::Structural))
    } else if let Some(input) = eat(input, &["RETENTION"]) {
        Ok((input, VersionPlane::Retention))
    } else if let Some(input) = eat(input, &["FACET"]) {
        map(symbol_ref(input), VersionPlane::Facet)
    } else {
        fail(
            input,
            "a version plane: ATTRIBUTES, STRUCTURAL, RETENTION or FACET \"name\"",
        )
    }
}

/// Re-checks the one-guard-per-plane rule on a tree that did not come through
/// [`expect_version_clauses`].
fn check_guards(guards: &[ExpectVersion]) -> Result<(), KipError> {
    let mut seen = BTreeSet::new();
    for guard in guards {
        super::validation::scalar(&guard.version)?;
        if !seen.insert(guard.plane_key()) {
            return Err(KipError::invalid_syntax(format!(
                "EXPECT VERSION guards the {} plane twice; one guard per plane",
                guard.plane_key()
            )));
        }
    }
    Ok(())
}

/// A mutation body folded into typed slots.
#[derive(Default)]
struct Body {
    r#type: Option<SymbolRef>,
    client_key: Option<Scalar>,
    name: Option<Scalar>,
    r#match: Option<ObjectMatcher>,
    set_fields: Option<Assignments>,
    set_attributes: Option<Assignments>,
    set_facets: Vec<FacetAssignment>,
    unset_attributes: Option<Vec<String>>,
    unset_facets: Vec<FacetUnset>,
    set_structural: Option<Vec<StructuralEdge>>,
    unset_structural: Option<Vec<StructuralRemoval>>,
}

impl Body {
    /// Takes one clause in, or reports that its single slot is already filled.
    fn add(&mut self, clause: BodyClause) -> bool {
        fn fill<T>(slot: &mut Option<T>, value: T) -> bool {
            slot.replace(value).is_none()
        }
        match clause {
            BodyClause::Type(v) => fill(&mut self.r#type, v),
            BodyClause::ClientKey(v) => fill(&mut self.client_key, v),
            BodyClause::Name(v) => fill(&mut self.name, v),
            BodyClause::Match(v) => fill(&mut self.r#match, v),
            BodyClause::Action(action) => match action {
                UpdateAction::SetFields(v) => fill(&mut self.set_fields, v),
                UpdateAction::SetAttributes(v) => fill(&mut self.set_attributes, v),
                UpdateAction::UnsetAttributes(v) => fill(&mut self.unset_attributes, v),
                UpdateAction::SetStructural(v) => fill(&mut self.set_structural, v),
                UpdateAction::UnsetStructural(v) => fill(&mut self.unset_structural, v),
                UpdateAction::SetFacet(v) => {
                    self.set_facets.push(v);
                    true
                }
                UpdateAction::UnsetFacet(v) => {
                    self.unset_facets.push(v);
                    true
                }
            },
        }
    }

    /// Reads one clause of the kinds in `admitted`, if one comes next.
    fn read<'a>(&mut self, at: &'a str, admitted: &[ClauseRule]) -> Option<Parsed<'a, ()>> {
        let (rest, rule) = eat_one_of(at, admitted)?;
        Some(rule(rest).and_then(|(rest, clause)| {
            if self.add(clause) {
                Ok((rest, ()))
            } else {
                fail(at, "at most one clause of this kind in a mutation")
            }
        }))
    }
}

/// `"{" { clause } "}"`, limited to the kinds this mutation admits.
fn body<'a>(input: &'a str, admitted: &[ClauseRule], expected: &'static str) -> Parsed<'a, Body> {
    let mut body = Body::default();
    let (rest, _) = block(input, |at| {
        body.read(at, admitted)
            .unwrap_or_else(|| fail(at, expected))
    })?;
    Ok((rest, body))
}

// ---------------------------------------------------------------------------
// CREATE / UPSERT / ENSURE
// ---------------------------------------------------------------------------

fn create_concept(input: &str) -> Parsed<'_, ConceptCreate> {
    let (input, handle) = handle(input)?;
    let (input, body) = body(
        input,
        &[
            TYPE,
            CLIENT_KEY,
            NAME,
            SET_FIELDS,
            SET_ATTRIBUTES,
            SET_FACET,
            SET_STRUCTURAL,
        ],
        "a clause CREATE CONCEPT admits — TYPE, CLIENT KEY, NAME, SET FIELDS, SET ATTRIBUTES, \
         SET FACET or SET STRUCTURAL — or `}`",
    )?;
    Ok((
        input,
        ConceptCreate {
            handle,
            r#type: body.r#type,
            client_key: body.client_key,
            name: body.name,
            set_fields: body.set_fields,
            set_attributes: body.set_attributes,
            set_facets: body.set_facets,
            set_structural: body.set_structural,
        },
    ))
}

fn upsert_concept(input: &str) -> Parsed<'_, ConceptUpsert> {
    let (rest, handle) = handle(input)?;
    let start = trivia(rest);
    let (rest, body) = body(
        start,
        &[
            MATCH,
            SET_FIELDS,
            SET_ATTRIBUTES,
            SET_FACET,
            UNSET_ATTRIBUTES,
            UNSET_FACET,
            SET_STRUCTURAL,
            UNSET_STRUCTURAL,
        ],
        "a clause UPSERT CONCEPT admits — MATCH, SET FIELDS, or SET / UNSET ATTRIBUTES, FACET or \
         STRUCTURAL — or `}`; an EXPECT VERSION guard follows the closing brace",
    )?;
    // Identity for an upsert is `id` or `key`. A name-only match is forbidden
    // because names are mutable grounding state with duplicates allowed, so
    // "the Concept named X" can silently address a different node over time.
    if body
        .r#match
        .as_ref()
        .is_none_or(|matcher| !upsert_has_stable_identity_selector(matcher))
    {
        return fail(
            start,
            "a required MATCH on a stable identity — {id: <literal-or-parameter>} or \
             {key: <literal-or-parameter>}; name is mutable grounding state and never identifies \
             a Concept",
        );
    }
    // §52.8: the guard follows the closing brace, where every other mutation
    // keeps its preconditions.
    let (rest, expect_versions) = expect_version_clauses(rest)?;
    Ok((
        rest,
        ConceptUpsert {
            handle,
            r#match: body.r#match,
            expect_versions,
            set_fields: body.set_fields,
            set_attributes: body.set_attributes,
            set_facets: body.set_facets,
            unset_attributes: body.unset_attributes,
            unset_facets: body.unset_facets,
            set_structural: body.set_structural,
            unset_structural: body.unset_structural,
        },
    ))
}

fn upsert_has_stable_identity_selector(matcher: &ObjectMatcher) -> bool {
    ["id", "key"].iter().any(|field| {
        matches!(
            matcher.get(*field),
            Some(MatchValue::Literal(_) | MatchValue::Param(_))
        )
    })
}

/// `CREATE EVIDENCE | ASSERTION | ACTIVITY`, which share one body.
fn create_record(input: &str) -> Parsed<'_, RecordCreate> {
    let (input, handle) = handle(input)?;
    let (input, body) = body(
        input,
        &[CLIENT_KEY, SET_FIELDS, SET_FACET, SET_STRUCTURAL],
        "a clause this CREATE admits — CLIENT KEY, SET FIELDS, SET FACET or SET STRUCTURAL — \
         or `}`",
    )?;
    Ok((
        input,
        RecordCreate {
            handle,
            client_key: body.client_key,
            set_fields: body.set_fields,
            set_facets: body.set_facets,
            set_structural: body.set_structural,
        },
    ))
}

fn ensure_proposition(input: &str) -> Parsed<'_, EnsureProposition> {
    let (input, handle) = opt_handle(input)?;
    let (rest, (subject, predicate, object)) = creatable_tuple(input)?;
    let (rest, expect_versions) = expect_version_clauses(rest)?;
    Ok((
        rest,
        EnsureProposition {
            handle,
            subject,
            predicate,
            object,
            expect_versions,
        },
    ))
}

/// The tuple a resolve-or-create statement needs.
///
/// `(id: ...)` is match-only: it names a Proposition that must already exist, so
/// it cannot drive `ENSURE PROPOSITION` — or the `ASSERT` sugar that desugars
/// through it — whose job is to create the tuple when it is absent.
fn creatable_tuple(input: &str) -> Parsed<'_, (Term, PredAtom, Term)> {
    let at = trivia(input);
    let (rest, matcher) = proposition_matcher(at, Flavor::Exact)?;
    let PropositionMatcher::Tuple(triple) = matcher else {
        return fail(
            at,
            "a (subject, predicate, object) tuple: (id: ...) only matches an existing \
             Proposition, and no structure can be created from an id",
        );
    };
    match triple.predicate {
        PredTerm::Atom(atom @ (PredAtom::Literal(_) | PredAtom::Param(_))) => {
            Ok((rest, (triple.subject, atom, triple.object)))
        }
        _ => fail(
            at,
            "an exact quoted predicate or :parameter; ?variables, alternation and hop \
             quantifiers are KQL read-pattern syntax",
        ),
    }
}

// ---------------------------------------------------------------------------
// ASSERT — normative sugar (Spec §55.1)
// ---------------------------------------------------------------------------

fn assert_statement<'a>(
    input: &'a str,
    seq: usize,
    clauses: &mut Vec<MutationClause>,
) -> Parsed<'a, ()> {
    let (input, written_handle) = opt_handle(input)?;
    let (rest, (subject, predicate, object)) = creatable_tuple(input)?;
    let at = trivia(rest);
    let (rest, members) = assignments(at)?;
    let members = match AssertMembers::read(members) {
        Ok(members) => members,
        Err(expected) => return fail(at, expected),
    };
    let (rest, superseding) = opt_after(rest, &["SUPERSEDING"], element_ref)?;

    // `#` cannot occur in a source identifier; `seq` separates the generated
    // handles of otherwise anonymous ASSERT clauses.
    let assertion_handle = written_handle.unwrap_or_else(|| format!("#assert{seq}"));
    let proposition_handle = format!("{assertion_handle}#proposition");
    clauses.push(MutationClause::EnsureProposition(EnsureProposition {
        handle: Some(proposition_handle.clone()),
        subject,
        predicate,
        object,
        expect_versions: Vec::new(),
    }));
    clauses.push(MutationClause::CreateAssertion(
        members.into_record(assertion_handle.clone(), proposition_handle),
    ));
    if let Some(target) = superseding {
        clauses.push(MutationClause::Transition(Transition {
            target,
            to: Scalar::Literal(KipValue::String(transition_state::SUPERSEDED.into())),
            by: Some(ElementRef::Handle(assertion_handle)),
            set_fields: None,
            set_structural: None,
            where_clauses: None,
            limit: None,
            expect_versions: Vec::new(),
        }));
    }
    Ok((rest, ()))
}

/// The members an `ASSERT` block may carry (§55.1), read once.
struct AssertMembers {
    by: MutationValue,
    mode: MutationValue,
    stance: MutationValue,
    confidence: Option<MutationValue>,
    asserted_at: Option<MutationValue>,
    valid_time: Option<MutationValue>,
    context: Option<MutationValue>,
    evidence: Option<MutationValue>,
    client_key: Option<Scalar>,
}

impl AssertMembers {
    fn read(members: Assignments) -> Result<Self, &'static str> {
        let (mut by, mut mode, mut stance, mut confidence) = (None, None, None, None);
        let (mut asserted_at, mut valid_time, mut evidence, mut key) = (None, None, None, None);
        let mut context = None;
        for (name, value) in members {
            let slot = match name.as_str() {
                "by" => &mut by,
                "mode" => &mut mode,
                "stance" => &mut stance,
                "confidence" => &mut confidence,
                "at" => &mut asserted_at,
                "valid" => &mut valid_time,
                "context" => &mut context,
                "evidence" => &mut evidence,
                "key" => &mut key,
                _ => {
                    return Err(
                        "an ASSERT member: by, mode, stance, confidence, at, valid, context, \
                         evidence or key",
                    );
                }
            };
            *slot = Some(value);
        }
        let client_key = match key {
            None => None,
            Some(MutationValue::Param(name)) => Some(Scalar::Param(name)),
            Some(MutationValue::Value(
                value @ (KipValue::String(_)
                | KipValue::Number(_)
                | KipValue::Bool(_)
                | KipValue::Null),
            )) => Some(Scalar::Literal(value)),
            Some(_) => return Err("a literal or :parameter for the ASSERT key member"),
        };
        Ok(Self {
            by: by.ok_or("by: <semantic actor> — an Assertion needs an assertor")?,
            mode: mode
                .ok_or("mode: observed, stated, inferred, predicted, hypothetical or imported")?,
            stance: stance.unwrap_or(MutationValue::Value(KipValue::String("support".into()))),
            confidence,
            asserted_at,
            valid_time,
            context,
            evidence,
            client_key,
        })
    }

    fn into_record(self, handle: String, proposition_handle: String) -> RecordCreate {
        let mut fields = vec![
            (
                "proposition".into(),
                MutationValue::Handle(proposition_handle),
            ),
            ("asserted_by".into(), self.by),
            ("mode".into(), self.mode),
            ("stance".into(), self.stance),
        ];
        for (name, value) in [
            ("confidence", self.confidence),
            ("asserted_at", self.asserted_at),
            ("valid_time", self.valid_time),
            // The scope the stance holds under (§13.3), immutable payload.
            ("context_refs", self.context),
        ] {
            if let Some(value) = value {
                fields.push((name.into(), value));
            }
        }
        // Every sugar citation is a role-qualified Core structural edge.
        let edges: Vec<_> = self
            .evidence
            .into_iter()
            .flat_map(evidence_refs)
            .map(|value| StructuralEdge {
                field: SymbolRef::Name("evidence".into()),
                value,
                options: Some(
                    [(
                        "role".into(),
                        BoundValue::Value(KipValue::String("support".into())),
                    )]
                    .into_iter()
                    .collect(),
                ),
            })
            .collect();
        RecordCreate {
            handle,
            client_key: self.client_key,
            set_fields: Some(fields),
            set_facets: Vec::new(),
            set_structural: (!edges.is_empty()).then_some(edges),
        }
    }
}

/// Splits an `evidence:` member into one citation per artifact.
fn evidence_refs(value: MutationValue) -> Vec<MutationValue> {
    match value {
        MutationValue::Array(items) => items.into_iter().map(MutationValue::from).collect(),
        // A wholly literal array collapsed on the way in; it still cites one
        // artifact per element.
        MutationValue::Value(KipValue::Array(items)) => {
            items.into_iter().map(MutationValue::Value).collect()
        }
        other => vec![other],
    }
}

// ---------------------------------------------------------------------------
// UPDATE and the lifecycle family
// ---------------------------------------------------------------------------

/// A statement's selection block, the bound on its match set and its guards.
type Selection = (Option<Vec<WhereClause>>, Option<Scalar>, Vec<ExpectVersion>);

/// `[WHERE {...}] [LIMIT n] {EXPECT VERSION ...}` — how every mutation that can
/// select by pattern ends: the selection, then its bound (§52.7), then the
/// guards, last (§52.8).
fn selection(input: &str) -> Parsed<'_, Selection> {
    let (input, where_clauses) = opt_after(input, &["WHERE"], |i| where_block(i, Flavor::Exact))?;
    let (input, limit) = opt_after(input, &["LIMIT"], scalar)?;
    let (input, expect_versions) = expect_version_clauses(input)?;
    Ok((input, (where_clauses, limit, expect_versions)))
}

fn update_statement(input: &str) -> Parsed<'_, UpdateStatement> {
    const ACTIONS: &[ClauseRule] = &[
        SET_FIELDS,
        SET_ATTRIBUTES,
        SET_FACET,
        SET_STRUCTURAL,
        UNSET_ATTRIBUTES,
        UNSET_FACET,
        UNSET_STRUCTURAL,
    ];
    let (rest, target) = element_ref(input)?;
    let start = trivia(rest);
    let mut rest = start;
    let mut actions = Vec::new();
    while let Some((next, rule)) = eat_one_of(rest, ACTIONS) {
        let (next, clause) = rule(next)?;
        if let BodyClause::Action(action) = clause {
            actions.push(action);
        }
        rest = next;
    }
    if actions.is_empty() {
        // §52.8: a guard never sits between the target and the actions, so
        // `UPDATE :x EXPECT VERSION :v SET ...` lands here, with no action
        // read — and is refused for the reason it is wrong.
        return fail(
            start,
            match eat(start, &["EXPECT", "VERSION"]) {
                Some(_) => {
                    "the SET / UNSET actions before EXPECT VERSION: a guard is the trailing \
                     clause of a mutation, after WHERE and LIMIT"
                }
                None => {
                    "at least one SET or UNSET action: SET FIELDS, or SET / UNSET ATTRIBUTES, \
                     FACET or STRUCTURAL"
                }
            },
        );
    }
    let (rest, (where_clauses, limit, expect_versions)) = selection(rest)?;

    let statement = UpdateStatement {
        target,
        actions,
        where_clauses,
        limit,
        expect_versions,
    };
    match guard_update(&statement) {
        Ok(()) => Ok((rest, statement)),
        Err(expected) => fail(start, expected),
    }
}

/// Which Core kind the UPDATE target is bound to, when the WHERE block says.
#[derive(Clone, Copy, PartialEq, Eq)]
enum BoundKind {
    Assertion,
    Evidence,
    Proposition,
    Concept,
    Activity,
}

fn bound_kind_of(variable: &str, clauses: &[WhereClause]) -> Option<BoundKind> {
    for clause in clauses {
        let found = match clause {
            WhereClause::Assertion { variable: v, .. } if v == variable => {
                Some(BoundKind::Assertion)
            }
            WhereClause::Evidence { variable: v, .. } if v == variable => Some(BoundKind::Evidence),
            WhereClause::Activity { variable: v, .. } if v == variable => Some(BoundKind::Activity),
            WhereClause::Concept { variable: v, .. } if v == variable => Some(BoundKind::Concept),
            WhereClause::Proposition {
                variable: Some(v), ..
            } if v == variable => Some(BoundKind::Proposition),
            WhereClause::Not(inner) | WhereClause::Optional(inner) | WhereClause::Union(inner) => {
                bound_kind_of(variable, inner)
            }
            _ => None,
        };
        if found.is_some() {
            return found;
        }
    }
    None
}

/// Rejects the UPDATEs an engine must never be asked to perform.
fn guard_update(statement: &UpdateStatement) -> Result<(), &'static str> {
    let target_var = match &statement.target {
        ElementRef::Handle(name) => Some(name.as_str()),
        _ => None,
    };
    let kind = match (target_var, &statement.where_clauses) {
        (Some(var), Some(clauses)) => bound_kind_of(var, clauses),
        _ => None,
    };

    for action in &statement.actions {
        match action {
            UpdateAction::SetFields(assignments) => {
                for (field, _) in assignments {
                    guard_immutable_field(field, kind)?;
                }
            }
            UpdateAction::SetStructural(_) | UpdateAction::UnsetStructural(_) => {
                guard_structural_mutation(kind)?
            }
            _ => {}
        }
    }

    // An update expression may read only the element being updated: reading
    // another variable would make the result depend on a join the statement
    // never declared.
    if let Some(target_var) = target_var {
        let mut paths: Vec<&DotPathVar> = Vec::new();
        for action in &statement.actions {
            match action {
                UpdateAction::SetFields(a) | UpdateAction::SetAttributes(a) => {
                    for (_, value) in a {
                        collect_mutation_value_paths(value, &mut paths);
                    }
                }
                UpdateAction::SetFacet(facet) => {
                    for (_, value) in &facet.values {
                        collect_mutation_value_paths(value, &mut paths);
                    }
                }
                UpdateAction::SetStructural(edges) => {
                    for edge in edges {
                        collect_mutation_value_paths(&edge.value, &mut paths);
                    }
                }
                UpdateAction::UnsetStructural(removals) => {
                    for removal in removals {
                        collect_mutation_value_paths(&removal.value, &mut paths);
                    }
                }
                UpdateAction::UnsetAttributes(_) | UpdateAction::UnsetFacet(_) => {}
            }
        }
        if paths.iter().any(|path| path.var != target_var) {
            return Err("an update expression that reads only the target element's own fields");
        }
    }

    Ok(())
}

/// Structural mutation reaches mutable Concept topology only (Spec §17.5).
fn guard_structural_mutation(kind: Option<BoundKind>) -> Result<(), &'static str> {
    match kind {
        Some(BoundKind::Assertion) => Err(
            "a mutable target: an Assertion's citations are immutable payload — record a new \
             Assertion instead: a changed world is a new Assertion from the time of the change \
             (§25.4); add SUPERSEDING only when the old Assertion was wrong (§14.2)",
        ),
        Some(BoundKind::Evidence) => Err(
            "a mutable target: correct Evidence topology with TRANSITION :old TO \"corrected\" \
             BY :new",
        ),
        Some(BoundKind::Proposition) => {
            Err("a target with structural fields: a Proposition is its tuple and carries none")
        }
        Some(BoundKind::Activity) => Err(
            "a mutable target: finalize a pending Activity with TRANSITION ... TO \"completed\" \
             SET STRUCTURAL; a terminal Activity is immutable",
        ),
        _ => Ok(()),
    }
}

fn guard_immutable_field(field: &str, kind: Option<BoundKind>) -> Result<(), &'static str> {
    match kind {
        Some(BoundKind::Assertion) if ASSERTION_IMMUTABLE.contains(&field) => Err(
            "a mutable field: immutable Assertion payload is never rewritten — record a new \
             Assertion instead: a changed world is a new Assertion from the time of the change \
             (§25.4); add SUPERSEDING only when the old Assertion was wrong (§14.2)",
        ),
        Some(BoundKind::Evidence) if EVIDENCE_IMMUTABLE.contains(&field) => Err(
            "a mutable field: immutable Evidence payload is corrected with TRANSITION :old TO \
             \"corrected\" BY :new",
        ),
        Some(BoundKind::Proposition) if PROPOSITION_IMMUTABLE.contains(&field) => Err(
            "a mutable field: the Proposition tuple is immutable — a different tuple is a \
             different Proposition",
        ),
        _ => Ok(()),
    }
}

/// `TRANSITION target TO "state" [BY ref] {SET FIELDS | SET STRUCTURAL}
/// [WHERE] [LIMIT] {EXPECT VERSION}` — the one lifecycle statement (Spec §52.5).
///
/// The state names the move; which states fit which target kind, and which
/// current state a move is legal from, is the engine's check. What the grammar
/// fixes is the shape: `BY` exactly for `superseded` / `corrected`, and a
/// finalizing `SET` only on an Activity state. There is no `EXPECT STATE` —
/// the transition validates the current state itself (§35.3).
fn transition_statement(input: &str) -> Parsed<'_, Transition> {
    let (input, target) = element_ref(input)?;
    let (input, ()) = words(input, &["TO"])?;
    let (rest, to) = scalar(input)?;
    let start = trivia(rest);
    let (rest, by) = opt_after(start, &["BY"], element_ref)?;

    // What a transition may finalize in the same statement.
    let mut finalize = Body::default();
    let mut rest = trivia(rest);
    while let Some(parsed) = finalize.read(rest, &[SET_FIELDS, SET_STRUCTURAL]) {
        rest = trivia(parsed?.0);
    }
    if eat(rest, &["EXPECT", "STATE"]).is_some() {
        return fail(
            rest,
            "no EXPECT STATE: TRANSITION validates the current lifecycle state itself and fails \
             InvalidLifecycleTransition from the wrong one; guard the version instead",
        );
    }
    let (rest, (where_clauses, limit, expect_versions)) = selection(rest)?;

    let statement = Transition {
        target,
        to,
        by,
        set_fields: finalize.set_fields,
        set_structural: finalize.set_structural,
        where_clauses,
        limit,
        expect_versions,
    };
    match check_transition_shape(&statement) {
        Ok(()) => Ok((rest, statement)),
        Err(expected) => fail(start, expected),
    }
}

/// The shape rules §52.5 calls syntax errors, decidable from the literal state.
///
/// A `:parameter` state is bound at execution time, so nothing here can judge
/// it; the engine applies the same rules once it knows the state.
fn check_transition_shape(statement: &Transition) -> Result<(), &'static str> {
    let Some(state) = statement.state() else {
        return Ok(());
    };
    let with_by = transition_state::WITH_BY.contains(&state);
    if with_by && statement.by.is_none() {
        return Err(
            "BY <the replacing element>: TRANSITION TO \"superseded\" names the newer Assertion \
             and TO \"corrected\" the new Evidence",
        );
    }
    if !with_by && statement.by.is_some() {
        return Err(
            "no BY: only TRANSITION TO \"superseded\" / \"corrected\" names a replacing element",
        );
    }
    if statement.finalizes() && !transition_state::ACTIVITY.contains(&state) {
        return Err(
            "no SET FIELDS / SET STRUCTURAL: only a move to an Activity state (running, \
             completed, failed, cancelled) finalizes fields or topology",
        );
    }
    Ok(())
}

fn set_retention(input: &str) -> Parsed<'_, SetRetention> {
    let (input, target) = element_ref(input)?;
    let (input, values) = assignments(input)?;
    let (input, (where_clauses, limit, expect_versions)) = selection(input)?;
    Ok((
        input,
        SetRetention {
            target,
            values,
            where_clauses,
            limit,
            expect_versions,
        },
    ))
}

/// `CONFIRM "PURGE"`, the one spelling both erasures take, frozen so an
/// erasure is never the result of a near-miss confirmation.
fn purge_confirmation(input: &str) -> Parsed<'_, String> {
    let (input, ()) = words(input, &["CONFIRM"])?;
    match quoted_string(input) {
        Ok((rest, confirm)) if confirm == "PURGE" => Ok((rest, confirm)),
        _ => fail(input, "the exact confirmation literal \"PURGE\""),
    }
}

fn purge_statement(input: &str) -> Parsed<'_, PurgeStatement> {
    let (input, target) = element_ref(input)?;
    // §52.8: the guards, then the statement's own trailing words.
    let (input, (where_clauses, limit, expect_versions)) = selection(input)?;
    let (input, reference_policy) = opt_after(input, &["REFERENCE", "POLICY"], scalar)?;
    let (input, confirm) = purge_confirmation(input)?;
    Ok((
        input,
        PurgeStatement {
            target,
            where_clauses,
            limit,
            expect_versions,
            reference_policy,
            confirm,
        },
    ))
}

/// `PURGE PAYLOAD` — Evidence bytes only (Spec §60.6).
///
/// No `REFERENCE POLICY`: the Evidence record survives a payload purge, so no
/// reference can be left dangling and there is nothing for a policy to decide.
fn purge_payload_statement(input: &str) -> Parsed<'_, PurgePayloadStatement> {
    let (input, target) = element_ref(input)?;
    let (input, (where_clauses, limit, expect_versions)) = selection(input)?;
    let (input, confirm) = purge_confirmation(input)?;
    Ok((
        input,
        PurgePayloadStatement {
            target,
            where_clauses,
            limit,
            expect_versions,
            confirm,
        },
    ))
}

fn merge_concept(input: &str) -> Parsed<'_, MergeConcept> {
    let (input, source) = element_ref(input)?;
    let (input, ()) = words(input, &["INTO"])?;
    let (input, into) = element_ref(input)?;
    let (input, where_clauses) = opt_after(input, &["WHERE"], |i| where_block(i, Flavor::Exact))?;
    let (input, expect_versions) = expect_version_clauses(input)?;
    Ok((
        input,
        MergeConcept {
            source,
            into,
            where_clauses,
            expect_versions,
        },
    ))
}

/// `DEFINE ( PREDICATE | CONCEPT TYPE ) schema_symbol object_literal`, after
/// the `DEFINE` word (Spec §20.16).
fn define(input: &str) -> Parsed<'_, DefineCommand> {
    const KINDS: &[(&[&str], DefineKind)] = &[
        (&["PREDICATE"], DefineKind::Predicate),
        (&["CONCEPT", "TYPE"], DefineKind::ConceptType),
    ];
    let Some((input, kind)) = eat_one_of(input, KINDS) else {
        return fail(input, "what to define: PREDICATE or CONCEPT TYPE");
    };
    let (input, name) = symbol_ref(input)?;
    map(bound_object(input), |definition| DefineCommand {
        kind,
        name,
        definition,
    })
}

// ---------------------------------------------------------------------------
// Whole-plan validation
// ---------------------------------------------------------------------------

/// Checks the closed update-expression vocabulary on an AST that did not pass
/// through the text parser.
fn validate_update_expr(expr: &UpdateExpr) -> Result<(), KipError> {
    if let UpdateExpr::Function { func, args } = expr {
        if args.len() != func.arity() {
            return Err(KipError::invalid_syntax(format!(
                "{func:?} expects {} arguments, found {}",
                func.arity(),
                args.len()
            )));
        }
        for arg in args {
            validate_update_expr(arg)?;
        }
    }
    Ok(())
}

fn validate_mutation_value(value: &MutationValue) -> Result<(), KipError> {
    match value {
        MutationValue::Expr(expr) => validate_update_expr(expr),
        MutationValue::Array(items) => items.iter().try_for_each(super::validation::bound),
        MutationValue::Object(entries) => super::validation::entries_unique(entries),
        _ => Ok(()),
    }
}

fn validate_structural_edges(edges: &[StructuralEdge]) -> Result<(), KipError> {
    for edge in edges {
        validate_mutation_value(&edge.value)?;
        if let Some(options) = &edge.options {
            super::validation::bound_object(options)?;
        }
    }
    Ok(())
}

/// Re-checks the schema-independent rules the grammar enforces as it parses.
///
/// The text parser rejects these while reading, so on that path this pass never
/// fires. It exists for the *other* path: an operation may carry a pre-parsed
/// `ast` instead of `command` text (Spec §73), and a tree that never went
/// through this parser has had none of the guards applied to it. Without this,
/// the crate's central claim — that a command asking an engine to corrupt the
/// epistemic record never reaches one — would hold only for text.
fn validate_clause(clause: &MutationClause) -> Result<(), KipError> {
    let bad = |ctx: &str| Err(KipError::invalid_syntax(ctx));

    let check_assignments = |a: &Assignments| -> Result<(), KipError> {
        if let Some((index, fault)) = key_fault(a.iter().map(|(key, _)| key.as_str()), true) {
            let key = &a[index].0;
            return Err(KipError::invalid_syntax(match fault {
                KeyFault::Protected => {
                    format!("{key} is engine-maintained state and cannot be written by a mutation")
                }
                KeyFault::Duplicate => format!("{key} is assigned twice in one block"),
            }));
        }
        a.iter()
            .try_for_each(|(_, value)| validate_mutation_value(value))
    };
    let check_unset = |fields: &[String]| -> Result<(), KipError> {
        if let Some((index, fault)) = key_fault(fields.iter().map(String::as_str), true) {
            let key = &fields[index];
            return Err(KipError::invalid_syntax(match fault {
                KeyFault::Protected => {
                    format!("{key} is engine-maintained state and cannot be unset by a mutation")
                }
                KeyFault::Duplicate => format!("{key} is listed twice in one block"),
            }));
        }
        Ok(())
    };
    let check_facets = |facets: &[FacetAssignment]| -> Result<(), KipError> {
        facets.iter().try_for_each(|f| check_assignments(&f.values))
    };

    if let Some(where_clauses) = clause_where(clause) {
        super::validation::patterns(where_clauses, Flavor::Exact)?;
    }

    match clause {
        MutationClause::CreateConcept(c) => {
            for value in [&c.client_key, &c.name].into_iter().flatten() {
                super::validation::scalar(value)?;
            }
            c.set_fields.as_ref().map_or(Ok(()), &check_assignments)?;
            c.set_attributes
                .as_ref()
                .map_or(Ok(()), &check_assignments)?;
            check_facets(&c.set_facets)?;
            c.set_structural
                .as_deref()
                .map_or(Ok(()), validate_structural_edges)?;
        }
        MutationClause::UpsertConcept(c) => {
            check_guards(&c.expect_versions)?;
            c.set_fields.as_ref().map_or(Ok(()), &check_assignments)?;
            c.set_attributes
                .as_ref()
                .map_or(Ok(()), &check_assignments)?;
            check_facets(&c.set_facets)?;
            c.unset_attributes.as_deref().map_or(Ok(()), &check_unset)?;
            for facet in &c.unset_facets {
                check_unset(&facet.fields)?;
            }
            c.set_structural
                .as_deref()
                .map_or(Ok(()), validate_structural_edges)?;
            // Names are mutable grounding state with duplicates allowed, so
            // "the Concept named X" can silently address a different node.
            if c.r#match
                .as_ref()
                .is_none_or(|matcher| !upsert_has_stable_identity_selector(matcher))
            {
                return bad("UPSERT CONCEPT must MATCH a stable identity — \
                     {id: <literal-or-parameter>} or {key: <literal-or-parameter>}");
            }
            if let Some(matcher) = &c.r#match {
                super::validation::object_matcher(matcher, Flavor::Exact)?;
            }
            if c.unset_structural.as_ref().is_some_and(Vec::is_empty) {
                return bad("UNSET STRUCTURAL removes named references; list at least one");
            }
        }
        MutationClause::CreateEvidence(c)
        | MutationClause::CreateAssertion(c)
        | MutationClause::CreateActivity(c) => {
            if let Some(value) = &c.client_key {
                super::validation::scalar(value)?;
            }
            c.set_fields.as_ref().map_or(Ok(()), &check_assignments)?;
            check_facets(&c.set_facets)?;
            c.set_structural
                .as_deref()
                .map_or(Ok(()), validate_structural_edges)?;
        }
        MutationClause::EnsureProposition(c) => {
            check_guards(&c.expect_versions)?;
            if matches!(c.predicate, PredAtom::Variable(_)) {
                return bad(
                    "ENSURE PROPOSITION needs an exact quoted predicate or :parameter; \
                    ?variables are KQL read-pattern syntax",
                );
            }
            super::validation::proposition_subject(&c.subject, Flavor::Exact)?;
            super::validation::term(&c.object, Flavor::Exact)?;
        }
        MutationClause::Update(c) => {
            if let Some(value) = &c.limit {
                super::validation::scalar(value)?;
            }
            check_guards(&c.expect_versions)?;
            for action in &c.actions {
                match action {
                    UpdateAction::SetFields(a) | UpdateAction::SetAttributes(a) => {
                        check_assignments(a)?
                    }
                    UpdateAction::SetFacet(f) => check_assignments(&f.values)?,
                    UpdateAction::UnsetAttributes(f) => check_unset(f)?,
                    UpdateAction::UnsetFacet(f) => check_unset(&f.fields)?,
                    UpdateAction::UnsetStructural(removals) if removals.is_empty() => {
                        return bad("UNSET STRUCTURAL removes named references; list at least one");
                    }
                    UpdateAction::SetStructural(edges) => validate_structural_edges(edges)?,
                    UpdateAction::UnsetStructural(removals) => {
                        for removal in removals {
                            validate_mutation_value(&removal.value)?;
                        }
                    }
                }
            }
            if c.actions.is_empty() {
                return bad("UPDATE requires at least one SET or UNSET action");
            }
            if let Err(ctx) = guard_update(c) {
                return bad(ctx);
            }
        }
        MutationClause::Transition(c) => {
            super::validation::scalar(&c.to)?;
            if let Some(value) = &c.limit {
                super::validation::scalar(value)?;
            }
            check_guards(&c.expect_versions)?;
            if let Err(ctx) = check_transition_shape(c) {
                return Err(KipError::invalid_syntax(format!(
                    "TRANSITION expects {ctx}"
                )));
            }
            c.set_fields.as_ref().map_or(Ok(()), &check_assignments)?;
            c.set_structural
                .as_deref()
                .map_or(Ok(()), validate_structural_edges)?;
        }
        MutationClause::SetRetention(c) => {
            if let Some(value) = &c.limit {
                super::validation::scalar(value)?;
            }
            check_guards(&c.expect_versions)?;
            check_assignments(&c.values)?
        }
        // The grammar freezes the spelling so a purge is never the result of a
        // near-miss confirmation.
        MutationClause::Purge(c) => {
            if let Some(value) = &c.reference_policy {
                super::validation::scalar(value)?;
            }
            if let Some(value) = &c.limit {
                super::validation::scalar(value)?;
            }
            check_guards(&c.expect_versions)?;
            if c.confirm != "PURGE" {
                return bad("PURGE must be confirmed with the exact literal \"PURGE\"");
            }
        }
        MutationClause::PurgePayload(c) => {
            if let Some(value) = &c.limit {
                super::validation::scalar(value)?;
            }
            check_guards(&c.expect_versions)?;
            if c.confirm != "PURGE" {
                return bad("PURGE PAYLOAD must be confirmed with the exact literal \"PURGE\"");
            }
        }
        MutationClause::MergeConcept(c) => check_guards(&c.expect_versions)?,
        MutationClause::Define(c) => super::validation::bound_object(&c.definition)?,
    }
    Ok(())
}

/// KML and META selection blocks parse in the exact flavor: no `BELIEF`, and no
/// raw predicate paths. A virtual Projection is never a mutation target or an
/// export selector, and a path never resolves to one Proposition to write.
/// Checks the invariants that only the whole mutation plan can decide.
pub(crate) fn validate_plan(statement: &KmlStatement) -> Result<(), KipError> {
    if statement.clauses.is_empty() {
        return Err(KipError::invalid_syntax(
            "a KML transaction must carry at least one mutation",
        ));
    }
    for clause in &statement.clauses {
        validate_clause(clause)?;
    }
    if (statement.explicit_transaction || statement.clauses.len() > 1)
        && statement
            .clauses
            .iter()
            .any(|clause| matches!(clause, MutationClause::Define(_)))
    {
        return Err(KipError::invalid_syntax(
            "DEFINE is a standalone operation and cannot appear inside MUTATE (Spec §20.16)",
        ));
    }

    // Handles are block-local names. Two clauses claiming the same handle make
    // every forward reference to it ambiguous, so the whole plan is rejected
    // rather than resolved by position.
    let mut plan_handles: BTreeSet<&str> = BTreeSet::new();
    for clause in &statement.clauses {
        if let Some(name) = clause.handle()
            && !plan_handles.insert(name)
        {
            return Err(KipError::duplicate_local_handle(format!(
                "?{name} is claimed by two clauses in one mutation plan"
            )));
        }
    }

    // Every executable handle must be created by this plan or bound by that
    // clause's own WHERE. Parameters remain runtime bindings and are unaffected.
    for clause in &statement.clauses {
        let mut allowed = BTreeSet::new();
        if let Some(where_clauses) = clause_where(clause) {
            collect_where_variables(where_clauses, &mut allowed);
        }
        let mut referenced = BTreeSet::new();
        collect_clause_handles(clause, &mut referenced);
        for name in referenced {
            if !plan_handles.contains(name.as_str()) && !allowed.contains(&name) {
                return Err(KipError::reference_error(format!(
                    "?{name} is not bound by this command's mutation outputs or WHERE clause"
                )));
            }
        }
    }

    Ok(())
}

fn clause_where(clause: &MutationClause) -> Option<&Vec<WhereClause>> {
    match clause {
        MutationClause::Update(c) => c.where_clauses.as_ref(),
        MutationClause::Transition(c) => c.where_clauses.as_ref(),
        MutationClause::SetRetention(c) => c.where_clauses.as_ref(),
        MutationClause::Purge(c) => c.where_clauses.as_ref(),
        MutationClause::PurgePayload(c) => c.where_clauses.as_ref(),
        MutationClause::MergeConcept(c) => c.where_clauses.as_ref(),
        _ => None,
    }
}

fn collect_clause_handles(clause: &MutationClause, out: &mut BTreeSet<String>) {
    let mut element = |r: &ElementRef| {
        if let ElementRef::Handle(name) = r {
            out.insert(name.clone());
        }
    };

    match clause {
        MutationClause::CreateConcept(c) => {
            collect_assignments_handles(c.set_fields.as_ref(), out);
            collect_assignments_handles(c.set_attributes.as_ref(), out);
            collect_facets_handles(&c.set_facets, out);
            collect_edges_handles(c.set_structural.as_ref(), out);
        }
        MutationClause::UpsertConcept(c) => {
            collect_assignments_handles(c.set_fields.as_ref(), out);
            collect_assignments_handles(c.set_attributes.as_ref(), out);
            collect_facets_handles(&c.set_facets, out);
            collect_edges_handles(c.set_structural.as_ref(), out);
            if let Some(removals) = &c.unset_structural {
                for removal in removals {
                    collect_mutation_value_handles(&removal.value, out);
                }
            }
        }
        MutationClause::CreateEvidence(c)
        | MutationClause::CreateAssertion(c)
        | MutationClause::CreateActivity(c) => {
            collect_assignments_handles(c.set_fields.as_ref(), out);
            collect_facets_handles(&c.set_facets, out);
            collect_edges_handles(c.set_structural.as_ref(), out);
        }
        MutationClause::EnsureProposition(c) => {
            super::common::collect_term_variables(&c.subject, out);
            super::common::collect_term_variables(&c.object, out);
        }
        MutationClause::Update(c) => {
            element(&c.target);
            for action in &c.actions {
                match action {
                    UpdateAction::SetFields(a) | UpdateAction::SetAttributes(a) => {
                        collect_assignments_handles(Some(a), out)
                    }
                    UpdateAction::SetFacet(f) => collect_assignments_handles(Some(&f.values), out),
                    UpdateAction::SetStructural(edges) => collect_edges_handles(Some(edges), out),
                    UpdateAction::UnsetStructural(removals) => {
                        for removal in removals {
                            collect_mutation_value_handles(&removal.value, out);
                        }
                    }
                    UpdateAction::UnsetAttributes(_) | UpdateAction::UnsetFacet(_) => {}
                }
            }
        }
        MutationClause::Transition(c) => {
            element(&c.target);
            if let Some(by) = &c.by {
                element(by);
            }
            collect_assignments_handles(c.set_fields.as_ref(), out);
            collect_edges_handles(c.set_structural.as_ref(), out);
        }
        MutationClause::SetRetention(c) => {
            element(&c.target);
            collect_assignments_handles(Some(&c.values), out);
        }
        MutationClause::Purge(c) => element(&c.target),
        MutationClause::PurgePayload(c) => element(&c.target),
        MutationClause::MergeConcept(c) => {
            element(&c.source);
            element(&c.into);
        }
        MutationClause::Define(c) => collect_bound_object_handles(&c.definition, out),
    }
}

fn collect_assignments_handles(assignments: Option<&Assignments>, out: &mut BTreeSet<String>) {
    for (_, value) in assignments.into_iter().flatten() {
        collect_mutation_value_handles(value, out);
    }
}

fn collect_facets_handles(facets: &[FacetAssignment], out: &mut BTreeSet<String>) {
    for facet in facets {
        collect_assignments_handles(Some(&facet.values), out);
    }
}

fn collect_edges_handles(edges: Option<&Vec<StructuralEdge>>, out: &mut BTreeSet<String>) {
    for edge in edges.into_iter().flatten() {
        collect_mutation_value_handles(&edge.value, out);
        if let Some(options) = &edge.options {
            collect_bound_object_handles(options, out);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parse_kml;

    fn kml(input: &str) -> KmlStatement {
        parse_kml(input).unwrap_or_else(|e| panic!("failed to parse:\n{input}\n{e}"))
    }

    #[test]
    fn a_lone_mutation_is_still_a_transaction() {
        let statement = kml(r#"TRANSITION :old TO "archived""#);
        assert!(!statement.explicit_transaction);
        assert_eq!(statement.clauses.len(), 1);

        let explicit = kml(r#"MUTATE { TRANSITION :old TO "archived" }"#);
        assert!(explicit.explicit_transaction);
    }

    #[test]
    fn one_transition_statement_names_every_lifecycle_move() {
        // §52.5: the quoted state names the move. The old per-move verbs are
        // ordinary identifiers now and no longer start a statement.
        for source in [
            r#"TRANSITION :a TO "retracted""#,
            r#"TRANSITION :old TO "superseded" BY :new"#,
            r#"TRANSITION :e TO "corrected" BY :fixed"#,
            r#"TRANSITION :act TO "running""#,
            r#"TRANSITION :act TO "completed" SET FIELDS { ended_at: :t } SET STRUCTURAL { ("outputs", :o) }"#,
            r#"TRANSITION :x TO "archived" WHERE { ?x CONCEPT {type: "Event"} } LIMIT 10"#,
            r#"TRANSITION ?x TO "tombstoned" WHERE { ?x CONCEPT {type: "Event"} } LIMIT 10 EXPECT VERSION 3"#,
            r#"TRANSITION :a TO :state"#,
        ] {
            assert!(parse_kml(source).is_ok(), "{source}");
        }
        for source in [
            r#"RETRACT ASSERTION :a"#,
            r#"SUPERSEDE ASSERTION :old BY :new"#,
            r#"CORRECT EVIDENCE :old BY :new"#,
            r#"TRANSITION ACTIVITY :act TO "completed""#,
            r#"ARCHIVE :x"#,
            r#"TOMBSTONE :x"#,
        ] {
            assert!(parse_kml(source).is_err(), "{source}");
        }
    }

    #[test]
    fn a_transition_carries_by_exactly_where_the_spec_says() {
        // §52.5: BY for superseded / corrected, and only there.
        assert!(parse_kml(r#"TRANSITION :a TO "superseded""#).is_err());
        assert!(parse_kml(r#"TRANSITION :e TO "corrected""#).is_err());
        assert!(parse_kml(r#"TRANSITION :a TO "retracted" BY :b"#).is_err());
        assert!(parse_kml(r#"TRANSITION :x TO "archived" BY :b"#).is_err());
        // SET clauses finalize an Activity; nothing else has terminal fields.
        assert!(parse_kml(r#"TRANSITION :a TO "retracted" SET FIELDS { ended_at: :t }"#).is_err());
        assert!(
            parse_kml(r#"TRANSITION :x TO "archived" SET STRUCTURAL { ("outputs", :o) }"#).is_err()
        );
        // A parameter state is bound at execution time; the engine applies the
        // same rules once it knows it.
        assert!(parse_kml(r#"TRANSITION :a TO :state BY :b"#).is_ok());
    }

    #[test]
    fn there_is_no_expect_state_guard() {
        // §35.3: the transition validates the current state itself.
        let err = parse_kml(r#"TRANSITION :a TO "retracted" EXPECT STATE "active""#)
            .expect_err("EXPECT STATE is gone");
        assert!(err.message.contains("EXPECT STATE"), "{err}");
        assert!(
            parse_kml(r#"TRANSITION :x TO "archived" WHERE { ?x CONCEPT {id: "C-1"} } EXPECT STATE "active""#)
                .is_err()
        );
    }

    #[test]
    fn expect_version_is_always_the_trailing_clause() {
        // §52.8: after WHERE and LIMIT, after UPSERT's brace, after ENSURE
        // PROPOSITION's tuple — and never between the target and the actions.
        let update = kml(
            r#"UPDATE ?m SET FACET "MnemonicState" {salience: 0.5} WHERE { ?m CONCEPT {id: "C-1"} } LIMIT 1 EXPECT VERSION :v"#,
        );
        let MutationClause::Update(update) = &update.clauses[0] else {
            panic!("expected UPDATE");
        };
        assert_eq!(update.expect_versions.len(), 1);
        assert!(update.expect_versions[0].plane.is_none());

        let err = parse_kml(r#"UPDATE :m EXPECT VERSION :v SET ATTRIBUTES {status: "x"}"#)
            .expect_err("a guard before the actions");
        assert!(err.message.contains("EXPECT VERSION"), "{err}");

        let upsert = kml(
            r#"UPSERT CONCEPT ?c { MATCH {key: "k"} SET FIELDS {name: "n"} } EXPECT VERSION 0"#,
        );
        let MutationClause::UpsertConcept(upsert) = &upsert.clauses[0] else {
            panic!("expected UPSERT");
        };
        assert_eq!(upsert.expect_versions.len(), 1);
        assert!(parse_kml(r#"UPSERT CONCEPT ?c { MATCH {key: "k"} EXPECT VERSION 0 }"#).is_err());

        let ensure = kml(r#"ENSURE PROPOSITION ?p (:a, "p", :b) EXPECT VERSION 0"#);
        let MutationClause::EnsureProposition(ensure) = &ensure.clauses[0] else {
            panic!("expected ENSURE");
        };
        assert_eq!(ensure.expect_versions.len(), 1);

        // PURGE keeps its own trailing words after the guards.
        assert!(
            parse_kml(
                r#"PURGE :e WHERE { ?e EVIDENCE {id: "E-1"} } LIMIT 1 EXPECT VERSION 2 REFERENCE POLICY "deny_if_referenced" CONFIRM "PURGE""#
            )
            .is_ok()
        );
        assert!(parse_kml(r#"PURGE PAYLOAD :e EXPECT VERSION 2 CONFIRM "PURGE""#).is_ok());
        assert!(
            parse_kml(r#"SET RETENTION :e {retention_class: "standard"} EXPECT VERSION 2"#).is_ok()
        );
    }

    #[test]
    fn a_guard_may_name_a_version_plane_once() {
        // §35.1: one guard per plane; the bare guard is the element's version.
        let statement = kml(
            r#"UPDATE :skill SET ATTRIBUTES {status: "adopted"} SET FACET "GradingState" {graded_count: 12}
               EXPECT VERSION :va OF ATTRIBUTES EXPECT VERSION 0 OF FACET "GradingState" EXPECT VERSION :vs OF STRUCTURAL EXPECT VERSION :vr OF RETENTION EXPECT VERSION :v"#,
        );
        let MutationClause::Update(update) = &statement.clauses[0] else {
            panic!("expected UPDATE");
        };
        let planes: Vec<Option<VersionPlane>> = update
            .expect_versions
            .iter()
            .map(|g| g.plane.clone())
            .collect();
        assert_eq!(
            planes,
            vec![
                Some(VersionPlane::Attributes),
                Some(VersionPlane::Facet(SymbolRef::Name("GradingState".into()))),
                Some(VersionPlane::Structural),
                Some(VersionPlane::Retention),
                None,
            ]
        );

        for source in [
            r#"UPDATE :e SET ATTRIBUTES {a: 1} EXPECT VERSION :a OF ATTRIBUTES EXPECT VERSION :b OF ATTRIBUTES"#,
            r#"UPDATE :e SET ATTRIBUTES {a: 1} EXPECT VERSION 1 EXPECT VERSION 2"#,
            r#"UPDATE :e SET FACET "F" {a: 1} EXPECT VERSION 1 OF FACET "F" EXPECT VERSION 2 OF FACET "F""#,
            r#"UPDATE :e SET ATTRIBUTES {a: 1} EXPECT VERSION 1 OF NOWHERE"#,
        ] {
            assert!(parse_kml(source).is_err(), "{source}");
        }

        // The same rule holds for a pre-parsed tree (§73).
        let mut duplicated = kml(r#"UPDATE :e SET ATTRIBUTES {a: 1} EXPECT VERSION 1"#);
        let MutationClause::Update(update) = &mut duplicated.clauses[0] else {
            unreachable!()
        };
        let guard = update.expect_versions[0].clone();
        update.expect_versions.push(guard);
        assert!(validate_plan(&duplicated).is_err());
    }

    #[test]
    fn mutate_needs_at_least_one_mutation() {
        assert!(parse_kml("MUTATE { }").is_err());
    }

    #[test]
    fn purge_payload_is_its_own_statement_not_a_purge_of_something_named_payload() {
        // §60.6: `PURGE PAYLOAD` erases Evidence bytes while the element
        // survives. The verb overlaps with element purge, so the two are one
        // lookahead apart — and getting that wrong would turn a payload purge
        // into a syntax error, or worse, into an element purge.
        let statement = kml(r#"PURGE PAYLOAD :e CONFIRM "PURGE""#);
        assert!(matches!(
            statement.clauses.as_slice(),
            [MutationClause::PurgePayload(_)]
        ));

        let element = kml(r#"PURGE :e CONFIRM "PURGE""#);
        assert!(matches!(
            element.clauses.as_slice(),
            [MutationClause::Purge(_)]
        ));
    }

    #[test]
    fn purge_payload_takes_no_reference_policy() {
        // The Evidence record survives, so no reference can dangle and there
        // is nothing for a policy to decide (§60.6).
        assert!(
            parse_kml(r#"PURGE PAYLOAD :e REFERENCE POLICY "tombstone_reference" CONFIRM "PURGE""#)
                .is_err()
        );
    }

    #[test]
    fn purge_payload_freezes_its_confirmation_spelling() {
        assert!(parse_kml(r#"PURGE PAYLOAD :e CONFIRM "purge""#).is_err());
        assert!(parse_kml(r#"PURGE PAYLOAD :e"#).is_err());
    }

    #[test]
    fn an_assertions_citations_are_immutable() {
        // §13.7 makes the initial Evidence citations immutable payload, so an
        // UPDATE naming the slot is a forbidden rewrite — record a new
        // Assertion with SUPERSEDING instead.
        for field in ASSERTION_IMMUTABLE {
            let source = format!(
                r#"UPDATE ?a SET FIELDS {{ {field}: :v }} WHERE {{ ?a ASSERTION {{id: "A-1"}} }}"#
            );
            assert!(
                parse_kml(&source).is_err(),
                "an UPDATE rewriting {field} must not parse"
            );
        }

        // The rule is about the Assertion's own citations. A Concept field
        // that happens to be called `evidence` is ordinary mutable state.
        assert!(
            parse_kml(r#"UPDATE ?c SET FIELDS { evidence: :e } WHERE { ?c CONCEPT {id: "C-1"} }"#)
                .is_ok()
        );
    }

    #[test]
    fn assert_desugars_to_exactly_its_definition() {
        let statement = kml(r#"ASSERT ?a (:alice, "prefers", :dark_mode) {
                by: :alice,
                mode: "stated",
                confidence: 0.9,
                evidence: :msg
            }"#);
        assert_eq!(statement.clauses.len(), 2);

        let MutationClause::EnsureProposition(ensure) = &statement.clauses[0] else {
            panic!("expected ENSURE PROPOSITION first");
        };
        assert_eq!(ensure.handle.as_deref(), Some("a#proposition"));

        let MutationClause::CreateAssertion(assertion) = &statement.clauses[1] else {
            panic!("expected CREATE ASSERTION second");
        };
        let fields = assertion.set_fields.as_ref().expect("fields");
        let names: Vec<&str> = fields.iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(
            names,
            vec!["proposition", "asserted_by", "mode", "stance", "confidence"]
        );
        // The stance default is materialized, not left for the engine to guess.
        assert_eq!(
            fields[3].1,
            MutationValue::Value(KipValue::String("support".into()))
        );
        // `evidence` is a structural field carrying a role, not a plain field.
        let edges = assertion.set_structural.as_ref().expect("evidence edge");
        assert_eq!(edges.len(), 1);
        assert_eq!(edges[0].field, SymbolRef::Name("evidence".into()));
        assert!(edges[0].options.as_ref().unwrap().contains_key("role"));
    }

    #[test]
    fn assert_cites_one_edge_per_artifact() {
        let statement =
            kml(r#"ASSERT (:a, "p", :b) { by: :me, mode: "stated", evidence: [:e1, :e2] }"#);
        let MutationClause::CreateAssertion(assertion) = &statement.clauses[1] else {
            panic!("expected CREATE ASSERTION");
        };
        assert_eq!(assertion.set_structural.as_ref().unwrap().len(), 2);

        // A wholly literal array collapses on the way in and must still split.
        let literal =
            kml(r#"ASSERT (:a, "p", :b) { by: :me, mode: "stated", evidence: ["E-1", "E-2"] }"#);
        let MutationClause::CreateAssertion(assertion) = &literal.clauses[1] else {
            panic!("expected CREATE ASSERTION");
        };
        assert_eq!(assertion.set_structural.as_ref().unwrap().len(), 2);
    }

    #[test]
    fn assert_has_no_safe_default_for_actor_or_mode() {
        assert!(parse_kml(r#"ASSERT (:a, "p", :b) { mode: "stated" }"#).is_err());
        assert!(parse_kml(r#"ASSERT (:a, "p", :b) { by: :me }"#).is_err());
        assert!(parse_kml(r#"ASSERT (:a, "p", :b) { by: :me, mode: "stated", oops: 1 }"#).is_err());
    }

    #[test]
    fn two_handle_less_asserts_do_not_collide() {
        let statement = kml(r#"MUTATE {
                ASSERT (:a, "p", :b) { by: :me, mode: "stated" }
                ASSERT (:c, "q", :d) { by: :me, mode: "stated" }
            }"#);
        assert_eq!(statement.clauses.len(), 4);
        let handles: Vec<&str> = statement
            .clauses
            .iter()
            .filter_map(|c| c.handle())
            .collect();
        assert_eq!(
            handles,
            vec![
                "#assert0#proposition",
                "#assert0",
                "#assert1#proposition",
                "#assert1"
            ]
        );
    }

    #[test]
    fn assert_superseding_points_at_the_new_assertion() {
        // §55.1: `SUPERSEDING :old` desugars to the one lifecycle statement,
        // `TRANSITION :old TO "superseded" BY <the new Assertion>`.
        let statement =
            kml(r#"ASSERT ?new (:a, "p", :b) { by: :me, mode: "stated" } SUPERSEDING :old"#);
        assert_eq!(statement.clauses.len(), 3);
        let MutationClause::Transition(supersede) = &statement.clauses[2] else {
            panic!("expected TRANSITION");
        };
        assert_eq!(supersede.state(), Some("superseded"));
        assert_eq!(supersede.by, Some(ElementRef::Handle("new".into())));
        assert_eq!(supersede.target, ElementRef::Param("old".into()));
        assert!(supersede.where_clauses.is_none());
        assert!(supersede.expect_versions.is_empty());
    }

    #[test]
    fn resolve_or_create_rejects_the_id_spelling() {
        // `(id: ...)` is match-only: no structure can be created from an id.
        assert!(parse_kml(r#"ENSURE PROPOSITION (id: "P-1")"#).is_err());
        assert!(parse_kml(r#"ASSERT (id: "P-1") { by: :me, mode: "stated" }"#).is_err());
        // A ?variable predicate is read-pattern syntax, not a creatable tuple.
        assert!(parse_kml(r#"ENSURE PROPOSITION (:a, ?p, :b)"#).is_err());
    }

    #[test]
    fn upsert_must_match_a_stable_identity() {
        assert!(parse_kml(r#"UPSERT CONCEPT ?c { SET FIELDS {name: "Alice"} }"#).is_err());
        assert!(parse_kml(r#"UPSERT CONCEPT ?c { MATCH {name: "Alice"} }"#).is_err());
        assert!(parse_kml(r#"UPSERT CONCEPT ?c { MATCH {id: ?anything} }"#).is_err());
        assert!(parse_kml(r#"UPSERT CONCEPT ?c { MATCH {id: "C-1"} }"#).is_ok());
        assert!(parse_kml(r#"UPSERT CONCEPT ?c { MATCH {id: :concept_id} }"#).is_ok());
        assert!(parse_kml(r#"UPSERT CONCEPT ?c { MATCH {key: "person:alice"} }"#).is_ok());
    }

    #[test]
    fn pre_parsed_trees_get_the_grammar_only_exactness_guards() {
        let mut update = kml(r#"UPDATE :c SET FIELDS { n: ADD(1, 2) }"#);
        let MutationClause::Update(update_clause) = &mut update.clauses[0] else {
            unreachable!()
        };
        let UpdateAction::SetFields(assignments) = &mut update_clause.actions[0] else {
            unreachable!()
        };
        let MutationValue::Expr(UpdateExpr::Function { args, .. }) = &mut assignments[0].1 else {
            unreachable!()
        };
        args.pop();
        assert!(validate_plan(&update).is_err(), "invalid function arity");

        let mut ensure = kml(r#"ENSURE PROPOSITION (:a, "related_to", :b)"#);
        let MutationClause::EnsureProposition(ensure_clause) = &mut ensure.clauses[0] else {
            unreachable!()
        };
        ensure_clause.subject = Term::Literal(KipValue::String("not-an-element".into()));
        assert!(
            validate_plan(&ensure).is_err(),
            "literal proposition subject"
        );

        let crate::ast::Command::Kql(query) = crate::parser::parse_kip(
            r#"FIND(?p) WHERE { ?p PROPOSITION (:a, "related_to"|"knows"{1,3}, :b) }"#,
        )
        .unwrap() else {
            unreachable!()
        };
        let mut archive = kml(
            r#"TRANSITION ?p TO "archived" WHERE { ?p PROPOSITION (:a, "related_to", :b) } LIMIT 1"#,
        );
        let MutationClause::Transition(archive_clause) = &mut archive.clauses[0] else {
            unreachable!()
        };
        archive_clause.where_clauses = Some(query.where_clauses);
        assert!(validate_plan(&archive).is_err(), "raw predicate path");

        // §52.5's shape rules hold for a transported tree too: a BY on a
        // state that takes none, or a finalizing SET on a non-Activity state.
        let mut retract = kml(r#"TRANSITION :a TO "retracted""#);
        let MutationClause::Transition(clause) = &mut retract.clauses[0] else {
            unreachable!()
        };
        clause.by = Some(ElementRef::Param("b".into()));
        assert!(validate_plan(&retract).is_err(), "BY on retracted");
        let mut archive = kml(r#"TRANSITION :x TO "archived""#);
        let MutationClause::Transition(clause) = &mut archive.clauses[0] else {
            unreachable!()
        };
        clause.set_fields = Some(vec![("ended_at".into(), MutationValue::Param("t".into()))]);
        assert!(validate_plan(&archive).is_err(), "SET on archived");
    }

    #[test]
    fn update_cannot_rewrite_immutable_epistemic_payload() {
        let bad = r#"UPDATE ?a SET FIELDS { confidence: 0.1 } WHERE { ?a ASSERTION {id: "A-1"} }"#;
        assert!(parse_kml(bad).is_err());
        let bad_evidence_alias =
            r#"UPDATE ?a SET FIELDS { evidence: :e } WHERE { ?a ASSERTION {id: "A-1"} }"#;
        assert!(parse_kml(bad_evidence_alias).is_err());

        let bad_evidence =
            r#"UPDATE ?e SET FIELDS { payload: "x" } WHERE { ?e EVIDENCE {id: "E-1"} }"#;
        assert!(parse_kml(bad_evidence).is_err());

        let bad_tuple =
            r#"UPDATE ?p SET FIELDS { subject: :x } WHERE { ?p PROPOSITION (?s, "q", ?o) }"#;
        assert!(parse_kml(bad_tuple).is_err());

        // The same field on a Concept is ordinary mutable state.
        let ok = r#"UPDATE ?c SET FIELDS { confidence: 0.1 } WHERE { ?c CONCEPT {id: "C-1"} }"#;
        assert!(parse_kml(ok).is_ok());
    }

    #[test]
    fn structural_mutation_is_concept_topology_only() {
        assert!(
            parse_kml(
                r#"UPDATE ?a SET STRUCTURAL { ("evidence", :e) } WHERE { ?a ASSERTION {id: "A-1"} }"#
            )
            .is_err()
        );
        assert!(
            parse_kml(
                r#"UPDATE ?c SET STRUCTURAL { ("has_step", :s) } WHERE { ?c CONCEPT {id: "C-1"} }"#
            )
            .is_ok()
        );
    }

    #[test]
    fn an_update_expression_reads_only_its_own_target() {
        let ok = r#"UPDATE ?c SET FACET "MnemonicState" { memory_strength: MUL(?c.facets["MnemonicState"].memory_strength, 0.99) } WHERE { ?c CONCEPT {id: "C-1"} }"#;
        assert!(parse_kml(ok).is_ok());

        let joined =
            r#"UPDATE ?c SET FIELDS { n: ADD(?other.n, 1) } WHERE { ?c CONCEPT {id: "C-1"} }"#;
        assert!(parse_kml(joined).is_err());
    }

    #[test]
    fn update_needs_an_action() {
        assert!(parse_kml(r#"UPDATE :c WHERE { ?c CONCEPT {id: "C-1"} }"#).is_err());
    }

    #[test]
    fn purge_freezes_its_confirmation_spelling() {
        assert!(parse_kml(r#"PURGE :e CONFIRM "PURGE""#).is_ok());
        assert!(parse_kml(r#"PURGE :e CONFIRM "purge""#).is_err());
        assert!(parse_kml(r#"PURGE :e"#).is_err());
    }

    #[test]
    fn unset_structural_removes_named_references() {
        assert!(parse_kml(r#"UPDATE :c UNSET STRUCTURAL { ("has_step", :s) }"#).is_ok());
        assert!(parse_kml(r#"UPDATE :c UNSET STRUCTURAL { }"#).is_err());
    }

    #[test]
    fn duplicate_handles_are_rejected_across_the_plan() {
        let err = parse_kml(
            r#"MUTATE {
                CREATE CONCEPT ?c { TYPE "Person" }
                CREATE CONCEPT ?c { TYPE "Drug" }
            }"#,
        )
        .expect_err("two clauses claim ?c");
        assert_eq!(err.code, crate::error::KipErrorCode::DuplicateLocalHandle);
    }

    #[test]
    fn forward_references_resolve_within_the_plan() {
        let statement = kml(r#"MUTATE {
                CREATE EVIDENCE ?msg { SET FIELDS { evidence_class: "user_statement" } }
                CREATE ASSERTION ?a {
                    SET FIELDS { asserted_by: :alice }
                    SET STRUCTURAL { ("evidence", ?msg) {role: "support"} }
                }
            }"#);
        assert_eq!(statement.clauses.len(), 2);
    }

    #[test]
    fn an_unbound_handle_is_a_reference_error() {
        let err = parse_kml(r#"CREATE ASSERTION ?a { SET STRUCTURAL { ("evidence", ?nowhere) } }"#)
            .expect_err("unbound handle");
        assert_eq!(err.code, crate::error::KipErrorCode::ReferenceError);
    }

    #[test]
    fn a_where_bound_variable_counts_as_bound() {
        let statement = kml(
            r#"UPDATE ?c SET STRUCTURAL { ("has_step", ?c) } WHERE { ?c CONCEPT {id: "C-1"} }"#,
        );
        assert_eq!(statement.clauses.len(), 1);
    }

    #[test]
    fn transition_finalizes_at_most_once_per_clause_kind() {
        assert!(
            parse_kml(r#"TRANSITION :act TO "completed" SET FIELDS { ended_at: :now }"#).is_ok()
        );
        assert!(
            parse_kml(r#"TRANSITION :act TO "completed" SET FIELDS { a: 1 } SET FIELDS { b: 2 }"#)
                .is_err()
        );
    }

    #[test]
    fn a_mutation_body_rejects_a_clause_it_does_not_admit() {
        // UNSET belongs to UPSERT and UPDATE; CREATE has nothing to remove.
        assert!(parse_kml(r#"CREATE CONCEPT ?c { UNSET ATTRIBUTES { a } }"#).is_err());
        // MATCH identifies an existing element, which CREATE never does.
        assert!(parse_kml(r#"CREATE CONCEPT ?c { MATCH {id: "C-1"} }"#).is_err());
    }

    #[test]
    fn merge_is_non_destructive_and_names_both_operands() {
        let statement = kml(r#"MERGE CONCEPT :js INTO :javascript EXPECT VERSION 3"#);
        let MutationClause::MergeConcept(merge) = &statement.clauses[0] else {
            panic!("expected MERGE");
        };
        assert_eq!(merge.source, ElementRef::Param("js".into()));
        assert_eq!(merge.expect_versions.len(), 1);
        // MERGE takes no LIMIT: both operands are already named, and its WHERE
        // only guards. The trailing clause is simply not part of the statement.
        assert!(crate::parser::parse_kml(r#"MERGE CONCEPT :a INTO :b LIMIT 1"#).is_err());
    }
}
