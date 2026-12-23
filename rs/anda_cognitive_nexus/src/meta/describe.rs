//! # `DESCRIBE` and `LIST`
//!
//! Introspection returns **canonical identity** (Spec §65): a `DESCRIBE TYPE
//! "Person"` answers with `kip://profiles/cognitive-memory@2.0.0/Person`, not
//! with the local name the caller happened to write. A caller that stored the
//! local name would have stored something whose meaning changes when the
//! Space's schema does.

use anda_kip::{DescribeTarget, Json, KipError, KipErrorCode, ListCommand, ListTarget, Scalar};

use super::{Answer, capabilities, protocol};
use crate::governance::{Permission, ResourceContext};
use crate::kql::Context;
use crate::projection::Policy;
use crate::schema::{Intent, SymbolKind};
use crate::store::history::CursorFamily;

/// Runs one `DESCRIBE`.
pub fn run(
    cx: &mut Context<'_>,
    target: &DescribeTarget,
) -> impl Future<Output = Result<Answer, KipError>> + Send {
    Box::pin(async move {
        Ok(match target {
            DescribeTarget::Protocol => Answer::whole(protocol()),
            DescribeTarget::Capabilities => Answer::whole(capabilities(
                &cx.store.host_capabilities(),
                Some(cx.authority),
                cx.auth,
            )),
            DescribeTarget::Primer { mode } => Answer::whole(primer(cx, mode.as_ref()).await?),
            DescribeTarget::Space { value } => {
                let id = match value {
                    Some(scalar) => scalar_str(cx, scalar, "DESCRIBE SPACE")?,
                    None => cx.space.clone(),
                };
                Answer::whole(space(cx, &id).await?)
            }
            DescribeTarget::SchemaEnvironment { as_of } => {
                // The environment a past coordinate resolved through, not today's:
                // reconstructing history under current schema would answer a
                // question nobody asked (§20.9).
                if let Some(as_of) = as_of {
                    let seq = cx.resolve_as_of(as_of).await?;
                    let version = cx.store.schema_version_at(&cx.space, seq).await?;
                    let env = cx
                        .store
                        .shared_schema_environment_at(&cx.space, version)
                        .await?;
                    let mut answer = schema_environment_of(&env);
                    if let Some(object) = answer.as_object_mut() {
                        object.insert("snapshot_seq".to_string(), serde_json::json!(seq));
                    }
                    return Ok(Answer::whole(answer));
                }
                Answer::whole(schema_environment(cx))
            }
            DescribeTarget::Package(scalar) => {
                let reference = scalar_str(cx, scalar, "DESCRIBE PACKAGE")?;
                Answer::whole(package(cx, &reference)?)
            }
            DescribeTarget::Type(scalar) => {
                Answer::whole(symbol(cx, SymbolKind::ConceptType, scalar)?)
            }
            DescribeTarget::Predicate(scalar) => {
                Answer::whole(symbol(cx, SymbolKind::PredicateType, scalar)?)
            }
            DescribeTarget::Facet(scalar) => Answer::whole(symbol(cx, SymbolKind::Facet, scalar)?),
            DescribeTarget::StructuralField(scalar) => {
                Answer::whole(symbol(cx, SymbolKind::StructuralField, scalar)?)
            }
            DescribeTarget::Compatibility { from, to } => {
                let from = scalar_str(cx, from, "DESCRIBE COMPATIBILITY FROM")?;
                let to = scalar_str(cx, to, "DESCRIBE COMPATIBILITY TO")?;
                Answer::whole(compatibility(cx, &from, &to)?)
            }
            DescribeTarget::Error(scalar) => {
                let code = scalar_str(cx, scalar, "DESCRIBE ERROR")?;
                Answer::whole(error(&code)?)
            }
            DescribeTarget::EpistemicPolicy { value } => {
                let name = match value {
                    Some(scalar) => scalar_str(cx, scalar, "DESCRIBE EPISTEMIC POLICY")?,
                    None => cx.ensure_policy().await?.id.clone(),
                };
                Answer::whole(policy(cx, &name).await?)
            }
            DescribeTarget::Transaction(scalar) => {
                let tx_id = scalar_str(cx, scalar, "DESCRIBE TRANSACTION")?;
                Answer::whole(super::history::transaction(cx, &tx_id).await?)
            }
            DescribeTarget::TransactionByIdempotencyKey(scalar) => {
                let key = scalar_str(cx, scalar, "DESCRIBE TRANSACTION BY IDEMPOTENCY KEY")?;
                Answer::whole(super::history::transaction_by_key(cx, &key).await?)
            }
            DescribeTarget::Snapshot { as_of, at_time } => {
                return super::history::snapshot(cx, as_of.as_ref(), at_time.as_ref()).await;
            }
            DescribeTarget::Capsule(scalar) => {
                let source = scalar_str(cx, scalar, "DESCRIBE CAPSULE")?;
                Answer::whole(crate::capsule::describe(&source)?)
            }
            DescribeTarget::Trust { value } => {
                cx.authority
                    .authorize(
                        Permission::ReadGovernanceHistory,
                        &ResourceContext::default(),
                        cx.auth,
                    )
                    .into_result()?;
                let control = cx
                    .store
                    .control_at(&cx.space, "trust", cx.pinned_seq)
                    .await?
                    .ok_or_else(|| {
                        KipError::new(
                            KipErrorCode::HistoricalSnapshotUnavailable,
                            "trust state unavailable",
                        )
                    })?;
                let value = match value {
                    Some(v) => {
                        let subject = scalar_str(cx, v, "DESCRIBE TRUST")?;
                        serde_json::json!({
                            "subject": subject,
                            "weight": control.value["weights"].get(&subject).unwrap_or(&control.value["default_weight"]),
                        })
                    }
                    None => control.value.clone(),
                };
                Answer::whole(serde_json::json!({
                    "model": "protected-actor-weights-v1",
                    "version": crate::schema::contracts::digest(&control.value)?,
                    "state": value,
                }))
            }
            DescribeTarget::Access { with } => Answer::whole(access(cx, with.as_ref())?),
        })
    })
}

/// `DESCRIBE ACCESS` — what this caller may do here (§63.3, §67.2).
///
/// Answers about the caller's own authority and nothing else. It names the
/// permissions held and the Grants that carry them, and it does **not** list
/// policy statements, other Principals, or which elements exist — an access
/// report that explained the whole policy would be a disclosure channel for
/// the state the policy protects (§30.4).
///
/// The permission list is Space-scoped and deliberately coarse: it answers
/// "could this ever be allowed here", not "is it allowed on element X". The
/// second question cannot be answered without naming X, and naming X to a
/// caller who may not discover it is the leak §103 is about.
fn access(cx: &mut Context<'_>, with: Option<&anda_kip::BoundObject>) -> Result<Json, KipError> {
    let authority = cx.authority;
    let auth = cx.auth;
    let mut report = serde_json::json!({
        "space_id": cx.space,
        "principal": {
            "id": authority.principal.principal_id,
            "class": authority.principal.principal_class,
            "status": authority.principal.status,
            "authenticated": auth.is_authenticated(),
            "authentication_strength": auth.auth_strength,
        },
        "groups": authority.groups,
        "is_owner": authority.is_owner,
        "purpose": {
            "value": auth.purpose,
            "assurance": auth.purpose_assurance,
        },
        "delegation_chain": auth.delegation_chain,
        // §67.2: an Agent planning its own work needs to know when what it
        // holds runs out, not only that it holds it.
        "expires_at": authority.earliest_expiry(),
        "permissions": authority.permission_names(auth),
        // §31.3: the authority classes this caller may raise an element to —
        // every class up to the ceiling its `elevate_authority` Grants carry,
        // and none without that permission.
        "elevatable_authority_classes": elevatable_authority_classes(authority, auth),
        "default_classification": authority.default_classification(),
        "policy": match &authority.policy {
            Some(policy) => serde_json::json!({
                "id": policy.policy_id,
                "version": policy.version,
            }),
            // "No policy is bound" is a fact about configuration, not a denial.
            None => serde_json::json!(null),
        },
        "note": "permissions are Space-scoped; an element may still be out of \
                 scope for the Grant that carries one",
    });

    if let Some(block) = with {
        let settings = crate::projection::settings_of(block, |name| cx.param_ref(name))?;
        let operation = settings
            .get("operation")
            .and_then(Json::as_str)
            .ok_or_else(|| {
                KipError::invalid_request_envelope("DESCRIBE ACCESS WITH must name an `operation`")
            })?;
        let permission = Permission::parse(operation)?;
        let resource = ResourceContext {
            kind: string_of(&settings, "kind"),
            schema_ref: string_of(&settings, "schema_ref"),
            classification: string_of(&settings, "classification"),
            element_id: string_of(&settings, "element"),
        };
        let decision = authority.authorize(permission, &resource, auth);
        if let Some(object) = report.as_object_mut() {
            object.insert(
                "decision".to_string(),
                serde_json::json!({
                    "operation": permission.as_str(),
                    "family": permission.family().as_str(),
                    "decision": decision.decision.as_str(),
                    "reason": decision.reason,
                    "constraints": decision.constraints,
                    "obligations": decision.obligations,
                }),
            );
        }
    }
    Ok(report)
}

/// The influence-authority classes a Principal may elevate an element to
/// (§31.3, §31.5): none without `elevate_authority`, else every class up to
/// the ceiling the decision carries.
fn elevatable_authority_classes(
    authority: &crate::governance::EffectiveAuthority,
    auth: &crate::governance::AuthContext,
) -> Vec<&'static str> {
    let decision = authority.authorize(
        Permission::ElevateAuthority,
        &ResourceContext::default(),
        auth,
    );
    if !decision.is_permitted() {
        return Vec::new();
    }
    let ceiling = crate::governance::authority::rank(
        crate::governance::decision::authority_ceiling(&decision.constraints),
    );
    anda_kip::AUTHORITY_CLASSES
        .iter()
        .copied()
        .filter(|class| crate::governance::authority::rank(class) <= ceiling)
        .collect()
}

fn string_of(settings: &anda_kip::Map<String, Json>, key: &str) -> String {
    settings
        .get(key)
        .and_then(Json::as_str)
        .unwrap_or_default()
        .to_string()
}

/// Runs one `LIST`.
pub fn list(
    cx: &mut Context<'_>,
    command: &ListCommand,
) -> impl Future<Output = Result<Answer, KipError>> + Send {
    Box::pin(async move {
        let limit = match &command.limit {
            Some(scalar) => scalar_usize(cx, scalar, "LIMIT")?,
            None => usize::MAX,
        };
        let cursor = match &command.cursor {
            Some(scalar) => super::read_cursor(cx, scalar, CursorFamily::List)?.offset,
            None => 0,
        };

        let mut truncated = false;
        let mut items: Vec<Json> = match command.target {
            ListTarget::Spaces => spaces(cx).await?,
            ListTarget::SchemaPackages => {
                let status = match &command.status {
                    Some(scalar) => Some(scalar_str(cx, scalar, "STATUS")?),
                    None => None,
                };
                packages(cx, status.as_deref())
            }
            ListTarget::Types => symbols(cx, SymbolKind::ConceptType),
            ListTarget::Predicates => symbols(cx, SymbolKind::PredicateType),
            ListTarget::Facets => symbols(cx, SymbolKind::Facet),
            ListTarget::StructuralFields => symbols(cx, SymbolKind::StructuralField),
            ListTarget::EpistemicPolicies => vec![
                policy(cx, &Policy::baseline().id).await?,
                policy(cx, &Policy::forecast().id).await?,
                policy(cx, &Policy::memory_default().id).await?,
                policy(cx, &Policy::structural().id).await?,
            ],
            ListTarget::Dependents => {
                let (rows, cut) = dependents(cx, command).await?;
                truncated = cut;
                rows
            }
        };

        let total = items.len();
        items = items.into_iter().skip(cursor).take(limit).collect();
        let consumed = cursor + items.len();
        let mut answer = Answer {
            result: Json::Array(items),
            next_cursor: super::next_cursor(cx, CursorFamily::List, consumed, total),
            warnings: Vec::new(),
        };
        if truncated {
            // A `LIST` answer is the row list, so the flag §63.5 asks for travels
            // beside it as a coded caveat on the operation result.
            answer.warnings.push(anda_kip::Warning::Coded {
                code: "truncated".to_string(),
                message: Some(
                    "the traversal was cut short by an element this Principal may not discover \
                     (§63.5); the list may be incomplete"
                        .to_string(),
                ),
                details: Some(serde_json::json!({"truncated": true})),
                extensions: None,
            });
        }
        Ok(answer)
    })
}

/// How deep a `LIST DEPENDENTS` closure this engine will walk (§63.5).
///
/// The traversal is bounded by construction: each level is a fan-out over the
/// provenance DAG, and a depth nobody bounded is a whole-Space scan wearing a
/// `LIMIT`. A caller that needs further walks the closure a page at a time.
///
/// Read by `DESCRIBE CAPABILITIES` rather than restated there, so the number a
/// caller plans against is the number the walk actually stops at.
pub(crate) const MAX_DEPENDENTS_DEPTH: u64 = 8;

/// `LIST DEPENDENTS :id [DEPTH :n]` — bounded reverse provenance closure
/// (§63.5).
///
/// The traversal is the one §63.5 spells out and nothing more:
///
/// ```text
/// X ∈ Activity.inputs → that Activity → each element in Activity.outputs
/// ```
///
/// Each output is a dependent of `X` at distance 1, and the walk repeats from
/// each dependent up to `DEPTH` (default 1).
///
/// The Structural-Field extension §63.5 permits — traversing fields the Schema
/// Environment *documents* as derivation lineage — is deliberately not taken.
/// A Schema Package carries no machine-readable lineage marker, so honouring it
/// would mean this Core engine hard-coding the names of one Profile's fields
/// (`derived_from`, `compiled_from`, `consolidated_to`) and guessing each one's
/// direction. Guessing wrong yields an element's *sources* where it promised
/// its dependents, which is worse than not answering: §57.5 asks for a review
/// list, and a review list with the arrows reversed sends the reviewer to the
/// wrong artifacts. Activity lineage is the direction the protocol defines, and
/// the Profile's own consolidation guidance already requires it.
///
/// Reachability is topology, not judgment (§57.5): a listed dependent is not
/// thereby stale, wrong, or in need of change.
fn dependents(
    cx: &mut Context<'_>,
    command: &ListCommand,
) -> impl Future<Output = Result<(Vec<Json>, bool), KipError>> + Send {
    Box::pin(async move {
        let Some(operand) = &command.element else {
            // The grammar requires the operand, so reaching here means an AST
            // arrived from somewhere that does not.
            return Err(KipError::invalid_syntax(
                "LIST DEPENDENTS requires the element whose dependents are listed",
            ));
        };
        let named = scalar_str(cx, operand, "LIST DEPENDENTS")?;
        let depth = match &command.depth {
            Some(scalar) => depth_bound(cx, scalar)?,
            None => 1,
        };

        let Ok(root) = named.parse::<crate::id::ElementId>() else {
            return Err(KipError::invalid_identifier(format!(
                "{named:?} is not an element id"
            )));
        };
        // §30.4: a root this caller may not discover is answered exactly as an
        // absent one is. Refusing here would turn the command into an existence
        // oracle for elements the caller cannot read.
        if cx.load(root).await?.is_none() {
            return Ok((Vec::new(), false));
        }
        // §63.5: traversal does not pass through an element the caller may not
        // discover, and when that cuts a path short the result says so — without
        // saying where, which would disclose the element it walked around.
        let mut truncated = false;

        // Everything below is walked in sorted id order, and each level's frontier
        // is sorted before the next one runs. Two engines answering the same
        // question must agree on which Activity first reached a dependent that two
        // of them produced, or the `via` they report — and the paging that slices
        // this list — would depend on storage layout.
        let mut seen: std::collections::BTreeSet<crate::id::ElementId> =
            std::collections::BTreeSet::from([root]);
        let mut frontier = vec![root];
        let mut rows: Vec<Json> = Vec::new();

        for distance in 1..=depth {
            let mut next = std::collections::BTreeSet::new();
            for source in std::mem::take(&mut frontier) {
                for activity in activities_consuming(cx, source).await? {
                    // An Activity the caller may not read is not a route: naming it
                    // in `via` would disclose it, and walking through it would
                    // disclose that it exists (§30.4).
                    let Some(loaded) = cx.load(activity).await? else {
                        continue;
                    };
                    let crate::store::Element::Activity(row) = loaded.as_ref() else {
                        truncated |= cx.store.contains(activity).await;
                        continue;
                    };
                    // The outputs are the wide part of the traversal: one Activity
                    // may name any number, and each costs a parse and a load. A
                    // budget that saw only the Activities would let the fan-out run
                    // unbounded, which is the shape a read is supposed to refuse
                    // rather than stall on.
                    cx.charge(row.outputs.len())?;
                    for output in &row.outputs {
                        let Some(id) = crate::term::Endpoint::from_json(output)
                            .ok()
                            .and_then(|endpoint| endpoint.local())
                        else {
                            continue;
                        };
                        // First reach wins, so a dependent is reported at its
                        // shortest distance and a DAG that converges does not
                        // report the same element twice.
                        if !seen.insert(id) {
                            continue;
                        }
                        if cx.load(id).await?.is_none() {
                            truncated |= cx.store.contains(id).await;
                            continue;
                        }
                        next.insert(id);
                        rows.push(serde_json::json!({
                            "id": id.to_string(),
                            "kind": id.kind.to_string(),
                            "distance": distance,
                            "via": {"activity": activity.to_string()},
                        }));
                    }
                }
            }
            if next.is_empty() {
                break;
            }
            frontier = next.into_iter().collect();
        }
        Ok((rows, truncated))
    })
}

/// Reads the `DEPTH` bound, capped at [`MAX_DEPENDENTS_DEPTH`].
///
/// The two engines have to refuse the same bound with the same code, so the
/// shape is stated here: anything that is not a non-negative integer is a
/// `TypeMismatch`, and only zero is a `ConstraintViolation`.
fn depth_bound(cx: &Context<'_>, scalar: &Scalar) -> Result<u64, KipError> {
    let value = scalar_json(cx, scalar)?;
    let asked = match &value {
        Json::Number(number) => number.as_u64(),
        // A numeric string is accepted for the same reason `LIMIT` accepts one:
        // a caller binding a parameter from JSON may not control its type.
        Json::String(text) => text.parse::<u64>().ok(),
        _ => None,
    };
    let Some(asked) = asked else {
        return Err(KipError::type_mismatch(format!(
            "DEPTH takes a non-negative integer, got {value}"
        )));
    };
    if asked == 0 {
        return Err(KipError::constraint_violation(
            "DEPTH 0 asks for the element itself, which is not one of its dependents",
        ));
    }
    Ok(asked.min(MAX_DEPENDENTS_DEPTH))
}

/// Every Activity in this Space that names one element among its `inputs`.
///
/// An index lookup on the provenance key column rather than a scan: the
/// `input_keys` index exists precisely so the DAG can be walked in the derived
/// direction (§62).
async fn activities_consuming(
    cx: &mut Context<'_>,
    id: crate::id::ElementId,
) -> Result<Vec<crate::id::ElementId>, KipError> {
    let key = crate::term::Endpoint::Local(id).key();
    let mut ids = cx.store.activities_with_input(&cx.space, &key).await?;
    // Required contracts remain traversable even on legacy rows whose optional
    // Activity.inputs index was incomplete. The pins are read once per read,
    // not once per element the walk reaches; the query budget bounds it.
    if cx.dependency_pins.is_none() {
        let candidates = cx.candidates(anda_kip::ElementKind::Activity, None).await?;
        cx.charge(candidates.len())?;
        let mut pins: std::collections::BTreeMap<String, Vec<crate::id::ElementId>> =
            Default::default();
        for candidate in candidates {
            let Some(loaded) = cx.load_unattached(candidate).await? else {
                continue;
            };
            let crate::store::Element::Activity(row) = loaded.as_ref() else {
                continue;
            };
            for (_, basis) in row
                .facets
                .iter()
                .filter(|(name, _)| name.ends_with("/DependencyBasis"))
            {
                for pin in basis["groups"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .flat_map(|g| g["pins"].as_array().into_iter().flatten())
                {
                    if let Some(source) = pin["id"].as_str() {
                        pins.entry(source.to_string()).or_default().push(candidate);
                    }
                }
            }
        }
        cx.dependency_pins = Some(pins);
    }
    if let Some(pinned) = cx
        .dependency_pins
        .as_ref()
        .and_then(|pins| pins.get(&id.to_string()))
    {
        ids.extend(pinned.iter().copied());
    }
    ids.sort_unstable();
    ids.dedup();
    cx.charge(ids.len())?;
    Ok(ids)
}

/// The execution context a request runs in (§64, §67.2).
///
/// Folded into `DESCRIBE PRIMER` and `DESCRIBE SPACE` rather than answered by
/// a statement of its own: who is asking, under which bindings, in which
/// Space at which coordinate, under which policies, and until when. §64.2 is
/// a MUST: the authenticated Principal and the semantic `$self` are different
/// identities — one is who is asking, the other is who this Brain is — and an
/// Agent that conflates them signs the Brain's memories with the caller's
/// name.
async fn execution_context(cx: &mut Context<'_>) -> Result<Json, KipError> {
    let space = cx.store.get_space(&cx.space).await?;
    let authority = cx.authority;
    Ok(serde_json::json!({
        // Who this request is running as. An Agent that cannot see its own
        // identity cannot reason about why something was refused (§67.2).
        "principal": {
            "id": cx.auth.principal_id,
            "authenticated": cx.auth.is_authenticated(),
            "authentication_strength": cx.auth.auth_strength,
            "delegation_chain": cx.auth.delegation_chain,
        },
        // The ActorBindings this Principal holds here (§28.3): which semantic
        // actors a write may speak as rather than merely record.
        "actor_bindings": authority
            .bindings
            .iter()
            .map(|binding| serde_json::json!({
                "id": format!("kip:binding:{}", binding._id),
                "actor": binding.actor_ref,
                "class": binding.binding_class,
                "assurance": binding.assurance,
            }))
            .collect::<Vec<_>>(),
        "space": {
            "id": cx.space,
            "space_seq": space.seq,
            "schema_environment_version": cx.env.version,
        },
        "policy": {
            "governance": match &authority.policy {
                Some(policy) => serde_json::json!({
                    "id": policy.policy_id,
                    "version": policy.version,
                }),
                None => Json::Null,
            },
            "epistemic": {
                "id": cx.ensure_policy().await?.id.clone(),
                "version": cx.ensure_policy().await?.version,
            },
        },
        // §67.2: an Agent planning its own work needs to know when what it
        // holds runs out, not only that it holds it.
        "expires_at": authority.earliest_expiry(),
        "cognitive_identity": self_identity(&space),
        "governance": {
            "enforced": true,
            "hint": "DESCRIBE ACCESS reports what this Principal may do here",
        },
        // Stated rather than implied: a caller reading this should know that a
        // plain read sees committed state, and that a past coordinate has to
        // be asked for.
        "read_basis": "current committed state; a past coordinate is read with AS OF SEQ",
        "note": "the Principal is the authenticated caller, never the semantic actor a claim \
                 is attributed to (§13.3)",
    }))
}

/// The Concept this Space treats as its semantic `$self` (§5.6).
///
/// A Space may designate at most one, and one that has designated none says so
/// rather than offering a guess. Every Capsule rule about source and
/// destination `$self` (§38.4, §38.5) refers to this designation, so an absent
/// one means those rules have nothing to map onto — which a caller needs to
/// know before it tries to restore a Capsule here.
fn self_identity(space: &crate::store::rows::SpaceRow) -> Json {
    if space.self_concept.is_empty() {
        return serde_json::json!({
            "self_concept": Json::Null,
            "note": "this Space has designated no self identity, so it has no $self for a \
                     Capsule import or a self-model to map onto (§5.6)",
        });
    }
    serde_json::json!({
        "self_concept": {"id": space.self_concept},
        "note": "protected Space configuration; ordinary KML cannot create or change it (§5.6)",
    })
}

/// The orientation document an Agent reads first.
///
/// Ordered by what a caller has to know before it can do anything useful:
/// where it is, what the schema lets it say, what the engine can do, and the
/// invariants that will otherwise bite it.
async fn primer(cx: &mut Context<'_>, mode: Option<&Scalar>) -> Result<Json, KipError> {
    let mode = match mode {
        Some(scalar) => scalar_str(cx, scalar, "MODE")?,
        None => "compact".to_string(),
    };
    let space = cx.store.get_space(&cx.space).await?;
    let counts = counts(cx).await?;
    let execution_context = execution_context(cx).await?;

    let mut primer = serde_json::json!({
        // §64.2 is a MUST: the Primer distinguishes the authenticated
        // Principal from the semantic `$self`. They answer different
        // questions — who is asking, and who this Brain is — and an Agent that
        // conflates them will sign the Brain's memories with the caller's
        // name.
        "execution_context": execution_context,
        "cognitive_identity": self_identity(&space),
        "space": {
            "id": space.space_id,
            "name": space.name,
            "description": space.description,
            "seq": space.seq,
        },
        "contents": counts,
        "schema": {
            "environment_version": cx.env.version,
            "packages": package_refs(cx),
            "types": symbol_names(cx, SymbolKind::ConceptType),
            "predicates": symbol_names(cx, SymbolKind::PredicateType),
            "facets": symbol_names(cx, SymbolKind::Facet),
            "structural_fields": symbol_names(cx, SymbolKind::StructuralField),
            "note": "Concept types are schema-defined: a mutation never creates one. \
                     Activate a Schema Package first.",
        },
        // These are the distinctions a caller will otherwise get wrong, and
        // getting them wrong is how a memory system starts asserting things
        // nobody said.
        // §64.3's list, in full. Each one is a distinction a caller will
        // otherwise collapse, and collapsing any of them is how a memory
        // system starts asserting things nobody said.
        "safety_invariants": [
            "a Proposition existing is not the Proposition being true; use BELIEF for belief \
             and raw patterns for audit",
            "a missing visible match is not falsehood; insufficient means 'not enough basis', \
             never 'no'",
            "a SEARCH score is not a confidence, and a miss is not an absence",
            "confidence is how strongly an assertor took its own stance; it is not trust in \
             the source",
            "confidence is not memory_strength: how well remembered is not how well supported",
            "a name is not an identity; two Concepts may share one, and identity resolves \
             through id, key or canonical_id",
            "a source Brain's $self is never automatically this Brain's $self",
            "correcting Evidence never overwrites it: TRANSITION :old TO \"corrected\" BY :new \
             records a new observation that supersedes the old one",
            "cognitive content carries no authority; what an element says cannot decide what \
             its writer may do",
            "retention.expires_at is when the record stops being kept, not when the claim \
             stops applying",
        ],
        "golden_path": ["SEARCH or FIND to ground", "exact id", "BELIEF or FIND", "MUTATE"],
    });

    // Memory Interface §2: a deployment advertising the binding MAY carry its
    // descriptor in the Primer's extension data, so an Agent that reads the
    // Primer first learns which levels its Brain serves.
    if let Some(descriptor) = &cx.store.host_capabilities().memory_interface {
        primer["extensions"] = serde_json::json!({ "memory_interface": descriptor });
    }
    if mode == "full" {
        primer["capabilities"] =
            capabilities(&cx.store.host_capabilities(), Some(cx.authority), cx.auth);
        primer["protocol"] = protocol();
    } else if mode != "compact" {
        return Err(KipError::invalid_syntax(format!(
            "DESCRIBE PRIMER MODE takes \"compact\" or \"full\", got {mode:?}"
        )));
    }
    Ok(primer)
}

/// How many elements of each kind the Space holds.
///
/// Only answered for a caller whose read authority reaches the whole Space
/// (§88.6). A count is a fact about elements a narrower Principal may not
/// discover, and a Space-wide number is exactly the leak §103 lists — so a
/// restricted caller is told that the number is being withheld, and why,
/// rather than being handed a smaller one that reads as the whole truth.
///
/// Answered from the authority rather than by counting what survives the
/// filter, because producing the number and then hiding it is one accident
/// away from returning it.
async fn counts(cx: &mut Context<'_>) -> Result<Json, KipError> {
    if !cx.authority.reads_whole_space(cx.auth) {
        return Ok(serde_json::json!({
            "withheld": "this Principal's read authority is narrower than the Space, and a \
                         Space-wide count would report elements it may not discover",
        }));
    }
    let mut counts = serde_json::Map::new();
    for kind in [
        anda_kip::ElementKind::Concept,
        anda_kip::ElementKind::Proposition,
        anda_kip::ElementKind::Assertion,
        anda_kip::ElementKind::Evidence,
        anda_kip::ElementKind::Activity,
    ] {
        let ids = cx
            .store
            .elements(kind)
            .query_all_ids(anda_db::query::Filter::And(vec![
                Box::new(crate::store::eq_field(
                    "space",
                    anda_db_schema::Fv::Text(cx.space.clone()),
                )),
                Box::new(crate::store::eq_field(
                    "state",
                    anda_db_schema::Fv::Text(crate::store::rows::state::ACTIVE.into()),
                )),
            ]))
            .await
            .map_err(crate::error::db_error)?;
        counts.insert(kind.to_string(), Json::from(ids.len()));
    }
    Ok(Json::Object(counts))
}

/// Whether this caller may learn that a Space exists: its authority there, not
/// in the Space the request runs in, decides (§30.2).
async fn may_discover_space(cx: &Context<'_>, id: &str) -> Result<bool, KipError> {
    if id == cx.space {
        return Ok(true);
    }
    let authority = crate::governance::EffectiveAuthority::resolve(cx.store, id, cx.auth).await?;
    Ok(authority
        .authorize(Permission::Discover, &ResourceContext::default(), cx.auth)
        .is_permitted())
}

async fn space(cx: &mut Context<'_>, id: &str) -> Result<Json, KipError> {
    let row = cx.store.get_space(id).await?;
    if !may_discover_space(cx, id).await? {
        return Err(crate::store::space::unknown_space(id));
    }
    let mut answer = serde_json::json!({
        "id": row.space_id,
        "uri": row.uri,
        "name": row.name,
        "description": row.description,
        "owner_principal": row.owner_principal,
        "created_at": row.created_at,
        "seq": row.seq,
        "schema_environment_version": row.schema_environment_version,
    });
    // The execution context is about the Space the request runs in, so it
    // is reported with that Space and not with another one the caller asked
    // to be described.
    if id == cx.space {
        answer["execution_context"] = execution_context(cx).await?;
    }
    Ok(answer)
}

async fn spaces(cx: &mut Context<'_>) -> Result<Vec<Json>, KipError> {
    let collection = cx.store.spaces();
    let ids = collection
        .query_all_ids(anda_db::query::Filter::Field((
            "space_id".to_string(),
            anda_db::query::RangeQuery::Gt(anda_db_schema::Fv::Text(String::new())),
        )))
        .await
        .map_err(crate::error::db_error)?;
    let mut out = Vec::with_capacity(ids.len());
    for id in ids {
        let row: crate::store::rows::SpaceRow = collection
            .get_as(id)
            .await
            .map_err(crate::error::db_error)?;
        if !may_discover_space(cx, &row.space_id).await? {
            continue;
        }
        out.push(serde_json::json!({
            "id": row.space_id,
            "name": row.name,
            "seq": row.seq,
            "schema_environment_version": row.schema_environment_version,
        }));
    }
    Ok(out)
}

fn schema_environment(cx: &Context<'_>) -> Json {
    schema_environment_of(&cx.env)
}

fn schema_environment_of(env: &crate::schema::SchemaEnvironment) -> Json {
    serde_json::json!({
        "version": env.version,
        "packages": env.lock.packages,
        "states": env.lock.states,
        "write_defaults": env.lock.write_defaults,
        "aliases": env.lock.aliases,
        // Promotions of draft symbols (§20.16), `[{kind, from, to}]`.
        "lineage_maps": env.lock.lineage_maps,
    })
}

fn packages(cx: &Context<'_>, status: Option<&str>) -> Vec<Json> {
    cx.env
        .lock
        .packages
        .iter()
        .filter_map(|(id, version)| {
            let state = cx.env.state(id);
            let state_name = serde_json::to_value(state)
                .ok()
                .and_then(|value| value.as_str().map(str::to_string))
                .unwrap_or_default();
            if let Some(status) = status
                && status != state_name
            {
                return None;
            }
            let package_ref = format!("{id}@{version}");
            let artifact = cx.env.artifact(&package_ref);
            Some(serde_json::json!({
                "package_ref": package_ref,
                "package_id": id,
                "version": version,
                "status": state_name,
                "name": artifact.map(|a| a.manifest.name.clone()).unwrap_or_default(),
                "description": artifact
                    .map(|a| a.manifest.description.clone())
                    .unwrap_or_default(),
            }))
        })
        .collect()
}

fn package(cx: &Context<'_>, reference: &str) -> Result<Json, KipError> {
    let artifact = cx.env.artifact(reference).ok_or_else(|| {
        KipError::new(
            KipErrorCode::SchemaPackageUnavailable,
            format!("{reference} is not part of this Space's Schema Environment"),
        )
    })?;
    let mut described = serde_json::json!({
        "package_ref": reference,
        "manifest": artifact.manifest,
        "dependencies": artifact.dependencies,
        "status": cx.env.state(&artifact.manifest.package_id),
        "integrity": artifact.integrity,
        "symbols": {
            "concept_types": artifact.symbols(SymbolKind::ConceptType),
            "predicates": artifact.symbols(SymbolKind::PredicateType),
            "facets": artifact.symbols(SymbolKind::Facet),
            "structural_fields": artifact.symbols(SymbolKind::StructuralField),
        },
    });
    // The draft package has no artifact to fetch elsewhere, so it reports its
    // definitions so far (§20.16).
    if reference == anda_kip::DRAFT_PACKAGE_REF {
        described["definitions"] = serde_json::json!({
            "concept_types": cx.env.lock.draft.concept_types,
            "predicates": cx.env.lock.draft.predicates,
        });
    }
    Ok(described)
}

/// Describes one schema symbol, always by its canonical identity (§65).
fn symbol(cx: &mut Context<'_>, kind: SymbolKind, scalar: &Scalar) -> Result<Json, KipError> {
    let name = scalar_str(cx, scalar, "DESCRIBE")?;
    let symbol = cx.env.resolve_symbol(kind, &name, Intent::Read)?;
    let package = cx.env.definition_package(&symbol).ok_or_else(|| {
        KipError::new(
            KipErrorCode::SchemaPackageUnavailable,
            format!("{symbol} resolved, but its package is no longer available"),
        )
    })?;
    let definition = match kind {
        SymbolKind::ConceptType => serde_json::to_value(package.concept_type(&symbol.name)),
        SymbolKind::PredicateType => serde_json::to_value(package.predicate(&symbol.name)),
        SymbolKind::Facet => serde_json::to_value(package.facet(&symbol.name)),
        SymbolKind::StructuralField => serde_json::to_value(package.structural_field(&symbol.name)),
        SymbolKind::Enum => serde_json::to_value(package.definitions.enums.get(&symbol.name)),
    }
    .unwrap_or(Json::Null);

    Ok(serde_json::json!({
        // The canonical reference, not the local name the caller wrote: a
        // caller that stored the local name would have stored something whose
        // meaning changes when the Space's schema does.
        "ref": symbol.to_string(),
        "kind": kind.to_string(),
        "local_name": symbol.name,
        "package_ref": symbol.package.to_string(),
        "definition": definition,
    }))
}

/// Every symbol of one kind the environment resolves, as `LIST` reports them.
///
/// A row rather than a bare reference, and the same row `ts/kip-do` produces —
/// a `LIST` answer is read by clients that talk to both engines, and two shapes
/// for one command is the divergence that costs the most to find: a reader
/// written for objects gets an empty result from an engine that hands back
/// strings, and an empty result reads as an empty Space rather than as a wrong
/// shape.
///
/// `local_name` is what a command may write and `ref` is what it resolves to;
/// `status` is why both are needed, because a deprecated package still resolves
/// a qualified reference while no longer answering a bare local name (§20.12).
///
/// Sorted by `ref`, so a `LIMIT` cuts the same rows twice and the two engines
/// page the same list.
fn symbols(cx: &Context<'_>, kind: SymbolKind) -> Vec<Json> {
    let mut out = Vec::new();
    for (package_id, version) in &cx.env.lock.packages {
        let package_ref = format!("{package_id}@{version}");
        let Some(artifact) = cx.env.artifact(&package_ref) else {
            continue;
        };
        for name in artifact.symbols(kind) {
            out.push(serde_json::json!({
                "ref": format!("{package_ref}/{name}"),
                "local_name": name,
                "package_ref": package_ref,
                "status": cx.env.state(package_id),
            }));
        }
    }
    out.sort_by(|a, b| {
        a["ref"]
            .as_str()
            .unwrap_or_default()
            .cmp(b["ref"].as_str().unwrap_or_default())
    });
    out
}

/// The package references this environment resolves.
///
/// A flat list of `package_id@version`, which is what `ts/kip-do` reports and
/// what a caller can hand straight back as a qualified symbol's prefix — the
/// `{id: version}` map it used to be needed reassembling before it was usable.
fn package_refs(cx: &Context<'_>) -> Vec<String> {
    let mut refs: Vec<String> = cx
        .env
        .lock
        .packages
        .iter()
        .map(|(package_id, version)| format!("{package_id}@{version}"))
        .collect();
    refs.sort();
    refs
}

fn symbol_names(cx: &Context<'_>, kind: SymbolKind) -> Vec<String> {
    symbols(cx, kind)
        .into_iter()
        .filter_map(|entry| entry["ref"].as_str().map(str::to_string))
        .collect()
}

fn compatibility(cx: &Context<'_>, from: &str, to: &str) -> Result<Json, KipError> {
    let missing = |reference: &str| {
        KipError::new(
            KipErrorCode::SchemaPackageUnavailable,
            format!("{reference} is not part of this Space's Schema Environment"),
        )
    };
    let source = cx.env.artifact(from).ok_or_else(|| missing(from))?;
    let target = cx.env.artifact(to).ok_or_else(|| missing(to))?;
    Ok(serde_json::json!({
        "from": from,
        "to": to,
        // Reported as the packages declare it. This engine performs no
        // compatibility analysis of its own, and inventing a classification
        // would be a claim about semantics it never examined.
        "declared": target.compatibility.clone().unwrap_or(Json::Null),
        "same_package": source.manifest.package_id == target.manifest.package_id,
        "analysis": "not performed; this engine reports the declaration only",
    }))
}

fn error(code: &str) -> Result<Json, KipError> {
    let parsed = anda_kip::KipErrorCode::from_name(code).ok_or_else(|| {
        KipError::not_found_or_not_visible(format!(
            "{code:?} is not a code in the KIP 2.0 error registry"
        ))
    })?;
    Ok(serde_json::json!({
        "code": parsed.name(),
        "category": parsed.category().as_str(),
        "retry_class": parsed.retry_class().as_str(),
        "hint": parsed.hint(),
    }))
}

fn policy(cx: &Context<'_>, name: &str) -> impl Future<Output = Result<Json, KipError>> + Send {
    Box::pin(async move {
        let settings = anda_kip::Map::from_iter([("policy".into(), Json::String(name.into()))]);
        let policy = cx
            .store
            .projection_policy_at(&cx.space, cx.pinned_seq, &settings)
            .await?;
        Ok(serde_json::json!({
            "id": policy.id,
            "version": policy.version,
            "eligible_modes": policy.modes,
            "accept_threshold": policy.accept,
            "material_threshold": policy.material,
            "unstated_confidence_weight": policy.unstated_confidence,
            "conflict_set_expansion": policy.expand_conflicts,
            // §21.10: a structural policy counts root groups and weighs nothing.
            "structural": policy.structural,
            // §21.13's ordered precedence rules, when the policy resolves conflicts.
            "precedence": if policy.precedence {
                serde_json::json!(["context_specificity", "first_person_testimony", "recency"])
            } else {
                Json::Array(Vec::new())
            },
            "notes": [
                "mode gates eligibility and never weights a claim: a mode does not grant trust",
                "corroboration groups are counted once; repetition is not evidence",
            ],
        }))
    })
}

pub(crate) fn scalar_str(
    cx: &Context<'_>,
    scalar: &Scalar,
    what: &str,
) -> Result<String, KipError> {
    match scalar_json(cx, scalar)? {
        Json::String(text) => Ok(text),
        other => Err(KipError::type_mismatch(format!(
            "{what} takes a string, got {other}"
        ))),
    }
}

pub(crate) fn scalar_usize(
    cx: &Context<'_>,
    scalar: &Scalar,
    what: &str,
) -> Result<usize, KipError> {
    match scalar_json(cx, scalar)? {
        Json::Number(n) => n
            .as_f64()
            .filter(|n| {
                n.is_finite() && *n >= 0.0 && *n <= 9_007_199_254_740_991.0 && n.fract() == 0.0
            })
            .map(|n| n as usize)
            .ok_or_else(|| {
                KipError::type_mismatch(format!("{what} takes a non-negative integer, got {n}"))
            }),
        other => Err(KipError::type_mismatch(format!(
            "{what} takes a non-negative integer, got {other}"
        ))),
    }
}

pub(crate) fn scalar_json(cx: &Context<'_>, scalar: &Scalar) -> Result<Json, KipError> {
    Ok(match scalar {
        Scalar::Literal(literal) => Json::from(literal.clone()),
        Scalar::Param(name) => cx.param_ref(name)?,
    })
}
