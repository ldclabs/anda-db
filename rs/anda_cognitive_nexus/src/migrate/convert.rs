//! Phase 3: staged 1.x rows become 2.0 elements.
//!
//! Everything here goes through the ordinary engine: KML statements, parsed and
//! executed exactly as a client's would be. A migration that wrote rows
//! directly would be the one writer allowed to produce elements the engine
//! would have refused, and the first sign of it would be a query that cannot
//! explain its own answer.
//!
//! ## The shape change
//!
//! A 1.x Proposition row is a *multi-predicate edge*: one subject, one object,
//! a set of predicates, and per-predicate properties. A 2.0 Proposition is one
//! tuple. So one row fans out:
//!
//! ```text
//! {subject: "C:1", object: "C:2", predicates: ["knows", "trusts"]}
//!
//!   → Proposition (C:1, "knows",  C:2) + Assertion
//!   → Proposition (C:1, "trusts", C:2) + Assertion
//! ```
//!
//! Each gets its own Assertion because each had its own 1.x properties —
//! including its own `confidence`, which is the whole reason the fan-out
//! cannot be collapsed.
//!
//! ## Values travel as parameters
//!
//! Legacy attribute keys and values are arbitrary: a 1.x deployment could put
//! anything in that map. They are bound as request parameters rather than
//! rendered into the command text, because a parameter is a complete value
//! position (§74, §88.2) — no amount of punctuation inside a legacy string can
//! turn into syntax that way.

use anda_kip::{Executor, Json, KipError, KipErrorCode, Map, Operation, Request, TopLevelStatus};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

use super::MIGRATION_KEY_PREFIX;
use super::package::Vocabulary;
use super::stage::{self, LegacyKind, LegacyRow};
use crate::CognitiveNexus;
use crate::nexus::DEFAULT_SPACE;

/// The Concept type the generated package carries for the migration actor.
pub const MIGRATION_ACTOR_TYPE: &str = "MigrationActor";
/// Its stable client key.
const MIGRATION_ACTOR_KEY: &str = "kip:migrate:v1:actor";

/// How many elements one MUTATE carries.
///
/// A transaction per element would be correct and slow; one transaction for
/// everything would be fast and would make a single bad legacy row undo the
/// whole migration. Batching keeps a failure's blast radius readable in the log
/// while a resumed run still skips what landed.
// A relation expands to a Proposition, an Assertion and their persisted
// transaction images. Keep normal batches below the storage node budget.
const BATCH: usize = 16;

#[derive(serde::Serialize, serde::Deserialize)]
struct FrozenPlan {
    vocabulary: Vocabulary,
    package: Json,
    // Older interrupted migrations must replay the same immutable Assertions.
    #[serde(default)]
    source: Option<MigrationSource>,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct MigrationSource {
    source_nexus: String,
    snapshot_digest: String,
    migrated_at: String,
}

impl MigrationSource {
    fn freeze(
        nexus: &str,
        concepts: &[LegacyRow],
        propositions: &[LegacyRow],
    ) -> Result<Self, KipError> {
        use sha2::{Digest, Sha256};
        let mut hasher = Sha256::new();
        // Canonical JSON Lines, Concepts then Propositions in ascending legacy id.
        for row in concepts.iter().chain(propositions) {
            let entry = json!([row.kind, row.legacy_id, row.doc]);
            hasher.update(anda_kip::try_canonical_json(&entry)?.as_bytes());
            hasher.update(b"\n");
        }
        Ok(Self {
            source_nexus: nexus.to_string(),
            snapshot_digest: format!("sha256:{}", hex::encode(hasher.finalize())),
            migrated_at: crate::time::now(),
        })
    }

    async fn evidence(&self, nexus: &CognitiveNexus) -> Result<String, KipError> {
        let handles = mutate_handles(nexus,
            r#"MUTATE { CREATE EVIDENCE ?snapshot { CLIENT KEY "kip:migrate:v1:snapshot" SET FIELDS {evidence_class: "document", payload: :source, observed_at: :at} } }"#,
            Map::from_iter([("source".into(), json!(self)), ("at".into(), json!(self.migrated_at))]),
        ).await?;
        handles
            .get("snapshot")
            .cloned()
            .ok_or_else(|| internal("missing snapshot Evidence"))
    }
}

fn internal(message: impl std::fmt::Display) -> KipError {
    KipError::new(KipErrorCode::InternalError, format!("migration: {message}"))
}

/// Runs one KML/KQL command through the engine, with parameters bound.
async fn run(
    nexus: &CognitiveNexus,
    command: &str,
    parameters: Map<String, Json>,
) -> Result<Json, KipError> {
    let request = Request {
        operations: vec![Operation::new(command)],
        parameters: (!parameters.is_empty()).then_some(parameters),
        ..Default::default()
    };
    let parsed = request.operations[0].parse()?;
    let response = nexus
        .execute(parsed, &request, &request.operations[0])
        .await;
    if response.status != TopLevelStatus::Succeeded {
        let detail = response
            .error
            .map(|error| format!("{}: {}", error.code, error.message))
            .unwrap_or_else(|| "no error reported".to_string());
        return Err(internal(format!("{detail}\nwhile running: {command}")));
    }
    Ok(response.first_result().cloned().unwrap_or(Json::Null))
}

/// The handles a MUTATE receipt reports, as handle name → element id.
async fn mutate_handles(
    nexus: &CognitiveNexus,
    command: &str,
    parameters: Map<String, Json>,
) -> Result<BTreeMap<String, String>, KipError> {
    let result = run(nexus, command, parameters).await?;
    let handles = result
        .get("handles")
        .and_then(Json::as_object)
        .ok_or_else(|| internal("a MUTATE receipt carried no handles"))?;
    Ok(handles
        .iter()
        .filter_map(|(name, id)| id.as_str().map(|id| (name.clone(), id.to_string())))
        .collect())
}

/// Loads everything staged, if anything is outstanding.
pub(crate) fn load(nexus: &CognitiveNexus) -> impl Future<Output = Result<(), KipError>> + Send {
    Box::pin(async move {
        let Some(staging) = stage::open(&nexus.store.db).await? else {
            return Ok(());
        };
        if stage::is_complete(&staging).await? {
            repair_completed_commitments(nexus, &staging).await?;
            return repair_durable_expiry(nexus, &staging).await;
        }

        let concepts = stage::rows(&staging, LegacyKind::Concept).await?;
        let propositions = stage::rows(&staging, LegacyKind::Proposition).await?;
        if concepts.is_empty() && propositions.is_empty() {
            stage::mark_complete(&staging, json!({"concepts": 0, "propositions": 0})).await?;
            return Ok(());
        }

        log::warn!(
            action = "migrate::load",
            concepts = concepts.len(),
            propositions = propositions.len();
            "loading {} staged KIP 1.x concept(s) and {} proposition row(s) into KIP 2.0",
            concepts.len(),
            propositions.len(),
        );

        // Freeze before installing anything. Resolving against a partially migrated
        // environment on retry must not change an immutable Package's contents.
        let frozen =
            if let Some(frozen) = staging.get_extension_as::<FrozenPlan>("migration_plan_v1") {
                frozen
            } else {
                let previous = staging.get_extension_as::<Vocabulary>("migration_vocabulary_v2");
                let source = if previous.is_none() {
                    Some(MigrationSource::freeze(
                        nexus.store.db.name(),
                        &concepts,
                        &propositions,
                    )?)
                } else {
                    None
                };
                let mut vocabulary = if let Some(vocabulary) = previous {
                    vocabulary
                } else {
                    let mut vocabulary = Vocabulary::scan(&concepts, &propositions);
                    // Hand every name the Space can already resolve to whoever declares it, so
                    // a 1.x `Person` becomes the host's `Person` rather than a second symbol
                    // spelled the same way. What is left has no owner and is declared below.
                    vocabulary.resolve(&nexus.store.schema_environment(DEFAULT_SPACE).await?);
                    vocabulary.resolve_legacy_endpoints(
                        &nexus.store.schema_environment(DEFAULT_SPACE).await?,
                        &concepts,
                        &propositions,
                    );
                    // The actor every migrated Assertion is attributed to needs a type, and no
                    // type in the cognitive-memory profile means "the engine that imported
                    // this". Generating one keeps the attribution honest without bending
                    // `Person`, which the profile is explicit is never a Principal (§88.1).
                    vocabulary
                        .concept_types
                        .insert(MIGRATION_ACTOR_TYPE.to_string());
                    vocabulary
                };
                vocabulary.freeze_refs();
                let frozen = FrozenPlan {
                    package: vocabulary.artifact()?,
                    vocabulary,
                    source,
                };
                staging
                    .save_extension_from("migration_plan_v1".to_string(), &frozen)
                    .await
                    .map_err(internal)?;
                frozen
            };
        let vocabulary = frozen.vocabulary;
        activate_legacy_package(nexus, &vocabulary, &frozen.package).await?;

        let actor = ensure_actor(nexus, &vocabulary).await?;
        let concept_ids = load_concepts(nexus, &concepts, &vocabulary).await?;
        let speakers = unambiguous_speakers(&concepts, &concept_ids);
        let snapshot_evidence = match &frozen.source {
            Some(source) => Some(source.evidence(nexus).await?),
            None => None,
        };
        let durable = durable_relations(&concepts, &propositions);
        let context = ClaimContext {
            vocabulary: &vocabulary,
            actor: &actor,
            speakers: &speakers,
            durable: &durable,
            snapshot: frozen.source.as_ref().zip(snapshot_evidence.as_deref()),
        };
        let claims = load_propositions(nexus, &propositions, &concept_ids, &context).await?;
        for row in &concepts {
            let metadata = super::values::lifecycle(&row.doc["metadata"], durable_concept(row));
            if super::values::archive(&metadata, &crate::time::now()) {
                run(
                    nexus,
                    "TRANSITION :id TO \"archived\"",
                    Map::from_iter([("id".into(), json!(concept_ids[&row.legacy_id]))]),
                )
                .await?;
            }
        }

        if let Some((source, snapshot)) = context.snapshot {
            let mapping = json!({"package_ref": vocabulary.package_ref(), "preference_warnings": vocabulary.preference_insights});
            run(nexus, r#"CREATE ACTIVITY ?migration {
                CLIENT KEY "kip:migrate:v1:activity"
                SET FIELDS {activity_class: "schema_migration", status: "completed", started_at: :at, parameters_digest: :mapping}
                SET STRUCTURAL {("inputs", :snapshot) ("associated_actors", :actor)}
            }"#, Map::from_iter([
                ("at".into(), json!(source.migrated_at)),
                ("mapping".into(), json!(crate::schema::contracts::digest(&mapping)?)),
                ("snapshot".into(), json!({"id": snapshot})),
                ("actor".into(), json!({"id": actor})),
            ])).await?;
        }
        stage::mark_complete(
            &staging,
            json!({
                "concepts": concept_ids.len(),
                "proposition_rows": propositions.len(),
                "assertions": claims,
                "package": vocabulary.package_ref(),
                "actor": actor,
                "preference_insights": vocabulary.preference_insights.len(),
            }),
        )
        .await?;
        repair_completed_commitments(nexus, &staging).await?;
        repair_durable_expiry(nexus, &staging).await?;
        log::warn!(
            action = "migrate::load",
            concepts = concept_ids.len(),
            assertions = claims;
            "KIP 1.x migration complete: {} concept(s), {claims} assertion(s). \
             The 1.x rows are kept in {}.",
            concept_ids.len(),
            stage::LEGACY_STAGING,
        );
        Ok(())
    })
}

/// Fix the old completed -> blocked mapping without replacing later edits.
/// The durable marker makes this a one-time scan, including already migrated stores.
async fn repair_completed_commitments(
    nexus: &CognitiveNexus,
    staging: &std::sync::Arc<anda_db::collection::Collection>,
) -> Result<(), KipError> {
    const MARKER: &str = "completed_commitments_repaired_v1";
    if staging.get_extension_as::<bool>(MARKER) == Some(true) {
        return Ok(());
    }
    for source in stage::rows(staging, LegacyKind::Concept).await? {
        if source.doc["type"] != "Commitment" || source.doc["attributes"]["status"] != "completed" {
            continue;
        }
        let Some(id) = nexus
            .store
            .find_by_client_key(
                DEFAULT_SPACE,
                anda_kip::ElementKind::Concept,
                &concept_key(source.legacy_id),
            )
            .await?
        else {
            continue;
        };
        let crate::store::Element::Concept(row) = nexus.store.get_element(id).await? else {
            continue;
        };
        if row.schema_ref != cognitive_memory!("Commitment")
            || row.attributes.get("status").and_then(Json::as_str) != Some("blocked")
            || row.plane_versions["attributes"].as_u64() != Some(1)
            || !row.facets.iter().any(|(name, value)| {
                name.starts_with("kip://legacy/nexus@")
                    && name.ends_with("/LegacyRecord")
                    && value["record"] == source.doc
            })
        {
            continue;
        }
        run(
            nexus,
            "UPDATE :id SET ATTRIBUTES {status: \"fulfilled\"} EXPECT VERSION 1 OF ATTRIBUTES",
            Map::from_iter([("id".into(), json!(id.to_string()))]),
        )
        .await?;
    }
    staging
        .save_extension_from(MARKER.to_string(), &true)
        .await
        .map_err(internal)?;
    Ok(())
}

fn durable_concept(row: &LegacyRow) -> bool {
    row.doc["type"].as_str().is_some_and(super::values::durable)
}

/// The 1.x relation rows between two durable Concepts.
///
/// A statement default reached its links too, so these carry the same stamped
/// TTL. A claim that `$self` learned an Insight or that its owner prefers
/// something lasts as long as the two things it connects; a link to an Event
/// keeps the Event's lifecycle.
fn durable_relations(concepts: &[LegacyRow], propositions: &[LegacyRow]) -> BTreeSet<u64> {
    let durable: BTreeSet<u64> = concepts
        .iter()
        .filter(|row| durable_concept(row))
        .map(|row| row.legacy_id)
        .collect();
    let is_durable = |endpoint: &Json| {
        endpoint
            .as_str()
            .and_then(|endpoint| endpoint.strip_prefix("C:"))
            .and_then(|id| id.parse::<u64>().ok())
            .is_some_and(|id| durable.contains(&id))
    };
    propositions
        .iter()
        .filter(|row| is_durable(&row.doc["subject"]) && is_durable(&row.doc["object"]))
        .map(|row| row.legacy_id)
        .collect()
}

/// Takes back what 0.14.2 and earlier did to durable records with a stamped
/// 1.x TTL ([`super::values::durable`]): the TTL became `retention.expires_at`,
/// so the retention sweep archives them on that date, and one already past
/// was archived at import.
///
/// Only what the migration itself wrote is undone. A record whose retention
/// changed since import was decided by someone and is left alone. An archive
/// is reversed only when the TTL was its one reason — lapsed when the record
/// was imported, or lapsed later and swept, which the sweep records on the
/// element — because reviving an element archived for any other reason is
/// what `release` refuses to do. The durable marker makes this one scan.
fn repair_durable_expiry(
    nexus: &CognitiveNexus,
    staging: &std::sync::Arc<anda_db::collection::Collection>,
) -> impl Future<Output = Result<(), KipError>> + Send {
    Box::pin(async move {
        const MARKER: &str = "durable_expiry_repaired_v1";
        if staging.get_extension_as::<bool>(MARKER) == Some(true) {
            return Ok(());
        }
        let concepts = stage::rows(staging, LegacyKind::Concept).await?;
        let propositions = stage::rows(staging, LegacyKind::Proposition).await?;
        let mut repaired = (0usize, 0usize);
        for row in concepts.iter().filter(|row| durable_concept(row)) {
            let key = concept_key(row.legacy_id);
            let outcome = repair_expiry(
                nexus,
                anda_kip::ElementKind::Concept,
                &key,
                &row.doc["metadata"],
            )
            .await?;
            repaired.0 += usize::from(outcome.0);
            repaired.1 += usize::from(outcome.1);
        }
        let durable = durable_relations(&concepts, &propositions);
        for row in propositions
            .iter()
            .filter(|row| durable.contains(&row.legacy_id))
        {
            for predicate in row.doc["predicates"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Json::as_str)
            {
                let outcome = repair_expiry(
                    nexus,
                    anda_kip::ElementKind::Assertion,
                    &proposition_key(row.legacy_id, predicate),
                    super::values::metadata(&row.doc["properties"][predicate]),
                )
                .await?;
                repaired.0 += usize::from(outcome.0);
                repaired.1 += usize::from(outcome.1);
            }
        }
        staging
            .save_extension_from(MARKER.to_string(), &true)
            .await
            .map_err(internal)?;
        if repaired != (0, 0) {
            log::warn!(
                action = "migrate::repair_durable_expiry",
                cleared = repaired.0,
                restored = repaired.1;
                "cleared a stamped KIP 1.x TTL from {} durable record(s); restored {}",
                repaired.0,
                repaired.1,
            );
        }
        Ok(())
    })
}

/// Repairs one migrated element; reports (retention cleared, archive reversed).
fn repair_expiry(
    nexus: &CognitiveNexus,
    kind: anda_kip::ElementKind,
    client_key: &str,
    metadata: &Json,
) -> impl Future<Output = Result<(bool, bool), KipError>> + Send {
    Box::pin(async move {
        let stamped = super::values::retention(metadata);
        let lifecycle = super::values::lifecycle(metadata, true);
        let kept = super::values::retention(&lifecycle);
        if stamped == kept {
            return Ok((false, false));
        }
        let Some(id) = nexus
            .store
            .find_by_client_key(DEFAULT_SPACE, kind, client_key)
            .await?
        else {
            return Ok((false, false));
        };
        let element = nexus.store.get_element(id).await?;
        let members = |retention: &Json| retention.as_object().cloned().unwrap_or_default();
        let cleared = members(element.retention()) == members(&kept);
        if !cleared && element.retention() != &stamped {
            return Ok((false, false));
        }
        let lapsed_at_import = super::values::timestamp(&metadata["expires_at"])
            .is_some_and(|at| at.as_str() <= element.envelope().created_at.as_str());
        let swept = element.governance()["retention_lapsed"] == "expired";
        let restore = element.state() == crate::store::rows::state::ARCHIVED
            && (lapsed_at_import || swept)
            && !super::values::archive(&lifecycle, &crate::time::now());
        if !cleared {
            let mut parameters = Map::from_iter([("id".into(), json!(id.to_string()))]);
            let retention = render_assignments(&kept, "r", &mut parameters);
            run(nexus, &format!("SET RETENTION :id {retention}"), parameters).await?;
        }
        if restore {
            nexus
                .system_session()
                .restore_migrated(DEFAULT_SPACE, id)
                .await?;
        }
        Ok((!cleared, restore))
    })
}

/// Installs the generated package and adds it to the Space's active lock.
///
/// Added to the lock rather than replacing it: the bundled cognitive-memory
/// profile is usually already active, and activating only the legacy package
/// would deactivate the vocabulary everything written since is resolved
/// against.
fn activate_legacy_package(
    nexus: &CognitiveNexus,
    vocabulary: &Vocabulary,
    artifact: &Json,
) -> impl Future<Output = Result<(), KipError>> + Send {
    Box::pin(async move {
        if vocabulary.is_empty() {
            return Ok(());
        }
        let package = crate::schema::SchemaPackage::parse(&artifact.to_string())?;
        let package_ref = nexus.install_package(&package, "kip-1.x-migration").await?;

        let mut lock = nexus
            .store
            .schema_environment(DEFAULT_SPACE)
            .await?
            .lock
            .clone();
        lock.packages.insert(
            package_ref.package_id.clone(),
            package_ref.version.to_string(),
        );
        lock.states
            .insert(package_ref.package_id, crate::schema::PackageState::Active);
        nexus.activate_if_changed(DEFAULT_SPACE, lock).await?;
        Ok(())
    })
}

/// Finds or creates the Concept migrated Assertions are attributed to.
async fn ensure_actor(nexus: &CognitiveNexus, vocabulary: &Vocabulary) -> Result<String, KipError> {
    if let Some(id) = find_by_client_key(nexus, MIGRATION_ACTOR_KEY).await? {
        return Ok(id);
    }
    let mut parameters = Map::new();
    parameters.insert("k".to_string(), json!(MIGRATION_ACTOR_KEY));
    let handles = mutate_handles(
        nexus,
        &format!(
            r#"CREATE CONCEPT ?actor {{
                 TYPE "{}/{MIGRATION_ACTOR_TYPE}"
                 NAME "KIP 1.x migration"
                 CLIENT KEY :k
                 SET ATTRIBUTES {{
                   "description": "The engine, standing as the recorded source of every claim carried in from the KIP 1.x database. Not a person, and not a Principal: it names where these Assertions came from, which is the one thing the old rows actually established."
                 }}
               }}"#, vocabulary.package_ref()
        ),
        parameters,
    )
    .await?;
    handles
        .get("actor")
        .cloned()
        .ok_or_else(|| internal("the migration actor was not created"))
}

/// The element a client key already resolves to, if any.
async fn find_by_client_key(
    nexus: &CognitiveNexus,
    client_key: &str,
) -> Result<Option<String>, KipError> {
    let mut parameters = Map::new();
    parameters.insert("k".to_string(), json!(client_key));
    let found = run(
        nexus,
        "FIND(?c.id) WHERE { ?c CONCEPT {client_key: :k} }",
        parameters,
    )
    .await?;
    Ok(found
        .as_array()
        .and_then(|rows| rows.first())
        .and_then(Json::as_str)
        .map(str::to_string))
}

fn concept_key(legacy_id: u64) -> String {
    format!("{MIGRATION_KEY_PREFIX}C:{legacy_id}")
}

fn proposition_key(legacy_id: u64, predicate: &str) -> String {
    format!("{MIGRATION_KEY_PREFIX}P:{legacy_id}:{predicate}")
}

/// The 1.x `author` strings that name exactly one migrated Concept.
///
/// §12 is blunt that a legacy `author` is ambiguous: it may be a semantic
/// speaker, the application that wrote the row, or a bookkeeping actor. Mapping
/// it is allowed only when justified, and never by inventing an ActorBinding.
///
/// The one case that clears that bar is an `author` matching exactly one
/// Concept by name — then the old system did record who said it, and dropping
/// that would lose attribution the data actually had. A name shared by two
/// Concepts identifies neither, so it is left alone rather than resolved by
/// picking one.
fn unambiguous_speakers(
    concepts: &[LegacyRow],
    ids: &BTreeMap<u64, String>,
) -> BTreeMap<String, String> {
    let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
    for row in concepts {
        if let Some(name) = row.doc.get("name").and_then(Json::as_str) {
            *counts.entry(name).or_default() += 1;
        }
    }
    let mut speakers = BTreeMap::new();
    for row in concepts {
        let Some(name) = row.doc.get("name").and_then(Json::as_str) else {
            continue;
        };
        if counts.get(name) != Some(&1) {
            continue;
        }
        if let Some(id) = ids.get(&row.legacy_id) {
            speakers.insert(name.to_string(), id.clone());
        }
    }
    speakers
}

/// Creates every staged Concept that is not already there.
fn load_concepts(
    nexus: &CognitiveNexus,
    rows: &[LegacyRow],
    vocabulary: &Vocabulary,
) -> impl Future<Output = Result<BTreeMap<u64, String>, KipError>> + Send {
    Box::pin(async move {
        let environment = nexus.store.schema_environment(DEFAULT_SPACE).await?;
        let mnemonic = environment
            .resolve_symbol(
                crate::schema::SymbolKind::Facet,
                "MnemonicState",
                crate::schema::Intent::Write,
            )
            .ok()
            .map(|s| s.to_string());
        let mut ids = BTreeMap::new();
        let mut pending: Vec<&LegacyRow> = Vec::new();
        for row in rows {
            match find_by_client_key(nexus, &concept_key(row.legacy_id)).await? {
                Some(id) => {
                    ids.insert(row.legacy_id, id);
                }
                None => pending.push(row),
            }
        }

        for chunk in pending.chunks(BATCH) {
            let mut clauses = Vec::new();
            let mut parameters = Map::new();
            for (index, row) in chunk.iter().enumerate() {
                let handle = format!("c{index}");
                let type_name = row
                    .doc
                    .get("type")
                    .and_then(Json::as_str)
                    .filter(|name| !name.is_empty())
                    .ok_or_else(|| {
                        internal(format!(
                            "1.x Concept {} has no type; it cannot be given a schema_ref",
                            row.legacy_id
                        ))
                    })?;
                let symbol = vocabulary.concept_ref(type_name).ok_or_else(|| {
                    internal(format!(
                        "1.x type {type_name:?} is missing from the generated package"
                    ))
                })?;
                let name = row.doc.get("name").and_then(Json::as_str).unwrap_or("");

                parameters.insert(format!("t{index}"), json!(symbol));
                parameters.insert(format!("n{index}"), json!(name));
                parameters.insert(format!("k{index}"), json!(concept_key(row.legacy_id)));
                let attributes = render_assignments(
                    &super::values::attributes(row, &symbol, &environment)?,
                    &format!("a{index}"),
                    &mut parameters,
                );
                // 1.x identity was `(type, name)`, and 2.0's equivalent is a `key`
                // scoped to the type (§7.3, guide §9). Carrying it over is what
                // keeps a host's own `UPSERT ... MATCH {type, key}` resolving the
                // migrated Concept instead of minting a second one beside it.
                //
                // `name` stays too, because in 2.0 it is a display label and a 1.x
                // name was both — dropping it would lose what the old system
                // actually showed people.
                parameters.insert(
                    format!("r{index}"),
                    super::values::retention(&super::values::lifecycle(
                        &row.doc["metadata"],
                        super::values::durable(type_name),
                    )),
                );
                parameters.insert(format!("raw{index}"), row.doc.clone());
                let identity = if name.is_empty() {
                    format!(" SET FIELDS {{ retention: :r{index} }}")
                } else {
                    parameters.insert(format!("i{index}"), json!(name));
                    format!(" SET FIELDS {{ key: :i{index}, retention: :r{index} }}")
                };
                let mut facets = format!(
                    " SET FACET \"{}/LegacyRecord\" {{ record: :raw{index} }}",
                    vocabulary.package_ref()
                );
                if let Some(symbol) = &mnemonic
                    && let Some(state) = super::values::mnemonic(&row.doc["metadata"])
                {
                    let assignments =
                        render_assignments(&state, &format!("m{index}"), &mut parameters);
                    facets.push_str(&format!(
                        " SET FACET {} {assignments}",
                        anda_kip::quote_str(symbol)
                    ));
                }
                clauses.push(format!(
                    "CREATE CONCEPT ?{handle} {{ TYPE :t{index} NAME :n{index} \
                     CLIENT KEY :k{index}{identity} SET ATTRIBUTES {attributes}{facets} }}"
                ));
            }
            let handles = mutate_handles(
                nexus,
                &format!("MUTATE {{\n{}\n}}", clauses.join("\n")),
                parameters,
            )
            .await?;
            for (index, row) in chunk.iter().enumerate() {
                let handle = format!("c{index}");
                let id = handles
                    .get(&handle)
                    .ok_or_else(|| internal(format!("handle {handle} missing from the receipt")))?;
                ids.insert(row.legacy_id, id.clone());
            }
        }
        Ok(ids)
    })
}

/// The attributes a migrated Concept carries.
///
/// 1.x `attributes` stay attributes: they were representation-local state with
/// no epistemic lifecycle, which is exactly what §10 says to keep. 1.x
/// `metadata` moves under a `legacy` key rather than being spread into native
/// fields, because its members meant different things in different deployments
/// — `access_level` annotated where 2.0's classification enforces, and
/// `confidence` may have been truth, staleness or importance (§13, §21).
/// Preserved and labelled is recoverable; guessed is not.
/// Renders an assignment object, with every value bound as a parameter.
///
/// `SET ATTRIBUTES` takes a literal object (`assignment_object` in the
/// grammar), so the braces and keys have to be text. Only the keys are — each
/// value goes in as `:param`, which is a complete value position, so nothing
/// inside a legacy value can be read as syntax. Keys are quoted rather than
/// bare because `field_name` admits a string literal and a 1.x attribute key
/// was whatever the writer put in the map.
fn render_assignments(object: &Json, prefix: &str, parameters: &mut Map<String, Json>) -> String {
    let Some(members) = object.as_object() else {
        return "{}".to_string();
    };
    let mut rendered = Vec::with_capacity(members.len());
    for (index, (key, value)) in members.iter().enumerate() {
        let name = format!("{prefix}_{index}");
        parameters.insert(name.clone(), value.clone());
        rendered.push(format!("{}: :{name}", anda_kip::quote_str(key)));
    }
    format!("{{ {} }}", rendered.join(", "))
}

/// Resolves a 1.x endpoint string to a migrated element id.
fn endpoint(
    reference: &str,
    concepts: &BTreeMap<u64, String>,
    propositions: &BTreeMap<String, String>,
) -> Option<String> {
    // 1.x wrote endpoints as `C:{id}` or `P:{id}:{predicate}` (Display for
    // EntityID). The second form is a higher-order reference: it names one
    // predicate of a multi-predicate row, which is precisely the tuple that
    // row's fan-out produced.
    if let Some(rest) = reference.strip_prefix("C:") {
        return rest.parse().ok().and_then(|id| concepts.get(&id).cloned());
    }
    if let Some(rest) = reference.strip_prefix("P:") {
        let (id, predicate) = rest.split_once(':')?;
        let id: u64 = id.parse().ok()?;
        return propositions.get(&proposition_key(id, predicate)).cloned();
    }
    None
}

struct ClaimContext<'a> {
    vocabulary: &'a Vocabulary,
    actor: &'a str,
    speakers: &'a BTreeMap<String, String>,
    durable: &'a BTreeSet<u64>,
    snapshot: Option<(&'a MigrationSource, &'a str)>,
}

/// Creates the Propositions and their imported Assertions.
///
/// Repeated in passes because a 1.x Proposition could point at another one, and
/// the target has to exist first. Each pass resolves whatever became
/// resolvable; the loop stops when a pass adds nothing, and anything still
/// unresolved is reported rather than dropped.
async fn load_propositions(
    nexus: &CognitiveNexus,
    rows: &[LegacyRow],
    concepts: &BTreeMap<u64, String>,
    context: &ClaimContext<'_>,
) -> Result<usize, KipError> {
    let mut created: BTreeMap<String, String> = BTreeMap::new();
    let mut claims = BTreeMap::new();
    let mut assertions = 0usize;
    let mut outstanding: Vec<(u64, String, Json)> = Vec::new();

    for row in rows {
        let Some(predicates) = row.doc.get("predicates").and_then(Json::as_array) else {
            continue;
        };
        for predicate in predicates.iter().filter_map(Json::as_str) {
            let properties = row
                .doc
                .get("properties")
                .and_then(|p| p.get(predicate))
                .cloned()
                .unwrap_or(Json::Null);
            outstanding.push((row.legacy_id, predicate.to_string(), properties));
        }
    }

    // Endpoints are per row, so keep them addressable while passes run.
    let endpoints: BTreeMap<u64, (String, String)> = rows
        .iter()
        .filter_map(|row| {
            let subject = row.doc.get("subject").and_then(Json::as_str)?;
            let object = row.doc.get("object").and_then(Json::as_str)?;
            Some((row.legacy_id, (subject.to_string(), object.to_string())))
        })
        .collect();

    while !outstanding.is_empty() {
        let mut deferred = Vec::new();
        let mut ready = Vec::new();
        for (legacy_id, predicate, properties) in outstanding {
            let Some((subject, object)) = endpoints.get(&legacy_id) else {
                continue;
            };
            match (
                endpoint(subject, concepts, &created),
                endpoint(object, concepts, &created),
            ) {
                (Some(subject), Some(object)) => {
                    ready.push((legacy_id, predicate, properties, subject, object))
                }
                _ => deferred.push((legacy_id, predicate, properties)),
            }
        }

        if ready.is_empty() {
            let names: Vec<String> = deferred
                .iter()
                .map(|(id, predicate, _)| format!("P:{id}:{predicate}"))
                .collect();
            return Err(internal(format!(
                "these 1.x Propositions reference endpoints that do not resolve, so migrating \
                 them would invent a graph the old one did not have: {}",
                names.join(", ")
            )));
        }

        for chunk in ready.chunks(BATCH) {
            assertions += write_batch(nexus, chunk, context, &mut created, &mut claims).await?;
        }
        outstanding = deferred;
    }
    finalize_claims(
        nexus,
        rows,
        &claims,
        &created,
        context.speakers,
        context.durable,
    )
    .await?;
    Ok(assertions)
}

type Ready = (u64, String, Json, String, String);

async fn write_batch(
    nexus: &CognitiveNexus,
    chunk: &[Ready],
    context: &ClaimContext<'_>,
    created: &mut BTreeMap<String, String>,
    claims: &mut BTreeMap<String, String>,
) -> Result<usize, KipError> {
    let mut clauses = Vec::new();
    let mut parameters = Map::new();
    let mut assertions = 0usize;

    let vocabulary = context.vocabulary;
    parameters.insert("actor".to_string(), json!({"id": context.actor}));
    if let Some((source, snapshot)) = context.snapshot {
        parameters.insert("snapshot".into(), json!({"id": snapshot}));
        parameters.insert("migrated".into(), json!(source.migrated_at));
    }

    for (index, (legacy_id, predicate, properties, subject, object)) in chunk.iter().enumerate() {
        let symbol = vocabulary
            .predicate_for(*legacy_id, predicate)
            .ok_or_else(|| {
                internal(format!(
                    "1.x predicate {predicate:?} is missing from the generated package"
                ))
            })?;
        parameters.insert(format!("s{index}"), json!({"id": subject}));
        parameters.insert(format!("o{index}"), json!({"id": object}));
        parameters.insert(format!("p{index}"), json!(symbol));
        clauses.push(format!(
            "ENSURE PROPOSITION ?p{index} (:s{index}, :p{index}, :o{index})"
        ));

        // A 1.x fact-like Proposition becomes a truth-neutral 2.0 Proposition
        // *plus* a positive Assertion (§11): without one, nothing would be
        // believed after migration, because silence in 2.0 is `insufficient`
        // rather than assent.
        let metadata = super::values::metadata(properties);
        let confidence = metadata
            .get("confidence")
            .and_then(Json::as_f64)
            .filter(|value| (0.0..=1.0).contains(value));
        parameters.insert(
            format!("ak{index}"),
            json!(proposition_key(*legacy_id, predicate)),
        );
        parameters.insert(
            format!("raw{index}"),
            json!({"legacy_id":legacy_id,"predicate":predicate,"properties":properties}),
        );
        parameters.insert(format!("time{index}"), super::values::valid_time(metadata));
        let lifecycle = super::values::lifecycle(metadata, context.durable.contains(legacy_id));
        parameters.insert(format!("ret{index}"), super::values::retention(&lifecycle));
        // A legacy `author` that names exactly one migrated Concept is a
        // speaker the old system really did record; anything else stays the
        // migration actor, and the string stays an attribute (§12).
        let speaker = metadata
            .get("author")
            .and_then(Json::as_str)
            .and_then(|author| context.speakers.get(author))
            .cloned();
        let by = match speaker {
            Some(id) => {
                parameters.insert(format!("by{index}"), json!({"id": id}));
                format!(":by{index}")
            }
            None => ":actor".to_string(),
        };
        let confidence_clause = match confidence {
            Some(value) => {
                parameters.insert(format!("cf{index}"), json!(value));
                format!(", confidence: :cf{index}")
            }
            None => String::new(),
        };
        let mut evidence = String::new();
        if let Some((source, _)) = context.snapshot {
            let mut anchor = json!(source);
            anchor["legacy_proposition_id"] = json!(format!("P:{legacy_id}"));
            parameters.insert(format!("anchor{index}"), anchor);
            parameters.insert(
                format!("ek{index}"),
                json!(format!("{MIGRATION_KEY_PREFIX}source:P:{legacy_id}")),
            );
            clauses.push(format!(
                r#"CREATE EVIDENCE ?e{index} {{ CLIENT KEY :ek{index} SET FIELDS {{evidence_class: "document", payload: :anchor{index}, observed_at: :migrated}} SET STRUCTURAL {{("source", :snapshot)}} }}"#
            ));
            // The shared snapshot also keeps rows from one import in one corroboration group.
            evidence = format!(
                r#" SET STRUCTURAL {{("evidence", ?e{index}) {{role: "support"}} ("evidence", :snapshot) {{role: "support"}}}}"#
            );
        }
        if predicate == "prefers"
            && let Some(summary) = vocabulary.preference_insights.get(legacy_id)
        {
            parameters.insert(
                format!("ik{index}"),
                json!(format!("{MIGRATION_KEY_PREFIX}insight:P:{legacy_id}")),
            );
            parameters.insert(format!("summary{index}"), json!(summary));
            let record = json!({"legacy_proposition_id": format!("P:{legacy_id}"), "predicate": predicate,
                "subject": subject, "object": object, "properties": properties});
            parameters.insert(format!("pref{index}"), record);
            clauses.push(format!(
                r#"CREATE CONCEPT ?i{index} {{ TYPE "{}" CLIENT KEY :ik{index} SET FIELDS {{retention: :ret{index}}} SET ATTRIBUTES {{summary: :summary{index}, migration_warning: "Unclassified legacy preference option"}} SET FACET "{}/LegacyRecord" {{record: :pref{index}}} }}"#,
                cognitive_memory!("Insight"), vocabulary.package_ref()
            ));
            if super::values::archive(&lifecycle, &crate::time::now()) {
                clauses.push(format!(r#"TRANSITION ?i{index} TO "archived""#));
            }
        }
        clauses.push(format!(
            "CREATE ASSERTION ?a{index} {{ CLIENT KEY :ak{index} SET FIELDS {{ \
             proposition: ?p{index}, asserted_by: {by}, stance: \"support\", \
             mode: \"imported\"{confidence_clause}, valid_time: :time{index}, retention: :ret{index} }} \
             SET FACET \"{}/LegacyRecord\" {{ record: :raw{index} }}{evidence} }}", vocabulary.package_ref()
        ));
        assertions += 1;
    }

    let handles = mutate_handles(
        nexus,
        &format!("MUTATE {{\n{}\n}}", clauses.join("\n")),
        parameters,
    )
    .await?;
    for (index, (legacy_id, predicate, _, _, _)) in chunk.iter().enumerate() {
        if let Some(id) = handles.get(&format!("p{index}")) {
            created.insert(proposition_key(*legacy_id, predicate), id.clone());
        }
        if let Some(id) = handles.get(&format!("a{index}")) {
            claims.insert(proposition_key(*legacy_id, predicate), id.clone());
        }
    }
    Ok(assertions)
}

/// Apply source lifecycle only after every referenced claim exists. This phase
/// is idempotent and must finish before the durable completion marker is set.
async fn finalize_claims(
    nexus: &CognitiveNexus,
    rows: &[LegacyRow],
    claims: &BTreeMap<String, String>,
    propositions: &BTreeMap<String, String>,
    speakers: &BTreeMap<String, String>,
    durable: &BTreeSet<u64>,
) -> Result<(), KipError> {
    let mut metadata = BTreeMap::new();
    let mut durable_keys = BTreeSet::new();
    for row in rows {
        for predicate in row.doc["predicates"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Json::as_str)
        {
            let key = proposition_key(row.legacy_id, predicate);
            if durable.contains(&row.legacy_id) {
                durable_keys.insert(key.clone());
            }
            metadata.insert(
                key,
                super::values::metadata(&row.doc["properties"][predicate]),
            );
        }
    }
    let now = crate::time::now();
    for key in revision_order(&metadata) {
        let meta = metadata[&key];
        let Some(id) = claims.get(&key) else {
            continue;
        };
        let mut parameters = Map::from_iter([("id".into(), json!(id))]);
        let by = meta["author"].as_str().and_then(|a| speakers.get(a));
        if meta["status"] == "retracted" && by.is_some() {
            run(nexus, "TRANSITION :id TO \"retracted\"", parameters).await?;
            continue;
        }
        let successor = meta["superseded_by"]
            .as_str()
            .map(|s| format!("{MIGRATION_KEY_PREFIX}{s}"));
        if let Some(next) = successor.as_ref()
            && let Some(next_id) = claims.get(next)
            && let Some(other) = metadata.get(next)
            && by.is_some()
            && by == other["author"].as_str().and_then(|a| speakers.get(a))
            && id != next_id
            // Native supersession is an actor revising the same Proposition.
            // v1 state changes across different tuples remain legacy history.
            && propositions.get(&key) == propositions.get(next)
            && (meta["superseded"] == true || meta["status"] == "superseded")
            && acyclic_revision(&key, &metadata)
        {
            parameters.insert("by".into(), json!(next_id));
            run(nexus, "TRANSITION :id TO \"superseded\" BY :by", parameters).await?;
        } else if super::values::archive(
            &super::values::lifecycle(meta, durable_keys.contains(&key)),
            &now,
        ) {
            // An ambiguous legacy actor or revision pointer does not authorize
            // us to fabricate a source-specific withdrawal/supersession.
            run(nexus, "TRANSITION :id TO \"archived\"", parameters).await?;
        }
    }
    Ok(())
}

/// Cyclic legacy annotations cannot justify native supersession. Keep them
/// as provenance and archive the excluded source claims instead.
fn acyclic_revision(start: &str, metadata: &BTreeMap<String, &Json>) -> bool {
    let mut seen = std::collections::BTreeSet::new();
    let mut current = start.to_string();
    for _ in 0..1024 {
        if !seen.insert(current.clone()) {
            return false;
        }
        let Some(next) = metadata
            .get(&current)
            .and_then(|m| m["superseded_by"].as_str())
        else {
            return true;
        };
        current = format!("{MIGRATION_KEY_PREFIX}{next}");
    }
    false
}

/// Retire predecessors before their replacements. v1 row ids are not a
/// reliable revision order, and a replacement may itself have been withdrawn.
fn revision_order(metadata: &BTreeMap<String, &Json>) -> Vec<String> {
    use std::collections::BTreeSet;
    let mut incoming: BTreeMap<String, usize> = metadata.keys().map(|k| (k.clone(), 0)).collect();
    let mut links = BTreeMap::new();
    for (key, meta) in metadata {
        if let Some(next) = meta["superseded_by"].as_str() {
            let next = format!("{MIGRATION_KEY_PREFIX}{next}");
            if let Some(count) = incoming.get_mut(&next) {
                *count += 1;
                links.insert(key.clone(), next);
            }
        }
    }
    let mut ready: BTreeSet<_> = incoming
        .iter()
        .filter(|(_, count)| **count == 0)
        .map(|(k, _)| k.clone())
        .collect();
    let mut ordered = Vec::with_capacity(metadata.len());
    while let Some(key) = ready.pop_first() {
        if let Some(next) = links.get(&key) {
            let count = incoming.get_mut(next).unwrap();
            *count -= 1;
            if *count == 0 {
                ready.insert(next.clone());
            }
        }
        ordered.push(key);
    }
    let emitted: BTreeSet<_> = ordered.iter().cloned().collect();
    ordered.extend(metadata.keys().filter(|k| !emitted.contains(*k)).cloned());
    ordered
}
