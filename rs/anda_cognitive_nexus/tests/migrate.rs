//! Migrating a KIP 1.x database into KIP 2.0, on the shape 1.x actually wrote.
//!
//! The fixture is built from the 1.x row layout rather than from a mirrored
//! struct: `concepts` with `type`/`name`/`attributes`/`metadata`, and
//! `propositions` with `subject`/`object`/`predicates`/`properties`, endpoints
//! spelled `C:{id}` and `P:{id}:{predicate}` the way 1.x `EntityID` displayed
//! them. If those strings are wrong the test proves nothing, so they are
//! written out here rather than derived from anything current.

use anda_cognitive_nexus::{
    CognitiveNexus,
    migrate::LEGACY_STAGING,
    nexus::DEFAULT_SPACE,
    schema::{PackageState, SchemaLock, SchemaPackage},
};
use anda_db::{
    collection::CollectionConfig,
    database::{AndaDB, DBConfig},
    schema::{AndaDBSchema, Json},
};
use anda_kip::{Executor, Request, TopLevelStatus};
use object_store::memory::InMemory;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::Arc;

const COGNITIVE_MEMORY: &str = anda_cognitive_nexus::profiles::COGNITIVE_MEMORY;
const PROFILE_ID: &str = "kip://profiles/cognitive-memory";

/// The 1.x Concept row, as `20a2647` defined it.
#[derive(Clone, Debug, Deserialize, Serialize, AndaDBSchema)]
struct V1Concept {
    _id: u64,
    #[field_type = "Text"]
    r#type: String,
    #[field_type = "Text"]
    name: String,
    #[field_type = "Json"]
    attributes: Json,
    #[field_type = "Json"]
    metadata: Json,
}

/// The 1.x Proposition row: one subject, one object, a *set* of predicates.
#[derive(Clone, Debug, Deserialize, Serialize, AndaDBSchema)]
struct V1Proposition {
    _id: u64,
    #[field_type = "Text"]
    subject: String,
    #[field_type = "Text"]
    object: String,
    #[field_type = "Json"]
    predicates: Json,
    #[field_type = "Json"]
    properties: Json,
}

/// Writes a database in the 1.x layout and returns the shared object store.
async fn write_v1(name: &str) -> Arc<InMemory> {
    let store = Arc::new(InMemory::new());
    let db = AndaDB::connect(
        store.clone(),
        DBConfig {
            name: name.to_string(),
            description: "a KIP 1.x database".to_string(),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let concepts = db
        .open_or_create_collection(
            V1Concept::schema().unwrap(),
            CollectionConfig {
                name: "concepts".to_string(),
                description: "Concept nodes".to_string(),
            },
            async |c| {
                c.create_btree_index_nx(&["type"]).await?;
                c.create_btree_index_nx(&["name"]).await?;
                Ok(())
            },
        )
        .await
        .unwrap();

    for concept in [
        V1Concept {
            _id: 0,
            r#type: "Person".to_string(),
            name: "Alice".to_string(),
            attributes: json!({"display_name": "Alice A"}),
            metadata: json!({"access_level": "private", "author": "importer"}),
        },
        V1Concept {
            _id: 0,
            r#type: "Preference".to_string(),
            name: "Dark mode".to_string(),
            attributes: json!({}),
            metadata: json!({}),
        },
        // A type the cognitive-memory profile has never heard of. This is the
        // row that decides whether the legacy package is real.
        V1Concept {
            _id: 0,
            r#type: "Spaceship".to_string(),
            name: "Serenity".to_string(),
            attributes: json!({"crew": 9}),
            metadata: json!({}),
        },
    ] {
        concepts.add_from(&concept).await.unwrap();
    }
    concepts.flush(now_ms()).await.unwrap();

    let propositions = db
        .open_or_create_collection(
            V1Proposition::schema().unwrap(),
            CollectionConfig {
                name: "propositions".to_string(),
                description: "Proposition links".to_string(),
            },
            async |c| {
                c.create_btree_index_nx(&["subject"]).await?;
                Ok(())
            },
        )
        .await
        .unwrap();

    // Two predicates on one row: 1.x's multi-predicate edge, which has to fan
    // out into two independent 2.0 tuples with their own confidences.
    let edge = propositions
        .add_from(&V1Proposition {
            _id: 0,
            subject: "C:1".to_string(),
            object: "C:2".to_string(),
            predicates: json!(["prefers", "mentions"]),
            properties: json!({
                "prefers": {"attributes": {}, "metadata": {"confidence": 0.9}},
                "mentions": {"attributes": {}, "metadata": {"confidence": 0.25}},
            }),
        })
        .await
        .unwrap();
    // A higher-order reference: the subject is one *predicate* of that row,
    // which is the tuple its fan-out produces rather than the row itself.
    propositions
        .add_from(&V1Proposition {
            _id: 0,
            subject: format!("P:{edge}:prefers"),
            object: "C:3".to_string(),
            predicates: json!(["noted_by"]),
            properties: json!({"noted_by": {"attributes": {}, "metadata": {}}}),
        })
        .await
        .unwrap();
    propositions.flush(now_ms()).await.unwrap();
    db.close().await.unwrap();
    store
}

/// Opens the 2.0 engine over an existing object store, as a restart would.
async fn open_v2(store: Arc<InMemory>, name: &str) -> CognitiveNexus {
    let db = AndaDB::connect(
        store,
        DBConfig {
            name: name.to_string(),
            description: "a KIP 2.0 database".to_string(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let nexus = CognitiveNexus::connect(Arc::new(db)).await.unwrap();
    // What a host does on every start; the migration must survive it.
    nexus
        .install_package(&SchemaPackage::parse(COGNITIVE_MEMORY).unwrap(), "test")
        .await
        .unwrap();
    let mut lock = SchemaLock::default();
    lock.packages
        .insert(PROFILE_ID.to_string(), "2.0.0".to_string());
    lock.states
        .insert(PROFILE_ID.to_string(), PackageState::Active);
    nexus.ensure_schema(DEFAULT_SPACE, lock).await.unwrap();
    nexus
}

async fn query(nexus: &CognitiveNexus, command: &str) -> Json {
    let request = Request::single(command);
    let parsed = anda_kip::parse_kip(command).unwrap();
    let response = nexus
        .execute(parsed, &request, &request.operations[0])
        .await;
    assert_eq!(
        response.status,
        TopLevelStatus::Succeeded,
        "{command}\n{:#?}",
        response.error
    );
    response.first_result().cloned().unwrap_or(Json::Null)
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

#[tokio::test]
async fn a_concept_only_migration_records_its_snapshot() {
    let name = "migrate_concepts_only";
    let store = write_v1(name).await;
    let db = open_raw(store.clone(), name).await;
    db.delete_collection("propositions").await.unwrap();
    db.close().await.unwrap();

    for _ in 0..2 {
        let nexus = open_v2(store.clone(), name).await;
        let sources = query(
            &nexus,
            r#"FIND(?e.id) WHERE { ?e EVIDENCE {evidence_class: "document"} }"#,
        )
        .await;
        assert_eq!(sources.as_array().unwrap().len(), 1);
        let activities = query(&nexus, r#"FIND(?x.status, ?x.inputs) WHERE { ?x ACTIVITY {activity_class: "schema_migration"} }"#).await;
        assert_eq!(activities, json!([["completed", [{"id": sources[0]}]]]));
        assert_eq!(nexus.store.assertions().len(), 0);
        nexus.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_retracted_preference_keeps_its_insight_out_of_recall() {
    let name = "migrate_retracted_preference";
    let store = write_v1(name).await;
    let db = open_raw(store.clone(), name).await;
    let propositions = db
        .open_collection("propositions".into(), async |_| Ok(()))
        .await
        .unwrap();
    let mut row: V1Proposition = propositions.get_as(1).await.unwrap();
    row.properties["prefers"]["metadata"] =
        json!({"author": "Alice", "status": "retracted", "pinned": true});
    propositions
        .update(
            1,
            std::collections::BTreeMap::from([(
                "properties".into(),
                anda_db::schema::Fv::Json(row.properties),
            )]),
        )
        .await
        .unwrap();
    db.close().await.unwrap();

    let nexus = open_v2(store, name).await;
    let active = query(
        &nexus,
        r#"FIND(?i.id) WHERE { ?i CONCEPT {type: "Insight"} }"#,
    )
    .await;
    assert_eq!(active, json!([]));
    let archived = query(&nexus, r#"FIND(?i.attributes.summary, ?i.retention.retention_class) WHERE { ?i CONCEPT {type: "Insight", state: "archived"} }"#).await;
    assert_eq!(
        archived,
        json!([["Alice preferred Dark mode (KIP 1.x).", "pinned"]])
    );
}

#[tokio::test]
async fn a_1_x_database_migrates_on_the_first_2_0_start() {
    let store = write_v1("migrate_basic").await;
    let nexus = open_v2(store, "migrate_basic").await;

    // Every Concept came across, including the type the standard profile has
    // never heard of — which is what the generated legacy package is for.
    let names = query(
        &nexus,
        r#"FIND(?c.name) WHERE { ?c CONCEPT {} } ORDER BY ?c.name"#,
    )
    .await;
    let names = names.as_array().unwrap();
    for expected in ["Alice", "Dark mode", "Serenity"] {
        assert!(
            names.iter().any(|n| n == expected),
            "{expected} missing from {names:?}"
        );
    }

    // The 1.x type survived as an exact symbol rather than being dropped.
    let serenity = query(
        &nexus,
        r#"FIND(?c.schema_ref) WHERE { ?c CONCEPT {name: "Serenity"} }"#,
    )
    .await;
    assert_eq!(
        serenity,
        json!(["kip://legacy/nexus@1.1.0/Spaceship"]),
        "the legacy type must resolve to a real package symbol"
    );

    // The Profile has no Preference type (Profile §5.5): a 1.x Preference
    // keeps its own symbol in the legacy package rather than being retyped
    // as a claim the actor never made.
    let dark = query(
        &nexus,
        r#"FIND(?c.schema_ref) WHERE { ?c CONCEPT {name: "Dark mode"} }"#,
    )
    .await;
    assert_eq!(dark, json!(["kip://legacy/nexus@1.1.0/Preference"]));

    let insights = query(&nexus, r#"FIND(?i.attributes.summary, ?i.attributes.migration_warning) WHERE { ?i CONCEPT {type: "Insight"} }"#).await;
    assert_eq!(
        insights,
        json!([[
            "Alice preferred Dark mode (KIP 1.x).",
            "Unclassified legacy preference option"
        ]])
    );
    assert_eq!(
        query(
            &nexus,
            r#"FIND(COUNT(?p)) WHERE { ?p PROPOSITION (?who, "prefers", ?what) }"#
        )
        .await,
        json!([0])
    );
    let sources = query(&nexus, r#"FIND(?e.id, ?e.payload.inline, ?e.observed_at) WHERE { ?e EVIDENCE {evidence_class: "document"} }"#).await;
    let rows = sources.as_array().unwrap();
    assert_eq!(rows.len(), 3, "one snapshot and one anchor per legacy edge");
    let snapshot = rows
        .iter()
        .find(|e| e[1].get("legacy_proposition_id").is_none())
        .unwrap();
    let source = &snapshot[1];
    assert_eq!(source["source_nexus"], "migrate_basic");
    assert_eq!(source["snapshot_digest"].as_str().unwrap().len(), 71);
    for row in rows {
        assert_eq!(row[1]["snapshot_digest"], source["snapshot_digest"]);
        assert_eq!(row[2], source["migrated_at"]);
    }
    let activities = query(
        &nexus,
        r#"FIND(?x.status, ?x.inputs) WHERE { ?x ACTIVITY {activity_class: "schema_migration"} }"#,
    )
    .await;
    assert_eq!(activities[0][0], "completed");
    assert_eq!(activities[0][1][0]["id"], snapshot[0]);
    let citations = query(&nexus, r#"FIND(?a.evidence) WHERE { ?a ASSERTION {} }"#).await;
    for assertion in citations.as_array().unwrap() {
        let refs = assertion.as_array().unwrap();
        assert_eq!(refs.len(), 2);
        assert!(refs.iter().all(|r| r["role"] == "support"));
        assert!(refs.iter().any(|r| r["id"] == snapshot[0]));
    }

    // The multi-predicate row fanned out, and each tuple kept its own
    // confidence — the reason the fan-out cannot be collapsed.
    let claims = query(
        &nexus,
        r#"FIND(?a.confidence) WHERE { ?a ASSERTION {} } ORDER BY ?a.confidence"#,
    )
    .await;
    let claims = claims.as_array().unwrap();
    assert!(
        claims.contains(&json!(0.9)) && claims.contains(&json!(0.25)),
        "both legacy confidences must survive: {claims:?}"
    );

    // Carried in from another system, and it says so.
    let modes = query(&nexus, r#"FIND(?a.mode) WHERE { ?a ASSERTION {} }"#).await;
    for mode in modes.as_array().unwrap() {
        assert_eq!(mode, "imported");
    }

    // The higher-order reference resolved to the tuple the fan-out produced,
    // not to the row it came from.
    let higher_order = query(
        &nexus,
        r#"FIND(COUNT(?p)) WHERE { ?p PROPOSITION (?s, "kip://legacy/nexus@1.1.0/noted_by", ?o) }"#,
    )
    .await;
    assert_eq!(higher_order, json!([1]));

    // 1.x metadata was preserved rather than promoted: `access_level`
    // annotated where 2.0 classification enforces, so guessing would either
    // over- or under-protect.
    let legacy = query(
        &nexus,
        r#"FIND(?c.attributes.legacy.metadata.access_level) WHERE { ?c CONCEPT {name: "Alice"} }"#,
    )
    .await;
    assert_eq!(legacy, json!(["private"]));

    // What arrives is a 2.0 element, not a 1.x row wearing a new name: §6.3's
    // version planes have to be there from the first read, or every
    // `EXPECT VERSION ... OF <plane>` a migrated Space serves would compare
    // against a counter that was never initialized. A migrated Concept has
    // attributes and no structural references, so §35.2 wants exactly one
    // plane at 1 and the rest at 0.
    let planes = query(
        &nexus,
        r#"FIND(?c._system.version, ?c._system.plane_versions)
           WHERE { ?c CONCEPT {name: "Alice"} }"#,
    )
    .await;
    let row = &planes.as_array().unwrap()[0];
    assert_eq!(row[0], json!(1), "a migrated element starts at version 1");
    assert_eq!(row[1]["attributes"], json!(1));
    assert_eq!(row[1]["structural"], json!(0));
    assert_eq!(row[1]["retention"], json!(0));

    // And §31.4's floor is reported rather than left as a hole for a client to
    // fill in: nothing carried in from 1.x may influence behaviour until this
    // Space's Governance says so.
    let ceiling = query(
        &nexus,
        r#"FIND(?c.governance.authority_class) WHERE { ?c CONCEPT {name: "Alice"} }"#,
    )
    .await;
    assert_eq!(ceiling, json!(["descriptive"]));
}

#[tokio::test]
async fn a_second_start_migrates_nothing_further() {
    let store = write_v1("migrate_twice").await;
    let nexus = open_v2(store.clone(), "migrate_twice").await;
    let before = query(&nexus, r#"FIND(COUNT(?c)) WHERE { ?c CONCEPT {} }"#).await;
    let claims_before = query(&nexus, r#"FIND(COUNT(?a)) WHERE { ?a ASSERTION {} }"#).await;
    nexus.close().await.unwrap();

    // The restart a host actually performs.
    let nexus = open_v2(store, "migrate_twice").await;
    let after = query(&nexus, r#"FIND(COUNT(?c)) WHERE { ?c CONCEPT {} }"#).await;
    let claims_after = query(&nexus, r#"FIND(COUNT(?a)) WHERE { ?a ASSERTION {} }"#).await;

    assert_eq!(before, after, "a restart must not duplicate Concepts");
    assert_eq!(
        claims_before, claims_after,
        "a restart must not duplicate Assertions"
    );
}

#[tokio::test]
async fn the_1_x_rows_are_kept_after_migrating() {
    let store = write_v1("migrate_keeps").await;
    let nexus = open_v2(store, "migrate_keeps").await;
    // Three concepts, two proposition rows, plus extraction and completion markers: the
    // original is still there to be read in the shape it was stored in.
    let staged = nexus
        .store
        .db
        .open_collection(LEGACY_STAGING.to_string(), async |_| Ok(()))
        .await
        .unwrap();
    assert_eq!(staged.len(), 7);
}

#[tokio::test]
async fn a_fresh_2_0_database_migrates_nothing() {
    let store = Arc::new(InMemory::new());
    let nexus = open_v2(store, "migrate_fresh").await;
    assert!(
        !nexus
            .store
            .db
            .metadata()
            .collections
            .contains(LEGACY_STAGING),
        "nothing should be staged for a database that was never 1.x"
    );
}

#[tokio::test]
async fn an_interrupted_extract_is_redone_rather_than_resumed_half_way() {
    // The dangerous window is between "some rows copied" and "the 1.x
    // collections dropped": the source is still authoritative there, so a
    // partial staging area must be discarded rather than trusted. Simulated by
    // staging a bogus row while the 1.x layout is still in place.
    let store = write_v1("migrate_interrupted").await;
    {
        let db = AndaDB::connect(
            store.clone(),
            DBConfig {
                name: "migrate_interrupted".to_string(),
                description: "interrupted".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let staging = db
            .open_or_create_collection(
                anda_cognitive_nexus::migrate::LegacyRow::schema().unwrap(),
                CollectionConfig {
                    name: LEGACY_STAGING.to_string(),
                    description: "half-written".to_string(),
                },
                async |c| {
                    c.create_btree_index_nx(&["kind"]).await?;
                    c.create_btree_index_nx(&["legacy_id"]).await?;
                    Ok(())
                },
            )
            .await
            .unwrap();
        staging
            .add_from(&anda_cognitive_nexus::migrate::LegacyRow {
                _id: 0,
                kind: "concept".to_string(),
                legacy_id: 999,
                doc: json!({"_id": 999, "type": "Ghost", "name": "Not a real row"}),
            })
            .await
            .unwrap();
        staging.flush(now_ms()).await.unwrap();
        db.close().await.unwrap();
    }

    let nexus = open_v2(store, "migrate_interrupted").await;
    // The half-written row was discarded with the rest of the staging area, so
    // it never became a Concept.
    let ghost = query(
        &nexus,
        r#"FIND(COUNT(?c)) WHERE { ?c CONCEPT {name: "Not a real row"} }"#,
    )
    .await;
    assert_eq!(ghost, json!([0]));
    // And the real rows still arrived.
    let alice = query(
        &nexus,
        r#"FIND(COUNT(?c)) WHERE { ?c CONCEPT {name: "Alice"} }"#,
    )
    .await;
    assert_eq!(alice, json!([1]));
}

/// Opens the raw database without migrating, as a dry run does.
async fn open_raw(store: Arc<InMemory>, name: &str) -> Arc<AndaDB> {
    Arc::new(
        AndaDB::connect(
            store,
            DBConfig {
                name: name.to_string(),
                description: "dry run".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap(),
    )
}

#[tokio::test]
async fn a_dry_run_reports_the_plan_and_writes_nothing() {
    let store = write_v1("migrate_dry_run").await;
    let db = open_raw(store.clone(), "migrate_dry_run").await;

    let plan = anda_cognitive_nexus::migrate::plan(&db)
        .await
        .unwrap()
        .expect("a 1.x database has a plan");

    assert_eq!(plan.concepts, 3);
    assert_eq!(plan.proposition_rows, 2);
    // The fan-out: two predicates on one row plus one on the other.
    assert_eq!(plan.propositions, 3);
    assert_eq!(plan.assertions, 3);
    assert!(plan.concept_types.contains("Spaceship"));
    assert!(plan.predicates.contains("prefers"));
    assert!(plan.predicates.contains("noted_by"));
    assert!(plan.is_runnable(), "blockers: {:?}", plan.blockers);

    // The inventory that makes §13/§21 actionable for *this* deployment.
    let confidence = plan.confidence.expect("the fixture carries confidence");
    assert_eq!(confidence.count, 2);
    assert_eq!(confidence.min, 0.25);
    assert_eq!(confidence.max, 0.9);
    assert_eq!(plan.access_levels.get("private"), Some(&1));

    // The report is readable rather than a struct dump.
    let rendered = plan.to_string();
    assert!(rendered.contains("nothing has been written"));
    assert!(rendered.contains("No blockers"));

    // And it left no trace: no staging, and the 1.x layout is untouched.
    assert!(
        !db.metadata().collections.contains(LEGACY_STAGING),
        "a dry run must not stage"
    );
    let concepts = db
        .open_collection("concepts".to_string(), async |_| Ok(()))
        .await
        .unwrap();
    assert_eq!(concepts.len(), 3);
    assert!(
        concepts.schema().get_field("type").is_some(),
        "the 1.x schema must still be in force after a dry run"
    );
    db.close().await.unwrap();

    // The real migration still runs afterwards, unaffected by having been asked.
    let nexus = open_v2(store, "migrate_dry_run").await;
    let count = query(&nexus, r#"FIND(COUNT(?c)) WHERE { ?c CONCEPT {} }"#).await;
    assert_eq!(
        count,
        json!([5]),
        "3 source Concepts, the actor and the preference Insight"
    );
}

#[tokio::test]
async fn a_dry_run_names_what_would_block_it() {
    let store = Arc::new(InMemory::new());
    let db = AndaDB::connect(
        store.clone(),
        DBConfig {
            name: "migrate_blocked".to_string(),
            description: "a broken KIP 1.x database".to_string(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let concepts = db
        .open_or_create_collection(
            V1Concept::schema().unwrap(),
            CollectionConfig {
                name: "concepts".to_string(),
                description: "Concept nodes".to_string(),
            },
            async |c| {
                c.create_btree_index_nx(&["type"]).await?;
                Ok(())
            },
        )
        .await
        .unwrap();
    // A row with no type has no symbol to resolve to.
    concepts
        .add_from(&V1Concept {
            _id: 0,
            r#type: String::new(),
            name: "Untyped".to_string(),
            attributes: json!({}),
            metadata: json!({}),
        })
        .await
        .unwrap();
    let propositions = db
        .open_or_create_collection(
            V1Proposition::schema().unwrap(),
            CollectionConfig {
                name: "propositions".to_string(),
                description: "Proposition links".to_string(),
            },
            async |c| {
                c.create_btree_index_nx(&["subject"]).await?;
                Ok(())
            },
        )
        .await
        .unwrap();
    // An endpoint nothing provides.
    propositions
        .add_from(&V1Proposition {
            _id: 0,
            subject: "C:999".to_string(),
            object: "C:1".to_string(),
            predicates: json!(["dangles"]),
            properties: json!({}),
        })
        .await
        .unwrap();
    concepts.flush(now_ms()).await.unwrap();
    propositions.flush(now_ms()).await.unwrap();

    let db = Arc::new(db);
    let plan = anda_cognitive_nexus::migrate::plan(&db)
        .await
        .unwrap()
        .unwrap();
    assert!(!plan.is_runnable());
    let blockers = plan.blockers.join("\n");
    assert!(blockers.contains("has no type"), "{blockers}");
    assert!(blockers.contains("C:999"), "{blockers}");
    assert!(plan.to_string().contains("blocker(s)"));
}

#[tokio::test]
async fn a_dry_run_on_a_migrated_database_has_nothing_to_report() {
    let store = write_v1("migrate_dry_after").await;
    let nexus = open_v2(store.clone(), "migrate_dry_after").await;
    nexus.close().await.unwrap();

    let db = open_raw(store, "migrate_dry_after").await;
    assert!(
        anda_cognitive_nexus::migrate::plan(&db)
            .await
            .unwrap()
            .is_none(),
        "a migrated database has no outstanding plan"
    );
}

#[tokio::test]
async fn an_unambiguous_legacy_author_becomes_the_speaker() {
    // §12: a legacy `author` may be a speaker, a writer application, or
    // bookkeeping. Mapping it is justified only when it names exactly one
    // Concept — then the old system really did record who said it.
    let store = Arc::new(InMemory::new());
    let db = AndaDB::connect(
        store.clone(),
        DBConfig {
            name: "migrate_author".to_string(),
            description: "a KIP 1.x database".to_string(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let concepts = db
        .open_or_create_collection(
            V1Concept::schema().unwrap(),
            CollectionConfig {
                name: "concepts".to_string(),
                description: "Concept nodes".to_string(),
            },
            async |c| {
                c.create_btree_index_nx(&["name"]).await?;
                Ok(())
            },
        )
        .await
        .unwrap();
    for (name, kind) in [("Alice", "Person"), ("Dark", "Preference")] {
        concepts
            .add_from(&V1Concept {
                _id: 0,
                r#type: kind.to_string(),
                name: name.to_string(),
                attributes: json!({}),
                metadata: json!({}),
            })
            .await
            .unwrap();
    }
    let propositions = db
        .open_or_create_collection(
            V1Proposition::schema().unwrap(),
            CollectionConfig {
                name: "propositions".to_string(),
                description: "Proposition links".to_string(),
            },
            async |c| {
                c.create_btree_index_nx(&["subject"]).await?;
                Ok(())
            },
        )
        .await
        .unwrap();
    propositions
        .add_from(&V1Proposition {
            _id: 0,
            subject: "C:1".to_string(),
            object: "C:2".to_string(),
            predicates: json!(["prefers", "mentions"]),
            properties: json!({
                // Names exactly one Concept: a speaker the old system recorded.
                "prefers": {"attributes": {}, "metadata": {"author": "Alice"}},
                // Names nothing: stays the migration actor.
                "mentions": {"attributes": {}, "metadata": {"author": "some-importer-v3"}},
            }),
        })
        .await
        .unwrap();
    concepts.flush(now_ms()).await.unwrap();
    propositions.flush(now_ms()).await.unwrap();
    db.close().await.unwrap();

    let nexus = open_v2(store, "migrate_author").await;
    let speakers = query(
        &nexus,
        r#"FIND(?who.name) WHERE { ?a ASSERTION {asserted_by: ?who} } ORDER BY ?who.name"#,
    )
    .await;
    let speakers = speakers.as_array().unwrap();
    assert!(
        speakers.contains(&json!("Alice")),
        "a resolvable author becomes the speaker: {speakers:?}"
    );
    assert!(
        speakers.contains(&json!("KIP 1.x migration")),
        "an unresolvable one stays the migration actor: {speakers:?}"
    );
}

#[tokio::test]
async fn staged_inventory_includes_more_than_search_limit_per_kind() {
    use anda_cognitive_nexus::migrate::{self, LEGACY_STAGING, LegacyRow};
    use anda_db::{
        collection::{Collection, CollectionConfig},
        database::{AndaDB, DBConfig},
    };
    use object_store::memory::InMemory;
    use serde_json::json;
    use std::sync::Arc;

    let db = Arc::new(
        AndaDB::connect(Arc::new(InMemory::new()), DBConfig::default())
            .await
            .unwrap(),
    );
    let staging = db
        .open_or_create_collection(
            LegacyRow::schema().unwrap(),
            CollectionConfig {
                name: LEGACY_STAGING.into(),
                description: String::new(),
            },
            async |c| {
                c.create_btree_index_nx(&["kind"]).await?;
                Ok(())
            },
        )
        .await
        .unwrap();
    let count = Collection::MAX_SEARCH_LIMIT + 1;
    for i in 1..=count {
        for (kind, doc) in [
            (
                "concept",
                json!({"_id": i, "type": "Person", "name": format!("person-{i}"), "attributes": {}, "metadata": {}}),
            ),
            (
                "proposition",
                json!({"_id": i, "subject": format!("C:{i}"), "object": "C:1", "predicates": ["knows"], "properties": {"knows": {"a": {}, "m": {}}}}),
            ),
        ] {
            staging
                .add_from(&LegacyRow {
                    _id: 0,
                    kind: kind.into(),
                    legacy_id: i as u64,
                    doc,
                })
                .await
                .unwrap();
        }
    }
    staging.flush(1).await.unwrap();
    let plan = migrate::plan(&db).await.unwrap().unwrap();
    assert_eq!(plan.concepts, count);
    assert_eq!(plan.proposition_rows, count);
    assert_eq!(plan.propositions, count);
    assert_eq!(plan.assertions, count);
    assert!(plan.blockers.is_empty(), "{:?}", plan.blockers);
    db.close().await.unwrap();
}

#[tokio::test]
async fn migration_preserves_large_collections_through_restart() {
    let name = "large_legacy";
    let store = write_v1(name).await;
    let db = open_raw(store.clone(), name).await;
    let concepts = db
        .open_collection("concepts".into(), async |_| Ok(()))
        .await
        .unwrap();
    let propositions = db
        .open_collection("propositions".into(), async |_| Ok(()))
        .await
        .unwrap();
    for i in 0..=anda_db::collection::Collection::MAX_SEARCH_LIMIT {
        let id = concepts
            .add_from(&V1Concept {
                _id: 0,
                r#type: "Topic".into(),
                name: format!("bulk-{i}"),
                attributes: json!({}),
                metadata: json!({}),
            })
            .await
            .unwrap();
        propositions
            .add_from(&V1Proposition {
                _id: 0,
                subject: "C:1".into(),
                object: format!("C:{id}"),
                predicates: json!(["bulk_link"]),
                properties: json!({"bulk_link":{"a":{},"m":{}}}),
            })
            .await
            .unwrap();
    }
    let expected = (concepts.len(), propositions.len());
    let tuples = anda_cognitive_nexus::migrate::plan(&db)
        .await
        .unwrap()
        .unwrap()
        .propositions;
    db.close().await.unwrap();
    drop(db);
    let nexus = open_v2(store.clone(), name).await;
    assert_eq!(nexus.store.concepts().len(), expected.0 + 2); // migration actor and preference Insight
    assert_eq!(nexus.store.propositions().len(), tuples);
    assert_eq!(nexus.store.assertions().len(), tuples);
    let staging = nexus
        .store
        .db
        .open_collection(LEGACY_STAGING.into(), async |_| Ok(()))
        .await
        .unwrap();
    assert_eq!(staging.len(), expected.0 + expected.1 + 2); // extracted + complete
    nexus.close().await.unwrap();
    drop(nexus);
    let nexus = open_v2(store, name).await;
    assert_eq!(nexus.store.concepts().len(), expected.0 + 2);
    assert_eq!(nexus.store.propositions().len(), tuples);
    assert_eq!(nexus.store.assertions().len(), tuples);
    nexus.close().await.unwrap();
}

#[tokio::test]
async fn legacy_task_execution_states_are_preserved_without_fabricated_leases() {
    let name = "legacy_task_states";
    let store = write_v1(name).await;
    let db = open_raw(store.clone(), name).await;
    let concepts = db
        .open_collection("concepts".into(), async |_| Ok(()))
        .await
        .unwrap();
    let mut originals = std::collections::BTreeMap::new();
    for status in [
        "pending",
        "running",
        "completed",
        "failed",
        "cancelled",
        "blocked",
    ] {
        let id = concepts.add_from(&V1Concept {
            _id: 0, r#type: "SleepTask".into(), name: format!("task-{status}"),
            attributes: json!({"status":status,"description":"Historical task","result":{"note":"original result"}}),
            metadata: json!({}),
        }).await.unwrap();
        originals.insert(
            format!("kip:migrate:v1:C:{id}"),
            concepts.get_as::<Json>(id).await.unwrap(),
        );
    }
    db.close().await.unwrap();
    drop(db);
    for _ in 0..2 {
        let nexus = open_v2(store.clone(), name).await;
        let mut seen = 0;
        for id in nexus.store.concepts().ids() {
            let row: Json = nexus.store.concepts().get_as(id).await.unwrap();
            let Some(original) = row["client_key"]
                .as_str()
                .and_then(|key| originals.get(key))
            else {
                continue;
            };
            seen += 1;
            let before = original["attributes"]["status"].as_str().unwrap();
            let expected = if ["running", "completed", "failed"].contains(&before) {
                "blocked"
            } else {
                before
            };
            assert_eq!(row["attributes"]["status"], expected);
            assert_eq!(
                &row["facets"]["kip://legacy/nexus@1.1.0/LegacyRecord"]["record"],
                original
            );
            assert!(
                row["facets"]
                    .get("kip://profiles/cognitive-memory@2.0.0/LeaseState")
                    .is_none()
            );
        }
        assert_eq!(seen, originals.len());
        nexus.close().await.unwrap();
    }
}

#[tokio::test]
async fn completed_commitments_migrate_and_old_untouched_rows_are_repaired_once() {
    use anda_db::schema::Fv;
    let name = "completed_commitment_repair";
    let store = write_v1(name).await;
    let db = open_raw(store.clone(), name).await;
    let concepts = db
        .open_collection("concepts".into(), async |_| Ok(()))
        .await
        .unwrap();
    for label in ["untouched", "edited", "archived"] {
        concepts
            .add_from(&V1Concept {
                _id: 0,
                r#type: "Commitment".into(),
                name: label.into(),
                attributes: json!({"status":"completed","description":"Delivered the report"}),
                metadata: if label == "archived" {
                    json!({"expires_at":"2020-01-01T00:00:00Z"})
                } else {
                    json!({})
                },
            })
            .await
            .unwrap();
    }
    db.close().await.unwrap();
    let nexus = open_v2(store.clone(), name).await;
    let mut ids = std::collections::BTreeMap::new();
    for id in nexus.store.concepts().ids() {
        let row: Json = nexus.store.concepts().get_as(id).await.unwrap();
        if !["untouched", "edited", "archived"].contains(&row["name"].as_str().unwrap_or("")) {
            continue;
        }
        assert_eq!(row["attributes"]["status"], "fulfilled");
        assert_eq!(
            row["facets"]["kip://legacy/nexus@1.1.0/LegacyRecord"]["record"]["attributes"]["status"],
            "completed"
        );
        ids.insert(row["name"].as_str().unwrap().to_string(), id);
        // Reproduce 0.13.3's stored state, including the attributes plane version.
        let mut attrs = row["attributes"].clone();
        attrs["status"] = json!("blocked");
        nexus
            .store
            .concepts()
            .update(
                id,
                std::collections::BTreeMap::from([(
                    "attributes".into(),
                    Fv::from(attrs.as_object().unwrap().clone()),
                )]),
            )
            .await
            .unwrap();
    }
    query(
        &nexus,
        &format!(
            r#"UPDATE "C-{}" SET ATTRIBUTES {{summary: "Later user edit"}}"#,
            ids["edited"]
        ),
    )
    .await;
    let staging = nexus
        .store
        .db
        .open_collection(LEGACY_STAGING.into(), async |_| Ok(()))
        .await
        .unwrap();
    staging
        .remove_extension("completed_commitments_repaired_v1")
        .await
        .unwrap();
    nexus.close().await.unwrap();
    drop(nexus);
    for _ in 0..2 {
        let nexus = open_v2(store.clone(), name).await;
        for (name, id) in &ids {
            let row: Json = nexus.store.concepts().get_as(*id).await.unwrap();
            assert_eq!(
                row["attributes"]["status"],
                if name == "edited" {
                    "blocked"
                } else {
                    "fulfilled"
                }
            );
            if name == "archived" {
                assert_eq!(row["state"], "archived");
            }
            if name != "edited" {
                assert_eq!(row["plane_versions"]["attributes"], 2);
            }
        }
        nexus.close().await.unwrap();
    }
}

/// Creates and names Concepts, then finds one by a name FILTER, which the
/// engine answers from its `query_keys` index, and one by a word inside a
/// Chinese name, which only the Jieba tokenizer splits out.
async fn filter_finds_a_new_concept(nexus: &CognitiveNexus) {
    query(
        nexus,
        r#"CREATE CONCEPT ?c { TYPE "Person" NAME "Restarted Ada" }"#,
    )
    .await;
    assert_eq!(
        query(
            nexus,
            r#"FIND(?c.name) WHERE { ?c CONCEPT {} FILTER(?c.name == "Restarted Ada") }"#,
        )
        .await,
        json!(["Restarted Ada"])
    );
    query(
        nexus,
        r#"CREATE CONCEPT ?c { TYPE "Person" NAME "长期记忆系统" }"#,
    )
    .await;
    let hits = query(nexus, r#"SEARCH CONCEPT "记忆" LIMIT 5"#).await;
    assert!(
        hits["hits"]
            .as_array()
            .unwrap()
            .iter()
            .any(|hit| hit["element"]["name"] == "长期记忆系统"),
        "{hits}"
    );
}

/// `connect` reads the persisted layout before it opens the store. The handle
/// that probe opens must not become the store's: it has default index hooks
/// and tokenizer, so after a restart new rows missed `query_keys`, and a
/// FILTER that index answers found nothing.
#[tokio::test]
async fn a_restarted_2_0_database_indexes_what_it_writes() {
    let store = Arc::new(InMemory::new());
    open_v2(store.clone(), "restart_fresh")
        .await
        .close()
        .await
        .unwrap();
    let nexus = open_v2(store, "restart_fresh").await;
    filter_finds_a_new_concept(&nexus).await;
}

/// A migrated database is probed on every start: staging keeps its marker.
#[tokio::test]
async fn a_restarted_migrated_database_indexes_what_it_writes() {
    let store = write_v1("restart_migrated").await;
    open_v2(store.clone(), "restart_migrated")
        .await
        .close()
        .await
        .unwrap();
    let nexus = open_v2(store, "restart_migrated").await;
    filter_finds_a_new_concept(&nexus).await;
}

/// A store written before a collection's schema gained a column opens with
/// the upgrade. The probe's handle used to stay registered at the stored
/// version, so `Store::open` refused the upgrade and `connect` failed.
#[tokio::test]
async fn a_store_from_an_earlier_schema_version_upgrades_on_connect() {
    use anda_cognitive_nexus::store::rows::ConceptRow;

    let store = Arc::new(InMemory::new());
    open_v2(store.clone(), "restart_upgrade")
        .await
        .close()
        .await
        .unwrap();
    // Rewind `concepts` to the layout before `query_keys` existed.
    let db = open_raw(store.clone(), "restart_upgrade").await;
    db.delete_collection("concepts").await.unwrap();
    let mut builder = anda_db::schema::Schema::builder();
    for field in ConceptRow::schema()
        .unwrap()
        .iter()
        .filter(|field| !matches!(field.name(), "_id" | "query_keys"))
    {
        builder.add_field(field.clone()).unwrap();
    }
    db.create_collection(
        builder.build().unwrap(),
        CollectionConfig {
            name: "concepts".to_string(),
            description: "Concepts — units of meaning".to_string(),
        },
        async |_| Ok(()),
    )
    .await
    .unwrap();
    db.close().await.unwrap();

    let nexus = open_v2(store, "restart_upgrade").await;
    filter_finds_a_new_concept(&nexus).await;
}

const PAST: &str = "2020-01-01T00:00:00.000Z";
const FUTURE: &str = "2099-01-01T00:00:00.000Z";

/// A 1.x store whose formation stamped an episodic TTL onto the durable nodes
/// and links one statement touched, the way a statement-level `WITH METADATA`
/// default did. Returns the store and each fixture row's legacy id.
async fn write_v1_stamped(
    name: &str,
) -> (Arc<InMemory>, std::collections::BTreeMap<&'static str, u64>) {
    let store = write_v1(name).await;
    let db = open_raw(store.clone(), name).await;
    let concepts = db
        .open_collection("concepts".into(), async |_| Ok(()))
        .await
        .unwrap();
    let mut ids = std::collections::BTreeMap::new();
    for (label, kind, name, metadata) in [
        (
            "self",
            "Person",
            "$self",
            json!({"memory_tier":"short-term","expires_at":FUTURE}),
        ),
        (
            "owner",
            "Person",
            "owner-principal",
            json!({"expires_at":PAST}),
        ),
        ("domain", "Domain", "anda", json!({"expires_at":PAST})),
        ("later", "Domain", "later", json!({"expires_at":FUTURE})),
        (
            "insight",
            "Insight",
            "Tests first",
            json!({"expires_at":PAST}),
        ),
        (
            "retired",
            "Person",
            "Retired",
            json!({"status":"deprecated","expires_at":PAST}),
        ),
        ("event_old", "Event", "Old chat", json!({"expires_at":PAST})),
        (
            "event_new",
            "Event",
            "New chat",
            json!({"expires_at":FUTURE}),
        ),
    ] {
        let id = concepts
            .add_from(&V1Concept {
                _id: 0,
                r#type: kind.into(),
                name: name.into(),
                attributes: json!({}),
                metadata,
            })
            .await
            .unwrap();
        ids.insert(label, id);
    }
    concepts.flush(now_ms()).await.unwrap();
    let propositions = db
        .open_collection("propositions".into(), async |_| Ok(()))
        .await
        .unwrap();
    for (label, subject, predicate, object, expires_at) in [
        ("learned", "self", "learned", "insight", FUTURE),
        ("belongs", "owner", "belongs_to_domain", "domain", PAST),
        ("involves", "event_old", "involves", "owner", PAST),
    ] {
        let id = propositions
            .add_from(&V1Proposition {
                _id: 0,
                subject: format!("C:{}", ids[subject]),
                object: format!("C:{}", ids[object]),
                predicates: json!([predicate]),
                properties: json!({predicate: {"attributes": {}, "metadata": {"expires_at": expires_at}}}),
            })
            .await
            .unwrap();
        ids.insert(label, id);
    }
    propositions.flush(now_ms()).await.unwrap();
    db.close().await.unwrap();
    (store, ids)
}

/// The migrated element a fixture row became, as its stored row.
async fn migrated(nexus: &CognitiveNexus, key: &str) -> (anda_kip::ElementKind, u64, Json) {
    let kind = if key.contains(":P:") {
        anda_kip::ElementKind::Assertion
    } else {
        anda_kip::ElementKind::Concept
    };
    let id = nexus
        .store
        .find_by_client_key(DEFAULT_SPACE, kind, key)
        .await
        .unwrap()
        .unwrap_or_else(|| panic!("{key} was not migrated"));
    let row = nexus
        .store
        .elements(kind)
        .get_as::<Json>(id.seq)
        .await
        .unwrap();
    (kind, id.seq, row)
}

fn fixture_key(label: &str, ids: &std::collections::BTreeMap<&'static str, u64>) -> String {
    match label {
        "learned" => format!("kip:migrate:v1:P:{}:learned", ids[label]),
        "belongs" => format!("kip:migrate:v1:P:{}:belongs_to_domain", ids[label]),
        "involves" => format!("kip:migrate:v1:P:{}:involves", ids[label]),
        _ => format!("kip:migrate:v1:C:{}", ids[label]),
    }
}

#[tokio::test]
async fn a_stamped_legacy_ttl_does_not_expire_durable_records() {
    let name = "stamped_ttl";
    let (store, ids) = write_v1_stamped(name).await;
    let nexus = open_v2(store, name).await;
    for (label, state, expires_at) in [
        ("self", "active", None),
        ("owner", "active", None),
        ("domain", "active", None),
        ("later", "active", None),
        ("insight", "active", None),
        // Archived for its status, not its TTL.
        ("retired", "archived", None),
        // An Event keeps the lifecycle 1.x gave it, and so do its links.
        ("event_old", "archived", Some(PAST)),
        ("event_new", "active", Some(FUTURE)),
        ("learned", "active", None),
        ("belongs", "active", None),
        ("involves", "archived", Some(PAST)),
    ] {
        let (_, _, row) = migrated(&nexus, &fixture_key(label, &ids)).await;
        assert_eq!(row["state"], state, "{label}");
        assert_eq!(
            row["retention"]["expires_at"].as_str(),
            expires_at,
            "{label}"
        );
    }
    nexus.close().await.unwrap();
}

#[tokio::test]
async fn durable_records_expired_by_an_earlier_migration_are_repaired_once() {
    use anda_db::schema::Fv;
    let name = "stamped_ttl_repair";
    let (store, ids) = write_v1_stamped(name).await;
    let nexus = open_v2(store.clone(), name).await;
    // Reproduce what 0.14.2 stored: every TTL carried into retention, those
    // already lapsed archived at import, and `$self` archived later by the
    // retention sweep, which records why.
    for (label, expires_at, archived) in [
        ("self", FUTURE, true),
        ("owner", PAST, true),
        ("domain", PAST, true),
        ("later", FUTURE, false),
        ("insight", PAST, true),
        ("retired", PAST, true),
        ("learned", FUTURE, false),
        ("belongs", PAST, true),
    ] {
        let (kind, seq, row) = migrated(&nexus, &fixture_key(label, &ids)).await;
        let mut fields = std::collections::BTreeMap::from([
            (
                "retention".into(),
                Fv::Json(json!({"expires_at": expires_at})),
            ),
            ("expires_at".into(), Fv::Text(expires_at.into())),
        ]);
        if archived {
            fields.insert("state".into(), Fv::Text("archived".into()));
        }
        if label == "self" {
            let mut governance = row["governance"].clone();
            governance["retention_lapsed"] = json!("expired");
            fields.insert("governance".into(), Fv::Json(governance));
        }
        nexus
            .store
            .elements(kind)
            .update(seq, fields)
            .await
            .unwrap();
    }
    nexus.close().await.unwrap();
    drop(nexus);

    // Someone later decided this Domain's retention; that is not the stamp.
    let nexus = open_v2(store.clone(), name).await;
    let (_, later, _) = migrated(&nexus, &fixture_key("later", &ids)).await;
    query(
        &nexus,
        &format!(
            r#"SET RETENTION "C-{later}" {{retention_class: "standard", expires_at: "2098-01-01T00:00:00.000Z"}}"#
        ),
    )
    .await;
    let staging = nexus
        .store
        .db
        .open_collection(LEGACY_STAGING.into(), async |_| Ok(()))
        .await
        .unwrap();
    staging
        .remove_extension("durable_expiry_repaired_v1")
        .await
        .unwrap();
    nexus.close().await.unwrap();
    drop(nexus);

    let mut versions = std::collections::BTreeMap::new();
    for _ in 0..2 {
        let nexus = open_v2(store.clone(), name).await;
        for (label, state, expires_at) in [
            ("self", "active", None),
            ("owner", "active", None),
            ("domain", "active", None),
            ("later", "active", Some("2098-01-01T00:00:00.000Z")),
            ("insight", "active", None),
            // Its status archived it; only the stamp comes off.
            ("retired", "archived", None),
            ("event_old", "archived", Some(PAST)),
            ("event_new", "active", Some(FUTURE)),
            ("learned", "active", None),
            ("belongs", "active", None),
            ("involves", "archived", Some(PAST)),
        ] {
            let (_, _, row) = migrated(&nexus, &fixture_key(label, &ids)).await;
            assert_eq!(row["state"], state, "{label}");
            assert_eq!(
                row["retention"]["expires_at"].as_str(),
                expires_at,
                "{label}"
            );
            assert!(
                row["governance"].get("retention_lapsed").is_none(),
                "{label}"
            );
            // The second start repairs nothing further.
            let version = row["version"].as_u64().unwrap();
            assert_eq!(
                *versions.entry(label).or_insert(version),
                version,
                "{label}"
            );
        }
        // Ordinary recall sees the restored records again.
        let owner = query(
            &nexus,
            r#"FIND(?p.name) WHERE { ?p CONCEPT {type: "Person", key: "owner-principal"} }"#,
        )
        .await;
        assert_eq!(owner, json!(["owner-principal"]));
        nexus.close().await.unwrap();
    }
}
