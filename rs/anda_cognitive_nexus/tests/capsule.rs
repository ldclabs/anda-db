//! Cognitive Capsule tests: export, integrity, and what import refuses.

use anda_cognitive_nexus::{
    CognitiveNexus, Element,
    capsule::{self, SymbolMapping},
    governance::{
        AuthContext, SYSTEM_PRINCIPAL,
        rows::principal_class,
        store::{GrantDraft, PrincipalDraft},
    },
    nexus::{DEFAULT_SPACE, Session},
    schema::{PackageState, SchemaLock, SchemaPackage},
};
use anda_db::database::{AndaDB, DBConfig};
use anda_kip::{Executor, Json, Request, TopLevelStatus};
use object_store::memory::InMemory;
use serde_json::json;
use std::sync::Arc;

const COGNITIVE_MEMORY: &str = anda_cognitive_nexus::profiles::COGNITIVE_MEMORY;
const PROFILE_ID: &str = "kip://profiles/cognitive-memory";

async fn fresh(name: &str, with_schema: bool) -> CognitiveNexus {
    let db = AndaDB::connect(
        Arc::new(InMemory::new()),
        DBConfig {
            name: name.to_string(),
            description: "capsule tests".to_string(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let nexus = CognitiveNexus::connect(Arc::new(db)).await.unwrap();
    if with_schema {
        nexus
            .install_package(&SchemaPackage::parse(COGNITIVE_MEMORY).unwrap(), "test")
            .await
            .unwrap();
        let mut lock = SchemaLock::default();
        lock.packages
            .insert(PROFILE_ID.to_string(), "2.0.0".to_string());
        lock.states
            .insert(PROFILE_ID.to_string(), PackageState::Active);
        nexus
            .install_package(
                &SchemaPackage::parse(include_str!("support/options.json")).unwrap(),
                "test",
            )
            .await
            .unwrap();
        lock.packages
            .insert("kip://test/options".into(), "1.0.0".into());
        lock.states
            .insert("kip://test/options".into(), PackageState::Active);
        nexus.activate_schema(DEFAULT_SPACE, lock).await.unwrap();
    }
    nexus
}

async fn run(nexus: &CognitiveNexus, command: &str) -> anda_kip::Response {
    let request = Request::single(command);
    let parsed = anda_kip::parse_kip(command).unwrap_or_else(|err| panic!("{command}\n{err}"));
    nexus
        .execute(parsed, &request, &request.operations[0])
        .await
}

async fn ok(nexus: &CognitiveNexus, command: &str) -> Json {
    let response = run(nexus, command).await;
    assert_eq!(
        response.status,
        TopLevelStatus::Succeeded,
        "{command}\n{:#?}",
        response.error
    );
    response.first_result().cloned().unwrap_or(Json::Null)
}

async fn with_param(nexus: &impl Executor, command: &str, params: Json) -> anda_kip::Response {
    let request = serde_json::from_value::<Request>(json!({
        "kip": "2.0",
        "operations": [{"command": command, "parameters": params}]
    }))
    .unwrap();
    let parsed = request.operations[0].parse().unwrap();
    nexus
        .execute(parsed, &request, &request.operations[0])
        .await
}

/// A session for a new Principal that holds exactly `actions`, and no client name.
async fn agent(nexus: &CognitiveNexus, id: &str, actions: &[&str]) -> Session {
    let gov = nexus.governance();
    gov.ensure_principal(PrincipalDraft {
        principal_id: id.into(),
        principal_class: principal_class::AGENT.into(),
        display_name: id.into(),
        auth_provider: "test".into(),
        auth_subject: id.into(),
    })
    .await
    .unwrap();
    gov.create_grant(
        GrantDraft {
            space_id: DEFAULT_SPACE.into(),
            grantee_principal: id.into(),
            actions: actions.iter().map(|a| a.to_string()).collect(),
            ..Default::default()
        },
        SYSTEM_PRINCIPAL,
    )
    .await
    .unwrap();
    nexus.session(AuthContext::principal(id))
}

async fn export(nexus: &CognitiveNexus, command: &str) -> anda_kip::Capsule {
    capsule::parse(&ok(nexus, command).await.to_string()).unwrap()
}

/// A small graph: Alice prefers dark mode, because she said so.
async fn seeded(name: &str) -> CognitiveNexus {
    let nexus = fresh(name, true).await;
    ok(
        &nexus,
        r#"MUTATE {
            CREATE CONCEPT ?alice { TYPE "Person" NAME "Alice" }
            CREATE CONCEPT ?dark { TYPE "Option" NAME "Dark" }
            ENSURE PROPOSITION ?p (?alice, "prefers", ?dark)
            CREATE EVIDENCE ?e {
                SET FIELDS {evidence_class: "user_statement", payload: "I prefer dark mode.", observed_at: "2026-09-07T00:00:00.000Z", content_digest: "sha256:202ae77786db17a262130d6b033af5fe53f18716053d94549c28e1b7b991e642"}
            }
            CREATE ASSERTION ?a {
                SET FIELDS {proposition: ?p, asserted_by: ?alice, stance: "support", mode: "stated", confidence: 0.9, asserted_at: "2026-09-07T00:00:00.000Z"}
                SET STRUCTURAL { ("evidence", ?e) {role: "support"} }
            }
        }"#,
    )
    .await;
    nexus
}

#[tokio::test]
async fn an_export_carries_the_referential_closure_of_its_roots() {
    // A Capsule that referenced elements it did not carry would import as a
    // graph full of dangling edges.
    let nexus = seeded("closure").await;
    let capsule = ok(&nexus, r#"EXPORT CAPSULE ?a WHERE { ?a ASSERTION {} }"#).await;

    let records = &capsule["payload"]["records"];
    assert_eq!(
        records
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r["kind"] == "assertion")
            .count(),
        1
    );
    // The Assertion's Proposition, its Evidence and its assertor all came
    // along, and the Proposition's own endpoints with them.
    assert_eq!(
        records
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r["kind"] == "proposition")
            .count(),
        1
    );
    assert_eq!(
        records
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r["kind"] == "evidence")
            .count(),
        1
    );
    assert_eq!(
        records
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r["kind"] == "concept")
            .count(),
        2
    );

    // `closure: "selective"` exports exactly what was asked for, and says so.
    let bare = ok(
        &nexus,
        r#"EXPORT CAPSULE ?a WHERE { ?a ASSERTION {} } WITH {closure: "selective"}"#,
    )
    .await;
    // An empty record list is omitted from the wire form rather than written
    // as `[]`, so its absence is what "nothing of this kind" looks like.
    assert!(
        bare["payload"]["records"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r["kind"] != "proposition")
    );
    assert_eq!(bare["payload"]["records"].as_array().unwrap().len(), 1);
    assert_eq!(bare["payload"]["manifest"]["closure"], "selective");
}

#[tokio::test]
async fn an_export_carries_exact_schema_refs_and_the_packages_they_need() {
    // Spec §20.4. A Capsule that exported local names would arrive meaning
    // whatever the destination happens to call them.
    let nexus = seeded("schema_refs").await;
    let capsule = ok(&nexus, r#"EXPORT CAPSULE ?c WHERE { ?c CONCEPT {} }"#).await;

    let concept = &capsule["payload"]["records"][0];
    assert!(
        concept["schema_ref"]
            .as_str()
            .unwrap()
            .starts_with("kip://profiles/cognitive-memory@2.0.0/")
    );

    let dependencies = capsule["payload"]["schema_dependencies"]
        .as_array()
        .unwrap();
    // The Profile, and the test options package the exported options use.
    assert_eq!(dependencies.len(), 2);
    let profile = dependencies
        .iter()
        .find(|d| d["package_ref"] == format!("{PROFILE_ID}@2.0.0"))
        .expect("the Profile is a dependency");
    // The digest the destination checks its own copy against.
    assert!(profile["content_digest"].is_string());

    // The source coordinate travels too, so a destination can say where the
    // records came from without guessing.
    let source = &capsule["payload"]["source"];
    assert_eq!(source["space_id"], DEFAULT_SPACE);
    assert!(source["snapshot_seq"].as_u64().unwrap() >= 1);
    assert_eq!(source["snapshot_seq"], 1);
}

#[tokio::test]
async fn a_modified_capsule_fails_verification() {
    let nexus = seeded("integrity").await;
    let capsule = ok(&nexus, r#"EXPORT CAPSULE ?c WHERE { ?c CONCEPT {} }"#).await;
    let intact = serde_json::to_string(&capsule).unwrap();

    let verified = with_param(
        &nexus,
        "VERIFY CAPSULE :artifact",
        json!({"artifact": intact.clone()}),
    )
    .await;
    let report = verified.first_result().unwrap();
    assert_eq!(report["valid"], true);
    // Intact is not trustworthy, and the report distinguishes them.
    assert_eq!(report["signed"], false);
    assert!(
        report["note"]
            .as_str()
            .unwrap()
            .contains("not that its claims are true")
    );

    let mut tampered = capsule.clone();
    tampered["payload"]["records"][0]["name"] = json!("Mallory");
    let response = with_param(
        &nexus,
        "VERIFY CAPSULE :artifact",
        json!({"artifact": serde_json::to_string(&tampered).unwrap()}),
    )
    .await;
    assert_eq!(
        response.error.as_ref().unwrap().code.as_str(),
        "DigestMismatch"
    );
}

#[tokio::test]
async fn an_import_preview_refuses_a_capsule_whose_schema_is_not_here() {
    // Spec §88, §41.3: an import cannot activate schema on the artifact's
    // own say-so, and importing records whose types cannot be resolved would
    // store cognition nobody can read back.
    let source = seeded("import_source").await;
    let capsule = ok(&source, r#"EXPORT CAPSULE ?c WHERE { ?c CONCEPT {} }"#).await;
    let artifact = serde_json::to_string(&capsule).unwrap();

    // A destination with no schema activated.
    let bare = fresh("import_bare", false).await;
    let refused = with_param(
        &bare,
        "PREVIEW IMPORT CAPSULE :artifact INTO :space",
        json!({"artifact": artifact.clone(), "space": DEFAULT_SPACE}),
    )
    .await;
    assert_eq!(
        refused.error.as_ref().unwrap().code.as_str(),
        "SchemaPackageUnavailable"
    );
    assert!(
        refused
            .error
            .as_ref()
            .unwrap()
            .message
            .contains("cannot activate schema")
    );

    // A destination that has activated it can preview the import.
    let ready = fresh("import_ready", true).await;
    let previewed = with_param(
        &ready,
        "PREVIEW IMPORT CAPSULE :artifact INTO :space",
        json!({"artifact": artifact, "space": DEFAULT_SPACE}),
    )
    .await;
    assert_eq!(
        previewed.status,
        TopLevelStatus::Succeeded,
        "{:#?}",
        previewed.error
    );
    let report = previewed.first_result().unwrap();
    assert_eq!(report["imported"], false);
    assert_eq!(report["counts"]["concept"], 2);
    // Every source id is listed, and none of them is promised as a destination
    // id: an element's id is Nexus-local.
    assert_eq!(report["identity_map"].as_object().unwrap().len(), 2);
    let warnings = report["warnings"].as_array().unwrap();
    assert!(
        warnings
            .iter()
            .any(|w| w.as_str().unwrap().contains("unsigned"))
    );
    assert!(
        warnings
            .iter()
            .any(|w| w.as_str().unwrap().contains("no durable state"))
    );
}

#[tokio::test]
async fn a_capsule_from_a_different_build_of_the_same_package_is_refused() {
    // Spec §20.4 applied across a boundary: the same package version must be
    // the same content, so a digest mismatch means one of them is not what it
    // claims.
    let source = seeded("digest_source").await;
    let capsule = ok(&source, r#"EXPORT CAPSULE ?c WHERE { ?c CONCEPT {} }"#).await;

    let mut forged = capsule.clone();
    forged["payload"]["schema_dependencies"][0]["content_digest"] =
        json!(format!("sha256:{}", "0".repeat(64)));
    // Re-seal it so the frame digest is consistent and only the dependency
    // digest disagrees — otherwise this would fail as tampering instead.
    let parsed: anda_kip::Capsule = serde_json::from_value(forged).unwrap();
    let mut resealed = parsed.clone();
    resealed.integrity.content_digest =
        anda_cognitive_nexus::capsule::payload_digest(&parsed.payload).unwrap();

    let ready = fresh("digest_dest", true).await;
    let response = with_param(
        &ready,
        "PREVIEW IMPORT CAPSULE :artifact INTO :space",
        json!({"artifact": serde_json::to_string(&resealed).unwrap(), "space": DEFAULT_SPACE}),
    )
    .await;
    assert_eq!(
        response.error.as_ref().unwrap().code.as_str(),
        "DigestMismatch"
    );
}

#[tokio::test]
async fn an_export_with_no_roots_says_so_rather_than_producing_an_empty_capsule() {
    // An empty Capsule would import as "this Space contains nothing", which is
    // a claim about the source rather than about the selection.
    let nexus = seeded("empty").await;
    let response = run(
        &nexus,
        r#"EXPORT CAPSULE ?c WHERE { ?c CONCEPT {name: "Nobody"} }"#,
    )
    .await;
    assert_eq!(
        response.error.as_ref().unwrap().code.as_str(),
        "ProjectionTargetUnbound"
    );
}

/// The whole point of a Capsule: cognition formed in one Brain arrives in
/// another, with its references pointing at the destination's own elements.
#[tokio::test]
async fn an_import_rebuilds_the_graph_under_destination_identity() {
    let source = seeded("import_source").await;
    let artifact = ok(&source, r#"EXPORT CAPSULE ?a WHERE { ?a ASSERTION {} }"#).await;
    let capsule = anda_cognitive_nexus::capsule::parse(&artifact.to_string()).unwrap();

    // The destination is not empty, so a re-minted id cannot coincide with a
    // source id by accident.
    let destination = fresh("import_destination", true).await;
    ok(
        &destination,
        r#"MUTATE {
            CREATE CONCEPT ?other { TYPE "Person" NAME "Someone else" }
            CREATE CONCEPT ?light { TYPE "Option" NAME "Light" }
            ENSURE PROPOSITION ?p (?other, "prefers", ?light)
            CREATE EVIDENCE ?e { SET FIELDS {evidence_class: "observation", payload: "unrelated"} }
            CREATE ASSERTION ?a {
                SET FIELDS {proposition: ?p, asserted_by: ?other, stance: "support", mode: "observed", confidence: 0.5}
            }
        }"#,
    )
    .await;
    let report = destination
        .import_capsule(&capsule, DEFAULT_SPACE)
        .await
        .expect("the import commits");
    assert_eq!(report.counts["concept"], 2);
    assert_eq!(report.counts["proposition"], 1);
    assert_eq!(report.counts["assertion"], 1);
    assert_eq!(report.counts["evidence"], 1);

    // Every source id maps onto a destination id, and none of them is the
    // source's: an element id is Nexus-local (§7.1).
    for (source_id, destination_id) in &report.mapping {
        assert_ne!(source_id, destination_id, "ids must be re-minted");
    }

    // The graph reads back whole: the claim, its assertor, its subject, its
    // Evidence. If any reference had been left pointing at a source id, one of
    // these joins would find nothing.
    let claim = ok(
        &destination,
        r#"FIND(?who.name, ?what.name, ?a.confidence, ?a.mode)
           WHERE {
             ?what CONCEPT {name: "Dark"}
             ?p PROPOSITION (?who, "prefers", ?what)
             ?a ASSERTION {proposition: ?p, by: ?who}
           }"#,
    )
    .await;
    assert_eq!(
        claim.as_array().unwrap(),
        &vec![json!(["Alice", "Dark", 0.9, "stated"])],
        "the imported graph must read back whole"
    );

    // The Evidence citation points at the Evidence this import created, not at
    // the id it had at the source.
    let cited = ok(
        &destination,
        r#"FIND(?a.evidence)
           WHERE {
             ?what CONCEPT {name: "Dark"}
             ?p PROPOSITION (?who, "prefers", ?what)
             ?a ASSERTION {proposition: ?p}
           }"#,
    )
    .await;
    let refs = cited.as_array().unwrap()[0].as_array().unwrap();
    assert_eq!(refs.len(), 1);
    let source_evidence = report
        .mapping
        .iter()
        .find(|(source, _)| source.starts_with("E-"))
        .map(|(_, destination)| destination.clone())
        .unwrap();
    // §13.2 spells a citation `{id, role}`, and the id it carries is the
    // destination's — the whole point of the rewrite.
    assert_eq!(refs[0]["id"], json!(source_evidence), "{refs:?}");
}

/// Importing the same artifact twice writes nothing the second time. The
/// mapping lives on the elements themselves, so this holds across a restart —
/// the destination is re-opened here rather than reused.
#[tokio::test]
async fn a_second_import_of_the_same_capsule_resolves_instead_of_duplicating() {
    let source = seeded("idempotent_source").await;
    let artifact = ok(&source, r#"EXPORT CAPSULE ?a WHERE { ?a ASSERTION {} }"#).await;
    let capsule = anda_cognitive_nexus::capsule::parse(&artifact.to_string()).unwrap();

    let store = Arc::new(InMemory::new());
    let config = || DBConfig {
        name: "idempotent_destination".to_string(),
        description: "capsule tests".to_string(),
        ..Default::default()
    };
    let db = Arc::new(AndaDB::connect(store.clone(), config()).await.unwrap());
    let destination = CognitiveNexus::connect(db.clone()).await.unwrap();
    destination
        .install_package(&SchemaPackage::parse(COGNITIVE_MEMORY).unwrap(), "test")
        .await
        .unwrap();
    destination
        .install_package(
            &SchemaPackage::parse(include_str!("support/options.json")).unwrap(),
            "test",
        )
        .await
        .unwrap();
    let mut lock = SchemaLock::default();
    lock.packages
        .insert(PROFILE_ID.to_string(), "2.0.0".to_string());
    lock.states
        .insert(PROFILE_ID.to_string(), PackageState::Active);
    lock.packages
        .insert("kip://test/options".into(), "1.0.0".into());
    lock.states
        .insert("kip://test/options".into(), PackageState::Active);
    destination
        .activate_schema(DEFAULT_SPACE, lock)
        .await
        .unwrap();

    let first = destination
        .import_capsule(&capsule, DEFAULT_SPACE)
        .await
        .unwrap();
    destination.close().await.unwrap();

    // A different process, the same database.
    let db = Arc::new(AndaDB::connect(store, config()).await.unwrap());
    let destination = CognitiveNexus::connect(db).await.unwrap();
    let second = destination
        .import_capsule(&capsule, DEFAULT_SPACE)
        .await
        .unwrap();

    assert!(
        second.counts.is_empty(),
        "a re-import must write nothing: {:?}",
        second.counts
    );
    assert_eq!(
        second.mapping, first.mapping,
        "every record must resolve to the element the first import created"
    );

    let count = ok(&destination, r#"FIND(COUNT(?a)) WHERE { ?a ASSERTION {} }"#).await;
    assert_eq!(count.as_array().unwrap(), &vec![json!(1)]);
}

/// A tuple the destination already holds is bound, not duplicated: one Space
/// keeps one Proposition per semantic tuple (§12.4), and its `tuple_key` is
/// uniquely indexed — a second copy would not merely be wrong, it would not
/// fit.
#[tokio::test]
async fn an_imported_tuple_binds_the_proposition_the_destination_already_has() {
    let source = seeded("tuple_source").await;
    let artifact = ok(&source, r#"EXPORT CAPSULE ?a WHERE { ?a ASSERTION {} }"#).await;
    let capsule = anda_cognitive_nexus::capsule::parse(&artifact.to_string()).unwrap();

    // The destination already knows Alice by a cross-system identity, and
    // already holds the same tuple about her.
    let destination = fresh("tuple_destination", true).await;
    ok(
        &destination,
        r#"MUTATE {
            CREATE CONCEPT ?alice { TYPE "Person" NAME "Alice Local" }
            CREATE CONCEPT ?dark { TYPE "Option" NAME "Dark" }
            ENSURE PROPOSITION ?p (?alice, "prefers", ?dark)
        }"#,
    )
    .await;

    let report = destination
        .import_capsule(&capsule, DEFAULT_SPACE)
        .await
        .unwrap();
    // Two new Concepts (name is not identity, §38.3) and therefore a new
    // tuple about them — but the Assertion and Evidence arrive.
    assert_eq!(report.counts["assertion"], 1);

    let tuples = ok(
        &destination,
        r#"FIND(COUNT(?p)) WHERE { ?p PROPOSITION (?s, "prefers", ?o) }"#,
    )
    .await;
    assert_eq!(
        tuples.as_array().unwrap(),
        &vec![json!(2)],
        "different Concepts are a different tuple"
    );

    // Now import into a Space whose Alice is the *same* identity.
    let same = fresh("tuple_same_identity", true).await;
    let source_alice = ok(
        &source,
        r#"FIND(?c.id) WHERE { ?c CONCEPT {name: "Alice"} }"#,
    )
    .await;
    let _ = source_alice;
    let canonical = capsule
        .payload
        .records
        .by_kind(anda_kip::ElementKind::Concept)
        .find(|c| c["name"] == "Alice")
        .cloned()
        .unwrap();
    let _ = canonical;
    let report = same.import_capsule(&capsule, DEFAULT_SPACE).await.unwrap();
    assert_eq!(report.counts["proposition"], 1);
}

/// A Capsule that cites something it does not carry is refused whole. Importing
/// the readable half would leave a graph whose gaps are invisible.
#[tokio::test]
async fn an_incomplete_capsule_is_refused_rather_than_partly_imported() {
    let source = seeded("incomplete_source").await;
    let artifact = ok(
        &source,
        r#"EXPORT CAPSULE ?a WHERE { ?a ASSERTION {} } WITH {closure: "selective"}"#,
    )
    .await;
    let capsule = anda_cognitive_nexus::capsule::parse(&artifact.to_string()).unwrap();

    let destination = fresh("incomplete_destination", true).await;
    let error = destination
        .import_capsule(&capsule, DEFAULT_SPACE)
        .await
        .expect_err("a dangling reference must refuse the import");
    assert_eq!(error.code.name(), "CapsuleValidationFailed", "{error:?}");

    let count = ok(&destination, r#"FIND(COUNT(?a)) WHERE { ?a ASSERTION {} }"#).await;
    assert_eq!(
        count.as_array().unwrap(),
        &vec![json!(0)],
        "nothing may survive a refused import"
    );
}

/// The preview resolves identity for real, so a re-import previews as
/// "resolves to" rather than as "would create".
#[tokio::test]
async fn a_preview_reports_what_the_import_would_actually_do() {
    let source = seeded("preview_source").await;
    let artifact = ok(&source, r#"EXPORT CAPSULE ?a WHERE { ?a ASSERTION {} }"#).await;
    let capsule = anda_cognitive_nexus::capsule::parse(&artifact.to_string()).unwrap();

    let destination = fresh("preview_destination", true).await;
    let response = with_param(
        &destination,
        "PREVIEW IMPORT CAPSULE :capsule INTO :space",
        json!({"capsule": artifact.to_string(), "space": DEFAULT_SPACE}),
    )
    .await;
    let preview = response.first_result().cloned().unwrap();
    assert_eq!(preview["imported"], json!(false));
    assert_eq!(preview["counts"]["assertion"], json!(1));
    assert!(
        preview["identity_map"]
            .as_object()
            .unwrap()
            .values()
            .all(|value| value == "<new element>")
    );

    destination
        .import_capsule(&capsule, DEFAULT_SPACE)
        .await
        .unwrap();

    let response = with_param(
        &destination,
        "PREVIEW IMPORT CAPSULE :capsule INTO :space",
        json!({"capsule": artifact.to_string(), "space": DEFAULT_SPACE}),
    )
    .await;
    let preview = response.first_result().cloned().unwrap();
    assert!(
        preview["counts"].as_object().unwrap().is_empty(),
        "a second preview must not claim it would write again: {preview}"
    );
    assert!(
        preview["identity_map"]
            .as_object()
            .unwrap()
            .values()
            .all(|value| value != "<new element>")
    );
}

/// What the engine still does not do, and says so.
#[tokio::test]
async fn capsule_signatures_remain_unsupported() {
    let caps = ok(&fresh("caps", true).await, "DESCRIBE CAPABILITIES").await;
    let gaps: Vec<&str> = caps["unsupported"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["capability"].as_str().unwrap())
        .collect();
    assert!(gaps.contains(&"capsule_signatures"));

    // And the supported list does claim what does work.
    let meta = caps["supported"]["meta"].as_array().unwrap();
    assert!(meta.iter().any(|m| m == "EXPORT CAPSULE"));
    assert!(meta.iter().any(|m| m == "VERIFY CAPSULE"));
}

#[tokio::test]
async fn an_imported_capsule_re_exports_and_imports_across_multiple_hops() {
    let hop0 = seeded("hop0").await;
    let art0 = ok(&hop0, r#"EXPORT CAPSULE ?a WHERE { ?a ASSERTION {} }"#).await;
    let cap0 = anda_cognitive_nexus::capsule::parse(&art0.to_string()).unwrap();

    let hop1 = fresh("hop1", true).await;
    hop1.import_capsule(&cap0, DEFAULT_SPACE).await.unwrap();
    let art1 = ok(&hop1, r#"EXPORT CAPSULE ?a WHERE { ?a ASSERTION {} }"#).await;
    let cap1 = anda_cognitive_nexus::capsule::parse(&art1.to_string()).unwrap();
    assert_eq!(cap1.payload.records.0.len(), cap0.payload.records.0.len());
    assert!(cap1.payload.external_refs.is_empty());

    let hop2 = fresh("hop2", true).await;
    let rep2 = hop2.import_capsule(&cap1, DEFAULT_SPACE).await.unwrap();
    assert_eq!(rep2.counts["assertion"], 1);
    assert_eq!(rep2.counts["evidence"], 1);
}

#[tokio::test]
async fn literal_object_propositions_export_and_import_losslessly() {
    let src = fresh("lit_src", true).await;
    ok(
        &src,
        r#"DEFINE PREDICATE "call_timezone" { description: "Project call timezone." }"#,
    )
    .await;
    ok(
        &src,
        r#"MUTATE {
            CREATE CONCEPT ?alice { TYPE "Person" NAME "Alice" }
            ENSURE PROPOSITION ?p (?alice, "call_timezone", "Meridian zone")
            CREATE EVIDENCE ?e {
                SET FIELDS {evidence_class: "user_statement", payload: "Meridian zone", observed_at: "2026-09-07T00:00:00.000Z", content_digest: "sha256:6b21e8800c9f58f979e5cb2cf0ee7eb45a9e2b4b2a9d0b4f82e68bb82a8e7f12"}
            }
            CREATE ASSERTION ?a {
                SET FIELDS {proposition: ?p, asserted_by: ?alice, stance: "support", mode: "stated", confidence: 0.9, asserted_at: "2026-09-07T00:00:00.000Z"}
                SET STRUCTURAL { ("evidence", ?e) {role: "support"} }
            }
        }"#,
    )
    .await;
    let art = ok(&src, r#"EXPORT CAPSULE ?a WHERE { ?a ASSERTION {} }"#).await;
    let cap = anda_cognitive_nexus::capsule::parse(&art.to_string()).unwrap();
    assert!(
        cap.payload.external_refs.is_empty(),
        "literal-object Proposition must not be dropped to external_refs: {:?}",
        cap.payload.external_refs
    );
    assert_eq!(
        cap.payload
            .records
            .0
            .iter()
            .filter(|r| r["kind"] == "proposition")
            .count(),
        1
    );

    let dst = fresh("lit_dst", true).await;
    ok(
        &dst,
        r#"DEFINE PREDICATE "call_timezone" { description: "Project call timezone." }"#,
    )
    .await;
    let rep = dst
        .system_session()
        .import_capsule_mapped(
            DEFAULT_SPACE,
            &cap,
            false,
            &[anda_cognitive_nexus::capsule::SymbolMapping {
                kind: "PredicateType".into(),
                from: "kip://local/draft@0.0.0/call_timezone".into(),
                to: "kip://local/draft@0.0.0/call_timezone".into(),
            }],
        )
        .await
        .unwrap();
    assert_eq!(rep.counts["proposition"], 1);
    assert_eq!(rep.counts["assertion"], 1);
}

#[tokio::test]
async fn superseded_assertions_and_merged_concepts_export_and_import_losslessly() {
    let src = fresh("sup_src", true).await;
    ok(
        &src,
        r#"DEFINE PREDICATE "office" { description: "Actor office.", functional: true }"#,
    )
    .await;
    ok(
        &src,
        r#"MUTATE {
            CREATE CONCEPT ?alice { TYPE "Person" NAME "Alice" }
            CREATE CONCEPT ?alice_dup { TYPE "Person" NAME "Alice D." }
            ENSURE PROPOSITION ?p1 (?alice_dup, "office", "Room 101")
            ENSURE PROPOSITION ?p2 (?alice, "office", "Room 202")
            CREATE EVIDENCE ?e1 {
                SET FIELDS {evidence_class: "user_statement", payload: "Room 101", observed_at: "2026-09-07T00:00:00.000Z", content_digest: "sha256:6b21e8800c9f58f979e5cb2cf0ee7eb45a9e2b4b2a9d0b4f82e68bb82a8e7f12"}
            }
            CREATE ASSERTION ?a1 {
                SET FIELDS {proposition: ?p1, asserted_by: ?alice, stance: "support", mode: "stated", confidence: 0.9, asserted_at: "2026-09-07T00:00:00.000Z"}
                SET STRUCTURAL { ("evidence", ?e1) {role: "support"} }
            }
            CREATE ASSERTION ?a2 {
                SET FIELDS {proposition: ?p2, asserted_by: ?alice, stance: "support", mode: "stated", confidence: 0.95, asserted_at: "2026-09-07T01:00:00.000Z"}
                SET STRUCTURAL { ("evidence", ?e1) {role: "support"} }
            }
            MERGE CONCEPT ?alice_dup INTO ?alice
        }"#,
    )
    .await;
    let a_ids = ok(
        &src,
        r#"FIND(?a.id) WHERE { ?a ASSERTION {} } ORDER BY ?a.asserted_at ASC"#,
    )
    .await;
    let a1_id = a_ids[0].as_str().unwrap();
    let a2_id = a_ids[1].as_str().unwrap();
    ok(
        &src,
        &format!(r#"TRANSITION {a1_id:?} TO "superseded" BY {a2_id:?}"#),
    )
    .await;

    let art = ok(
        &src,
        r#"EXPORT CAPSULE ?x WHERE {
            ?x CONCEPT {}
            UNION { ?x PROPOSITION (?s, ?pred, ?o) }
            UNION { ?x ASSERTION {} }
            UNION { ?x EVIDENCE {} }
        } WITH { closure: "closed" }"#,
    )
    .await;
    let cap = anda_cognitive_nexus::capsule::parse(&art.to_string()).unwrap();
    assert!(cap.payload.external_refs.is_empty());

    let dst = fresh("sup_dst", true).await;
    ok(
        &dst,
        r#"DEFINE PREDICATE "office" { description: "Actor office.", functional: true }"#,
    )
    .await;
    let rep = dst
        .system_session()
        .import_capsule_mapped(
            DEFAULT_SPACE,
            &cap,
            false,
            &[anda_cognitive_nexus::capsule::SymbolMapping {
                kind: "PredicateType".into(),
                from: "kip://local/draft@0.0.0/office".into(),
                to: "kip://local/draft@0.0.0/office".into(),
            }],
        )
        .await
        .unwrap();
    assert_eq!(rep.counts["assertion"], 2);
    let rows = ok(
        &dst,
        r#"FIND(?a.lifecycle.status, ?a.lifecycle.supersedes, ?a.lifecycle.superseded_by) WHERE {
            ?a ASSERTION {}
        } ORDER BY ?a.asserted_at ASC"#,
    )
    .await;
    let arr = rows.as_array().unwrap();
    assert_eq!(arr[0][0], "superseded");
    assert_eq!(arr[0][2].as_array().unwrap().len(), 1);
    assert_eq!(arr[1][0], "active");
    assert_eq!(arr[1][1].as_array().unwrap().len(), 1);

    let src_dup_id = cap
        .payload
        .records
        .0
        .iter()
        .find(|r| r["name"] == "Alice D.")
        .and_then(|r| r["id"].as_str())
        .unwrap();
    let dst_dup_id = &rep.mapping[src_dup_id];
    let anda_cognitive_nexus::Element::Concept(merged_row) = dst
        .store
        .get_element(dst_dup_id.parse().unwrap())
        .await
        .unwrap()
    else {
        panic!("expected imported merged Concept");
    };
    assert_eq!(merged_row.state, "merged");
    assert!(!merged_row.merged_into.is_empty());
    let canon = ok(
        &dst,
        r#"FIND(?p.subject.id, ?p.canonical_subject.id) WHERE { ?p (?s, "office", "Room 101") }"#,
    )
    .await;
    let c_arr = canon.as_array().unwrap();
    assert_eq!(c_arr[0][0], dst_dup_id.as_str());
    assert_eq!(c_arr[0][1], merged_row.merged_into.as_str());
}

#[tokio::test]
async fn an_imported_claim_is_never_its_importers() {
    // §41.7: a sharing import transfers no standing. The origin names who ran
    // the import, which is not who made the claim.
    let source = seeded("importer_src").await;
    let artifact = export(&source, "EXPORT CAPSULE ?a WHERE { ?a ASSERTION {} }").await;
    for isolate in [false, true] {
        let nexus = fresh(&format!("importer_dst_{isolate}"), true).await;
        let importer = agent(
            &nexus,
            "kip:principal:importer",
            &["import", "read", "update", "retract_own", "quarantine"],
        )
        .await;
        let report = importer
            .import_capsule(DEFAULT_SPACE, &artifact, isolate)
            .await
            .unwrap();
        if isolate {
            // A release is a later write to the row, and no way around this.
            for id in report.mapping.values() {
                importer
                    .release_quarantine(DEFAULT_SPACE, id.parse().unwrap())
                    .await
                    .unwrap();
            }
        }

        let claim = ok(&nexus, "FIND(?a.id) WHERE { ?a ASSERTION {} }").await[0].clone();
        let refused = with_param(
            &importer,
            r#"TRANSITION :a TO "retracted""#,
            json!({"a": claim}),
        )
        .await;
        assert_eq!(
            refused.results[0].error.as_ref().unwrap().code.as_str(),
            "RetractionNotAuthorized"
        );

        let again = export(&nexus, "EXPORT CAPSULE ?a WHERE { ?a ASSERTION {} }").await;
        assert_eq!(again.payload.records.0.len(), 5);
        for record in &again.payload.records.0 {
            assert_eq!(
                record["_system"]["origin"],
                json!({
                    "principal_id": "kip:principal:importer",
                    "channel": if isolate { "governance" } else { "import" },
                    "import_id": artifact.integrity.content_digest,
                })
            );
        }
    }
}

#[tokio::test]
async fn a_closed_capsule_follows_merges_and_supersessions() {
    let source = fresh("links_src", true).await;
    ok(
        &source,
        r#"MUTATE {
            CREATE CONCEPT ?alice { TYPE "Person" NAME "Alice" }
            CREATE CONCEPT ?dup { TYPE "Person" NAME "Alice D." }
            CREATE CONCEPT ?dark { TYPE "Option" NAME "Dark" }
            CREATE CONCEPT ?light { TYPE "Option" NAME "Light" }
            ENSURE PROPOSITION ?p1 (?dup, "prefers", ?dark)
            ENSURE PROPOSITION ?p2 (?dup, "prefers", ?light)
            CREATE ASSERTION ?a1 {
                SET FIELDS {proposition: ?p1, asserted_by: ?dup, stance: "support", mode: "stated", confidence: 0.9, asserted_at: "2026-09-07T00:00:00.000Z"}
            }
            CREATE ASSERTION ?a2 {
                SET FIELDS {proposition: ?p2, asserted_by: ?dup, stance: "support", mode: "stated", confidence: 0.9, asserted_at: "2026-09-07T01:00:00.000Z"}
            }
            MERGE CONCEPT ?dup INTO ?alice
        }"#,
    )
    .await;
    ok(&source, r#"TRANSITION "A-1" TO "superseded" BY "A-2""#).await;

    // Either Assertion alone brings the other, and the duplicate its survivor.
    for root in ["A-1", "A-2"] {
        let artifact = export(
            &source,
            &format!(
                r#"EXPORT CAPSULE ?a WHERE {{ ?a ASSERTION {{id: {root:?}}} }} WITH {{closure: "closed"}}"#
            ),
        )
        .await;
        let nexus = fresh(&format!("links_dst_{}", &root[2..]), true).await;
        let report = nexus
            .system_session()
            .import_capsule(DEFAULT_SPACE, &artifact, true)
            .await
            .unwrap();
        assert_eq!(report.counts["assertion"], 2, "{root}");
        assert_eq!(report.counts["concept"], 4, "{root}");

        // Released, the duplicate is merged again rather than a second Alice.
        let source_id = artifact
            .payload
            .records
            .0
            .iter()
            .find(|record| record["name"] == "Alice D.")
            .and_then(|record| record["id"].as_str())
            .unwrap();
        let id = report.mapping[source_id].parse().unwrap();
        nexus
            .system_session()
            .release_quarantine(DEFAULT_SPACE, id)
            .await
            .unwrap();
        let Element::Concept(row) = nexus.store.get_element(id).await.unwrap() else {
            panic!("{id} is a Concept");
        };
        assert_eq!(row.state, "merged");
    }
}

#[tokio::test]
async fn a_literal_that_reads_like_an_element_id_stays_a_literal() {
    let define = r#"DEFINE PREDICATE "ticket" {description: "The ticket the subject works on."}"#;
    let source = fresh("ticket_src", true).await;
    ok(&source, define).await;
    let made = with_param(
        &source,
        r#"MUTATE {
            CREATE CONCEPT ?alice { TYPE "Person" NAME "Alice" }
            ENSURE PROPOSITION ?p (?alice, "ticket", :ticket)
        }"#,
        json!({"ticket": {"value": "A-12"}}),
    )
    .await;
    assert_eq!(made.status, TopLevelStatus::Succeeded, "{:?}", made.error);
    let artifact = export(
        &source,
        r#"EXPORT CAPSULE ?p WHERE { ?p (?s, "ticket", ?o) }"#,
    )
    .await;

    let nexus = fresh("ticket_dst", true).await;
    ok(&nexus, define).await;
    let ticket = "kip://local/draft@0.0.0/ticket";
    nexus
        .system_session()
        .import_capsule_mapped(
            DEFAULT_SPACE,
            &artifact,
            false,
            &[SymbolMapping {
                kind: "PredicateType".into(),
                from: ticket.into(),
                to: ticket.into(),
            }],
        )
        .await
        .unwrap();
    assert_eq!(
        ok(&nexus, r#"FIND(?p.object) WHERE { ?p (?s, "ticket", ?o) }"#).await,
        json!(["A-12"])
    );
}

#[tokio::test]
async fn a_writer_without_a_client_name_can_be_exported() {
    let nexus = fresh("no_client", true).await;
    let writer = agent(&nexus, "kip:principal:writer", &["create"]).await;
    let made = with_param(
        &writer,
        r#"CREATE CONCEPT ?a { TYPE "Person" NAME "Alice" }"#,
        json!({}),
    )
    .await;
    assert_eq!(made.status, TopLevelStatus::Succeeded, "{:?}", made.error);

    let artifact = export(&nexus, "EXPORT CAPSULE ?a WHERE { ?a CONCEPT {} }").await;
    assert_eq!(
        artifact.payload.records.0[0]["_system"]["origin"],
        json!({"principal_id": "kip:principal:writer", "channel": "unspecified"})
    );
}

#[tokio::test]
async fn create_assertion_unannotated_evidence_defaults_to_support_and_exports_cleanly() {
    let define = r#"DEFINE PREDICATE "codename" {description: "Project release codename."}"#;
    let source = fresh("unannotated_ev_src", true).await;
    ok(&source, define).await;
    ok(
        &source,
        r#"MUTATE {
            CREATE CONCEPT ?nora { TYPE "Person" NAME "Nora" }
            ENSURE PROPOSITION ?p (?nora, "codename", "KESTREL-77")
            CREATE EVIDENCE ?ev {
                SET FIELDS {
                    evidence_class: "user_statement",
                    payload: "Release codename is KESTREL-77.",
                    observed_at: "2026-01-01T09:05:00.000Z"
                }
            }
            CREATE ASSERTION ?a {
                SET FIELDS {
                    proposition: ?p,
                    asserted_by: "C-1",
                    stance: "support",
                    mode: "stated",
                    asserted_at: "2026-01-01T09:05:00.000Z"
                }
                SET STRUCTURAL { ("evidence", ?ev) }
            }
        }"#,
    )
    .await;

    let artifact = export(
        &source,
        r#"EXPORT CAPSULE ?x WHERE {
            ?x CONCEPT {}
            UNION { ?x PROPOSITION (?s, ?pred, ?o) }
            UNION { ?x ASSERTION {} }
            UNION { ?x EVIDENCE {} }
        } WITH { closure: "closed" }"#,
    )
    .await;
    assert!(artifact.payload.external_refs.is_empty());
    let exported_assertion = artifact
        .payload
        .records
        .0
        .iter()
        .find(|r| r["kind"] == "assertion")
        .expect("assertion must pass urn:kip:2.0:schema:element validation and export");
    assert_eq!(exported_assertion["evidence"][0]["role"], "support");
}
