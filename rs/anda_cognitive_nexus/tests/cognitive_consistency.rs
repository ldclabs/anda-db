use anda_cognitive_nexus::{
    CognitiveNexus,
    nexus::DEFAULT_SPACE,
    profiles::{COGNITIVE_MEMORY, COGNITIVE_MEMORY_ID, COGNITIVE_MEMORY_VERSION},
    schema::{PackageState, SchemaLock, SchemaPackage, contracts},
};
use anda_db::database::{AndaDB, DBConfig};
use anda_kip::{Executor, Json, Request, TopLevelStatus};
use object_store::memory::InMemory;
use std::sync::Arc;

async fn fresh(name: &str) -> CognitiveNexus {
    let db = AndaDB::connect(
        Arc::new(InMemory::new()),
        DBConfig {
            name: name.into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let nexus = CognitiveNexus::connect(Arc::new(db)).await.unwrap();
    nexus
        .install_package(&SchemaPackage::parse(COGNITIVE_MEMORY).unwrap(), "test")
        .await
        .unwrap();
    let mut lock = SchemaLock::default();
    lock.packages
        .insert(COGNITIVE_MEMORY_ID.into(), COGNITIVE_MEMORY_VERSION.into());
    lock.states
        .insert(COGNITIVE_MEMORY_ID.into(), PackageState::Active);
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
    nexus
}
async fn run(nexus: &CognitiveNexus, command: &str, parameters: Json) -> anda_kip::Response {
    let mut request = Request::single(command);
    request.parameters = parameters.as_object().cloned();
    nexus
        .execute(
            anda_kip::parse_kip(command).unwrap(),
            &request,
            &request.operations[0],
        )
        .await
}
async fn ok(nexus: &CognitiveNexus, command: &str, parameters: Json) -> Json {
    let response = run(nexus, command, parameters).await;
    assert_eq!(
        response.status,
        TopLevelStatus::Succeeded,
        "{command}: {:?}",
        response.error
    );
    response.first_result().cloned().unwrap_or(Json::Null)
}
const SETUP: &str = r#"MUTATE {
 CREATE CONCEPT ?a { TYPE "Person" NAME "Ada" }
 CREATE CONCEPT ?p { TYPE "Option" NAME "tea" }
 ENSURE PROPOSITION ?claim (?a, "prefers", ?p)
 CREATE EVIDENCE ?source { SET FIELDS {evidence_class: "observation", payload: "source", observed_at: "2026-09-07T00:00:00.000Z", content_digest: "sha256:41cf6794ba4200b839c53531555f0f3998df4cbb01a4d5cb0b94e3ca5e23947d"} }
}"#;
const BELIEF: &str = r#"FIND(?b) WHERE { ?p PROPOSITION (id: "P-1") ?b BELIEF (?p) }"#;
const DERIVE: &str = r#"MUTATE {
 CREATE ASSERTION ?a { SET FIELDS {proposition: "P-1", asserted_by: "C-1", stance: "support", mode: "inferred", confidence: 0.9, asserted_at: "2026-09-07T00:00:00.000Z"} SET STRUCTURAL {("evidence", "E-1") {role: "support"}} }
 CREATE ACTIVITY ?work {
  SET FIELDS {activity_class: "semantic_consolidation", status: "completed"}
  SET FACET "DependencyBasis" {basis_seq: :seq, groups: [{role: "all_of", pins: [{id: "E-1", version: :version}]}], policy_basis: :basis}
  SET STRUCTURAL {("inputs", "E-1") ("outputs", ?a)}
 }
}"#;

#[tokio::test]
async fn derived_belief_checks_real_pins_before_maintenance() {
    let nexus = fresh("dependency_contract").await;
    ok(&nexus, SETUP, Json::Null).await;
    let capsule = ok(
        &nexus,
        "EXPORT CAPSULE ?c WHERE { ?c CONCEPT {name: \"Ada\"} }",
        Json::Null,
    )
    .await;
    contracts::validate_value(
        &serde_json::json!({"$ref":"urn:kip:2.0:schema:capsule"}),
        &capsule,
    )
    .unwrap();
    let basis = ok(&nexus, BELIEF, Json::Null).await[0]["basis"].clone();
    contracts::validate_value(
        &serde_json::json!({"$ref":"urn:kip:2.0:schema:projection#/$defs/ProjectionBasis"}),
        &basis,
    )
    .unwrap();
    let parameters = serde_json::json!({"seq":basis["snapshot_seq"], "basis":basis, "version":1});
    ok(&nexus, DERIVE, parameters).await;
    let full_capsule = ok(
        &nexus,
        "EXPORT CAPSULE ?a WHERE { ?a ASSERTION {} }",
        Json::Null,
    )
    .await;
    contracts::validate_value(
        &serde_json::json!({"$ref":"urn:kip:2.0:schema:capsule"}),
        &full_capsule,
    )
    .unwrap();
    let belief = ok(&nexus, BELIEF, Json::Null).await;
    assert_eq!(belief[0]["status"], "accepted");
    let activity = ok(
        &nexus,
        "FIND(?x._system.input_versions, ?x._system.output_versions) WHERE { ?x ACTIVITY {} }",
        Json::Null,
    )
    .await;
    assert_eq!(activity[0][0]["E-1"], 1);
    assert_eq!(activity[0][1]["A-1"], 1);
    ok(&nexus, "CREATE EVIDENCE ?replacement { SET FIELDS {evidence_class: \"observation\", payload: \"corrected\"} }", Json::Null).await;
    ok(
        &nexus,
        "TRANSITION \"E-1\" TO \"corrected\" BY \"E-2\"",
        Json::Null,
    )
    .await;
    let validity = ok(
        &nexus,
        "FIND(?a._system.dependency_validity) WHERE { ?a ASSERTION {} }",
        Json::Null,
    )
    .await;
    assert_eq!(validity[0]["status"], "needs_review");
    assert_eq!(validity[0]["action_eligible"], false);
    assert_ne!(
        ok(&nexus, BELIEF, Json::Null).await[0]["status"],
        "accepted"
    );
}

#[tokio::test]
async fn false_read_pins_are_refused_without_partial_writes() {
    let nexus = fresh("bad_dependency_pin").await;
    ok(&nexus, SETUP, Json::Null).await;
    let basis = ok(&nexus, BELIEF, Json::Null).await[0]["basis"].clone();
    let response = run(
        &nexus,
        DERIVE,
        serde_json::json!({"seq":basis["snapshot_seq"], "basis":basis, "version":99}),
    )
    .await;
    assert_eq!(response.status, TopLevelStatus::Failed);
    assert_eq!(
        ok(&nexus, "FIND(?a) WHERE { ?a ASSERTION {} }", Json::Null).await,
        serde_json::json!([])
    );
}

#[test]
fn activation_verifies_schema_resource_closure_even_after_a_warm_cache() {
    let package = SchemaPackage::parse(COGNITIVE_MEMORY).unwrap();
    contracts::verify_artifact(&package.artifact().unwrap()).unwrap();
    contracts::validate_package(&package).unwrap();
    let mut value: Json = serde_json::from_str(COGNITIVE_MEMORY).unwrap();
    value["manifest"]["validation_schemas"]
        .as_array_mut()
        .unwrap()
        .retain(|p| p["id"] != "urn:kip:2.0:schema:common");
    let incomplete = SchemaPackage::parse(&value.to_string()).unwrap();
    assert!(contracts::validate_package(&incomplete).is_err());
    value["manifest"]["validation_schemas"][0]["content_digest"] =
        Json::String(format!("sha256:{}", "0".repeat(64)));
    assert_eq!(
        contracts::validate_package(&SchemaPackage::parse(&value.to_string()).unwrap())
            .unwrap_err()
            .name(),
        "DigestMismatch"
    );
}

#[tokio::test]
async fn an_unchanged_any_of_alternative_keeps_a_derivation_current() {
    let nexus = fresh("any_of_contract").await;
    ok(&nexus, SETUP, Json::Null).await;
    ok(&nexus, "CREATE EVIDENCE ?second { SET FIELDS {evidence_class: \"observation\", payload: \"independent\"} }", Json::Null).await;
    let basis = ok(&nexus, BELIEF, Json::Null).await[0]["basis"].clone();
    let parameters = serde_json::json!({"seq":basis["snapshot_seq"], "basis":basis});
    ok(&nexus, r#"MUTATE {
        CREATE CONCEPT ?summary {TYPE "Insight" SET ATTRIBUTES {summary: "supported by either independent source"}}
        CREATE ACTIVITY ?work {
            SET FIELDS {activity_class: "semantic_consolidation", status: "completed"}
            SET FACET "DependencyBasis" {basis_seq: :seq, policy_basis: :basis, groups: [{role: "any_of", pins: [{id:"E-1",version:1},{id:"E-2",version:1}]}]}
            SET STRUCTURAL {("inputs", "E-1") ("inputs", "E-2") ("outputs", ?summary)}
        }
    }"#, parameters).await;
    ok(&nexus, "CREATE EVIDENCE ?replacement { SET FIELDS {evidence_class: \"observation\", payload: \"correction\"} }", Json::Null).await;
    ok(
        &nexus,
        "TRANSITION \"E-1\" TO \"corrected\" BY \"E-3\"",
        Json::Null,
    )
    .await;
    let status = ok(
        &nexus,
        r#"FIND(?c._system.dependency_validity.status) WHERE {?c CONCEPT {type:"Insight"}}"#,
        Json::Null,
    )
    .await;
    assert_eq!(status, serde_json::json!(["current"]));
}

#[tokio::test]
async fn terminal_audits_cannot_acquire_a_retrospective_read_contract() {
    let nexus = fresh("terminal_dependency").await;
    ok(&nexus, SETUP, Json::Null).await;
    ok(&nexus, r#"CREATE ACTIVITY ?audit {SET FIELDS {activity_class:"semantic_consolidation",status:"completed"} SET STRUCTURAL {("inputs","E-1") ("outputs","C-1")}}"#, Json::Null).await;
    let basis = ok(&nexus, BELIEF, Json::Null).await[0]["basis"].clone();
    let response = run(&nexus, r#"UPDATE "X-1" SET FACET "DependencyBasis" {basis_seq: :seq, policy_basis: :basis, groups: [{role:"all_of",pins:[{id:"E-1",version:1}]}]}"#, serde_json::json!({"seq":basis["snapshot_seq"],"basis":basis})).await;
    assert_eq!(response.error.unwrap().code.as_str(), "ImmutableField");
}

#[tokio::test]
async fn selection_dependencies_invalidate_on_new_opposition_and_new_blocker() {
    let nexus = fresh("selection_dependency_queries").await;
    ok(
        &nexus,
        r#"MUTATE {
            CREATE CONCEPT ?svc { TYPE "Person" NAME "ReleaseLead" }
            CREATE CONCEPT ?ok_val { TYPE "Option" NAME "healthy" }
            CREATE CONCEPT ?ops { TYPE "Person" NAME "Ops" }
            CREATE CONCEPT ?sec { TYPE "Person" NAME "Sec" }
            ENSURE PROPOSITION ?health (?svc, "prefers", ?ok_val)
            CREATE EVIDENCE ?ev1 { SET FIELDS {evidence_class: "observation", payload: "health green", observed_at: "2026-09-07T00:00:00.000Z"} }
            CREATE ASSERTION ?a1 { SET FIELDS {proposition: ?health, asserted_by: ?ops, stance: "support", mode: "stated", confidence: 0.9, asserted_at: "2026-09-07T00:00:00.000Z"} SET STRUCTURAL {("evidence", ?ev1) {role: "support"}} }
        }"#,
        Json::Null,
    )
    .await;

    let health_cmd = r#"FIND(?b.status) WHERE { ?p PROPOSITION (id: "P-1") ?b BELIEF (?p) }"#;
    let blocker_cmd = r#"FIND(?c.id) WHERE { ?c CONCEPT {type: "Commitment"} FILTER(?c.attributes.status == "blocked") }"#;
    let health_rows = ok(&nexus, health_cmd, Json::Null).await;
    assert_eq!(health_rows, serde_json::json!(["accepted"]));
    let blocker_rows = ok(&nexus, blocker_cmd, Json::Null).await;
    assert_eq!(blocker_rows, serde_json::json!([]));
    let basis = ok(
        &nexus,
        r#"FIND(?b) WHERE { ?p PROPOSITION (id: "P-1") ?b BELIEF (?p) }"#,
        Json::Null,
    )
    .await[0]["basis"]
        .clone();

    let health_selector = nexus
        .system_session()
        .put_artifact(
            DEFAULT_SPACE,
            serde_json::json!({"command": health_cmd}),
            vec![],
        )
        .await
        .unwrap();
    let blocker_selector = nexus
        .system_session()
        .put_artifact(
            DEFAULT_SPACE,
            serde_json::json!({"command": blocker_cmd}),
            vec![],
        )
        .await
        .unwrap();
    let basis_after = ok(
        &nexus,
        r#"FIND(?b) WHERE { ?p PROPOSITION (id: "P-1") ?b BELIEF (?p) }"#,
        Json::Null,
    )
    .await[0]["basis"]
        .clone();
    let auth_view = basis_after["authorization_view"]
        .as_str()
        .unwrap()
        .to_string();
    let queries = serde_json::json!([
        {
            "kind": "belief",
            "selector": health_selector,
            "result_digest": contracts::digest(&health_rows).unwrap(),
            "change_token": format!("seq:{}", basis_after["snapshot_seq"]),
            "expectation": "accepted",
            "authorization_view": auth_view,
        },
        {
            "kind": "query",
            "selector": blocker_selector,
            "result_digest": contracts::digest(&blocker_rows).unwrap(),
            "change_token": format!("seq:{}", basis_after["snapshot_seq"]),
            "expectation": "empty",
            "authorization_view": auth_view,
        }
    ]);
    let mut policy_basis = basis_after.clone();
    policy_basis["next_invalid_at"] = serde_json::json!("2030-01-01T00:00:00.000Z");

    ok(
        &nexus,
        r#"MUTATE {
            CREATE CONCEPT ?rec { TYPE "Insight" NAME "deploy-ok" SET ATTRIBUTES {summary: "Safe to deploy release-42"} }
            CREATE ACTIVITY ?derive {
                SET FIELDS {activity_class: "semantic_consolidation", status: "completed"}
                SET FACET "DependencyBasis" {
                    basis_seq: :seq,
                    groups: [{role: "all_of", pins: [{id: "A-1", version: 1}]}],
                    queries: :queries,
                    policy_basis: :basis
                }
                SET STRUCTURAL {("inputs", "A-1") ("outputs", ?rec)}
            }
        }"#,
        serde_json::json!({
            "seq": basis_after["snapshot_seq"],
            "basis": policy_basis,
            "queries": queries,
        }),
    )
    .await;

    // Initially current (both query dependencies hold and before next_invalid_at).
    let initial = ok(
        &nexus,
        r#"FIND(?c._system.dependency_validity.status) WHERE { ?c CONCEPT {name: "deploy-ok"} }"#,
        Json::Null,
    )
    .await;
    assert_eq!(initial, serde_json::json!(["current"]));

    // At or past next_invalid_at -> needs_review.
    let after_boundary = ok(
        &nexus,
        r#"FIND(?c._system.dependency_validity.status) WHERE { ?c CONCEPT {name: "deploy-ok"} } FOR TIME "2030-01-01T00:00:00.000Z""#,
        Json::Null,
    )
    .await;
    assert_eq!(after_boundary, serde_json::json!(["needs_review"]));

    // Add a new blocker Commitment without touching A-1.
    ok(
        &nexus,
        r#"CREATE CONCEPT ?blk { TYPE "Commitment" NAME "security-hold" SET ATTRIBUTES {summary: "CVE open", status: "blocked"} }"#,
        Json::Null,
    )
    .await;
    let after_blocker = ok(
        &nexus,
        r#"FIND(?c._system.dependency_validity.status) WHERE { ?c CONCEPT {name: "deploy-ok"} }"#,
        Json::Null,
    )
    .await;
    assert_eq!(after_blocker, serde_json::json!(["needs_review"]));

    // Clear the blocker so the recommendation becomes current again, then add a new opposing Assertion on P-1.
    ok(
        &nexus,
        r#"UPDATE ?blk SET ATTRIBUTES {status: "fulfilled"} WHERE { ?blk CONCEPT {name: "security-hold"} }"#,
        Json::Null,
    )
    .await;
    assert_eq!(
        ok(
            &nexus,
            r#"FIND(?c._system.dependency_validity.status) WHERE { ?c CONCEPT {name: "deploy-ok"} }"#,
            Json::Null,
        )
        .await,
        serde_json::json!(["current"])
    );

    ok(
        &nexus,
        r#"MUTATE {
            CREATE EVIDENCE ?ev2 { SET FIELDS {evidence_class: "observation", payload: "canary failed", observed_at: "2026-09-07T01:00:00.000Z"} }
            CREATE ASSERTION ?opp { SET FIELDS {proposition: "P-1", asserted_by: "C-4", stance: "reject", mode: "stated", confidence: 0.95, asserted_at: "2026-09-07T01:00:00.000Z"} SET STRUCTURAL {("evidence", ?ev2) {role: "support"}} }
        }"#,
        Json::Null,
    )
    .await;
    let after_opposition = ok(
        &nexus,
        r#"FIND(?c._system.dependency_validity.status) WHERE { ?c CONCEPT {name: "deploy-ok"} }"#,
        Json::Null,
    )
    .await;
    assert_eq!(after_opposition, serde_json::json!(["needs_review"]));

    // Pinned positive Assertion A-1 itself stayed unchanged at version 1.
    let a1_version = ok(
        &nexus,
        r#"FIND(?a._system.version, ?a.lifecycle.status) WHERE { ?a ASSERTION {id: "A-1"} }"#,
        Json::Null,
    )
    .await;
    assert_eq!(a1_version, serde_json::json!([[1, "active"]]));
    let _ = basis;
}

#[tokio::test]
async fn a_derivation_over_an_include_option_is_not_current_without_it() {
    // §21.12: the option leaves the policy its name, so the basis is what tells
    // the two reads apart.
    let nexus = fresh("dependency_include").await;
    ok(&nexus, SETUP, Json::Null).await;
    ok(
        &nexus,
        r#"CREATE ASSERTION ?a {
            SET FIELDS {proposition: "P-1", asserted_by: "C-1", stance: "support", mode: "hypothetical", confidence: 0.9, asserted_at: "2026-09-07T00:00:00.000Z"}
            SET STRUCTURAL {("evidence", "E-1") {role: "support"}}
        }"#,
        Json::Null,
    )
    .await;
    let wide = "WITH EPISTEMIC {include_hypothetical: true}";
    let belief = ok(&nexus, &format!("{BELIEF} {wide}"), Json::Null).await[0].clone();
    assert_eq!(belief["status"], "accepted");
    ok(
        &nexus,
        r#"MUTATE {
            CREATE CONCEPT ?i { TYPE "Insight" NAME "likes tea" SET ATTRIBUTES {summary: "Ada likes tea"} }
            CREATE ACTIVITY ?work {
                SET FIELDS {activity_class: "semantic_consolidation", status: "completed"}
                SET FACET "DependencyBasis" {basis_seq: :seq, groups: [{role: "all_of", pins: [{id: "A-1", version: 1}]}], policy_basis: :basis}
                SET STRUCTURAL {("inputs", "A-1") ("outputs", ?i)}
            }
        }"#,
        serde_json::json!({"seq": belief["basis"]["snapshot_seq"], "basis": belief["basis"]}),
    )
    .await;

    let status =
        r#"FIND(?c._system.dependency_validity.status) WHERE { ?c CONCEPT {name: "likes tea"} }"#;
    // A read that admits as much, or more, still holds it.
    let wider = "WITH EPISTEMIC {include_hypothetical: true, include_imported: true}";
    for options in [wide, wider] {
        assert_eq!(
            ok(&nexus, &format!("{status} {options}"), Json::Null).await,
            serde_json::json!(["current"])
        );
    }
    assert_eq!(
        ok(&nexus, status, Json::Null).await,
        serde_json::json!(["needs_review"])
    );
}
