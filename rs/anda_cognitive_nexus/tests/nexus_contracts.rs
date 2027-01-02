use anda_cognitive_nexus::{
    CognitiveNexus,
    governance::{
        AuthContext,
        rows::{AuthorityConstraints, AuthorityScope},
        store::{GrantDraft, PrincipalDraft},
    },
    nexus::DEFAULT_SPACE,
    profiles::{COGNITIVE_MEMORY, COGNITIVE_MEMORY_ID, COGNITIVE_MEMORY_VERSION},
    schema::{PackageState, SchemaLock, SchemaPackage, contracts},
    store::{Element, control::CommitPlan, rows::CommitLogRow, space::JournalEntry},
};
use anda_db::database::{AndaDB, DBConfig};
use anda_kip::{Executor, Json, Request, TopLevelStatus};
use object_store::memory::InMemory;
use serde_json::json;
use std::sync::Arc;

async fn fresh(name: &str) -> (CognitiveNexus, Arc<AndaDB>) {
    let db = Arc::new(
        AndaDB::connect(
            Arc::new(InMemory::new()),
            DBConfig {
                name: name.into(),
                ..Default::default()
            },
        )
        .await
        .unwrap(),
    );
    let nexus = CognitiveNexus::connect(db.clone()).await.unwrap();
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
    (nexus, db)
}
async fn run(n: &CognitiveNexus, command: &str, parameters: Json) -> anda_kip::Response {
    let mut r = Request::single(command);
    r.parameters = parameters.as_object().cloned();
    n.execute(anda_kip::parse_kip(command).unwrap(), &r, &r.operations[0])
        .await
}
async fn ok(n: &CognitiveNexus, command: &str, p: Json) -> Json {
    let r = run(n, command, p).await;
    assert_eq!(
        r.status,
        TopLevelStatus::Succeeded,
        "{command}: {:?}",
        r.error
    );
    r.first_result().cloned().unwrap_or(Json::Null)
}
const SETUP: &str = r#"MUTATE {
CREATE CONCEPT ?a {TYPE "Person" NAME "Ada"}
CREATE CONCEPT ?b {TYPE "Option" NAME "tea"}
ENSURE PROPOSITION ?p (?a,"prefers",?b)
CREATE EVIDENCE ?e { SET FIELDS {evidence_class:"observation",payload:"material"} }
}"#;
const BELIEF: &str = r#"FIND(?b) WHERE { ?p PROPOSITION (id:"P-1") ?b BELIEF (?p) }"#;
const DERIVE: &str = r#"MUTATE {
CREATE ASSERTION ?a {SET FIELDS {proposition:"P-1",asserted_by:"C-1",mode:"inferred",stance:"support",confidence:0.9,asserted_at:"2026-01-01T00:00:00.000Z"}}
CREATE ACTIVITY ?work {SET FIELDS {activity_class:"semantic_consolidation",status:"completed"}
 SET FACET "DependencyBasis" {basis_seq: :seq,groups:[{role:"all_of",pins:[{id:"C-1",version:1}]}],policy_basis: :basis}
 SET STRUCTURAL {("inputs","C-1") ("outputs",?a)} }
}"#;

#[tokio::test]
async fn revalidation_binds_exact_version_and_preserves_assertion_premises() {
    let (n, _) = fresh("revalidation").await;
    ok(&n, SETUP, Json::Null).await;
    let b = ok(&n, BELIEF, Json::Null).await[0]["basis"].clone();
    ok(&n, DERIVE, json!({"seq":b["snapshot_seq"],"basis":b})).await;
    ok(
        &n,
        r#"UPDATE "C-1" SET FIELDS {name:"Ada Lovelace"}"#,
        Json::Null,
    )
    .await;
    let b = ok(&n, BELIEF, Json::Null).await;
    assert_ne!(b[0]["status"], "accepted");
    let b = b[0]["basis"].clone();
    let validation = r#"CREATE ACTIVITY ?v {SET FIELDS {activity_class:"dependency_validation",status:"completed"}
      SET FACET "DependencyBasis" {basis_seq: :seq,groups:[{role:"all_of",pins:[{id: :source,version: :version}]}],policy_basis: :basis}
      SET STRUCTURAL {("inputs",:source) ("outputs","A-1")} }"#;
    let bad = run(
        &n,
        validation,
        json!({"seq":b["snapshot_seq"],"basis":b,"source":"C-2","version":1}),
    )
    .await;
    assert_eq!(bad.status, TopLevelStatus::Failed);
    ok(
        &n,
        validation,
        json!({"seq":b["snapshot_seq"],"basis":b,"source":"C-1","version":2}),
    )
    .await;
    assert_eq!(ok(&n, BELIEF, Json::Null).await[0]["status"], "accepted");
}

#[tokio::test]
async fn historical_projection_uses_retained_trust_and_policy() {
    let (n, _) = fresh("control_history").await;
    ok(&n, SETUP, Json::Null).await;
    ok(&n,r#"CREATE ASSERTION ?a { SET FIELDS {proposition:"P-1",asserted_by:"C-1",mode:"stated",stance:"support",confidence:0.9} }"#,Json::Null).await;
    let seq = n.store.get_space(DEFAULT_SPACE).await.unwrap().seq;
    n.system_session()
        .set_trust(
            DEFAULT_SPACE,
            1,
            std::collections::BTreeMap::from([("C-1".into(), 0.0)]),
            1.0,
        )
        .await
        .unwrap();
    assert_ne!(ok(&n, BELIEF, Json::Null).await[0]["status"], "accepted");
    let past = ok(&n, &format!("{BELIEF} AS OF SEQ {seq}"), Json::Null).await;
    assert_eq!(past[0]["status"], "accepted");
    assert_ne!(
        past[0]["basis"]["trust_version"],
        ok(&n, BELIEF, Json::Null).await[0]["basis"]["trust_version"]
    );
    let page = n
        .system_session()
        .change_page(DEFAULT_SPACE, seq, 100)
        .await
        .unwrap();
    assert_eq!(page["coverage"]["complete"], true);
    assert!(page["changes"].as_array().unwrap().iter().any(|e| {
        e["control_changes"]
            .as_array()
            .is_some_and(|cs| cs.iter().any(|c| c["kind"] == "trust"))
    }));
}

#[tokio::test]
async fn identity_withdrawal_restores_source_and_preserves_history() {
    let (n, _) = fresh("identity_withdrawal").await;
    ok(&n, SETUP, Json::Null).await;
    ok(
        &n,
        r#"CREATE CONCEPT ?alias {TYPE "Person" NAME "A. Lovelace"}"#,
        Json::Null,
    )
    .await;
    ok(&n, r#"MERGE CONCEPT "C-3" INTO "C-1""#, Json::Null).await;
    let seq = n.store.get_space(DEFAULT_SPACE).await.unwrap().seq;
    let decision = format!("identity:{DEFAULT_SPACE}#{seq}:C-3");
    ok(
        &n,
        r#"ASSERT (:a,"prefers",:b) { by: :actor,mode:"stated" }"#,
        json!({"a":"C-3","b":"C-2","actor":"C-1"}),
    )
    .await;
    let repaired = n
        .system_session()
        .withdraw_identity(DEFAULT_SPACE, &decision, seq, vec!["E-1".into()])
        .await
        .unwrap();
    assert!(repaired["identity_version"].as_u64().unwrap() > seq);
    let Element::Concept(source) = n.store.get_element("C-3".parse().unwrap()).await.unwrap()
    else {
        panic!()
    };
    assert!(source.merged_into.is_empty());
    let Element::Concept(past) = n
        .store
        .element_at(DEFAULT_SPACE, "C-3".parse().unwrap(), seq)
        .await
        .unwrap()
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(past.merged_into, "C-1");
    assert_eq!(
        n.system_session()
            .read_control(DEFAULT_SPACE, &decision, Some(seq))
            .await
            .unwrap()
            .unwrap()
            .value["status"],
        "active"
    );
    assert!(
        n.system_session()
            .withdraw_identity(DEFAULT_SPACE, &decision, seq, vec!["E-1".into()])
            .await
            .is_err()
    );
}

#[tokio::test]
async fn revision_selection_and_unguarded_standing_changes() {
    let (n, _) = fresh("skill_revision_contract").await;
    let behavior = json!({"task_family":"test","procedure":"verify before act"});
    let digest = contracts::digest(&behavior).unwrap();
    let create = r#"MUTATE {
      CREATE CONCEPT ?skill {TYPE "Skill" NAME "verify" SET ATTRIBUTES {skill_class:"workflow",summary:"verify",status:"proposed"} SET STRUCTURAL {("current_revision",?revision)} }
      CREATE CONCEPT ?revision {TYPE "SkillRevision" SET ATTRIBUTES {task_family:"test",procedure:"verify before act",behavior_digest: :digest} SET STRUCTURAL {("revision_of",?skill)} }
    }"#;
    ok(&n, create, json!({"digest":digest})).await;
    assert_eq!(
        run(
            &n,
            r#"UPDATE "C-1" SET ATTRIBUTES {status:"adopted"}"#,
            Json::Null
        )
        .await
        .status,
        TopLevelStatus::Failed
    );
    let skill = n.store.get_element("C-1".parse().unwrap()).await.unwrap();
    assert_eq!(
        anda_cognitive_nexus::view::render(&skill)["attributes"]["status"],
        "proposed"
    );
    assert_eq!(
        run(
            &n,
            r#"UPDATE "C-2" SET ATTRIBUTES {procedure:"changed"}"#,
            Json::Null
        )
        .await
        .status,
        TopLevelStatus::Failed
    );
}

#[tokio::test]
async fn trial_entry_and_guarded_verdict_are_usable_without_a_brain_process() {
    use anda_kip::cognitive::{EvaluationPolicy, ObserverControl};
    let (n, _) = fresh("local_learning_flow").await;
    ok(&n, SETUP, Json::Null).await;
    let behavior = json!({"task_family":"test","procedure":"verify"});
    ok(&n,r#"MUTATE {
        CREATE CONCEPT ?s {TYPE "Skill" SET ATTRIBUTES {skill_class:"workflow",summary:"verify",status:"proposed"} SET STRUCTURAL {("current_revision",?r)}}
        CREATE CONCEPT ?r {TYPE "SkillRevision" SET ATTRIBUTES {task_family:"test",procedure:"verify",behavior_digest: :digest} SET STRUCTURAL {("revision_of",?s)}}
    }"#,json!({"digest":contracts::digest(&behavior).unwrap()})).await;
    let s = n.system_session();
    let rule = json!({"engine":"kip:binary-stratified-v1"});
    let parameters = json!({"alpha":0.05});
    let rule_pin = s
        .put_artifact(DEFAULT_SPACE, rule.clone(), vec![])
        .await
        .unwrap();
    let parameter_pin = s
        .put_artifact(DEFAULT_SPACE, parameters.clone(), vec![])
        .await
        .unwrap();
    let observers = vec![ObserverControl {
        principal_id: "independent-instrument".into(),
        configuration_digest: contracts::digest(&json!({"instrument":"test"})).unwrap(),
        control_domain: "independent-operator".into(),
    }];
    let observer_digest = contracts::digest(&serde_json::to_value(&observers).unwrap()).unwrap();
    let policy = s
        .set_evaluation_policy(
            DEFAULT_SPACE,
            0,
            EvaluationPolicy {
                id: "test-learning".into(),
                version: "1".into(),
                allowed_rules: vec![rule_pin.content_digest.clone()],
                allowed_parameters: vec![parameter_pin.content_digest.clone()],
                observers,
                observer_control_digest: observer_digest.clone(),
                minimum_independent_attempts: 2,
                allow_same_principal_observer: false,
                retain_adoption_on_insufficient: true,
            },
        )
        .await
        .unwrap();
    let basis = ok(&n, BELIEF, Json::Null).await[0]["basis"].clone();
    let replay=s.put_artifact(DEFAULT_SPACE,json!({"rule":rule,"parameters":parameters,"basis":basis,"baseline_attempts":{},"baseline_outcomes":{}}),vec!["C-4".into()]).await.unwrap();
    let trial = json!({"revision_refs":["C-4"],"basis":basis,"rule":rule_pin,"parameters":parameter_pin,"baseline_attempt_refs":[],"baseline_outcome_refs":[],"comparability":{"method":"stratified","environment_digest":contracts::digest(&json!({})).unwrap(),"strata_weights":{"all":1.0},"metric":"success","minimum_effect":0.0,"uncertainty_rule":"hoeffding","missingness_policy":"count_as_failure","observer_control_digest":observer_digest,"sampling_unit":"attempt","correlation_policy":"independent"},"quota":2,"observation_window":"one_action","replay_artifact":replay,"evaluation_policy":{"id":"test-learning","version":"1","content_digest":contracts::digest(&policy.value).unwrap()}});
    let result=ok(&n,&format!(r#"CREATE ACTIVITY ?trial {{SET FIELDS {{activity_class:"trial_open",status:"completed"}} SET FACET "TrialRecord" {trial} SET STRUCTURAL {{("inputs","C-4")}}}}"#),Json::Null).await;
    let trial_ref = result["handles"]["trial"].as_str().unwrap().to_string();
    let replay=s.put_artifact(DEFAULT_SPACE,json!({"rule":rule,"parameters":parameters,"trial_record":trial,"attempts":{},"outcomes":{}}),vec!["C-4".into(),trial_ref.clone()]).await.unwrap();
    let evaluation = json!({"trial_ref":trial_ref,"revision_refs":["C-4"],"from_status":"proposed","to_status":"trialed","rule_digest":rule_pin.content_digest,"parameters_digest":parameter_pin.content_digest,"cutoff":anda_cognitive_nexus::time::now(),"attempt_refs":[],"outcome_refs":[],"excluded_samples":[],"missing_attempt_refs":[],"comparison":{"status":"insufficient","effect":null,"uncertainty":{"method":"hoeffding","alpha":0.05}},"replay_artifact":replay});
    let mutation = format!(
        r#"MUTATE {{
        CREATE ACTIVITY ?verdict {{SET FIELDS {{activity_class:"lifecycle_verdict",status:"completed"}} SET FACET "EvaluationRecord" {evaluation} SET STRUCTURAL {{("inputs","C-4") ("inputs","{trial_ref}") ("outputs","C-3")}}}}
        UPDATE "C-3" SET ATTRIBUTES {{status:"trialed"}} SET STRUCTURAL {{("current_trial","{trial_ref}") ("current_evaluation",?verdict)}} EXPECT VERSION 1
    }}"#
    );
    ok(&n, &mutation, Json::Null).await;
    let skill = n.store.get_element("C-3".parse().unwrap()).await.unwrap();
    let v = anda_cognitive_nexus::view::render(&skill);
    assert_eq!(v["attributes"]["status"], "trialed");
    let pointer = |name: &str| {
        v["structural"][format!("kip://profiles/cognitive-memory@2.0.0/{name}")][0]
            .as_str()
            .map(str::to_string)
            .or_else(|| {
                v["structural"][format!("kip://profiles/cognitive-memory@2.0.0/{name}")][0]["id"]
                    .as_str()
                    .map(str::to_string)
            })
            .unwrap()
    };
    assert!(pointer("current_evaluation").starts_with("X-"));
    assert_eq!(pointer("current_trial"), trial_ref);
    // GradingState is a computed view of that evaluation (§18.2): a write
    // to it is refused rather than kept as a second copy.
    let refused = run(
        &n,
        r#"UPDATE "C-3" SET FACET "GradingState" {success_count:99} EXPECT VERSION 2"#,
        Json::Null,
    )
    .await;
    assert_eq!(refused.status, TopLevelStatus::Failed);
    // And a lifecycle pointer never moves outside a verdict transaction.
    let moved = run(
        &n,
        &format!(
            r#"UPDATE "C-3" UNSET STRUCTURAL {{("current_trial","{trial_ref}")}} EXPECT VERSION 2"#
        ),
        Json::Null,
    )
    .await;
    assert_eq!(moved.status, TopLevelStatus::Failed);
}

#[tokio::test]
async fn task_leases_and_watch_generations_are_persistent_cas() {
    let (n, db) = fresh("durable_primitives").await;
    ok(&n, SETUP, Json::Null).await;
    ok(&n,r#"MUTATE {
      CREATE CONCEPT ?task {TYPE "SleepTask" SET ATTRIBUTES {task_class:"review_skill",summary:"review",status:"pending"}}
      CREATE CONCEPT ?watch {TYPE "Watch" SET ATTRIBUTES {watch_class:"delta",summary:"name change",condition:{element:"C-1",ops:["update"],touched:["fields.name"]},status:"disarmed"}}
    }"#,Json::Null).await;
    let leased = n
        .system_session()
        .lease_task(DEFAULT_SPACE, "C-3", 1, "2099-01-01T00:00:00.000Z")
        .await
        .unwrap();
    assert_eq!(leased["lease"]["fencing_token"], 1);
    assert!(
        n.system_session()
            .lease_task(DEFAULT_SPACE, "C-3", 1, "2099-02-01T00:00:00.000Z")
            .await
            .is_err()
    );
    n.system_session()
        .arm_watch(DEFAULT_SPACE, "C-4", 1)
        .await
        .unwrap();
    assert_eq!(
        run(
            &n,
            r#"UPDATE "C-4" SET ATTRIBUTES {status:"fired"} EXPECT VERSION 2"#,
            Json::Null
        )
        .await
        .status,
        TopLevelStatus::Failed,
        "ordinary KML cannot fire a Watch"
    );
    n.system_session()
        .put_artifact(
            DEFAULT_SPACE,
            json!({"retained":"watch-independent"}),
            vec!["E-1".into()],
        )
        .await
        .unwrap();
    ok(
        &n,
        r#"UPDATE "C-1" SET FIELDS {name:"Ada Byron"}"#,
        Json::Null,
    )
    .await;
    let restarted = CognitiveNexus::connect(db).await.unwrap();
    let fired = restarted
        .system_session()
        .advance_watch(DEFAULT_SPACE, "C-4", 2, 1, 100)
        .await
        .unwrap();
    assert_eq!(fired["status"], "fired");
    restarted
        .system_session()
        .arm_watch(DEFAULT_SPACE, "C-4", 3)
        .await
        .unwrap();
    assert!(
        restarted
            .system_session()
            .advance_watch(DEFAULT_SPACE, "C-4", 4, 1, 100)
            .await
            .is_err()
    );
    assert_eq!(
        run(
            &restarted,
            r#"UPDATE "C-3" SET ATTRIBUTES {status:"completed"}"#,
            Json::Null
        )
        .await
        .status,
        TopLevelStatus::Failed
    );
    ok(
        &restarted,
        r#"UPDATE "C-3" SET ATTRIBUTES {status:"completed"} EXPECT VERSION 2"#,
        Json::Null,
    )
    .await;
}

#[tokio::test]
async fn lease_expiry_compares_instants_and_persists_utc() {
    let (n, _) = fresh("offset_lease_expiry").await;
    ok(&n, r#"CREATE CONCEPT ?task {TYPE "SleepTask" SET ATTRIBUTES {task_class:"review_skill",summary:"action",status:"pending"}}"#, Json::Null).await;
    let now = jiff::Timestamp::now();
    let expires = (now + jiff::SignedDuration::from_hours(1))
        .strftime("%Y-%m-%dT%H:%M:%S%.3f+02:00")
        .to_string();
    assert!(expires.parse::<jiff::Timestamp>().unwrap() < now);
    assert_eq!(
        run(
            &n,
            &format!(r#"UPDATE "C-1" SET ATTRIBUTES {{status:"running"}} SET FACET "LeaseState" {{owner:"kip:principal:system",fencing_token:1,attempt_count:1,expires_at:"{expires}"}} EXPECT VERSION 1"#),
            Json::Null,
        )
        .await
        .status,
        TopLevelStatus::Failed
    );
    assert_eq!(
        n.system_session()
            .lease_task(DEFAULT_SPACE, "C-1", 1, "2099-01-01T02:00:00.000+02:00")
            .await
            .unwrap_err()
            .name(),
        "ConstraintViolation"
    );
    let future = n
        .system_session()
        .lease_task(DEFAULT_SPACE, "C-1", 1, "2099-01-01T00:00:00.000Z")
        .await
        .unwrap();
    assert_eq!(future["lease"]["expires_at"], "2099-01-01T00:00:00.000Z");
}

#[tokio::test]
async fn reference_audit_is_scoped_to_each_write_and_current_visibility() {
    let (n, _) = fresh("reference_audit_visibility").await;
    ok(&n, SETUP, Json::Null).await;
    ok(
        &n,
        r#"MUTATE {
          CREATE CONCEPT ?public {TYPE "Person" NAME "Public"}
          ASSERT (:private,"prefers",:value) {by: :private,mode:"stated"}
          CREATE ACTIVITY ?audit {SET FIELDS {activity_class:"audit",status:"completed"} SET STRUCTURAL {("inputs",:private)}}
        }"#,
        json!({"private":"C-1","value":"C-2"}),
    )
    .await;
    let public_audit = ok(
        &n,
        r#"FIND(?c._system.input_references) WHERE {?c CONCEPT {id:"C-3"}}"#,
        Json::Null,
    )
    .await;
    assert!(!public_audit.to_string().contains("C-1"));

    n.governance()
        .ensure_principal(PrincipalDraft {
            principal_id: "kip:principal:limited".into(),
            principal_class: "agent".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    n.governance()
        .create_grant(
            GrantDraft {
                space_id: DEFAULT_SPACE.into(),
                grantee_principal: "kip:principal:limited".into(),
                actions: vec!["read".into()],
                scope: AuthorityScope {
                    elements: vec!["X-1".into()],
                    ..Default::default()
                },
                constraints: AuthorityConstraints {
                    fields: vec!["_system".into()],
                    ..Default::default()
                },
                ..Default::default()
            },
            "kip:principal:system",
        )
        .await
        .unwrap();
    let reader = n.session(AuthContext::principal("kip:principal:limited"));
    let command = r#"FIND(?x._system.input_references) WHERE {?x ACTIVITY {id:"X-1"}}"#;
    let request = Request::single(command);
    let response = reader
        .execute(
            anda_kip::parse_kip(command).unwrap(),
            &request,
            &request.operations[0],
        )
        .await;
    assert_eq!(response.status, TopLevelStatus::Succeeded);
    assert!(!response.first_result().unwrap().to_string().contains("C-1"));
}

#[tokio::test]
async fn replay_payload_erasure_scrubs_owned_artifacts() {
    let (n, _) = fresh("governed_artifact_erasure").await;
    ok(&n, SETUP, Json::Null).await;
    let pin = n
        .system_session()
        .put_artifact(
            DEFAULT_SPACE,
            json!({"source":"material"}),
            vec!["E-1".into()],
        )
        .await
        .unwrap();
    assert_eq!(
        n.system_session()
            .read_artifact(DEFAULT_SPACE, &pin)
            .await
            .unwrap()["source"],
        "material"
    );
    ok(&n, r#"PURGE PAYLOAD "E-1" CONFIRM "PURGE""#, Json::Null).await;
    assert!(
        n.system_session()
            .read_artifact(DEFAULT_SPACE, &pin)
            .await
            .is_err()
    );
    assert!(
        n.system_session()
            .put_artifact(
                DEFAULT_SPACE,
                json!({"source":"material"}),
                vec!["E-1".into()]
            )
            .await
            .is_err()
    );
    let head = n.store.get_space(DEFAULT_SPACE).await.unwrap().seq;
    let plan = json!({"scope":"payload_only","basis_seq":head,"source_event_refs":["E-1"],"targets":[{"ref":"E-1","surface":"payload","state":"erased"},{"ref":pin.artifact_ref,"surface":"replay","state":"erased"}],"external_exports":[],"status":"completed","receipts":[]});
    n.system_session()
        .validate_erasure_plan(DEFAULT_SPACE, &plan)
        .await
        .unwrap();
    assert_eq!(
        n.store.get_space(DEFAULT_SPACE).await.unwrap().seq,
        head,
        "validation is read-only"
    );
    let mut unverified = plan;
    unverified["targets"]
        .as_array_mut()
        .unwrap()
        .push(json!({"ref":"backup-1","surface":"backup","state":"erased"}));
    assert!(
        n.system_session()
            .validate_erasure_plan(DEFAULT_SPACE, &unverified)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn interrupted_governance_delivery_requires_a_new_coverage_basis() {
    let (n, db) = fresh("control_delivery_recovery").await;
    let before = n.store.get_space(DEFAULT_SPACE).await.unwrap().seq;
    let principal = n
        .governance()
        .find_principal(anda_cognitive_nexus::governance::SYSTEM_PRINCIPAL)
        .await
        .unwrap()
        .unwrap();
    // Simulate a process loss after control data reached storage but before its
    // audit/Space notification. The old checkpoint must not prove silence.
    let table = db
        .open_collection("gov_principals".into(), async |_| Ok(()))
        .await
        .unwrap();
    table
        .update(
            principal._id,
            std::collections::BTreeMap::from([(
                "display_name".into(),
                anda_db_schema::Fv::Text("recovered control edit".into()),
            )]),
        )
        .await
        .unwrap();
    table.flush(1).await.unwrap();
    let recovered = CognitiveNexus::connect(db).await.unwrap();
    let page = recovered
        .system_session()
        .change_page(DEFAULT_SPACE, before, 100)
        .await
        .unwrap();
    assert_eq!(page["resync_required"], true);
    assert_eq!(page["coverage"]["complete"], false);
    let head = recovered.store.get_space(DEFAULT_SPACE).await.unwrap().seq;
    assert_eq!(
        recovered
            .system_session()
            .change_page(DEFAULT_SPACE, head, 100)
            .await
            .unwrap()["coverage"]["complete"],
        true
    );
}

#[tokio::test]
async fn redo_recovers_all_rows_after_partial_application() {
    let (n, db) = fresh("commit_replay").await;
    ok(&n, SETUP, Json::Null).await;
    let cx = n
        .store
        .begin_transaction(DEFAULT_SPACE, json!({"principal_id":"test"}))
        .await
        .unwrap();
    let mut writes = vec![];
    for id in ["C-1", "C-2"] {
        let Element::Concept(mut row) = n.store.get_element(id.parse().unwrap()).await.unwrap()
        else {
            panic!()
        };
        row.name = "recovered".into();
        row.version += 1;
        row.seq = cx.seq;
        row.updated_tx = cx.tx_id.clone();
        row.updated_at = cx.at.clone();
        writes.push((Element::Concept(row), "update".to_string()));
    }
    let plan = CommitPlan {
        cx: cx.clone(),
        journal: JournalEntry {
            status: "committed".into(),
            transaction_class: "cognitive".into(),
            ..Default::default()
        },
        writes: writes.clone(),
        controls: vec![],
        control_replacements: vec![],
        space: None,
        purge_versions: vec![],
        scrub_versions: vec![],
        audits: vec![],
        approvals: vec![],
    };
    n.store.flush(1).await.unwrap();
    n.store
        .commit_log()
        .add_from(&CommitLogRow {
            _id: 0,
            tx_id: cx.tx_id.clone(),
            plan: serde_json::to_value(plan).unwrap(),
        })
        .await
        .unwrap();
    n.store.commit_log().flush(2).await.unwrap();
    if let Element::Concept(row) = &writes[0].0 {
        n.store.put(row.as_ref()).await.unwrap();
    }
    n.store.concepts().flush(3).await.unwrap();
    let recovered = CognitiveNexus::connect(db).await.unwrap();
    for id in ["C-1", "C-2"] {
        let row = recovered
            .store
            .get_element(id.parse().unwrap())
            .await
            .unwrap();
        assert_eq!(
            anda_cognitive_nexus::view::render(&row)["name"],
            "recovered"
        );
    }
    assert!(
        recovered
            .store
            .find_transaction(&cx.tx_id)
            .await
            .unwrap()
            .is_some()
    );
    recovered.store.recover_commits().await.unwrap();
}

#[tokio::test]
async fn dispatch_keeps_external_identity_and_never_upgrades_a_stale_fence() {
    use anda_kip::cognitive::DispatchRequest;
    let (n, _) = fresh("dispatch_recovery_contract").await;
    ok(&n, SETUP, Json::Null).await;
    ok(&n,r#"CREATE CONCEPT ?task {TYPE "SleepTask" SET ATTRIBUTES {task_class:"review_skill",summary:"action",status:"pending"}}"#,Json::Null).await;
    let s = n.system_session();
    s.lease_task(DEFAULT_SPACE, "C-3", 1, "2099-01-01T00:00:00.000Z")
        .await
        .unwrap();
    let selection = s
        .put_artifact(
            DEFAULT_SPACE,
            json!({"selection":"explicit action without a Skill"}),
            vec![],
        )
        .await
        .unwrap();
    let basis = ok(&n, BELIEF, Json::Null).await[0]["basis"].clone();
    let decision = json!({"decision":"act","retrieved_refs":["E-1"],"used_refs":["E-1"],"applied_revisions":[],"basis":basis});
    let dependency = json!({"basis_seq":basis["snapshot_seq"],"groups":[{"role":"all_of","pins":[{"id":"E-1","version":1}]}],"policy_basis":basis});
    let gate=ok(&n,&format!(r#"CREATE ACTIVITY ?gate {{SET FIELDS {{activity_class:"action_gate",status:"completed"}} SET FACET "DecisionRecord" {decision} SET FACET "DependencyBasis" {dependency} SET STRUCTURAL {{("inputs","E-1")}}}}"#),Json::Null).await["handles"]["gate"].as_str().unwrap().to_string();
    for (key, idempotent) in [("unsafe-effect", false), ("idempotent-effect", true)] {
        let record = json!({"attempt_id":key,"decision_ref":gate,"applied_revisions":[],"trial_ref":null,"context":{},"environment_digest":contracts::digest(&json!({})).unwrap(),"tool_versions":{"test":"1"},"selection_policy":selection,"preconditions_satisfied":"yes","started_at":anda_cognitive_nexus::time::now()});
        let result=ok(&n,&format!(r#"CREATE ACTIVITY ?attempt {{SET FIELDS {{activity_class:"action_attempt",status:"completed"}} SET FACET "AttemptRecord" {record} SET STRUCTURAL {{("inputs","{gate}")}}}}"#),Json::Null).await;
        let attempt = result["handles"]["attempt"].as_str().unwrap().to_string();
        let duplicate=run(&n,&format!(r#"CREATE ACTIVITY ?duplicate {{SET FIELDS {{activity_class:"action_attempt",status:"completed"}} SET FACET "AttemptRecord" {record}}}"#),Json::Null).await;
        assert_eq!(duplicate.status, TopLevelStatus::Failed);
        s.enqueue_dispatch(
            DEFAULT_SPACE,
            DispatchRequest {
                attempt_ref: attempt,
                task_ref: "C-3".into(),
                fencing_token: 1,
                supports_idempotency: idempotent,
                supports_outcome_lookup: false,
            },
        )
        .await
        .unwrap();
        let first = s.begin_dispatch(DEFAULT_SPACE, key, 1, 1).await.unwrap();
        assert_eq!(first["action"], "dispatch");
        assert_eq!(first["idempotency_key"], key);
    }
    assert_eq!(
        s.begin_dispatch(DEFAULT_SPACE, "unsafe-effect", 2, 1)
            .await
            .unwrap()["action"],
        "outcome_unknown"
    );
    ok(
        &n,
        r#"UPDATE "C-3" SET ATTRIBUTES {status:"completed"} EXPECT VERSION 2"#,
        Json::Null,
    )
    .await;
    ok(
        &n,
        r#"UPDATE "C-3" SET ATTRIBUTES {status:"pending"} EXPECT VERSION 3"#,
        Json::Null,
    )
    .await;
    let lease = s
        .lease_task(DEFAULT_SPACE, "C-3", 4, "2099-02-01T00:00:00.000Z")
        .await
        .unwrap();
    assert_eq!(lease["lease"]["fencing_token"], 2);
    assert!(
        s.begin_dispatch(DEFAULT_SPACE, "idempotent-effect", 2, 1)
            .await
            .is_err()
    );
    let resumed = s
        .begin_dispatch(DEFAULT_SPACE, "idempotent-effect", 2, 2)
        .await
        .unwrap();
    assert_eq!(resumed["action"], "dispatch");
    assert_eq!(resumed["idempotency_key"], "idempotent-effect");
}

#[tokio::test]
async fn a_dispatch_is_judged_with_the_claims_its_decision_admitted() {
    // §21.12: A-1 was inferred while hypotheses were admitted, so it holds for a
    // decision that admits them and not for one that does not.
    use anda_kip::cognitive::DispatchRequest;
    let (n, _) = fresh("dispatch_include").await;
    ok(&n, SETUP, Json::Null).await;
    let wide = format!("{BELIEF} WITH EPISTEMIC {{include_hypothetical: true}}");
    let basis = ok(&n, &wide, Json::Null).await[0]["basis"].clone();
    ok(
        &n,
        DERIVE,
        json!({"seq":basis["snapshot_seq"],"basis":basis}),
    )
    .await;
    ok(&n, r#"CREATE CONCEPT ?task {TYPE "SleepTask" SET ATTRIBUTES {task_class:"review_skill",summary:"action",status:"pending"}}"#, Json::Null).await;
    let s = n.system_session();
    s.lease_task(DEFAULT_SPACE, "C-3", 1, "2099-01-01T00:00:00.000Z")
        .await
        .unwrap();
    let selection = s
        .put_artifact(DEFAULT_SPACE, json!({"selection":"no Skill"}), vec![])
        .await
        .unwrap();
    for (key, read, holds) in [("wide", wide.as_str(), true), ("plain", BELIEF, false)] {
        let basis = ok(&n, read, Json::Null).await[0]["basis"].clone();
        let decision = json!({"decision":"act","retrieved_refs":["A-1"],"used_refs":["A-1"],"applied_revisions":[],"basis":basis});
        let dependency = json!({"basis_seq":basis["snapshot_seq"],"groups":[{"role":"all_of","pins":[{"id":"A-1","version":1}]}],"policy_basis":basis});
        let gate = ok(&n, &format!(r#"CREATE ACTIVITY ?gate {{SET FIELDS {{activity_class:"action_gate",status:"completed"}} SET FACET "DecisionRecord" {decision} SET FACET "DependencyBasis" {dependency} SET STRUCTURAL {{("inputs","A-1")}}}}"#), Json::Null).await["handles"]["gate"].clone();
        let record = json!({"attempt_id":key,"decision_ref":gate,"applied_revisions":[],"trial_ref":null,"context":{},"environment_digest":contracts::digest(&json!({})).unwrap(),"tool_versions":{"test":"1"},"selection_policy":selection,"preconditions_satisfied":"yes","started_at":anda_cognitive_nexus::time::now()});
        let attempt = ok(&n, &format!(r#"CREATE ACTIVITY ?attempt {{SET FIELDS {{activity_class:"action_attempt",status:"completed"}} SET FACET "AttemptRecord" {record} SET STRUCTURAL {{("inputs",{gate})}}}}"#), Json::Null).await["handles"]["attempt"].clone();
        let enqueued = s
            .enqueue_dispatch(
                DEFAULT_SPACE,
                DispatchRequest {
                    attempt_ref: attempt.as_str().unwrap().into(),
                    task_ref: "C-3".into(),
                    fencing_token: 1,
                    supports_idempotency: true,
                    supports_outcome_lookup: false,
                },
            )
            .await;
        if holds {
            enqueued.unwrap();
        } else {
            assert_eq!(enqueued.unwrap_err().name(), "VersionConflict");
        }
    }
}

#[tokio::test]
async fn computed_grading_lineage_procedure_assessment_and_prospective_trials() {
    let (n, db) = fresh("computed_and_prospective").await;
    ok(&n, SETUP, Json::Null).await;
    let s = n.system_session();
    let observer_digest = contracts::digest(&json!({"observer": "ci-1"})).unwrap();
    n.governance()
        .ensure_principal(anda_cognitive_nexus::governance::store::PrincipalDraft {
            principal_id: "kip:principal:obs-1".into(),
            principal_class: "service_identity".into(),
            display_name: "obs-1".into(),
            auth_provider: "test".into(),
            auth_subject: "obs-1".into(),
        })
        .await
        .unwrap();
    s.create_grant(
        DEFAULT_SPACE,
        anda_cognitive_nexus::governance::store::GrantDraft {
            space_id: DEFAULT_SPACE.into(),
            grantee_principal: "kip:principal:obs-1".into(),
            grantee_group: String::new(),
            actions: vec![
                "create".into(),
                "read".into(),
                "discover".into(),
                "derive".into(),
                "record_outcome".into(),
            ],
            scope: Default::default(),
            conditions: Default::default(),
            constraints: Default::default(),
            delegation_allowed: false,
        },
    )
    .await
    .unwrap();
    let obs = n.session(anda_cognitive_nexus::governance::AuthContext::principal(
        "kip:principal:obs-1",
    ));

    // 1. Compile Skill + SkillRevision from Experience via skill_compilation Activity
    // and consolidate Insight from Experience via semantic_consolidation Activity.
    ok(
        &n,
        r#"CREATE CONCEPT ?exp {
            TYPE "Experience"
            NAME "exp-drain"
            SET ATTRIBUTES { goal: "cutover", outcome_status: "success", summary: "drained cleanly" }
        }"#,
        Json::Null,
    )
    .await;
    let exp_id = ok(
        &n,
        r#"FIND(?c.id) WHERE { ?c CONCEPT {name: "exp-drain"} }"#,
        Json::Null,
    )
    .await[0]
        .as_str()
        .unwrap()
        .to_string();
    let basis = ok(&n, BELIEF, Json::Null).await[0]["basis"].clone();
    let rev_digest =
        contracts::digest(&json!({"task_family": "deploy", "procedure": "drain then flip"}))
            .unwrap();
    let dep_basis = json!({
        "basis_seq": basis["snapshot_seq"],
        "groups": [{ "role": "all_of", "pins": [{ "id": "E-1", "version": 1 }, { "id": exp_id, "version": 1 }] }],
        "policy_basis": basis
    });
    ok(
        &n,
        &format!(
            r#"MUTATE {{
                CREATE CONCEPT ?ins {{
                    TYPE "Insight"
                    NAME "ins-drain"
                    SET ATTRIBUTES {{ summary: "Drain before alias flip" }}
                }}
                CREATE CONCEPT ?rev {{
                    TYPE "SkillRevision"
                    NAME "skill-drain-r1"
                    SET ATTRIBUTES {{
                        task_family: "deploy",
                        procedure: "drain then flip",
                        behavior_digest: :rev_digest
                    }}
                    SET STRUCTURAL {{ ("revision_of", ?sk) }}
                }}
                CREATE CONCEPT ?sk {{
                    TYPE "Skill"
                    NAME "skill-drain"
                    SET ATTRIBUTES {{ skill_class: "workflow", summary: "drain then flip", status: "proposed" }}
                    SET STRUCTURAL {{ ("current_revision", ?rev) }}
                }}
                CREATE ACTIVITY ?cons {{
                    SET FIELDS {{ activity_class: "semantic_consolidation", status: "completed" }}
                    SET FACET "DependencyBasis" {dep_basis}
                    SET STRUCTURAL {{ ("inputs", :exp) ("inputs", "E-1") ("outputs", ?ins) }}
                }}
                CREATE ACTIVITY ?comp {{
                    SET FIELDS {{ activity_class: "skill_compilation", status: "completed" }}
                    SET FACET "DependencyBasis" {dep_basis}
                    SET STRUCTURAL {{ ("inputs", :exp) ("inputs", "E-1") ("outputs", ?sk) ("outputs", ?rev) }}
                }}
            }}"#
        ),
        json!({
            "rev_digest": rev_digest,
            "exp": exp_id,
        }),
    )
    .await;
    let ins_id = ok(
        &n,
        r#"FIND(?c.id) WHERE { ?c CONCEPT {name: "ins-drain"} }"#,
        Json::Null,
    )
    .await[0]
        .as_str()
        .unwrap()
        .to_string();
    let rev_id = ok(
        &n,
        r#"FIND(?c.id) WHERE { ?c CONCEPT {name: "skill-drain-r1"} }"#,
        Json::Null,
    )
    .await[0]
        .as_str()
        .unwrap()
        .to_string();
    let sk_id = ok(
        &n,
        r#"FIND(?c.id) WHERE { ?c CONCEPT {name: "skill-drain"} }"#,
        Json::Null,
    )
    .await[0]
        .as_str()
        .unwrap()
        .to_string();

    // Verify computed lineage fields (`derived_from`, `compiled_from`, `compiled_by`, `consolidated_to`).
    let comp_from = ok(
        &n,
        r#"FIND(?e.id) WHERE { STRUCTURAL (:sk, "compiled_from", ?e) }"#,
        json!({"sk": sk_id}),
    )
    .await;
    assert_eq!(comp_from, json!([exp_id]));
    let comp_by = ok(
        &n,
        r#"FIND(?x.activity_class) WHERE { STRUCTURAL (:sk, "compiled_by", ?x) }"#,
        json!({"sk": sk_id}),
    )
    .await;
    assert_eq!(comp_by, json!(["skill_compilation"]));
    let cons_to = ok(
        &n,
        r#"FIND(?t.id) WHERE { STRUCTURAL (:exp, "consolidated_to", ?t) } ORDER BY ?t.id"#,
        json!({"exp": exp_id}),
    )
    .await;
    assert!(cons_to.as_array().unwrap().contains(&json!(ins_id)));
    assert!(cons_to.as_array().unwrap().contains(&json!(sk_id)));

    // 2. ProcedureAssessment records applicability without promoting or creating GradingState.
    let crit_pin = s
        .put_artifact(
            DEFAULT_SPACE,
            json!({"criterion": "staging dry-run checklist"}),
            vec!["E-1".into()],
        )
        .await
        .unwrap();
    let assess_facet = json!({
        "revision_ref": rev_id,
        "basis": basis,
        "criterion": crit_pin,
        "evidence_refs": ["E-1"],
        "result": "satisfied",
        "purpose": "applicability",
        "grants_standing": false
    });
    ok(
        &n,
        &format!(
            r#"CREATE ACTIVITY ?assess {{
                SET FIELDS {{ activity_class: "skill_validation", status: "completed" }}
                SET FACET "ProcedureAssessment" {assess_facet}
                SET STRUCTURAL {{ ("inputs", :rev) ("inputs", "E-1") }}
            }}"#
        ),
        json!({"rev": rev_id}),
    )
    .await;
    let pre_grade = ok(
        &n,
        r#"FIND(?s.attributes.status, ?s.facets["GradingState"]) WHERE { ?s CONCEPT {id: :sk} }"#,
        json!({"sk": sk_id}),
    )
    .await;
    assert_eq!(pre_grade, json!([["proposed", null]]));

    // 3. Prospective trial (`baseline_mode: "prospective"`): pre-assign future controls & treatments,
    // deliver outcomes out of order, omit one control result, reject switched arms, freeze cohort & evaluate.
    let rule = json!({"engine": "kip:binary-stratified-v1"});
    let parameters = json!({"alpha": 0.5});
    let rule_pin = s
        .put_artifact(DEFAULT_SPACE, rule.clone(), vec![])
        .await
        .unwrap();
    let param_pin = s
        .put_artifact(DEFAULT_SPACE, parameters.clone(), vec![])
        .await
        .unwrap();
    let observers = vec![anda_kip::cognitive::ObserverControl {
        principal_id: "kip:principal:obs-1".into(),
        configuration_digest: observer_digest.clone(),
        control_domain: "ci".into(),
    }];
    let observer_control_digest =
        contracts::digest(&serde_json::to_value(&observers).unwrap()).unwrap();
    let policy_row = s
        .set_evaluation_policy(
            DEFAULT_SPACE,
            0,
            anda_kip::cognitive::EvaluationPolicy {
                id: "prospective-policy".into(),
                version: "1".into(),
                allowed_rules: vec![rule_pin.content_digest.clone()],
                allowed_parameters: vec![param_pin.content_digest.clone()],
                observers,
                observer_control_digest: observer_control_digest.clone(),
                minimum_independent_attempts: 2,
                allow_same_principal_observer: false,
                retain_adoption_on_insufficient: true,
            },
        )
        .await
        .unwrap();
    let env_digest = contracts::digest(&json!({"env": "prod-sim"})).unwrap();
    let enrollment_doc = json!({
        "population": "deploy-cutover",
        "allocations": {
            "u-c1": "control",
            "u-c2": "control",
            "u-t1": "treatment",
            "u-t2": "treatment",
            "u-t3": "treatment"
        }
    });
    let enrollment_pin = s
        .put_artifact(DEFAULT_SPACE, enrollment_doc.clone(), vec![rev_id.clone()])
        .await
        .unwrap();
    let basis_trial = ok(&n, BELIEF, Json::Null).await[0]["basis"].clone();
    let trial_replay = s
        .put_artifact(
            DEFAULT_SPACE,
            json!({
                "rule": rule,
                "parameters": parameters,
                "basis": basis_trial,
                "enrollment": enrollment_doc,
                "baseline_attempts": {},
                "baseline_outcomes": {}
            }),
            vec![rev_id.clone()],
        )
        .await
        .unwrap();
    let trial_rec = json!({
        "revision_refs": [rev_id],
        "basis": basis_trial,
        "rule": rule_pin,
        "parameters": param_pin,
        "baseline_mode": "prospective",
        "enrollment": enrollment_pin,
        "baseline_attempt_refs": [],
        "baseline_outcome_refs": [],
        "comparability": {
            "method": "randomized",
            "environment_digest": env_digest,
            "strata_weights": {"all": 1.0},
            "metric": "success",
            "minimum_effect": 0.0,
            "uncertainty_rule": "hoeffding",
            "missingness_policy": "count_as_failure",
            "observer_control_digest": observer_control_digest,
            "sampling_unit": "attempt",
            "correlation_policy": "independent"
        },
        "quota": 2,
        "observation_window": "one_action",
        "replay_artifact": trial_replay,
        "evaluation_policy": {
            "id": "prospective-policy",
            "version": "1",
            "content_digest": contracts::digest(&policy_row.value).unwrap()
        }
    });
    let trial_res = ok(
        &n,
        &format!(
            r#"CREATE ACTIVITY ?t {{
                SET FIELDS {{ activity_class: "trial_open", status: "completed" }}
                SET FACET "TrialRecord" {trial_rec}
                SET STRUCTURAL {{ ("inputs", :rev) }}
            }}"#
        ),
        json!({"rev": rev_id}),
    )
    .await;
    let trial_id = trial_res["handles"]["t"].as_str().unwrap().to_string();

    // Activate proposed -> trialed.
    let sk_ver = n
        .store
        .get_element(sk_id.parse().unwrap())
        .await
        .unwrap()
        .version();
    let act_cutoff = anda_cognitive_nexus::time::now();
    let act_replay = s
        .put_artifact(
            DEFAULT_SPACE,
            json!({
                "rule": rule,
                "parameters": parameters,
                "trial_record": trial_rec,
                "attempts": {},
                "outcomes": {}
            }),
            vec![rev_id.clone(), trial_id.clone()],
        )
        .await
        .unwrap();
    let act_cohort = s
        .put_artifact(
            DEFAULT_SPACE,
            json!({
                "trial_ref": trial_id,
                "enrollment": enrollment_pin,
                "cutoff": act_cutoff,
                "attempts": []
            }),
            vec![trial_id.clone()],
        )
        .await
        .unwrap();
    let act_eval = json!({
        "trial_ref": trial_id,
        "revision_refs": [rev_id],
        "from_status": "proposed",
        "to_status": "trialed",
        "rule_digest": rule_pin.content_digest,
        "parameters_digest": param_pin.content_digest,
        "cutoff": act_cutoff,
        "attempt_refs": [],
        "outcome_refs": [],
        "excluded_samples": [],
        "missing_attempt_refs": [],
        "comparison": {"status": "insufficient", "effect": null, "uncertainty": {"method": "hoeffding", "alpha": 0.5}},
        "replay_artifact": act_replay,
        "cohort_artifact": act_cohort
    });
    ok(
        &n,
        &format!(
            r#"MUTATE {{
                CREATE ACTIVITY ?v {{
                    SET FIELDS {{ activity_class: "lifecycle_verdict", status: "completed" }}
                    SET FACET "EvaluationRecord" {act_eval}
                    SET STRUCTURAL {{ ("inputs", :rev) ("inputs", :tr) ("outputs", :sk) }}
                }}
                UPDATE :sk
                SET ATTRIBUTES {{ status: "trialed" }}
                SET STRUCTURAL {{ ("current_trial", :tr) ("current_evaluation", ?v) }}
                EXPECT VERSION :ver
            }}"#
        ),
        json!({"rev": rev_id, "tr": trial_id, "sk": sk_id, "ver": sk_ver}),
    )
    .await;

    let sel_pin = s
        .put_artifact(DEFAULT_SPACE, json!({"policy": "prospective"}), vec![])
        .await
        .unwrap();
    let enroll_unit = |unit_id: &str, arm: &str, revs: Vec<String>| {
        let n = n.clone();
        let basis = basis_trial.clone();
        let sel_pin = sel_pin.clone();
        let env_digest = env_digest.clone();
        let enrollment_pin = enrollment_pin.clone();
        let trial_id = trial_id.clone();
        let unit = unit_id.to_string();
        let arm_s = arm.to_string();
        async move {
            let inputs: Vec<String> = std::iter::once("E-1".to_string())
                .chain(revs.iter().cloned())
                .collect();
            let dec = json!({
                "decision": "act",
                "retrieved_refs": inputs,
                "used_refs": inputs,
                "applied_revisions": revs,
                "basis": basis
            });
            let mut kml = format!(
                "MUTATE {{ CREATE ACTIVITY ?d {{ SET FIELDS {{ activity_class: \"action_gate\", status: \"completed\" }} SET FACET \"DecisionRecord\" {dec} SET STRUCTURAL {{ "
            );
            for inp in &inputs {
                kml.push_str(&format!("(\"inputs\", {inp:?}) "));
            }
            kml.push_str("} } }");
            let dres = run(&n, &kml, Json::Null).await;
            assert_eq!(dres.status, TopLevelStatus::Succeeded, "{dres:?}");
            let did = dres.first_result().unwrap()["handles"]["d"]
                .as_str()
                .unwrap()
                .to_string();
            let now = anda_cognitive_nexus::time::now();
            let att = json!({
                "attempt_id": format!("att-{unit}-{arm_s}"),
                "decision_ref": did,
                "applied_revisions": dec["applied_revisions"],
                "trial_ref": trial_id,
                "context": {"stratum": "all"},
                "environment_digest": env_digest,
                "tool_versions": {"runner": "1"},
                "selection_policy": sel_pin,
                "preconditions_satisfied": "yes",
                "started_at": now,
                "assignment": {
                    "enrollment": enrollment_pin,
                    "unit_id": unit,
                    "arm": arm_s,
                    "assigned_at": now
                }
            });
            run(
                &n,
                &format!(
                    r#"CREATE ACTIVITY ?a {{
                        SET FIELDS {{ activity_class: "action_attempt", status: "completed" }}
                        SET FACET "AttemptRecord" {att}
                        SET STRUCTURAL {{ ("inputs", :did) }}
                    }}"#
                ),
                json!({"did": did}),
            )
            .await
        }
    };

    // Switched arm (`u-c1` enrolled as treatment instead of predeclared control) is rejected.
    let switched = enroll_unit("u-c1", "treatment", vec![rev_id.clone()]).await;
    assert_eq!(switched.status, TopLevelStatus::Failed);

    let c1 = enroll_unit("u-c1", "control", vec![])
        .await
        .first_result()
        .unwrap()["handles"]["a"]
        .as_str()
        .unwrap()
        .to_string();
    let c2 = enroll_unit("u-c2", "control", vec![])
        .await
        .first_result()
        .unwrap()["handles"]["a"]
        .as_str()
        .unwrap()
        .to_string();
    let t1 = enroll_unit("u-t1", "treatment", vec![rev_id.clone()])
        .await
        .first_result()
        .unwrap()["handles"]["a"]
        .as_str()
        .unwrap()
        .to_string();
    let t2 = enroll_unit("u-t2", "treatment", vec![rev_id.clone()])
        .await
        .first_result()
        .unwrap()["handles"]["a"]
        .as_str()
        .unwrap()
        .to_string();
    let t3 = enroll_unit("u-t3", "treatment", vec![rev_id.clone()])
        .await
        .first_result()
        .unwrap()["handles"]["a"]
        .as_str()
        .unwrap()
        .to_string();

    // Deliver outcomes out of order (t2, t1, c1, t3), intentionally omitting c2!
    let record_obs = |att_id: &str, status: &str, key: &str| {
        let obs = obs.clone();
        let n_ref = n.clone();
        let att_s = att_id.to_string();
        let st = status.to_string();
        let k = key.to_string();
        let od = observer_digest.clone();
        async move {
            let did = ok(
                &n_ref,
                r#"FIND(?x.facets["AttemptRecord"].decision_ref) WHERE { ?x ACTIVITY {id: :id} }"#,
                json!({"id": att_s}),
            )
            .await[0]
                .as_str()
                .unwrap()
                .to_string();
            let now = anda_cognitive_nexus::time::now();
            let orec = json!({
                "task_family": "deploy",
                "attempt_ref": att_s,
                "metric": "success",
                "window": "one_action",
                "terminal": true,
                "observation_key": k,
                "observer_config_digest": od,
                "outcome_status": st
            });
            let req = anda_kip::Request {
                parameters: Some(
                    json!({
                        "att": att_s,
                        "did": did,
                        "now": now,
                    })
                    .as_object()
                    .unwrap()
                    .clone(),
                ),
                ..anda_kip::Request::single(format!(
                    r#"MUTATE {{
                        CREATE EVIDENCE ?o {{
                            SET FIELDS {{ evidence_class: "outcome", payload: "ci", observed_at: :now }}
                            SET FACET "OutcomeRecord" {orec}
                        }}
                        CREATE ACTIVITY ?obs {{
                            SET FIELDS {{ activity_class: "outcome_observation", status: "completed" }}
                            SET STRUCTURAL {{ ("inputs", :att) ("inputs", :did) ("outputs", ?o) }}
                        }}
                    }}"#
                ))
            };
            let res = anda_kip::execute_request(&obs, &req).await;
            assert_eq!(res.status, TopLevelStatus::Succeeded, "{res:?}");
            res.first_result().unwrap()["handles"]["o"]
                .as_str()
                .unwrap()
                .to_string()
        }
    };

    let o_t2 = record_obs(&t2, "success", "obs-t2").await;
    let o_t1 = record_obs(&t1, "success", "obs-t1").await;
    let o_c1 = record_obs(&c1, "failure", "obs-c1").await;
    let o_t3 = record_obs(&t3, "failure", "obs-t3").await;

    let cutoff = anda_cognitive_nexus::time::now();
    let attempt_refs = vec![c1.clone(), c2.clone(), t1.clone(), t2.clone(), t3.clone()];
    let outcome_refs = vec![o_t2.clone(), o_t1.clone(), o_c1.clone(), o_t3.clone()];

    let mut replay_attempts = serde_json::Map::new();
    for aref in &attempt_refs {
        let el = n.store.get_element(aref.parse().unwrap()).await.unwrap();
        let anda_cognitive_nexus::store::Element::Activity(act) = &el else {
            panic!()
        };
        let ar = act.facets["kip://profiles/cognitive-memory@2.0.0/AttemptRecord"].clone();
        replay_attempts.insert(
            aref.clone(),
            json!({"record": ar, "principal_id": "kip:principal:system"}),
        );
    }
    let mut replay_outcomes = serde_json::Map::new();
    for oref in &outcome_refs {
        let el = n.store.get_element(oref.parse().unwrap()).await.unwrap();
        let anda_cognitive_nexus::store::Element::Evidence(ev) = &el else {
            panic!()
        };
        let or = ev.facets["kip://profiles/cognitive-memory@2.0.0/OutcomeRecord"].clone();
        replay_outcomes.insert(
            oref.clone(),
            json!({
                "record": or,
                "status": ev.status,
                "corrected_by": ev.corrected_by,
                "principal_id": "kip:principal:obs-1",
                "observed_at": ev.observed_at
            }),
        );
    }
    let samples = anda_kip::cognitive::EvaluationSamples {
        treatment: std::collections::BTreeMap::from([("all".into(), vec![1.0, 1.0, 0.0])]),
        baseline: std::collections::BTreeMap::from([("all".into(), vec![0.0, 0.0])]),
    };
    let comp = anda_kip::cognitive::evaluate_binary_rule(
        &rule,
        &parameters,
        &trial_rec["comparability"],
        &samples,
    )
    .unwrap();
    let mut mat = attempt_refs.clone();
    mat.extend(outcome_refs.clone());
    mat.push(rev_id.clone());
    mat.push(trial_id.clone());
    let eval_replay = s
        .put_artifact(
            DEFAULT_SPACE,
            json!({
                "rule": rule,
                "parameters": parameters,
                "trial_record": trial_rec,
                "attempts": replay_attempts,
                "outcomes": replay_outcomes
            }),
            mat.clone(),
        )
        .await
        .unwrap();
    let cohort_pin = s
        .put_artifact(
            DEFAULT_SPACE,
            json!({
                "trial_ref": trial_id,
                "enrollment": enrollment_pin,
                "cutoff": cutoff,
                "attempts": [
                    {"attempt_ref": c1, "unit_id": "u-c1", "arm": "control", "status": "failure"},
                    {"attempt_ref": c2, "unit_id": "u-c2", "arm": "control", "status": "missing"},
                    {"attempt_ref": t1, "unit_id": "u-t1", "arm": "treatment", "status": "success"},
                    {"attempt_ref": t2, "unit_id": "u-t2", "arm": "treatment", "status": "success"},
                    {"attempt_ref": t3, "unit_id": "u-t3", "arm": "treatment", "status": "failure"}
                ]
            }),
            mat.clone(),
        )
        .await
        .unwrap();

    let sk_ver2 = n
        .store
        .get_element(sk_id.parse().unwrap())
        .await
        .unwrap()
        .version();
    let to_status = if comp["status"] == "improved" {
        "adopted"
    } else {
        "trialed"
    };

    // An empty cohort_artifact cannot bypass prospective cohort completeness checks.
    let empty_cohort_pin = s.put_artifact(DEFAULT_SPACE, json!({}), mat).await.unwrap();
    let bad_eval = json!({
        "trial_ref": trial_id,
        "revision_refs": [rev_id],
        "from_status": "trialed",
        "to_status": to_status,
        "rule_digest": rule_pin.content_digest,
        "parameters_digest": param_pin.content_digest,
        "cutoff": cutoff,
        "attempt_refs": attempt_refs,
        "outcome_refs": outcome_refs,
        "excluded_samples": [],
        "missing_attempt_refs": [c2],
        "comparison": comp,
        "replay_artifact": eval_replay,
        "cohort_artifact": empty_cohort_pin
    });
    let rejected_empty_cohort = run(
        &n,
        &format!(
            r#"MUTATE {{
                CREATE ACTIVITY ?v {{
                    SET FIELDS {{ activity_class: "lifecycle_verdict", status: "completed" }}
                    SET FACET "EvaluationRecord" {bad_eval}
                    SET STRUCTURAL {{ ("inputs", :rev) ("inputs", :tr) ("outputs", :sk) }}
                }}
                UPDATE :sk
                SET ATTRIBUTES {{ status: :to }}
                SET STRUCTURAL {{ ("current_trial", :tr) ("current_evaluation", ?v) }}
                EXPECT VERSION :ver
            }}"#
        ),
        json!({"rev": rev_id, "tr": trial_id, "sk": sk_id, "to": to_status, "ver": sk_ver2}),
    )
    .await;
    assert_eq!(rejected_empty_cohort.status, TopLevelStatus::Failed);

    let seq_before_settle = n.store.get_space(DEFAULT_SPACE).await.unwrap().seq;
    let settle_eval = json!({
        "trial_ref": trial_id,
        "revision_refs": [rev_id],
        "from_status": "trialed",
        "to_status": to_status,
        "rule_digest": rule_pin.content_digest,
        "parameters_digest": param_pin.content_digest,
        "cutoff": cutoff,
        "attempt_refs": attempt_refs,
        "outcome_refs": outcome_refs,
        "excluded_samples": [],
        "missing_attempt_refs": [c2],
        "comparison": comp,
        "replay_artifact": eval_replay,
        "cohort_artifact": cohort_pin
    });
    ok(
        &n,
        &format!(
            r#"MUTATE {{
                CREATE ACTIVITY ?v {{
                    SET FIELDS {{ activity_class: "lifecycle_verdict", status: "completed" }}
                    SET FACET "EvaluationRecord" {settle_eval}
                    SET STRUCTURAL {{ ("inputs", :rev) ("inputs", :tr) ("outputs", :sk) }}
                }}
                UPDATE :sk
                SET ATTRIBUTES {{ status: :to }}
                SET STRUCTURAL {{ ("current_trial", :tr) ("current_evaluation", ?v) }}
                EXPECT VERSION :ver
            }}"#
        ),
        json!({"rev": rev_id, "tr": trial_id, "sk": sk_id, "to": to_status, "ver": sk_ver2}),
    )
    .await;

    // Finalizing a running Activity by attaching its terminal-only facet must succeed,
    // while modifying that facet after completion must fail with ImmutableField.
    let running_assess = ok(
        &n,
        r#"CREATE ACTIVITY ?a {
            SET FIELDS { activity_class: "skill_validation", status: "running" }
            SET STRUCTURAL { ("inputs", :rev) ("inputs", "E-1") }
        }"#,
        json!({"rev": rev_id}),
    )
    .await["handles"]["a"]
        .as_str()
        .unwrap()
        .to_string();
    ok(
        &n,
        &format!(
            r#"MUTATE {{
                UPDATE :act SET FACET "ProcedureAssessment" {assess_facet}
                TRANSITION :act TO "completed"
            }}"#
        ),
        json!({"act": running_assess}),
    )
    .await;
    let mutate_committed = run(
        &n,
        r#"UPDATE :act SET FACET "ProcedureAssessment" { result: "unsatisfied" }"#,
        json!({"act": running_assess}),
    )
    .await;
    assert_eq!(mutate_committed.status, TopLevelStatus::Failed);

    // Archiving a committed prospective attempt after its outcome arrived must succeed.
    ok(&n, r#"TRANSITION :att TO "archived""#, json!({"att": t1})).await;

    // Verify historical AS OF reads compute lineage and GradingState at the requested coordinate.
    let hist_grade = ok(
        &n,
        &format!(
            r#"FIND(?s.facets["GradingState"].graded_count) WHERE {{ ?s CONCEPT {{id: :sk}} }} AS OF SEQ {seq_before_settle}"#
        ),
        json!({"sk": sk_id}),
    )
    .await;
    assert_eq!(hist_grade, json!([0]));
    let hist_compiled = ok(
        &n,
        &format!(
            r#"FIND(?e.id) WHERE {{ STRUCTURAL (:sk, "compiled_from", ?e) }} AS OF SEQ {seq_before_settle}"#
        ),
        json!({"sk": sk_id}),
    )
    .await;
    assert_eq!(hist_compiled, json!([exp_id]));

    // Verify computed GradingState rebuilds identically across fresh Nexus reopen!
    let grade_before = ok(
        &n,
        r#"FIND(?s.facets["GradingState"]) WHERE { ?s CONCEPT {id: :sk} }"#,
        json!({"sk": sk_id}),
    )
    .await[0]
        .clone();
    assert_eq!(grade_before["graded_count"], 3);
    assert_eq!(grade_before["success_count"], 2);
    assert_eq!(grade_before["failure_count"], 1);
    assert_eq!(grade_before["revision_ref"], rev_id);

    let reopened = CognitiveNexus::connect(db).await.unwrap();
    let grade_after = ok(
        &reopened,
        r#"FIND(?s.facets["GradingState"]) WHERE { ?s CONCEPT {id: :sk} }"#,
        json!({"sk": sk_id}),
    )
    .await[0]
        .clone();
    assert_eq!(grade_before, grade_after);
}
