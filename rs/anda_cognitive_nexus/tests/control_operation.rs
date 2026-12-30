//! Structured CONTROL operations (Spec §73.2) as a host sends them: through
//! the request envelope, under its authorization, replay and precondition
//! rules, with a Receipt for what committed.

use anda_cognitive_nexus::{
    CognitiveNexus,
    exposure::ExposureInput,
    governance::{
        AuthContext, SYSTEM_PRINCIPAL,
        rows::principal_class,
        store::{GrantDraft, PrincipalDraft},
    },
    nexus::{DEFAULT_SPACE, Session},
    schema::{PackageState, SchemaLock, SchemaPackage},
};
use anda_db::database::{AndaDB, DBConfig};
use anda_kip::{
    Executor, Json, OperationStatus, PreparedRequest, Response, TopLevelStatus, cognitive::Exposure,
};
use object_store::memory::InMemory;
use serde_json::json;
use std::sync::Arc;

const PROFILE_ID: &str = "kip://profiles/cognitive-memory";

async fn fresh(name: &str) -> CognitiveNexus {
    let db = AndaDB::connect(
        Arc::new(InMemory::new()),
        DBConfig {
            name: name.to_string(),
            description: "control operation tests".to_string(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let nexus = CognitiveNexus::connect(Arc::new(db)).await.unwrap();
    nexus
        .install_package(
            &SchemaPackage::parse(anda_cognitive_nexus::profiles::COGNITIVE_MEMORY).unwrap(),
            "test",
        )
        .await
        .unwrap();
    let mut lock = SchemaLock::default();
    lock.packages.insert(PROFILE_ID.into(), "2.0.0".into());
    lock.states.insert(PROFILE_ID.into(), PackageState::Active);
    nexus.activate_schema(DEFAULT_SPACE, lock).await.unwrap();
    nexus
}

async fn send(executor: &impl Executor, operation: Json, extra: Json) -> Response {
    let mut body = json!({"kip": "2.0", "operations": [operation]});
    body.as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    PreparedRequest::from_value(body)
        .unwrap()
        .execute(executor)
        .await
}

async fn control(executor: &impl Executor, payload: Json, extra: Json) -> Response {
    send(
        executor,
        json!({"language": "CONTROL", "control": payload}),
        extra,
    )
    .await
}

async fn ok(executor: &impl Executor, command: &str, params: Json) -> Json {
    let response = send(
        executor,
        json!({"command": command, "parameters": params}),
        json!({}),
    )
    .await;
    assert_eq!(
        response.status,
        TopLevelStatus::Succeeded,
        "{command}\n{:#?}",
        response.error
    );
    response.first_result().cloned().unwrap_or(Json::Null)
}

fn refused(response: &Response) -> &str {
    let error = response
        .error
        .as_ref()
        .or_else(|| response.results.iter().find_map(|op| op.error.as_ref()));
    &error
        .unwrap_or_else(|| panic!("expected a refusal: {response:#?}"))
        .code
}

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

async fn seq(executor: &impl Executor) -> u64 {
    ok(executor, "DESCRIBE SPACE", json!({})).await["seq"]
        .as_u64()
        .unwrap()
}

async fn person(nexus: &CognitiveNexus, key: &str) -> String {
    ok(
        nexus,
        r#"UPSERT CONCEPT ?p { MATCH {type: "Person", key: :key} SET FIELDS {name: :key} }"#,
        json!({"key": key}),
    )
    .await["handles"]["p"]
        .as_str()
        .unwrap()
        .to_string()
}

fn quarantine(key: &str, quarantined: bool) -> Json {
    json!({
        "action": "set_quarantine",
        "target_ref": {"type": "Person", "key": key},
        "quarantined": quarantined,
    })
}

#[tokio::test]
async fn a_resent_quarantine_answers_from_the_first_and_commits_once() {
    let nexus = fresh("control_replay").await;
    let alice = person(&nexus, "alice").await;
    let keyed = json!({"execution": {"mode": "independent", "idempotency_key": "hold-1"}});

    let before = seq(&nexus).await;
    let first = control(&nexus, quarantine("alice", true), keyed.clone()).await;
    assert_eq!(first.results[0].status, OperationStatus::Succeeded);
    assert_eq!(
        first.first_result().unwrap(),
        &json!({"target_ref": {"id": alice}, "quarantined": true})
    );
    let receipt = first.results[0].receipt.as_ref().unwrap();
    assert_eq!(receipt.space_seq, Some(before + 1));

    let replay = control(&nexus, quarantine("alice", true), keyed.clone()).await;
    assert_eq!(replay.first_result(), first.first_result());
    assert_eq!(
        replay.results[0].receipt.as_ref().unwrap().tx_id,
        receipt.tx_id
    );
    assert_eq!(seq(&nexus).await, before + 1, "the resend wrote nothing");

    // The key names one intent. Another payload under it is a different one.
    let reused = control(&nexus, quarantine("alice", false), keyed).await;
    assert_eq!(refused(&reused), "IdempotencyConflict");
}

#[tokio::test]
async fn work_already_done_is_no_effect_and_takes_no_sequence() {
    let nexus = fresh("control_no_effect").await;
    person(&nexus, "alice").await;
    control(&nexus, quarantine("alice", true), json!({})).await;
    let held = seq(&nexus).await;
    for keyed in [
        json!({}),
        json!({"execution": {"mode": "independent", "idempotency_key": "again"}}),
    ] {
        let again = control(&nexus, quarantine("alice", true), keyed).await;
        assert_eq!(again.results[0].status, OperationStatus::NoEffect);
        assert_eq!(seq(&nexus).await, held);
    }
    // Releasing what is not held is done already, whatever else it is.
    ok(
        &nexus,
        r#"UPSERT CONCEPT ?p { MATCH {type: "Person", key: "bob"} SET FIELDS {name: "Bob"} }"#,
        json!({}),
    )
    .await;
    let free = control(&nexus, quarantine("bob", false), json!({})).await;
    assert_eq!(free.results[0].status, OperationStatus::NoEffect);
}

#[tokio::test]
async fn a_control_write_needs_its_own_permission_and_says_nothing_of_hidden_elements() {
    let nexus = fresh("control_permission").await;
    person(&nexus, "alice").await;
    let keyed = json!({"execution": {"mode": "independent", "idempotency_key": "hold-1"}});
    control(&nexus, quarantine("alice", true), keyed.clone()).await;

    let reader = agent(&nexus, "kip:principal:reader", &["read", "archive"]).await;
    let refusal = control(&reader, quarantine("alice", true), keyed).await;
    assert_eq!(
        refused(&refusal),
        "NotAuthorized",
        "not even as a replay of someone else's hold"
    );

    let blind = agent(&nexus, "kip:principal:blind", &["quarantine"]).await;
    let hidden = control(&blind, quarantine("alice", true), json!({})).await;
    let absent = control(&blind, quarantine("nobody", true), json!({})).await;
    assert_eq!(refused(&hidden), "NotFoundOrNotVisible");
    assert_eq!(refused(&hidden), refused(&absent));
}

#[tokio::test]
async fn a_control_write_honours_preconditions_and_the_read_only_path() {
    let nexus = fresh("control_preconditions").await;
    person(&nexus, "alice").await;
    let stale = control(
        &nexus,
        quarantine("alice", true),
        json!({"preconditions": {"space_seq": 0}}),
    )
    .await;
    assert_eq!(refused(&stale), "PreconditionFailed");

    let readonly = |payload: Json| {
        PreparedRequest::from_value(json!({
            "kip": "2.0",
            "operations": [{"language": "CONTROL", "control": payload}],
        }))
        .unwrap()
    };
    let write = readonly(quarantine("alice", true))
        .execute_readonly(&nexus)
        .await;
    assert_eq!(refused(&write), "ReadonlyViolation");
    let read = readonly(json!({"action": "read_exposures"}))
        .execute_readonly(&nexus)
        .await;
    assert_eq!(read.status, TopLevelStatus::Succeeded);
}

/// `control_operations` lists what is served; everything else is a capability
/// this engine does not have, never a quiet success.
#[tokio::test]
async fn an_action_the_engine_does_not_serve_is_an_unsupported_capability() {
    let nexus = fresh("control_unserved").await;
    person(&nexus, "alice").await;
    let served = ok(&nexus, "DESCRIBE CAPABILITIES", json!({})).await;
    assert_eq!(
        served["supported"]["registry"]["control_operations"]["actions"],
        json!([
            "repair_recording",
            "read_exposures",
            "promote_draft",
            "set_quarantine"
        ]),
        "{served:#}"
    );
    let plan = control(
        &nexus,
        json!({"action": "erasure_plan", "plan": {"plan_id": "p"}}),
        json!({}),
    )
    .await;
    assert_eq!(refused(&plan), "UnsupportedCapability");
    for action in [
        quarantine("alice", true),
        json!({"action": "read_exposures"}),
    ] {
        let preview = control(&nexus, action, json!({"options": {"dry_run": true}})).await;
        assert_eq!(refused(&preview), "UnsupportedCapability");
    }
}

#[tokio::test]
async fn exposures_are_read_in_pages_from_a_sequence() {
    let nexus = fresh("control_exposures").await;
    let alice = person(&nexus, "alice").await;
    let session = nexus.system_session();
    for key in ["bob", "carol", "dave"] {
        person(&nexus, key).await;
    }
    for snapshot_seq in 1..=4 {
        session
            .record_exposures(
                DEFAULT_SPACE,
                vec![ExposureInput {
                    element_id: alice.clone(),
                    exposure: Exposure::Retrieved,
                    snapshot_seq,
                    decision_ref: None,
                    recall_ref: None,
                }],
            )
            .await
            .unwrap();
    }
    let mut seen = Vec::new();
    let mut payload = json!({"action": "read_exposures", "after_seq": 1, "limit": 2});
    loop {
        let page = control(&nexus, payload.clone(), json!({})).await;
        let result = page.first_result().unwrap().clone();
        for entry in result["entries"].as_array().unwrap() {
            assert_eq!(entry["element_id"], json!(alice));
            seen.push(entry["snapshot_seq"].as_u64().unwrap());
        }
        match result["next_cursor"].as_str() {
            Some(cursor) => payload["cursor"] = json!(cursor),
            None => break,
        }
    }
    assert_eq!(seen, [2, 3, 4]);

    let reader = agent(&nexus, "kip:principal:reader", &["read"]).await;
    let refusal = control(&reader, json!({"action": "read_exposures"}), json!({})).await;
    assert_eq!(refused(&refusal), "NotAuthorized");
}

#[tokio::test]
async fn a_recording_repair_replays_by_key_and_by_content() {
    let nexus = fresh("control_repair").await;
    ok(
        &nexus,
        r#"DEFINE PREDICATE "diet" {description: "What the subject eats."}"#,
        json!({}),
    )
    .await;
    let digest = format!("sha256:{}", "5ca1ab1e".repeat(8));
    let seeded = ok(
        &nexus,
        r#"MUTATE {
            CREATE CONCEPT ?alice { TYPE "Person" NAME "Alice" }
            CREATE EVIDENCE ?msg { SET FIELDS {evidence_class: "message",
                payload: "I am not vegetarian.", content_digest: :digest,
                observed_at: "2026-01-01T00:00:00.000Z"} }
            ASSERT ?wrong (?alice, "diet", "vegetarian") {
                by: ?alice, mode: "stated", at: "2026-01-01T00:00:00.000Z", evidence: ?msg
            }
        }"#,
        json!({"digest": digest}),
    )
    .await;
    let handle = |name: &str| seeded["handles"][name].as_str().unwrap().to_string();
    let wrong = handle("wrong");
    let version = ok(
        &nexus,
        "FIND(?a._system.version) WHERE { ?a ASSERTION {id: :id} }",
        json!({"id": wrong}),
    )
    .await[0]
        .clone();
    let payload = json!({
        "action": "repair_recording",
        "repair": {
            "source_ref": handle("msg"),
            "source_digest": digest,
            "source_locator": "bytes=0-19",
            "reason": "extraction_error",
            "expected_versions": {wrong.clone(): version},
            "invalidated_refs": [wrong.clone()],
            "replacement_refs": [],
        }
    });
    let keyed = |key: &str| json!({"execution": {"mode": "independent", "idempotency_key": key}});
    let first = control(&nexus, payload.clone(), keyed("repair-1")).await;
    assert_eq!(
        first.results[0].status,
        OperationStatus::Succeeded,
        "{first:#?}"
    );
    let after = seq(&nexus).await;
    let replay = control(&nexus, payload.clone(), keyed("repair-1")).await;
    assert_eq!(replay.first_result(), first.first_result());
    let receipt = first.results[0].receipt.as_ref().unwrap();
    assert_eq!(receipt.transaction_class.as_deref(), Some("governance"));
    assert_eq!(replay.results[0].receipt.as_ref(), Some(receipt));
    // The same repair under another key is already on record (§57.8).
    let again = control(&nexus, payload, keyed("repair-2")).await;
    assert_eq!(again.results[0].status, OperationStatus::NoEffect);
    assert_eq!(seq(&nexus).await, after);
}
