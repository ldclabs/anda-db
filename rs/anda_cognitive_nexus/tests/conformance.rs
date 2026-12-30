//! The KIP 2.0 engine suite, run against this engine.
//!
//! The fixtures in `fixtures/kip-conformance-2.0/` are a byte-for-byte copy of
//! KIP's `conformance/engine-suite/` (`make sync-kip-conformance`), which both
//! reference engines run. This harness reproduces KIP's own runner
//! (`conformance/engine-runner.mjs`): one command per case — or, for a
//! request-level contract, one `operations` batch sent as a single request —
//! flattened to a result or an error code, ids normalized by a sorted-key walk.
//!
//! Three outcomes besides PASS and FAIL, all reported rather than hidden:
//!
//! - an unexpected `UnsupportedCapability` is **SKIP** only when the
//!   declaration lacks a capability the case requires;
//! - a fixture marked `"status": "pending_engine"` has been verified by no
//!   engine yet; its failures are listed but do not fail this test, and its
//!   passes are new evidence;
//! - `expect.result_contains` matches deployment-extensible META answers
//!   partially, exactly as the runner does.

use anda_cognitive_nexus::{
    CognitiveNexus,
    exposure::ExposureInput,
    governance::{
        AuthContext, SYSTEM_PRINCIPAL,
        rows::{AuthorityScope, principal_class},
        store::{GrantDraft, PrincipalDraft},
    },
    nexus::DEFAULT_SPACE,
    schema::{PackageState, SchemaLock, SchemaPackage},
};
use anda_db::database::{AndaDB, DBConfig};
use anda_kip::{
    Json, KIP_VERSION, OperationStatus, PreparedRequest, Response, TopLevelStatus,
    cognitive::Exposure,
};
use object_store::memory::InMemory;
use regex::Regex;
use serde::{Deserialize, Deserializer};
use serde_json::{Map, json};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, LazyLock},
};

const COGNITIVE_MEMORY: &str = anda_cognitive_nexus::profiles::COGNITIVE_MEMORY;

#[derive(Deserialize)]
struct Fixture {
    name: String,
    #[allow(dead_code)]
    description: String,
    /// `pending_engine` while no engine has verified the fixture.
    #[serde(default)]
    status: Option<String>,
    /// Extra Schema Package artifacts to install and activate, inline.
    #[serde(default)]
    packages: Vec<Json>,
    /// Extra host-provisioned Principals and Space-level action grants.
    #[serde(default)]
    principals: Vec<FixturePrincipal>,
    #[serde(default)]
    setup: Vec<Setup>,
    cases: Vec<Case>,
}

#[derive(Deserialize)]
struct FixturePrincipal {
    principal_id: String,
    #[serde(default)]
    actions: Vec<String>,
}

#[derive(Deserialize)]
struct FixtureExposure {
    element_id: String,
    exposure: Exposure,
    snapshot_seq: Json,
    #[serde(default)]
    decision_ref: Option<String>,
    #[serde(default)]
    recall_ref: Option<String>,
}

/// A setup step: a bare command, one whose raw result is captured into
/// parameters for later steps and cases, or host-recorded exposure entries.
#[derive(Deserialize)]
#[serde(untagged)]
enum Setup {
    Command(String),
    RecordExposures {
        record_exposures: Vec<FixtureExposure>,
        #[serde(default)]
        principal: Option<String>,
    },
    Step {
        command: String,
        #[serde(default)]
        principal: Option<String>,
        #[serde(default)]
        params: Map<String, Json>,
        /// Parameter name → JSON Pointer into the command's raw result.
        #[serde(default)]
        capture: BTreeMap<String, String>,
    },
}

#[derive(Deserialize)]
struct Case {
    name: String,
    /// Optional authenticated Principal executing this case.
    #[serde(default)]
    principal: Option<String>,
    /// The one command, or `None` for a batch case.
    #[serde(default)]
    command: Option<String>,
    /// The structured payloads §73.2 admits in place of `command`.
    #[serde(default)]
    language: Option<String>,
    #[serde(default, deserialize_with = "present_json")]
    ast: Option<Json>,
    #[serde(default, deserialize_with = "present_json")]
    control: Option<Json>,
    /// A batch sent as one multi-operation request; its `envelope` declares
    /// the execution mode §75 requires.
    #[serde(default)]
    operations: Option<Vec<BatchOperation>>,
    #[serde(default)]
    params: Map<String, Json>,
    expect: Expectation,
    /// Whether the order of a top-level result array is part of the contract.
    #[serde(default)]
    ordered: bool,
    /// Extra request-envelope members, merged over the ones the harness builds.
    #[serde(default)]
    envelope: Map<String, Json>,
    /// The parent-suite vectors this case pins (`tests/coverage.rs`).
    #[serde(default)]
    #[allow(dead_code)]
    vectors: Vec<String>,
}

#[derive(Deserialize)]
struct BatchOperation {
    #[serde(default)]
    command: Option<String>,
    #[serde(default)]
    language: Option<String>,
    #[serde(default, deserialize_with = "present_json")]
    ast: Option<Json>,
    #[serde(default, deserialize_with = "present_json")]
    control: Option<Json>,
    #[serde(default)]
    params: Map<String, Json>,
}

#[derive(Deserialize)]
struct Expectation {
    /// Assert that the result or rejection agrees with the advertised requirements.
    #[serde(default)]
    check_requires: bool,
    #[serde(default, deserialize_with = "present_json")]
    result: Option<Json>,
    /// A partial match: members and rows the answer must contain.
    #[serde(default, deserialize_with = "present_json")]
    result_contains: Option<Json>,
    /// Alternative partial result layouts accepted by the portable runner.
    result_contains_any: Option<Vec<Json>>,
    /// Successful operation statuses, in request order. Independent of the payload.
    operation_statuses: Option<Vec<OperationStatus>>,
    /// The registry code this case must fail with.
    #[serde(default)]
    error: Option<String>,
    alternative_errors: Option<Vec<String>>,
}

// An explicit null is an expectation, while an omitted member makes no assertion.
fn present_json<'de, D: Deserializer<'de>>(de: D) -> Result<Option<Json>, D::Error> {
    Json::deserialize(de).map(Some)
}

fn fixtures_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../fixtures/kip-conformance-2.0")
        .canonicalize()
        .expect("the 2.0 conformance fixtures must be present")
}

async fn open(fixture: &Fixture) -> CognitiveNexus {
    let db = AndaDB::connect(
        Arc::new(InMemory::new()),
        DBConfig {
            name: fixture.name.replace(['-', '.', ' '], "_"),
            description: "conformance".to_string(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let nexus = CognitiveNexus::connect(Arc::new(db)).await.unwrap();

    fn declare(source: &str, lock: &mut SchemaLock) -> SchemaPackage {
        let package = SchemaPackage::parse(source).expect("a fixture package must parse");
        let reference = package.package_ref().unwrap();
        lock.packages
            .insert(reference.package_id.clone(), reference.version.to_string());
        lock.states
            .insert(reference.package_id.clone(), PackageState::Active);
        package
    }

    // The Cognitive Memory Profile is always available; a fixture may add
    // packages of its own, which is how it declares the vocabulary its cases
    // need without depending on what some other fixture installed.
    let mut lock = SchemaLock::default();
    let mut sources = vec![COGNITIVE_MEMORY.to_string()];
    sources.extend(fixture.packages.iter().map(Json::to_string));
    for source in &sources {
        let package = declare(source, &mut lock);
        nexus
            .install_package(&package, "conformance")
            .await
            .unwrap();
    }
    nexus.activate_schema(DEFAULT_SPACE, lock).await.unwrap();
    let gov = nexus.governance();
    for p in &fixture.principals {
        gov.ensure_principal(PrincipalDraft {
            principal_id: p.principal_id.clone(),
            principal_class: principal_class::AGENT.into(),
            display_name: p.principal_id.clone(),
            auth_provider: "conformance".into(),
            auth_subject: p.principal_id.clone(),
        })
        .await
        .unwrap();
        if !p.actions.is_empty() {
            gov.create_grant(
                GrantDraft {
                    space_id: DEFAULT_SPACE.into(),
                    grantee_principal: p.principal_id.clone(),
                    actions: p.actions.clone(),
                    scope: AuthorityScope::default(),
                    ..Default::default()
                },
                SYSTEM_PRINCIPAL,
            )
            .await
            .unwrap();
        }
    }
    nexus
}

fn operation(command: &str, params: &Map<String, Json>) -> Json {
    json!({"command": command, "parameters": params})
}

/// The wire operation of one case, exactly as the fixture spells it: a payload
/// this engine should refuse has to reach it.
fn wire_operation(
    command: Option<&String>,
    language: Option<&String>,
    ast: Option<&Json>,
    control: Option<&Json>,
    params: Map<String, Json>,
) -> Json {
    let mut operation = Map::new();
    if let Some(command) = command {
        operation.insert("command".into(), json!(command));
    }
    if let Some(language) = language {
        operation.insert("language".into(), json!(language));
    }
    if let Some(ast) = ast {
        operation.insert("ast".into(), ast.clone());
    }
    if let Some(control) = control {
        // A CONTROL payload has no parameters to bind (§73.2).
        operation.insert("control".into(), control.clone());
    } else {
        operation.insert("parameters".into(), Json::Object(params));
    }
    Json::Object(operation)
}

struct Success {
    result: Json,
    statuses: Vec<OperationStatus>,
}

/// Submit the same prepared request as the transport. A rejected request has
/// a KIP error a fixture can assert on. An uncertain reply stops the harness.
async fn execute(
    nexus: &CognitiveNexus,
    operations: Vec<Json>,
    envelope: &Map<String, Json>,
) -> Result<Success, String> {
    execute_as(nexus, None, operations, envelope).await
}

async fn execute_as(
    nexus: &CognitiveNexus,
    principal: Option<&str>,
    operations: Vec<Json>,
    envelope: &Map<String, Json>,
) -> Result<Success, String> {
    let mut body = json!({"kip": KIP_VERSION, "operations": operations});
    body.as_object_mut().unwrap().extend(envelope.clone());
    let request = PreparedRequest::from_value(body).map_err(|err| err.name().to_string())?;
    let count = request.operations().len();
    let response = match principal {
        Some(pid) => {
            let session = nexus.session(AuthContext::principal(pid));
            request.execute(&session).await
        }
        None => request.execute(nexus).await,
    };
    flatten(response, count)
}

fn flatten(response: Response, count: usize) -> Result<Success, String> {
    assert_eq!(response.kip, KIP_VERSION, "invalid KIP response version");
    assert_ne!(
        response.status,
        TopLevelStatus::OutcomeUnknown,
        "execution outcome_unknown"
    );
    let failed = matches!(
        response.status,
        TopLevelStatus::Failed | TopLevelStatus::Partial
    );
    if let Some(error) = response.error {
        assert!(failed, "unexpected request error on {:?}", response.status);
        return Err(error.code);
    }
    assert_eq!(response.results.len(), count, "incomplete KIP response");
    for op in &response.results {
        if let Some(error) = &op.error {
            assert!(
                failed
                    && matches!(
                        op.status,
                        OperationStatus::Failed
                            | OperationStatus::Skipped
                            | OperationStatus::RolledBack
                    ),
                "inconsistent operation error"
            );
            return Err(error.code.clone());
        }
    }
    assert!(
        response.status == TopLevelStatus::Succeeded
            && response.results.iter().all(|op| matches!(
                op.status,
                OperationStatus::Succeeded | OperationStatus::NoEffect
            )),
        "response did not establish success for every operation"
    );
    Ok(Success {
        statuses: response.results.iter().map(|op| op.status).collect(),
        result: response
            .results
            .into_iter()
            .next()
            .and_then(|op| op.result)
            .unwrap_or(Json::Null),
    })
}

#[test]
#[should_panic(expected = "incomplete KIP response")]
fn an_incomplete_batch_cannot_satisfy_a_case() {
    let _ = flatten(Response::ok(json!(1)), 2);
}

#[test]
#[should_panic(expected = "execution outcome_unknown")]
fn an_uncertain_write_stops_the_suite_even_with_a_request_error() {
    let response = Response::outcome_unknown(anda_kip::KipError::outcome_unknown("lost reply"));
    let _ = flatten(response, 1);
}

/// Engine truth rather than behaviour: dropped before comparison.
const VOLATILE: &[&str] = &[
    "created_at",
    "updated_at",
    "authorization_view",
    "created_tx",
    "updated_tx",
    "tx_id",
    "committed_at",
    "valid_at",
    "content_digest",
    "score",
];

/// Ids become `C:<1>`, `P:<2>`, … in the order a sorted-key walk reaches them,
/// one counter across every kind (KIP `engine-runner.mjs`).
#[derive(Default)]
struct Normalizer {
    seen: BTreeMap<String, String>,
}

impl Normalizer {
    fn value(&mut self, value: &Json) -> Json {
        match value {
            Json::String(text) => {
                if text.parse::<anda_cognitive_nexus::id::ElementId>().is_ok() {
                    let next = self.seen.len() + 1;
                    let tag = text.split('-').next().unwrap_or("?");
                    Json::String(
                        self.seen
                            .entry(text.clone())
                            .or_insert_with(|| format!("{tag}:<{next}>"))
                            .clone(),
                    )
                } else {
                    value.clone()
                }
            }
            Json::Array(items) => Json::Array(items.iter().map(|v| self.value(v)).collect()),
            Json::Object(map) => {
                let mut keys: Vec<&String> = map.keys().collect();
                keys.sort_unstable();
                let mut out = Map::new();
                for key in keys {
                    if !VOLATILE.contains(&key.as_str()) {
                        out.insert(key.clone(), self.value(&map[key]));
                    }
                }
                Json::Object(out)
            }
            other => other.clone(),
        }
    }
}

fn canonical(value: &Json) -> String {
    // Sorted keys, so two structurally equal answers compare equal regardless
    // of how either engine ordered its object members.
    fn write(value: &Json, out: &mut String) {
        match value {
            Json::Object(map) => {
                let mut keys: Vec<&String> = map.keys().collect();
                keys.sort_unstable();
                out.push('{');
                for (index, key) in keys.iter().enumerate() {
                    if index > 0 {
                        out.push(',');
                    }
                    out.push_str(&Json::String((*key).clone()).to_string());
                    out.push(':');
                    write(&map[*key], out);
                }
                out.push('}');
            }
            Json::Array(items) => {
                out.push('[');
                for (index, item) in items.iter().enumerate() {
                    if index > 0 {
                        out.push(',');
                    }
                    write(item, out);
                }
                out.push(']');
            }
            scalar => out.push_str(&scalar.to_string()),
        }
    }
    let mut out = String::new();
    write(value, &mut out);
    out
}

/// `expect.result_contains`: objects match member by member, an expected array
/// needs a matching actual row per expected row, scalars match exactly.
fn contains(actual: &Json, expected: &Json) -> bool {
    match expected {
        Json::Array(rows) => actual.as_array().is_some_and(|actual| {
            rows.iter()
                .all(|row| actual.iter().any(|a| contains(a, row)))
        }),
        Json::Object(members) => actual.as_object().is_some_and(|actual| {
            members
                .iter()
                .all(|(key, value)| actual.get(key).is_some_and(|a| contains(a, value)))
        }),
        scalar => actual == scalar,
    }
}

enum Outcome {
    Pass,
    Skip(String),
    Fail(String),
}

fn has_id_placeholder(value: &Json) -> bool {
    static ID: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^[A-Z]:<[1-9][0-9]*>$").unwrap());
    match value {
        Json::String(text) => ID.is_match(text),
        Json::Array(items) => items.iter().any(has_id_placeholder),
        Json::Object(fields) => fields.values().any(has_id_placeholder),
        _ => false,
    }
}

async fn run_case(
    nexus: &CognitiveNexus,
    case: &Case,
    captured: &Map<String, Json>,
    capabilities: &Map<String, Json>,
) -> Outcome {
    assert!(
        case.ordered
            || !case
                .expect
                .result
                .as_ref()
                .and_then(Json::as_array)
                .is_some_and(|rows| rows.len() > 1 && rows.iter().any(has_id_placeholder)),
        "{}: multi-row results with ID placeholders need a stable row order and ordered: true",
        case.name
    );
    let mut required = case
        .envelope
        .get("requires")
        .and_then(Json::as_object)
        .into_iter()
        .flatten()
        .filter(|(_, value)| value.as_bool() == Some(true))
        .peekable();
    assert!(
        !case.expect.check_requires || required.peek().is_some(),
        "{}: check_requires needs a true request requirement",
        case.name
    );
    let missing_requires = required.any(|(name, _)| {
        capabilities
            .get(name)
            .is_none_or(|state| state.as_bool() == Some(false))
    });
    let served_actions = capabilities
        .get("control_operations")
        .and_then(Json::as_object)
        .and_then(|c| c.get("actions"))
        .and_then(Json::as_array);
    let control_unserved = |control: Option<&Json>| {
        let Some(action) = control
            .and_then(Json::as_object)
            .and_then(|c| c.get("action"))
            .and_then(Json::as_str)
            .filter(|a| !a.is_empty())
        else {
            return false;
        };
        if capabilities
            .get("control_operations")
            .is_some_and(|state| state.as_bool() == Some(false))
        {
            return true;
        }
        served_actions.is_some_and(|actions| !actions.iter().any(|a| a.as_str() == Some(action)))
    };
    let missing_control = control_unserved(case.control.as_ref())
        || case
            .operations
            .as_deref()
            .is_some_and(|ops| ops.iter().any(|op| control_unserved(op.control.as_ref())));
    let missing = missing_requires || missing_control;
    let expected_error = if case.expect.check_requires && missing {
        Some("UnsupportedCapability")
    } else {
        case.expect.error.as_deref()
    };
    let alternatives = case
        .expect
        .alternative_errors
        .as_deref()
        .unwrap_or_default();
    assert!(
        case.expect.alternative_errors.is_none()
            || (case.expect.error.is_some()
                && !case.expect.check_requires
                && alternatives.iter().all(|code| !code.is_empty())),
        "{}: alternative_errors requires an explicit expected error",
        case.name
    );
    assert!(
        case.expect
            .result_contains_any
            .as_ref()
            .is_none_or(|shapes| !shapes.is_empty()),
        "{}: result_contains_any must contain a partial result",
        case.name
    );
    let with_captured = |params: &Map<String, Json>| {
        let mut merged = captured.clone();
        merged.extend(params.clone());
        merged
    };
    let single = case.command.is_some() || case.ast.is_some() || case.control.is_some();
    let operations = match &case.operations {
        None if single => vec![wire_operation(
            case.command.as_ref(),
            case.language.as_ref(),
            case.ast.as_ref(),
            case.control.as_ref(),
            with_captured(&case.params),
        )],
        Some(batch) if !single => batch
            .iter()
            .map(|op| {
                wire_operation(
                    op.command.as_ref(),
                    op.language.as_ref(),
                    op.ast.as_ref(),
                    op.control.as_ref(),
                    with_captured(&op.params),
                )
            })
            .collect(),
        _ => panic!(
            "{}: a case carries one payload or one operations batch",
            case.name
        ),
    };
    if let Some(expected) = &case.expect.operation_statuses {
        assert!(
            expected.len() == operations.len()
                && case.expect.error.is_none()
                && expected.iter().all(|status| matches!(
                    status,
                    OperationStatus::Succeeded | OperationStatus::NoEffect
                )),
            "{}: operation_statuses needs one success status per operation and no expected error",
            case.name
        );
    }
    let success = match execute_as(nexus, case.principal.as_deref(), operations, &case.envelope)
        .await
    {
        Ok(success) => success,
        Err(error) if expected_error == Some(error.as_str()) || alternatives.contains(&error) => {
            return Outcome::Pass;
        }
        Err(error) if error == "UnsupportedCapability" && missing => return Outcome::Skip(error),
        Err(error) => {
            return Outcome::Fail(format!(
                "expected {}, got {error}",
                expected_error.unwrap_or("a result")
            ));
        }
    };
    let result = success.result;
    if let Some(expected) = expected_error {
        return Outcome::Fail(format!("expected {expected}, got {result:?}"));
    }
    if let Some(expected) = &case.expect.operation_statuses
        && *expected != success.statuses
    {
        return Outcome::Fail(format!(
            "expected operation statuses {expected:?}, got {:?}",
            success.statuses
        ));
    }
    let mut normalizer = Normalizer::default();
    let mut actual = normalizer.value(&result);
    if let Some(expected) = &case.expect.result {
        let mut expected = expected.clone();
        if !case.ordered
            && let (Json::Array(a), Json::Array(b)) = (&mut actual, &mut expected)
        {
            a.sort_by_key(canonical);
            b.sort_by_key(canonical);
        }
        if canonical(&actual) != canonical(&expected) {
            return Outcome::Fail(format!(
                "\n  expected {}\n  actual   {}",
                serde_json::to_string(&expected).unwrap(),
                serde_json::to_string(&actual).unwrap(),
            ));
        }
    }
    if let Some(expected) = &case.expect.result_contains
        && !contains(&result, expected)
    {
        return Outcome::Fail(format!(
            "\n  expected to contain {}\n  actual {}",
            serde_json::to_string(expected).unwrap(),
            serde_json::to_string(&actual).unwrap(),
        ));
    }
    if let Some(shapes) = &case.expect.result_contains_any
        && !shapes.iter().any(|shape| contains(&result, shape))
    {
        return Outcome::Fail(format!("expected one of {shapes:?}, got {actual}"));
    }
    Outcome::Pass
}

fn pointer(value: &Json, path: &str) -> Option<Json> {
    if path.is_empty() {
        Some(value.clone())
    } else {
        value.pointer(path).cloned()
    }
}

fn bind_setup_scalar<'a>(raw: &'a Json, captured: &'a Map<String, Json>) -> &'a Json {
    if let Some(s) = raw.as_str()
        && let Some(key) = s.strip_prefix(':')
        && !key.is_empty()
        && key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return captured
            .get(key)
            .unwrap_or_else(|| panic!("unbound setup parameter {s}"));
    }
    raw
}

fn bind_setup_str(raw: &str, captured: &Map<String, Json>) -> String {
    if let Some(key) = raw.strip_prefix(':')
        && !key.is_empty()
        && key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return captured
            .get(key)
            .and_then(Json::as_str)
            .unwrap_or_else(|| panic!("unbound string setup parameter {raw}"))
            .to_string();
    }
    raw.to_string()
}

#[tokio::test]
async fn kip_2_conformance() {
    let dir = fixtures_dir();
    let mut files: Vec<PathBuf> = std::fs::read_dir(&dir)
        .expect("the fixture directory must be readable")
        .filter_map(|entry| entry.ok().map(|entry| entry.path()))
        .filter(|path| {
            path.extension().is_some_and(|ext| ext == "json")
                && path.file_name().is_some_and(|name| name != "manifest.json")
        })
        .collect();
    files.sort();
    assert!(!files.is_empty(), "no fixtures found in {}", dir.display());

    let mut failures: Vec<String> = Vec::new();
    let mut pending: Vec<String> = Vec::new();
    let mut skips: Vec<String> = Vec::new();
    let (mut cases, mut passed) = (0usize, 0usize);

    for path in files {
        let source = std::fs::read_to_string(&path).unwrap();
        let fixture: Fixture =
            serde_json::from_str(&source).unwrap_or_else(|err| panic!("{}: {err}", path.display()));
        let is_pending = fixture.status.as_deref() == Some("pending_engine");
        let report = if is_pending {
            &mut pending
        } else {
            &mut failures
        };
        let nexus = open(&fixture).await;

        let mut captured = Map::new();
        let mut setup_ok = true;
        for (index, step) in fixture.setup.iter().enumerate() {
            if let Setup::RecordExposures {
                record_exposures,
                principal,
            } = step
            {
                let entries: Vec<ExposureInput> = record_exposures
                    .iter()
                    .map(|e| ExposureInput {
                        element_id: bind_setup_str(&e.element_id, &captured),
                        exposure: e.exposure,
                        snapshot_seq: bind_setup_scalar(&e.snapshot_seq, &captured)
                            .as_u64()
                            .expect("exposure snapshot_seq must be u64"),
                        decision_ref: e
                            .decision_ref
                            .as_deref()
                            .map(|s| bind_setup_str(s, &captured)),
                        recall_ref: e
                            .recall_ref
                            .as_deref()
                            .map(|s| bind_setup_str(s, &captured)),
                    })
                    .collect();
                let session = match principal.as_deref() {
                    Some(pid) => nexus.session(AuthContext::principal(pid)),
                    None => nexus.session(AuthContext::system()),
                };
                if let Err(err) = session.record_exposures(DEFAULT_SPACE, entries).await {
                    report.push(format!(
                        "{} setup[{index}] record_exposures failed with {}",
                        fixture.name,
                        err.name()
                    ));
                    setup_ok = false;
                    break;
                }
                continue;
            }
            let (command, principal, params, capture) = match step {
                Setup::Command(command) => (command, None, Map::new(), BTreeMap::new()),
                Setup::Step {
                    command,
                    principal,
                    params,
                    capture,
                } => (
                    command,
                    principal.as_deref(),
                    params.clone(),
                    capture.clone(),
                ),
                Setup::RecordExposures { .. } => unreachable!(),
            };
            let mut merged = captured.clone();
            merged.extend(params);
            let result = match execute_as(
                &nexus,
                principal,
                vec![operation(command, &merged)],
                &Map::new(),
            )
            .await
            {
                Ok(success) => success.result,
                Err(error) => {
                    report.push(format!(
                        "{} setup[{index}] failed with {error}:\n{command}",
                        fixture.name
                    ));
                    setup_ok = false;
                    break;
                }
            };
            for (name, path) in capture {
                match pointer(&result, &path) {
                    Some(value) => {
                        captured.insert(name, value);
                    }
                    None => {
                        report.push(format!(
                            "{} setup[{index}] result is missing {path}",
                            fixture.name
                        ));
                        setup_ok = false;
                    }
                }
            }
            if !setup_ok {
                break;
            }
        }
        if !setup_ok {
            cases += fixture.cases.len();
            continue;
        }

        let mut capabilities = Map::new();
        if fixture.cases.iter().any(|case| {
            case.envelope.contains_key("requires")
                || case.control.is_some()
                || case
                    .operations
                    .as_deref()
                    .is_some_and(|ops| ops.iter().any(|op| op.control.is_some()))
        }) {
            let describe = operation("DESCRIBE CAPABILITIES", &Map::new());
            let about = execute(&nexus, vec![describe], &Map::new())
                .await
                .expect("DESCRIBE CAPABILITIES");
            let supported = about.result["supported"]
                .as_object()
                .expect("DESCRIBE CAPABILITIES must return a supported map");
            capabilities.clone_from(supported);
            let registry = supported
                .get("registry")
                .and_then(Json::as_object)
                .expect("missing capability registry");
            capabilities.extend(registry.clone());
        }
        for case in &fixture.cases {
            cases += 1;
            match run_case(&nexus, case, &captured, &capabilities).await {
                Outcome::Pass => passed += 1,
                Outcome::Skip(code) => {
                    skips.push(format!("{} / {}: {code}", fixture.name, case.name))
                }
                Outcome::Fail(message) => {
                    report.push(format!("{} / {}: {message}", fixture.name, case.name))
                }
            }
        }
    }

    println!(
        "engine suite: {passed} passed, {} skipped, {} failed, {} pending-engine failures, of {cases}",
        skips.len(),
        failures.len(),
        pending.len()
    );
    for skip in &skips {
        println!("SKIP_UNSUPPORTED {skip}");
    }
    for failure in &pending {
        println!("PENDING_ENGINE {failure}");
    }
    assert!(
        failures.is_empty(),
        "{} of {cases} conformance case(s) failed:\n\n{}",
        failures.len(),
        failures.join("\n\n")
    );
}
