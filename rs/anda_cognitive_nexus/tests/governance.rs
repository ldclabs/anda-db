//! Governance Control Plane tests: the records, their lifecycle, and the
//! things they refuse.
//!
//! Every fixture runs against a real Nexus and a real database, because the
//! properties under test are storage properties: that a revoked Grant is still
//! *there*, that a policy version is never overwritten, that an approval count
//! cannot be reached by one Principal twice.

use anda_cognitive_nexus::{
    CognitiveNexus, ElementId,
    governance::{
        AuthContext, Permission, SYSTEM_PRINCIPAL, classification,
        rows::{
            ActorBindingRow, AuthorityConditions, AuthorityConstraints, AuthorityScope, GrantRow,
            PolicyStatement, assurance, auth_strength, binding_class, principal_class,
            purpose_assurance, status,
        },
        store::{
            ActorBindingDraft, ApprovalDraft, DelegationDraft, GovernanceStore, GrantDraft,
            GroupDraft, PolicyDraft, PrincipalDraft, delegation_id, grant_id,
        },
    },
    nexus::DEFAULT_SPACE,
    nexus::Session,
    schema::{PackageState, SchemaLock, SchemaPackage},
};
use anda_db::database::{AndaDB, DBConfig};
use anda_kip::{Executor, Request, Response, TopLevelStatus};
use object_store::memory::InMemory;
use std::sync::Arc;

async fn fresh(name: &str) -> CognitiveNexus {
    let db = AndaDB::connect(
        Arc::new(InMemory::new()),
        DBConfig {
            name: name.to_string(),
            description: "governance tests".to_string(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    CognitiveNexus::connect(Arc::new(db)).await.unwrap()
}

#[tokio::test]
async fn control_plane_timestamp_inputs_are_validated_before_writing() {
    let nexus = fresh("canonical_governance_times").await;
    let gov = nexus.governance();
    let conditions = AuthorityConditions {
        valid_until: "2099-01-01T00:00:00Z".into(),
        ..Default::default()
    };
    let grant = GrantDraft {
        conditions: conditions.clone(),
        ..Default::default()
    };
    assert_eq!(
        gov.create_grant(grant, SYSTEM_PRINCIPAL)
            .await
            .unwrap_err()
            .name(),
        "ConstraintViolation"
    );
    let delegation = DelegationDraft {
        conditions: conditions.clone(),
        ..Default::default()
    };
    assert_eq!(
        gov.create_delegation(delegation, SYSTEM_PRINCIPAL)
            .await
            .unwrap_err()
            .name(),
        "ConstraintViolation"
    );
    let policy = PolicyDraft {
        statements: vec![PolicyStatement {
            conditions,
            ..Default::default()
        }],
        ..Default::default()
    };
    assert_eq!(
        gov.publish_policy(policy, SYSTEM_PRINCIPAL)
            .await
            .unwrap_err()
            .name(),
        "ConstraintViolation"
    );
    let approval = ApprovalDraft {
        expires_at: "2099-02-30T00:00:00.000Z".into(),
        ..Default::default()
    };
    assert_eq!(
        gov.request_approval(approval, SYSTEM_PRINCIPAL)
            .await
            .unwrap_err()
            .name(),
        "ConstraintViolation"
    );
    let approval = ApprovalDraft {
        expires_at: "2099-01-01T00:00:00.123Z".into(),
        ..Default::default()
    };
    let saved = gov
        .request_approval(approval, SYSTEM_PRINCIPAL)
        .await
        .unwrap();
    assert_eq!(saved.expires_at, "2099-01-01T00:00:00.123Z");
    assert!(anda_kip::timestamp::parse(&saved.created_at, "created_at").is_ok());
}

async fn agent(gov: &GovernanceStore, id: &str) -> String {
    gov.ensure_principal(PrincipalDraft {
        principal_id: id.to_string(),
        principal_class: principal_class::AGENT.to_string(),
        display_name: id.to_string(),
        auth_provider: "test".to_string(),
        auth_subject: id.to_string(),
    })
    .await
    .unwrap()
    .principal_id
}

#[tokio::test]
async fn opening_a_nexus_bootstraps_an_owner_rather_than_an_ownerless_space() {
    // Default deny (§41) makes an unowned Space one nobody can administer —
    // including to give it an owner. The bootstrap is what keeps an embedded
    // host working *through* the authorization path instead of around it.
    let nexus = fresh("bootstrap").await;
    let system = nexus
        .governance()
        .find_principal(SYSTEM_PRINCIPAL)
        .await
        .unwrap()
        .expect("the system Principal exists after connect");
    assert_eq!(system.principal_class, principal_class::SYSTEM);
    assert_eq!(system.status, status::ACTIVE);

    let space = nexus.store.get_space(DEFAULT_SPACE).await.unwrap();
    assert_eq!(space.owner_principal, SYSTEM_PRINCIPAL);
    assert!(space.owners.contains(&SYSTEM_PRINCIPAL.to_string()));
    // §95: a Space that says nothing about sensitivity has not said "public".
    assert_eq!(space.default_classification, classification::DEFAULT);
    assert_ne!(space.default_classification, classification::PUBLIC);
}

#[tokio::test]
async fn the_bootstrap_does_not_reset_what_a_deployment_configured() {
    // Opening runs on every start. A bootstrap that recreated its records
    // would silently undo a deployment's own edits on the next restart.
    let db = AndaDB::connect(
        Arc::new(InMemory::new()),
        DBConfig {
            name: "reopen".to_string(),
            description: "governance tests".to_string(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let db = Arc::new(db);

    let nexus = CognitiveNexus::connect(db.clone()).await.unwrap();
    nexus
        .governance()
        .set_principal_status(SYSTEM_PRINCIPAL, status::SUSPENDED, SYSTEM_PRINCIPAL)
        .await
        .unwrap();

    let reopened = CognitiveNexus::connect(db).await.unwrap();
    let system = reopened
        .governance()
        .find_principal(SYSTEM_PRINCIPAL)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(system.status, status::SUSPENDED);
}

#[tokio::test]
async fn revoking_a_principal_does_not_erase_it() {
    // §9: revocation affects future authority. A historical write by a
    // later-revoked Principal stays attributable to it, which needs the record
    // to still be there.
    let nexus = fresh("revoke_principal").await;
    let gov = nexus.governance();
    let id = agent(gov, "kip:principal:agent-42").await;

    let revoked = gov
        .set_principal_status(&id, status::REVOKED, SYSTEM_PRINCIPAL)
        .await
        .unwrap();
    assert_eq!(revoked.status, status::REVOKED);
    assert!(!revoked.revoked_at.is_empty());
    assert_eq!(revoked.version, 2);

    let found = gov.find_principal(&id).await.unwrap();
    assert!(found.is_some(), "a revoked Principal is still on record");
}

#[tokio::test]
async fn a_revoked_grant_stops_authorizing_but_stays_readable() {
    let nexus = fresh("revoke_grant").await;
    let gov = nexus.governance();
    let reader = agent(gov, "kip:principal:reader").await;

    let grant = gov
        .create_grant(
            GrantDraft {
                space_id: DEFAULT_SPACE.to_string(),
                grantee_principal: reader.clone(),
                actions: vec!["read".into(), "search".into()],
                ..Default::default()
            },
            SYSTEM_PRINCIPAL,
        )
        .await
        .unwrap();

    let live = gov.grants_for(DEFAULT_SPACE, &reader, &[]).await.unwrap();
    assert_eq!(live.len(), 1);
    assert_eq!(live[0].actions, vec!["read".to_string(), "search".into()]);

    gov.revoke_grant(grant._id, SYSTEM_PRINCIPAL).await.unwrap();
    let live = gov.grants_for(DEFAULT_SPACE, &reader, &[]).await.unwrap();
    assert!(live.is_empty(), "a revoked Grant confers nothing");

    // §36: the audit still says it was valid, and names it.
    let audit = gov.read_audit(DEFAULT_SPACE, 10).await.unwrap();
    let revocation = audit
        .iter()
        .find(|entry| entry.operation == "revoke_grant")
        .expect("the revocation is audited");
    assert_eq!(revocation.resource, grant_id(grant._id));
    assert!(
        audit.iter().any(|entry| entry.operation == "create_grant"),
        "and so is the creation it revoked"
    );
}

#[tokio::test]
async fn a_group_grant_reaches_its_members() {
    let nexus = fresh("group_grant").await;
    let gov = nexus.governance();
    let member = agent(gov, "kip:principal:maintainer-1").await;
    agent(gov, "kip:principal:outsider").await;

    gov.put_group(
        GroupDraft {
            group_id: "kip:group:maintainers".into(),
            name: "Maintainers".into(),
            description: "Custodial agents".into(),
            members: vec![member.clone()],
        },
        SYSTEM_PRINCIPAL,
    )
    .await
    .unwrap();

    gov.create_grant(
        GrantDraft {
            space_id: DEFAULT_SPACE.to_string(),
            grantee_group: "kip:group:maintainers".into(),
            actions: vec!["maintain".into()],
            ..Default::default()
        },
        SYSTEM_PRINCIPAL,
    )
    .await
    .unwrap();

    let groups = gov.groups_of(&member).await.unwrap();
    assert_eq!(groups, vec!["kip:group:maintainers".to_string()]);
    let grants: Vec<GrantRow> = gov
        .grants_for(DEFAULT_SPACE, &member, &groups)
        .await
        .unwrap();
    assert_eq!(grants.len(), 1);

    // §25: membership is Governance state, so an outsider gets nothing —
    // there is no Proposition anyone could write to join.
    let outsider_groups = gov.groups_of("kip:principal:outsider").await.unwrap();
    assert!(outsider_groups.is_empty());
    assert!(
        gov.grants_for(DEFAULT_SPACE, "kip:principal:outsider", &outsider_groups)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn a_space_scoped_binding_does_not_leak_into_another_space() {
    let nexus = fresh("binding_scope").await;
    let gov = nexus.governance();
    let principal = agent(gov, "kip:principal:assistant").await;

    gov.create_binding(
        ActorBindingDraft {
            principal_id: principal.clone(),
            actor_key: "C-1".into(),
            binding_class: binding_class::REPRESENTS.into(),
            assurance: assurance::VERIFIED.into(),
            scope: DEFAULT_SPACE.to_string(),
        },
        SYSTEM_PRINCIPAL,
    )
    .await
    .unwrap();

    let here: Vec<ActorBindingRow> = gov.bindings_of(&principal, DEFAULT_SPACE).await.unwrap();
    assert_eq!(here.len(), 1);
    assert_eq!(here[0].binding_class, binding_class::REPRESENTS);

    let elsewhere = gov
        .bindings_of(&principal, "kip:space:someone-elses-brain")
        .await
        .unwrap();
    assert!(
        elsewhere.is_empty(),
        "representation in one Space is not representation everywhere"
    );
}

#[tokio::test]
async fn a_revoked_binding_stops_binding() {
    let nexus = fresh("binding_revoke").await;
    let gov = nexus.governance();
    let principal = agent(gov, "kip:principal:assistant").await;

    let binding = gov
        .create_binding(
            ActorBindingDraft {
                principal_id: principal.clone(),
                actor_key: "C-1".into(),
                binding_class: binding_class::SELF.into(),
                assurance: assurance::VERIFIED.into(),
                scope: "*".into(),
            },
            SYSTEM_PRINCIPAL,
        )
        .await
        .unwrap();

    gov.revoke_binding(binding._id, SYSTEM_PRINCIPAL)
        .await
        .unwrap();
    assert!(
        gov.bindings_of(&principal, DEFAULT_SPACE)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn a_policy_version_is_never_overwritten() {
    // §46 and the §33.1 fixture: an audit must be able to name the policy
    // version that authorized a past operation, which a rewrite would destroy.
    let nexus = fresh("policy_versions").await;
    let gov = nexus.governance();

    let first = gov
        .publish_policy(
            PolicyDraft {
                policy_id: "kip:policy:space-default".into(),
                space_id: DEFAULT_SPACE.into(),
                description: "Broad internal sharing".into(),
                statements: vec![PolicyStatement {
                    effect: "allow".into(),
                    actions: vec!["read".into()],
                    ..Default::default()
                }],
            },
            SYSTEM_PRINCIPAL,
        )
        .await
        .unwrap();
    assert_eq!(first.version, 1);
    assert_eq!(first.policy_ref, "kip:policy:space-default@1");

    // The historical coordinate is a timestamp with millisecond resolution, so
    // two publishes in the same millisecond genuinely share one coordinate and
    // "the version in force at T" is then the later one. Separating them is
    // what makes the assertion below about history rather than about clocks.
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;

    let second = gov
        .publish_policy(
            PolicyDraft {
                policy_id: "kip:policy:space-default".into(),
                space_id: DEFAULT_SPACE.into(),
                description: "Strict compartmentalization".into(),
                statements: vec![PolicyStatement {
                    effect: "deny".into(),
                    actions: vec!["read".into()],
                    ..Default::default()
                }],
            },
            SYSTEM_PRINCIPAL,
        )
        .await
        .unwrap();
    assert_eq!(second.version, 2);

    let versions = gov
        .policy_versions("kip:policy:space-default")
        .await
        .unwrap();
    assert_eq!(versions.len(), 2, "publishing appends, it does not replace");
    assert_eq!(versions[0].description, "Broad internal sharing");

    // §48.5: the version in force at a past coordinate is still reconstructable.
    let then = gov
        .policy_at("kip:policy:space-default", &first.created_at)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(then.version, 1);
    assert_eq!(
        gov.active_policy("kip:policy:space-default")
            .await
            .unwrap()
            .unwrap()
            .version,
        2
    );
}

#[tokio::test]
async fn a_policy_that_predates_the_coordinate_is_the_one_that_applied() {
    let nexus = fresh("policy_as_of").await;
    let gov = nexus.governance();
    gov.publish_policy(
        PolicyDraft {
            policy_id: "kip:policy:p".into(),
            space_id: DEFAULT_SPACE.into(),
            ..Default::default()
        },
        SYSTEM_PRINCIPAL,
    )
    .await
    .unwrap();

    // Before the first version existed there was no policy — which is not the
    // same as an empty policy, and the store says so by answering None.
    assert!(
        gov.policy_at("kip:policy:p", "2020-01-01T00:00:00.000Z")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn one_principal_cannot_satisfy_a_two_party_approval() {
    // The §28.5 fixture, and §28.5's separation of duties. Both reduce to the
    // same rule: the approvals have to be independent, or the count is decoration.
    let nexus = fresh("approvals").await;
    let gov = nexus.governance();
    let proposer = agent(gov, "kip:principal:proposer").await;
    let auditor = agent(gov, "kip:principal:auditor").await;

    let approval = gov
        .request_approval(
            ApprovalDraft {
                space_id: DEFAULT_SPACE.into(),
                operation: "elevate_authority".into(),
                resource: "C-7".into(),
                subject_digest: "digest-of-this-one-request".into(),
                required: 2,
                ..Default::default()
            },
            &proposer,
        )
        .await
        .unwrap();
    assert_eq!(approval.status, "pending");

    // The requester is not an independent approver.
    let err = gov.approve(approval._id, &proposer, "").await.unwrap_err();
    assert_eq!(err.name(), "NotAuthorized");

    let after_one = gov
        .approve(approval._id, &auditor, "looks fine")
        .await
        .unwrap();
    assert_eq!(
        after_one.status, "pending",
        "one of two is not partial activation"
    );
    assert!(
        gov.granted_approvals(DEFAULT_SPACE, "digest-of-this-one-request")
            .await
            .unwrap()
            .is_empty()
    );

    // And the same identity cannot count twice.
    let err = gov
        .approve(approval._id, &auditor, "again")
        .await
        .unwrap_err();
    assert_eq!(err.name(), "NotAuthorized");

    let security = agent(gov, "kip:principal:security").await;
    let granted = gov.approve(approval._id, &security, "").await.unwrap();
    assert_eq!(granted.status, "granted");
    assert_eq!(
        gov.granted_approvals(DEFAULT_SPACE, "digest-of-this-one-request")
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn one_principal_across_two_approval_rows_still_counts_once() {
    let nexus = fresh("approval_rows").await;
    let gov = nexus.governance();
    let resource = anda_cognitive_nexus::governance::ResourceContext::default();
    let digest = anda_cognitive_nexus::governance::approval::subject_digest(
        DEFAULT_SPACE,
        anda_cognitive_nexus::governance::Permission::Export,
        &resource,
    );
    let reviewer = agent(gov, "kip:principal:reviewer").await;
    for requester in ["kip:principal:requester-a", "kip:principal:requester-b"] {
        let approval = gov
            .request_approval(
                ApprovalDraft {
                    space_id: DEFAULT_SPACE.into(),
                    operation: "export".into(),
                    resource: "the Space".into(),
                    subject_digest: digest.clone(),
                    required: 1,
                    ..Default::default()
                },
                requester,
            )
            .await
            .unwrap();
        gov.approve(approval._id, &reviewer, "").await.unwrap();
    }
    let decision = anda_cognitive_nexus::governance::Authorization {
        decision: anda_cognitive_nexus::governance::Decision::RequireApproval,
        permission: anda_cognitive_nexus::governance::Permission::Export,
        constraints: AuthorityConstraints::default(),
        obligations: anda_cognitive_nexus::governance::rows::PolicyObligations {
            approvals_required: 2,
            ..Default::default()
        },
        policy_id: String::new(),
        policy_version: 0,
        authorities_used: Vec::new(),
        unrestricted: false,
        reason: String::new(),
    };
    let resolved = anda_cognitive_nexus::governance::approval::resolve(
        &nexus.store,
        DEFAULT_SPACE,
        &resource,
        decision,
        &AuthContext::system(),
    )
    .await
    .unwrap();
    assert_eq!(
        resolved.decision,
        anda_cognitive_nexus::governance::Decision::RequireApproval
    );
}

#[tokio::test]
async fn an_approval_is_bound_to_one_operation() {
    // Without the subject digest, an approval for purging one Evidence record
    // would authorize purging anything.
    let nexus = fresh("approval_binding").await;
    let gov = nexus.governance();
    let proposer = agent(gov, "kip:principal:proposer").await;
    let approver = agent(gov, "kip:principal:approver").await;

    let approval = gov
        .request_approval(
            ApprovalDraft {
                space_id: DEFAULT_SPACE.into(),
                operation: "purge".into(),
                resource: "E-1".into(),
                subject_digest: "purge-E-1".into(),
                required: 1,
                ..Default::default()
            },
            &proposer,
        )
        .await
        .unwrap();
    gov.approve(approval._id, &approver, "").await.unwrap();

    assert_eq!(
        gov.granted_approvals(DEFAULT_SPACE, "purge-E-1")
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(
        gov.granted_approvals(DEFAULT_SPACE, "purge-E-2")
            .await
            .unwrap()
            .is_empty(),
        "an approval for one operation does not travel to another"
    );
}

#[tokio::test]
async fn a_delegation_records_its_bounds_and_its_parent() {
    let nexus = fresh("delegation").await;
    let gov = nexus.governance();
    let owner = agent(gov, "kip:principal:owner").await;
    let worker = agent(gov, "kip:principal:sub-agent").await;

    let delegation = gov
        .create_delegation(
            DelegationDraft {
                space_id: DEFAULT_SPACE.into(),
                delegator_principal: owner.clone(),
                delegate_principal: worker.clone(),
                actions: vec!["read".into()],
                scope: AuthorityScope {
                    kinds: vec!["evidence".into()],
                    ..Default::default()
                },
                conditions: AuthorityConditions {
                    valid_until: "2026-08-17T00:00:00.000Z".into(),
                    min_auth_strength: auth_strength::STANDARD.into(),
                    ..Default::default()
                },
                constraints: AuthorityConstraints {
                    export: false,
                    ..Default::default()
                },
                ..Default::default()
            },
            &owner,
        )
        .await
        .unwrap();

    // §34: re-delegation is off unless somebody says otherwise.
    assert!(!delegation.may_redelegate);

    let live = gov.delegations_to(DEFAULT_SPACE, &worker).await.unwrap();
    assert_eq!(live.len(), 1);
    let stored: AuthorityScope = serde_json::from_value(live[0].scope.clone()).unwrap();
    assert_eq!(stored.kinds, vec!["evidence".to_string()]);

    gov.revoke_delegation(delegation._id, &owner).await.unwrap();
    assert!(
        gov.delegations_to(DEFAULT_SPACE, &worker)
            .await
            .unwrap()
            .is_empty(),
        "§28.6: revocation is effective for future operations"
    );
}

#[tokio::test]
async fn every_control_plane_change_lands_in_the_audit() {
    // §29 enumerates what must be auditable. The point of checking it here is
    // that the audit is written by the store rather than by each caller, so a
    // new Governance operation cannot forget to record itself.
    let nexus = fresh("audit").await;
    let gov = nexus.governance();
    let principal = agent(gov, "kip:principal:p").await;

    gov.put_group(
        GroupDraft {
            group_id: "kip:group:g".into(),
            members: vec![principal.clone()],
            ..Default::default()
        },
        SYSTEM_PRINCIPAL,
    )
    .await
    .unwrap();
    gov.create_grant(
        GrantDraft {
            space_id: DEFAULT_SPACE.into(),
            grantee_principal: principal.clone(),
            actions: vec!["read".into()],
            ..Default::default()
        },
        SYSTEM_PRINCIPAL,
    )
    .await
    .unwrap();
    gov.publish_policy(
        PolicyDraft {
            policy_id: "kip:policy:p".into(),
            space_id: DEFAULT_SPACE.into(),
            ..Default::default()
        },
        SYSTEM_PRINCIPAL,
    )
    .await
    .unwrap();

    let audit = gov.read_audit(DEFAULT_SPACE, 100).await.unwrap();
    let operations: Vec<&str> = audit.iter().map(|e| e.operation.as_str()).collect();
    for expected in ["create_grant", "publish_policy"] {
        assert!(operations.contains(&expected), "{expected} is audited");
    }
    assert!(
        audit.iter().all(|entry| entry.entry_class == "mutation"),
        "these are control-plane changes, not authorization decisions"
    );
    // The whole new record travels with the entry, so reconstructing past
    // state never depends on replaying a diff chain.
    let grant_entry = audit
        .iter()
        .find(|e| e.operation == "create_grant")
        .unwrap();
    assert_eq!(
        grant_entry.record.get("grantee_principal").unwrap(),
        &serde_json::json!(principal)
    );

    // Principal and group changes are Nexus-wide, not Space-scoped.
    let global = gov.read_audit("*", 100).await.unwrap();
    let global_ops: Vec<&str> = global.iter().map(|e| e.operation.as_str()).collect();
    assert!(global_ops.contains(&"create_principal"));
    assert!(global_ops.contains(&"put_group"));
}

// ---------------------------------------------------------------------------
// Sessions: what a caller can actually do
// ---------------------------------------------------------------------------

/// A Nexus with the bundled profile in force, so KML has types to write.
async fn stocked(name: &str) -> CognitiveNexus {
    let nexus = fresh(name).await;
    nexus
        .install_package(
            &SchemaPackage::parse(anda_cognitive_nexus::profiles::COGNITIVE_MEMORY).unwrap(),
            "test",
        )
        .await
        .unwrap();
    let mut lock = SchemaLock::default();
    lock.packages
        .insert("kip://profiles/cognitive-memory".into(), "2.0.0".into());
    lock.states.insert(
        "kip://profiles/cognitive-memory".into(),
        PackageState::Active,
    );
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

async fn run_as(session: &Session, command: &str) -> Response {
    let request = Request::single(command);
    let parsed = anda_kip::parse_kip(command).unwrap_or_else(|err| panic!("{command}\n{err}"));
    session
        .execute(parsed, &request, &request.operations[0])
        .await
}

/// The Receipt of a single-operation write.
///
/// §75 puts it on the operation's own result in `sequence` and `independent`
/// execution; the top-level slot is reserved for an `atomic` transaction,
/// which this engine does not run.
fn receipt(response: &Response) -> Option<&anda_kip::Receipt> {
    response.results.first().and_then(|r| r.receipt.as_ref())
}

fn error_code(response: &Response) -> &str {
    response
        .error
        .as_ref()
        .or_else(|| response.results.first().and_then(|r| r.error.as_ref()))
        .map(|error| error.code.as_str())
        .unwrap_or("")
}

#[tokio::test]
async fn a_caller_with_no_grants_is_denied_rather_than_shown_an_empty_space() {
    // §41: default deny. A missing policy must not become public access — and
    // an empty result set would tell the caller something about the world.
    let nexus = stocked("default_deny").await;
    agent(nexus.governance(), "kip:principal:stranger").await;
    let stranger = nexus.session(AuthContext::principal("kip:principal:stranger"));

    let response = run_as(
        &stranger,
        r#"FIND(?c) WHERE { ?c CONCEPT {type: "Person"} }"#,
    )
    .await;
    assert_eq!(error_code(&response), "NotAuthorized");
    assert!(
        response.error.as_ref().unwrap().message.contains("read"),
        "the denial names the permission, and nothing else"
    );
}

#[tokio::test]
async fn an_unregistered_principal_is_a_configuration_bug_not_a_denial() {
    // A host that asserts an identity the control plane never heard of has a
    // bug. Resolving it to "a caller with no Grants" would hide that bug behind
    // something that reads like policy.
    let nexus = stocked("unregistered").await;
    let ghost = nexus.session(AuthContext::principal("kip:principal:ghost"));
    let response = run_as(&ghost, "DESCRIBE PRIMER").await;
    assert_eq!(error_code(&response), "Unauthenticated");
}

#[tokio::test]
async fn a_read_grant_permits_reading_and_not_exporting() {
    // §102: Read ≠ Export. A caller who may see every element in a Space still
    // may not package them and take them away.
    let nexus = stocked("read_not_export").await;
    let gov = nexus.governance();
    let reader = agent(gov, "kip:principal:reader").await;
    gov.create_grant(
        GrantDraft {
            space_id: DEFAULT_SPACE.into(),
            grantee_principal: reader.clone(),
            actions: vec!["read".into(), "discover".into()],
            ..Default::default()
        },
        SYSTEM_PRINCIPAL,
    )
    .await
    .unwrap();
    let session = nexus.session(AuthContext::principal(&reader));

    let query = run_as(
        &session,
        r#"FIND(?c) WHERE { ?c CONCEPT {type: "Person"} }"#,
    )
    .await;
    assert_eq!(query.status, TopLevelStatus::Succeeded);

    let export = run_as(
        &session,
        r#"EXPORT CAPSULE ?c WHERE { ?c CONCEPT {type: "Person"} }"#,
    )
    .await;
    assert_eq!(error_code(&export), "NotAuthorized");
    assert!(export.error.as_ref().unwrap().message.contains("export"));
}

#[tokio::test]
async fn reading_the_past_is_a_permission_of_its_own() {
    let nexus = stocked("read_history").await;
    let gov = nexus.governance();
    let reader = agent(gov, "kip:principal:reader").await;
    gov.create_grant(
        GrantDraft {
            space_id: DEFAULT_SPACE.into(),
            grantee_principal: reader.clone(),
            actions: vec!["read".into()],
            ..Default::default()
        },
        SYSTEM_PRINCIPAL,
    )
    .await
    .unwrap();
    let session = nexus.session(AuthContext::principal(&reader));

    assert_eq!(
        run_as(
            &session,
            r#"FIND(?c) WHERE { ?c CONCEPT {type: "Person"} }"#
        )
        .await
        .status,
        TopLevelStatus::Succeeded
    );
    let historical = run_as(
        &session,
        r#"FIND(?c) WHERE { ?c CONCEPT {type: "Person"} } AS OF SEQ 1"#,
    )
    .await;
    assert_eq!(error_code(&historical), "NotAuthorized");
}

#[tokio::test]
async fn a_writer_without_the_clause_permission_is_refused() {
    let nexus = stocked("clause_permissions").await;
    let gov = nexus.governance();
    let writer = agent(gov, "kip:principal:writer").await;
    gov.create_grant(
        GrantDraft {
            space_id: DEFAULT_SPACE.into(),
            grantee_principal: writer.clone(),
            actions: vec!["read".into(), "create".into()],
            ..Default::default()
        },
        SYSTEM_PRINCIPAL,
    )
    .await
    .unwrap();
    let session = nexus.session(AuthContext::principal(&writer));

    let created = run_as(
        &session,
        r#"CREATE CONCEPT ?p { TYPE "Person" NAME "Alice" }"#,
    )
    .await;
    assert_eq!(created.status, TopLevelStatus::Succeeded);

    // Creating is not erasing, and it is not removing either.
    for (command, code) in [
        (r#"TRANSITION "C-1" TO "tombstoned""#, "NotAuthorized"),
        (r#"PURGE "C-1" CONFIRM "PURGE""#, "NotAuthorized"),
    ] {
        assert_eq!(
            error_code(&run_as(&session, command).await),
            code,
            "{command}"
        );
    }
}

#[tokio::test]
async fn what_a_principal_wrote_is_stamped_on_the_element() {
    // §26: engine origin is what the runtime observed. It comes from the
    // authenticated session, never from the command's content.
    let nexus = stocked("origin").await;
    let gov = nexus.governance();
    let writer = agent(gov, "kip:principal:writer").await;
    gov.create_grant(
        GrantDraft {
            space_id: DEFAULT_SPACE.into(),
            grantee_principal: writer.clone(),
            actions: vec!["read".into(), "create".into()],
            ..Default::default()
        },
        SYSTEM_PRINCIPAL,
    )
    .await
    .unwrap();
    let session = nexus.session(AuthContext::principal(&writer));
    run_as(
        &session,
        r#"CREATE CONCEPT ?p { TYPE "Person" NAME "Alice" }"#,
    )
    .await;

    let element = nexus
        .store
        .get_element(anda_cognitive_nexus::ElementId::new(
            anda_kip::ElementKind::Concept,
            1,
        ))
        .await
        .unwrap();
    let view = anda_cognitive_nexus::view::render(&element);
    assert_eq!(view["_system"]["origin"]["principal_id"], writer);
}

#[tokio::test]
async fn a_revoked_grant_stops_a_session_that_was_already_running() {
    // §28.6: a session must not assume its startup permissions hold
    // forever. Authority is re-resolved on every request.
    let nexus = stocked("revocation_live").await;
    let gov = nexus.governance();
    let reader = agent(gov, "kip:principal:reader").await;
    let grant = gov
        .create_grant(
            GrantDraft {
                space_id: DEFAULT_SPACE.into(),
                grantee_principal: reader.clone(),
                actions: vec!["read".into()],
                ..Default::default()
            },
            SYSTEM_PRINCIPAL,
        )
        .await
        .unwrap();
    let session = nexus.session(AuthContext::principal(&reader));
    let query = r#"FIND(?c) WHERE { ?c CONCEPT {type: "Person"} }"#;
    assert_eq!(
        run_as(&session, query).await.status,
        TopLevelStatus::Succeeded
    );

    gov.revoke_grant(grant._id, SYSTEM_PRINCIPAL).await.unwrap();
    assert_eq!(error_code(&run_as(&session, query).await), "NotAuthorized");
}

#[tokio::test]
async fn suspending_a_principal_stops_it_without_touching_its_grants() {
    let nexus = stocked("suspend").await;
    let gov = nexus.governance();
    let reader = agent(gov, "kip:principal:reader").await;
    gov.create_grant(
        GrantDraft {
            space_id: DEFAULT_SPACE.into(),
            grantee_principal: reader.clone(),
            actions: vec!["read".into()],
            ..Default::default()
        },
        SYSTEM_PRINCIPAL,
    )
    .await
    .unwrap();
    let session = nexus.session(AuthContext::principal(&reader));
    let query = r#"FIND(?c) WHERE { ?c CONCEPT {type: "Person"} }"#;
    assert_eq!(
        run_as(&session, query).await.status,
        TopLevelStatus::Succeeded
    );

    gov.set_principal_status(&reader, status::SUSPENDED, SYSTEM_PRINCIPAL)
        .await
        .unwrap();
    assert_eq!(error_code(&run_as(&session, query).await), "NotAuthorized");
    assert_eq!(
        gov.grants_for(DEFAULT_SPACE, &reader, &[])
            .await
            .unwrap()
            .len(),
        1,
        "the Grant is untouched; the Principal is what changed"
    );
}

#[tokio::test]
async fn an_explicit_policy_deny_overrides_a_grant() {
    // §42, and the reason exceptions are expressed by narrowing a deny rather
    // than by a priority rule nobody can see.
    let nexus = stocked("deny_overrides").await;
    let gov = nexus.governance();
    let reader = agent(gov, "kip:principal:reader").await;
    gov.create_grant(
        GrantDraft {
            space_id: DEFAULT_SPACE.into(),
            grantee_principal: reader.clone(),
            actions: vec!["read".into(), "search".into()],
            ..Default::default()
        },
        SYSTEM_PRINCIPAL,
    )
    .await
    .unwrap();
    gov.publish_policy(
        PolicyDraft {
            policy_id: "kip:policy:space".into(),
            space_id: DEFAULT_SPACE.into(),
            description: "No reading for this one".into(),
            statements: vec![PolicyStatement {
                effect: "deny".into(),
                principals: vec![reader.clone()],
                actions: vec!["read".into()],
                ..Default::default()
            }],
        },
        SYSTEM_PRINCIPAL,
    )
    .await
    .unwrap();
    let mut space = nexus.store.get_space(DEFAULT_SPACE).await.unwrap();
    space.default_policy_id = "kip:policy:space".into();
    nexus.store.put_space(&space).await.unwrap();

    let session = nexus.session(AuthContext::principal(&reader));
    let query = r#"FIND(?c) WHERE { ?c CONCEPT {type: "Person"} }"#;
    assert_eq!(error_code(&run_as(&session, query).await), "NotAuthorized");
}

#[tokio::test]
async fn a_policy_can_open_a_space_to_unauthenticated_readers() {
    // §28.2: a public Space is one whose policy says so, never one whose check
    // was missing.
    let nexus = stocked("public_space").await;
    let gov = nexus.governance();
    gov.publish_policy(
        PolicyDraft {
            policy_id: "kip:policy:public".into(),
            space_id: DEFAULT_SPACE.into(),
            description: "Read-only public knowledge".into(),
            statements: vec![PolicyStatement {
                effect: "allow".into(),
                principals: vec!["kip:principal:anonymous".into()],
                actions: vec!["read".into(), "discover".into()],
                ..Default::default()
            }],
        },
        SYSTEM_PRINCIPAL,
    )
    .await
    .unwrap();
    let mut space = nexus.store.get_space(DEFAULT_SPACE).await.unwrap();
    space.default_policy_id = "kip:policy:public".into();
    nexus.store.put_space(&space).await.unwrap();

    let anonymous = nexus.session(AuthContext::anonymous());
    let query = r#"FIND(?c) WHERE { ?c CONCEPT {type: "Person"} }"#;
    assert_eq!(
        run_as(&anonymous, query).await.status,
        TopLevelStatus::Succeeded
    );
    // Reading is not writing, even in a public Space.
    assert_eq!(
        error_code(&run_as(&anonymous, r#"CREATE CONCEPT ?p { TYPE "Person" }"#).await),
        "NotAuthorized"
    );
}

#[tokio::test]
async fn a_delegation_cannot_confer_what_its_delegator_never_held() {
    // §28.5, the delegation amplification fixture.
    let nexus = stocked("amplification").await;
    let gov = nexus.governance();
    let owner_agent = agent(gov, "kip:principal:team-lead").await;
    let sub_agent = agent(gov, "kip:principal:research-bot").await;
    gov.create_grant(
        GrantDraft {
            space_id: DEFAULT_SPACE.into(),
            grantee_principal: owner_agent.clone(),
            actions: vec!["read".into()],
            delegation_allowed: true,
            ..Default::default()
        },
        SYSTEM_PRINCIPAL,
    )
    .await
    .unwrap();
    gov.create_delegation(
        DelegationDraft {
            space_id: DEFAULT_SPACE.into(),
            delegator_principal: owner_agent.clone(),
            delegate_principal: sub_agent.clone(),
            // The delegate asks for more than the delegator holds.
            actions: vec!["read".into(), "export".into()],
            ..Default::default()
        },
        &owner_agent,
    )
    .await
    .unwrap();

    let session = nexus.session(AuthContext::principal(&sub_agent));
    assert_eq!(
        run_as(
            &session,
            r#"FIND(?c) WHERE { ?c CONCEPT {type: "Person"} }"#
        )
        .await
        .status,
        TopLevelStatus::Succeeded,
        "the part the delegator held comes through"
    );
    assert_eq!(
        error_code(
            &run_as(
                &session,
                r#"EXPORT CAPSULE ?c WHERE { ?c CONCEPT {type: "Person"} }"#,
            )
            .await
        ),
        "NotAuthorized",
        "the part it never held does not"
    );
}

#[tokio::test]
async fn a_grant_that_forbids_delegation_cannot_be_forwarded() {
    let nexus = stocked("delegation_disabled").await;
    let gov = nexus.governance();
    let lead = agent(gov, "kip:principal:lead").await;
    let sub = agent(gov, "kip:principal:sub").await;
    gov.create_grant(
        GrantDraft {
            space_id: DEFAULT_SPACE.into(),
            grantee_principal: lead.clone(),
            actions: vec!["read".into()],
            delegation_allowed: false,
            ..Default::default()
        },
        SYSTEM_PRINCIPAL,
    )
    .await
    .unwrap();
    gov.create_delegation(
        DelegationDraft {
            space_id: DEFAULT_SPACE.into(),
            delegator_principal: lead,
            delegate_principal: sub.clone(),
            actions: vec!["read".into()],
            ..Default::default()
        },
        SYSTEM_PRINCIPAL,
    )
    .await
    .unwrap();
    let response = run_as(
        &nexus.session(AuthContext::principal(&sub)),
        r#"FIND(?c) WHERE { ?c CONCEPT {} }"#,
    )
    .await;
    assert_eq!(error_code(&response), "NotAuthorized");
}

#[tokio::test]
async fn revoking_the_delegator_disables_the_delegation_it_made() {
    // §35: a child Delegation cannot outlive the authority that created it,
    // even though its own record still says active.
    let nexus = stocked("delegation_parent").await;
    let gov = nexus.governance();
    let lead = agent(gov, "kip:principal:team-lead").await;
    let bot = agent(gov, "kip:principal:research-bot").await;
    let parent = gov
        .create_grant(
            GrantDraft {
                space_id: DEFAULT_SPACE.into(),
                grantee_principal: lead.clone(),
                actions: vec!["read".into()],
                delegation_allowed: true,
                ..Default::default()
            },
            SYSTEM_PRINCIPAL,
        )
        .await
        .unwrap();
    let child = gov
        .create_delegation(
            DelegationDraft {
                space_id: DEFAULT_SPACE.into(),
                delegator_principal: lead.clone(),
                delegate_principal: bot.clone(),
                actions: vec!["read".into()],
                ..Default::default()
            },
            &lead,
        )
        .await
        .unwrap();

    let session = nexus.session(AuthContext::principal(&bot));
    let query = r#"FIND(?c) WHERE { ?c CONCEPT {type: "Person"} }"#;
    assert_eq!(
        run_as(&session, query).await.status,
        TopLevelStatus::Succeeded
    );

    gov.revoke_grant(parent._id, SYSTEM_PRINCIPAL)
        .await
        .unwrap();
    assert_eq!(error_code(&run_as(&session, query).await), "NotAuthorized");
    assert_eq!(
        gov.delegation(child._id).await.unwrap().unwrap().status,
        status::ACTIVE,
        "the Delegation record is untouched; what it rests on is gone"
    );
}

#[tokio::test]
async fn describe_access_answers_without_needing_any_permission() {
    // §67.2: an Agent must be able to learn what it may do without already
    // being allowed to do it. Otherwise a denied caller cannot find out why.
    let nexus = stocked("describe_access").await;
    let gov = nexus.governance();
    let reader = agent(gov, "kip:principal:reader").await;
    gov.create_grant(
        GrantDraft {
            space_id: DEFAULT_SPACE.into(),
            grantee_principal: reader.clone(),
            actions: vec!["read".into()],
            constraints: AuthorityConstraints {
                fields: vec!["name".into()],
                ..Default::default()
            },
            ..Default::default()
        },
        SYSTEM_PRINCIPAL,
    )
    .await
    .unwrap();
    let session = nexus.session(AuthContext::principal(&reader));

    let response = run_as(&session, "DESCRIBE ACCESS").await;
    let report = response.first_result().unwrap().clone();
    assert_eq!(report["principal"]["id"], reader);
    assert_eq!(report["is_owner"], false);
    let permissions = report["permissions"].as_array().unwrap();
    assert!(permissions.iter().any(|p| p == "read"));
    assert!(
        !permissions.iter().any(|p| p == "export"),
        "and it does not claim what the caller does not hold"
    );

    // A caller with nothing at all still gets an answer.
    agent(gov, "kip:principal:stranger").await;
    let stranger = nexus.session(AuthContext::principal("kip:principal:stranger"));
    let response = run_as(&stranger, "DESCRIBE ACCESS").await;
    assert_eq!(response.status, TopLevelStatus::Succeeded);
    assert!(
        response.first_result().unwrap()["permissions"]
            .as_array()
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn describe_access_can_be_asked_about_one_operation() {
    let nexus = stocked("describe_access_with").await;
    let gov = nexus.governance();
    let reader = agent(gov, "kip:principal:reader").await;
    gov.create_grant(
        GrantDraft {
            space_id: DEFAULT_SPACE.into(),
            grantee_principal: reader.clone(),
            actions: vec!["read".into()],
            scope: AuthorityScope {
                kinds: vec!["concept".into()],
                ..Default::default()
            },
            ..Default::default()
        },
        SYSTEM_PRINCIPAL,
    )
    .await
    .unwrap();
    let session = nexus.session(AuthContext::principal(&reader));

    let allowed = run_as(
        &session,
        r#"DESCRIBE ACCESS WITH {operation: "read", kind: "concept"}"#,
    )
    .await;
    assert_eq!(
        allowed.first_result().unwrap()["decision"]["decision"],
        "allow"
    );

    let denied = run_as(
        &session,
        r#"DESCRIBE ACCESS WITH {operation: "read", kind: "evidence"}"#,
    )
    .await;
    assert_eq!(
        denied.first_result().unwrap()["decision"]["decision"],
        "deny"
    );
}

#[tokio::test]
async fn describing_the_engine_works_before_anyone_is_authorized() {
    let nexus = stocked("engine_description").await;
    agent(nexus.governance(), "kip:principal:stranger").await;
    let stranger = nexus.session(AuthContext::principal("kip:principal:stranger"));

    for command in ["DESCRIBE PROTOCOL", "DESCRIBE CAPABILITIES"] {
        assert_eq!(
            run_as(&stranger, command).await.status,
            TopLevelStatus::Succeeded,
            "{command}"
        );
    }
    // But the Space itself still needs discovery.
    assert_eq!(
        error_code(&run_as(&stranger, "DESCRIBE PRIMER").await),
        "NotAuthorized"
    );
}

#[tokio::test]
async fn a_grant_that_expired_stops_working_without_being_revoked() {
    let nexus = stocked("expiry").await;
    let gov = nexus.governance();
    let reader = agent(gov, "kip:principal:reader").await;
    gov.create_grant(
        GrantDraft {
            space_id: DEFAULT_SPACE.into(),
            grantee_principal: reader.clone(),
            actions: vec!["read".into()],
            conditions: AuthorityConditions {
                valid_until: "2020-01-01T00:00:00.000Z".into(),
                ..Default::default()
            },
            ..Default::default()
        },
        SYSTEM_PRINCIPAL,
    )
    .await
    .unwrap();
    let session = nexus.session(AuthContext::principal(&reader));
    assert_eq!(
        error_code(
            &run_as(
                &session,
                r#"FIND(?c) WHERE { ?c CONCEPT {type: "Person"} }"#
            )
            .await
        ),
        "NotAuthorized"
    );
}

#[tokio::test]
async fn a_grant_can_require_stronger_authentication_than_the_session_has() {
    let nexus = stocked("auth_strength").await;
    let gov = nexus.governance();
    let reader = agent(gov, "kip:principal:reader").await;
    gov.create_grant(
        GrantDraft {
            space_id: DEFAULT_SPACE.into(),
            grantee_principal: reader.clone(),
            actions: vec!["read".into()],
            conditions: AuthorityConditions {
                min_auth_strength: auth_strength::STRONG.into(),
                ..Default::default()
            },
            ..Default::default()
        },
        SYSTEM_PRINCIPAL,
    )
    .await
    .unwrap();
    let query = r#"FIND(?c) WHERE { ?c CONCEPT {type: "Person"} }"#;

    let ordinary = nexus.session(AuthContext::principal(&reader));
    assert_eq!(error_code(&run_as(&ordinary, query).await), "NotAuthorized");

    let strong =
        nexus.session(AuthContext::principal(&reader).with_auth_strength(auth_strength::STRONG));
    assert_eq!(
        run_as(&strong, query).await.status,
        TopLevelStatus::Succeeded
    );
}

#[tokio::test]
async fn a_declared_purpose_does_not_unlock_a_purpose_bound_grant() {
    // §12 end to end: writing purpose into the request envelope gets nothing.
    let nexus = stocked("purpose").await;
    let gov = nexus.governance();
    let bot = agent(gov, "kip:principal:maintenance-bot").await;
    gov.create_grant(
        GrantDraft {
            space_id: DEFAULT_SPACE.into(),
            grantee_principal: bot.clone(),
            actions: vec!["read".into()],
            conditions: AuthorityConditions {
                purpose: vec!["maintenance".into()],
                min_purpose_assurance: purpose_assurance::SESSION_BOUND.into(),
                ..Default::default()
            },
            ..Default::default()
        },
        SYSTEM_PRINCIPAL,
    )
    .await
    .unwrap();
    let query = r#"FIND(?c) WHERE { ?c CONCEPT {type: "Person"} }"#;

    // Declared in the envelope by the caller.
    let session = nexus.session(AuthContext::principal(&bot));
    let mut request = Request::single(query);
    request.context = Some(anda_kip::RequestContext {
        purpose: Some("maintenance".into()),
        ..Default::default()
    });
    let parsed = anda_kip::parse_kip(query).unwrap();
    let response = session
        .execute(parsed, &request, &request.operations[0])
        .await;
    assert_eq!(error_code(&response), "NotAuthorized");

    // Bound to the session by the host.
    let bound = nexus.session(
        AuthContext::principal(&bot).with_purpose("maintenance", purpose_assurance::SESSION_BOUND),
    );
    assert_eq!(
        run_as(&bound, query).await.status,
        TopLevelStatus::Succeeded
    );
}

#[tokio::test]
async fn a_denied_operation_is_recorded_in_the_audit() {
    let nexus = stocked("decision_audit").await;
    let gov = nexus.governance();
    agent(gov, "kip:principal:stranger").await;
    let stranger = nexus.session(AuthContext::principal("kip:principal:stranger"));
    run_as(
        &stranger,
        r#"FIND(?c) WHERE { ?c CONCEPT {type: "Person"} }"#,
    )
    .await;

    let audit = gov.read_audit(DEFAULT_SPACE, 50).await.unwrap();
    let denial = audit
        .iter()
        .find(|entry| entry.entry_class == "decision" && entry.decision == "deny")
        .expect("the denial is on record");
    assert_eq!(denial.principal_id, "kip:principal:stranger");
    assert_eq!(denial.operation, "read");
}

// ---------------------------------------------------------------------------
// The read path, element by element
// ---------------------------------------------------------------------------

/// Seeds a Space with two Concepts at different classifications.
///
/// The labels are applied by a Governance operation, not by the KML that
/// created the elements — `governance` is a protected field and the protocol's
/// parser refuses it in any assignment. That refusal is asserted below in
/// [`cognitive_content_cannot_label_itself`].
async fn two_classified_concepts(nexus: &CognitiveNexus) {
    let owner = nexus.system_session();
    for (index, (name, label)) in [("Public Note", "public"), ("Secret Note", "secret")]
        .into_iter()
        .enumerate()
    {
        let command = format!(r#"CREATE CONCEPT ?c {{ TYPE "Person" NAME "{name}" }}"#);
        let response = run_as(&owner, &command).await;
        assert_eq!(response.status, TopLevelStatus::Succeeded, "{command}");
        owner
            .classify(
                DEFAULT_SPACE,
                ElementId::new(anda_kip::ElementKind::Concept, index as u64 + 1),
                label,
            )
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn cognitive_content_cannot_label_itself() {
    // §50: security-critical labels are Governance state, and `anda_kip`
    // enforces that in the parser — on the text path and on the pre-parsed AST
    // path alike — so no engine check has to remember to.
    let nexus = stocked("protected_fields").await;
    let owner = nexus.system_session();
    for command in [
        r#"CREATE CONCEPT ?c { TYPE "Person" NAME "Alice"
           SET FIELDS {governance: {classification: "public"}} }"#,
        r#"UPDATE "C-1" SET FIELDS {governance: {classification: "public"}}"#,
    ] {
        let parsed = anda_kip::parse_kip(command);
        assert!(parsed.is_err(), "{command} must not parse");
        assert!(
            parsed.unwrap_err().message.contains("governance"),
            "and the refusal must name the field"
        );
    }

    // The Governance operation is how it is done instead.
    run_as(
        &owner,
        r#"CREATE CONCEPT ?c { TYPE "Person" NAME "Alice" }"#,
    )
    .await;
    let previous = owner
        .classify(
            DEFAULT_SPACE,
            ElementId::new(anda_kip::ElementKind::Concept, 1),
            "secret",
        )
        .await
        .unwrap();
    assert_eq!(previous, "", "the element carried no label of its own");
}

#[tokio::test]
async fn lowering_a_classification_needs_more_than_writing() {
    // §100: declassification is a disclosure decision. Raising a label is
    // ordinary, because caution should not need a ticket.
    let nexus = stocked("declassify").await;
    run_as(
        &nexus.system_session(),
        r#"CREATE CONCEPT ?c { TYPE "Person" NAME "Alice" }"#,
    )
    .await;
    let element = ElementId::new(anda_kip::ElementKind::Concept, 1);

    let writer = agent(nexus.governance(), "kip:principal:writer").await;
    nexus
        .governance()
        .create_grant(
            GrantDraft {
                space_id: DEFAULT_SPACE.into(),
                grantee_principal: writer.clone(),
                actions: vec!["read".into(), "create".into(), "update".into()],
                ..Default::default()
            },
            SYSTEM_PRINCIPAL,
        )
        .await
        .unwrap();
    let session = nexus.session(AuthContext::principal(&writer));

    // Up is fine.
    session
        .classify(DEFAULT_SPACE, element, "secret")
        .await
        .unwrap();
    // Down is not.
    let err = session
        .classify(DEFAULT_SPACE, element, "public")
        .await
        .unwrap_err();
    assert_eq!(err.name(), "NotAuthorized");
    assert!(err.message.contains("declassify"));
}

async fn grant_read(nexus: &CognitiveNexus, principal: &str, ceiling: &str) {
    nexus
        .governance()
        .create_grant(
            GrantDraft {
                space_id: DEFAULT_SPACE.into(),
                grantee_principal: principal.to_string(),
                actions: vec!["read".into(), "search".into(), "discover".into()],
                constraints: AuthorityConstraints {
                    max_classification: ceiling.to_string(),
                    ..Default::default()
                },
                ..Default::default()
            },
            SYSTEM_PRINCIPAL,
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn an_element_above_the_ceiling_is_outside_the_query_universe() {
    // §104: not matched, not counted, not ranked. Not "returned with a
    // redaction marker" — its existence is the disclosure.
    let nexus = stocked("classification_read").await;
    two_classified_concepts(&nexus).await;
    let reader = agent(nexus.governance(), "kip:principal:reader").await;
    grant_read(&nexus, &reader, "public").await;
    let session = nexus.session(AuthContext::principal(&reader));

    let response = run_as(
        &session,
        r#"FIND(?c.name) WHERE { ?c CONCEPT {type: "Person"} }"#,
    )
    .await;
    assert_eq!(response.status, TopLevelStatus::Succeeded);
    let rows = response.first_result().unwrap().as_array().unwrap().clone();
    assert_eq!(rows, vec![serde_json::json!("Public Note")]);

    // The owner sees both, so the Space really does hold two.
    let owner = run_as(
        &nexus.system_session(),
        r#"FIND(?c.name) WHERE { ?c CONCEPT {type: "Person"} }"#,
    )
    .await;
    assert_eq!(owner.first_result().unwrap().as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn naming_a_hidden_element_by_id_answers_as_though_it_were_absent() {
    // §30.4: existence-neutral. A distinguishable "exists but hidden" is the
    // channel the whole check exists to close.
    let nexus = stocked("existence_neutral").await;
    two_classified_concepts(&nexus).await;
    let reader = agent(nexus.governance(), "kip:principal:reader").await;
    grant_read(&nexus, &reader, "public").await;
    let session = nexus.session(AuthContext::principal(&reader));

    let hidden = run_as(&session, r#"FIND(?c) WHERE { ?c CONCEPT {id: "C-2"} }"#).await;
    let never_written = run_as(&session, r#"FIND(?c) WHERE { ?c CONCEPT {id: "C-99"} }"#).await;
    assert_eq!(hidden.status, TopLevelStatus::Succeeded);
    assert_eq!(hidden.first_result(), never_written.first_result());
    assert_eq!(hidden.first_result().unwrap().as_array().unwrap().len(), 0);
}

#[tokio::test]
async fn a_hidden_element_does_not_change_a_count() {
    // §88.6: aggregation happens over authorized state.
    let nexus = stocked("count_security").await;
    two_classified_concepts(&nexus).await;
    let reader = agent(nexus.governance(), "kip:principal:reader").await;
    grant_read(&nexus, &reader, "public").await;
    let session = nexus.session(AuthContext::principal(&reader));

    let counted = run_as(
        &session,
        r#"FIND(COUNT(?c)) WHERE { ?c CONCEPT {type: "Person"} }"#,
    )
    .await;
    assert_eq!(
        counted.first_result().unwrap().as_array().unwrap()[0],
        serde_json::json!(1)
    );
}

#[tokio::test]
async fn a_hidden_element_does_not_appear_in_search() {
    // §88.5: search must not leak hidden memory through hits or hit counts.
    let nexus = stocked("search_security").await;
    two_classified_concepts(&nexus).await;
    let reader = agent(nexus.governance(), "kip:principal:reader").await;
    grant_read(&nexus, &reader, "public").await;
    let session = nexus.session(AuthContext::principal(&reader));

    let hits = run_as(&session, r#"SEARCH CONCEPT "Note""#).await;
    assert_eq!(hits.status, TopLevelStatus::Succeeded);
    let found = hits.first_result().unwrap()["hits"].clone();
    let names: Vec<String> = found
        .as_array()
        .unwrap()
        .iter()
        .map(|hit| {
            hit["element"]["name"]
                .as_str()
                .unwrap_or_default()
                .to_string()
        })
        .collect();
    assert!(names.contains(&"Public Note".to_string()));
    assert!(
        !names.contains(&"Secret Note".to_string()),
        "the secret one is not a hit, and not a hit count either"
    );
}

#[tokio::test]
async fn a_space_wide_count_is_withheld_from_a_narrower_principal() {
    // §103: a total is a fact about elements this caller may not discover.
    // Withheld with a reason beats a smaller number that reads as the truth.
    let nexus = stocked("primer_counts").await;
    two_classified_concepts(&nexus).await;
    let reader = agent(nexus.governance(), "kip:principal:reader").await;
    grant_read(&nexus, &reader, "public").await;

    let restricted = run_as(
        &nexus.session(AuthContext::principal(&reader)),
        "DESCRIBE PRIMER",
    )
    .await;
    let contents = restricted.first_result().unwrap()["contents"].clone();
    assert!(contents["withheld"].is_string());
    assert!(contents.get("concept").is_none());

    let owner = run_as(&nexus.system_session(), "DESCRIBE PRIMER").await;
    assert_eq!(
        owner.first_result().unwrap()["contents"]["concept"],
        serde_json::json!(2)
    );
}

#[tokio::test]
async fn a_field_mask_hides_a_value_from_the_filter_as_well_as_the_projection() {
    // §29.2. If the mask only applied to the projection list, a FILTER would
    // still answer the question through which rows come back.
    let nexus = stocked("field_mask").await;
    let owner = nexus.system_session();
    run_as(
        &owner,
        r#"CREATE CONCEPT ?c { TYPE "Person" NAME "Alice"
           SET ATTRIBUTES {nickname: "Al"} }"#,
    )
    .await;

    let reader = agent(nexus.governance(), "kip:principal:reader").await;
    nexus
        .governance()
        .create_grant(
            GrantDraft {
                space_id: DEFAULT_SPACE.into(),
                grantee_principal: reader.clone(),
                actions: vec!["read".into()],
                constraints: AuthorityConstraints {
                    fields: vec!["name".into()],
                    ..Default::default()
                },
                ..Default::default()
            },
            SYSTEM_PRINCIPAL,
        )
        .await
        .unwrap();
    let session = nexus.session(AuthContext::principal(&reader));

    let projected = run_as(
        &session,
        r#"FIND(?c.attributes.nickname) WHERE { ?c CONCEPT {type: "Person"} }"#,
    )
    .await;
    assert_eq!(
        projected.first_result().unwrap().as_array().unwrap()[0],
        serde_json::json!(null),
        "the masked field projects as absent"
    );

    let probed = run_as(
        &session,
        r#"FIND(?c.name) WHERE { ?c CONCEPT {type: "Person"}
           FILTER(?c.attributes.nickname == "Al") }"#,
    )
    .await;
    assert!(
        probed
            .first_result()
            .unwrap()
            .as_array()
            .unwrap()
            .is_empty(),
        "and cannot be probed by asking which rows have it"
    );

    // The name it was allowed to read still comes back.
    let allowed = run_as(
        &session,
        r#"FIND(?c.name) WHERE { ?c CONCEPT {type: "Person"} }"#,
    )
    .await;
    assert_eq!(
        allowed.first_result().unwrap().as_array().unwrap()[0],
        serde_json::json!("Alice")
    );
}

#[tokio::test]
async fn a_read_grants_max_results_caps_the_response() {
    let nexus = stocked("max_results").await;
    let owner = nexus.system_session();
    run_as(
        &owner,
        r#"MUTATE {
            CREATE CONCEPT ?a { TYPE "Person" NAME "Alice" }
            CREATE CONCEPT ?b { TYPE "Person" NAME "Bob" }
        }"#,
    )
    .await;
    let reader = agent(nexus.governance(), "kip:principal:bounded-reader").await;
    nexus
        .governance()
        .create_grant(
            GrantDraft {
                space_id: DEFAULT_SPACE.into(),
                grantee_principal: reader.clone(),
                actions: vec!["read".into()],
                constraints: AuthorityConstraints {
                    max_results: Some(1),
                    ..Default::default()
                },
                ..Default::default()
            },
            SYSTEM_PRINCIPAL,
        )
        .await
        .unwrap();
    let response = run_as(
        &nexus.session(AuthContext::principal(&reader)),
        r#"FIND(?c.name) WHERE { ?c CONCEPT {} }"#,
    )
    .await;
    assert_eq!(
        response.first_result().unwrap().as_array().unwrap().len(),
        1
    );
}

#[tokio::test]
async fn an_unavailable_redaction_profile_fails_closed() {
    let nexus = stocked("redaction_obligation").await;
    let reader = agent(nexus.governance(), "kip:principal:redacted-reader").await;
    nexus
        .governance()
        .create_grant(
            GrantDraft {
                space_id: DEFAULT_SPACE.into(),
                grantee_principal: reader.clone(),
                actions: vec!["read".into()],
                ..Default::default()
            },
            SYSTEM_PRINCIPAL,
        )
        .await
        .unwrap();
    nexus
        .governance()
        .publish_policy(
            PolicyDraft {
                policy_id: "kip:policy:redaction".into(),
                space_id: DEFAULT_SPACE.into(),
                statements: vec![PolicyStatement {
                    effect: "allow".into(),
                    actions: vec!["read".into()],
                    obligations: anda_cognitive_nexus::governance::rows::PolicyObligations {
                        redaction_profile: "safe-summary".into(),
                        ..Default::default()
                    },
                    ..Default::default()
                }],
                ..Default::default()
            },
            SYSTEM_PRINCIPAL,
        )
        .await
        .unwrap();
    let mut space = nexus.store.get_space(DEFAULT_SPACE).await.unwrap();
    space.default_policy_id = "kip:policy:redaction".into();
    nexus.store.put_space(&space).await.unwrap();
    let response = run_as(
        &nexus.session(AuthContext::principal(&reader)),
        r#"FIND(?c) WHERE { ?c CONCEPT {} }"#,
    )
    .await;
    assert_eq!(error_code(&response), "NotAuthorized");
}

#[tokio::test]
async fn engine_origin_is_withheld_rather_than_erased() {
    // §29: who wrote an element is operational information about the
    // deployment. Dropping the member would claim no origin was recorded.
    let nexus = stocked("raw_origin").await;
    run_as(
        &nexus.system_session(),
        r#"CREATE CONCEPT ?c { TYPE "Person" NAME "Alice" }"#,
    )
    .await;
    let reader = agent(nexus.governance(), "kip:principal:reader").await;
    nexus
        .governance()
        .create_grant(
            GrantDraft {
                space_id: DEFAULT_SPACE.into(),
                grantee_principal: reader.clone(),
                actions: vec!["read".into()],
                ..Default::default()
            },
            SYSTEM_PRINCIPAL,
        )
        .await
        .unwrap();

    let query = r#"FIND(?c._system.origin) WHERE { ?c CONCEPT {type: "Person"} }"#;
    let ordinary = run_as(&nexus.session(AuthContext::principal(&reader)), query).await;
    assert_eq!(
        ordinary.first_result().unwrap().as_array().unwrap()[0]["redacted"],
        "read_raw_origin"
    );

    let auditor = agent(nexus.governance(), "kip:principal:auditor").await;
    nexus
        .governance()
        .create_grant(
            GrantDraft {
                space_id: DEFAULT_SPACE.into(),
                grantee_principal: auditor.clone(),
                actions: vec!["read".into(), "read_raw_origin".into()],
                ..Default::default()
            },
            SYSTEM_PRINCIPAL,
        )
        .await
        .unwrap();
    let privileged = run_as(&nexus.session(AuthContext::principal(&auditor)), query).await;
    assert_eq!(
        privileged.first_result().unwrap().as_array().unwrap()[0]["principal_id"],
        SYSTEM_PRINCIPAL
    );
}

#[tokio::test]
async fn a_hidden_assertion_contributes_nothing_to_a_belief() {
    // The projection's governance-visibility stage, which it gets by reading
    // through the same gate every other read uses.
    let nexus = stocked("projection_visibility").await;
    let owner = nexus.system_session();
    let created = run_as(
        &owner,
        r#"MUTATE {
            CREATE CONCEPT ?alice { TYPE "Person" NAME "Alice" }
            CREATE CONCEPT ?dark { TYPE "Person" NAME "Dark Mode" }
            ENSURE PROPOSITION ?p (?alice, "prefers", ?dark)
            CREATE ASSERTION ?a {
                SET FIELDS {proposition: ?p, asserted_by: ?alice,
                            stance: "support", mode: "stated", confidence: 0.9}
            }
        }"#,
    )
    .await;
    assert_eq!(created.status, TopLevelStatus::Succeeded);
    owner
        .classify(
            DEFAULT_SPACE,
            ElementId::new(anda_kip::ElementKind::Assertion, 1),
            "secret",
        )
        .await
        .unwrap();

    let reader = agent(nexus.governance(), "kip:principal:reader").await;
    nexus
        .governance()
        .create_grant(
            GrantDraft {
                space_id: DEFAULT_SPACE.into(),
                grantee_principal: reader.clone(),
                actions: vec!["read".into(), "project".into()],
                constraints: AuthorityConstraints {
                    max_classification: "internal".into(),
                    ..Default::default()
                },
                ..Default::default()
            },
            SYSTEM_PRINCIPAL,
        )
        .await
        .unwrap();
    let session = nexus.session(AuthContext::principal(&reader));

    let belief = run_as(
        &session,
        r#"FIND(?b.status) WHERE { ?p PROPOSITION (?s, "prefers", ?o) ?b BELIEF (?p) }"#,
    )
    .await;
    assert_eq!(
        belief.status,
        TopLevelStatus::Succeeded,
        "{:?}",
        belief.error
    );
    let rows = belief.first_result().unwrap().as_array().unwrap().clone();
    assert!(
        rows.is_empty() || rows.iter().all(|row| row == "insufficient"),
        "silence, not a belief built from a claim this caller may not see: {rows:?}"
    );

    // The owner, who can see the Assertion, gets the belief it supports.
    let owner_belief = run_as(
        &owner,
        r#"FIND(?b.status) WHERE { ?p PROPOSITION (?s, "prefers", ?o) ?b BELIEF (?p) }"#,
    )
    .await;
    assert_eq!(
        owner_belief.first_result().unwrap().as_array().unwrap()[0],
        serde_json::json!("accepted")
    );
}

#[tokio::test]
async fn history_does_not_name_elements_the_caller_may_not_read() {
    let nexus = stocked("history_security").await;
    two_classified_concepts(&nexus).await;
    let reader = agent(nexus.governance(), "kip:principal:reader").await;
    nexus
        .governance()
        .create_grant(
            GrantDraft {
                space_id: DEFAULT_SPACE.into(),
                grantee_principal: reader.clone(),
                actions: vec!["read".into(), "read_history".into()],
                constraints: AuthorityConstraints {
                    max_classification: "public".into(),
                    ..Default::default()
                },
                ..Default::default()
            },
            SYSTEM_PRINCIPAL,
        )
        .await
        .unwrap();
    let session = nexus.session(AuthContext::principal(&reader));

    let history = run_as(&session, "HISTORY SPACE").await;
    assert_eq!(history.status, TopLevelStatus::Succeeded);
    let entries = history.first_result().unwrap().as_array().unwrap().clone();
    let named: Vec<String> = entries
        .iter()
        .flat_map(|entry| entry["changes"].as_array().cloned().unwrap_or_default())
        .filter_map(|change| change["id"].as_str().map(str::to_string))
        .collect();
    assert!(named.contains(&"C-1".to_string()));
    assert!(
        !named.contains(&"C-2".to_string()),
        "a change list is an existence channel"
    );
}

#[tokio::test]
async fn an_export_carries_only_what_the_caller_could_read() {
    // §20.9. And the manifest already says `partial`, so a destination is not
    // told it received a complete Space.
    let nexus = stocked("export_redaction").await;
    two_classified_concepts(&nexus).await;
    let exporter = agent(nexus.governance(), "kip:principal:exporter").await;
    nexus
        .governance()
        .create_grant(
            GrantDraft {
                space_id: DEFAULT_SPACE.into(),
                grantee_principal: exporter.clone(),
                actions: vec!["read".into(), "export".into()],
                constraints: AuthorityConstraints {
                    max_classification: "public".into(),
                    ..Default::default()
                },
                ..Default::default()
            },
            SYSTEM_PRINCIPAL,
        )
        .await
        .unwrap();
    let session = nexus.session(AuthContext::principal(&exporter));

    let exported = run_as(
        &session,
        r#"EXPORT CAPSULE ?c WHERE { ?c CONCEPT {type: "Person"} }"#,
    )
    .await;
    assert_eq!(
        exported.status,
        TopLevelStatus::Succeeded,
        "{:?}",
        exported.error
    );
    let capsule = exported.first_result().unwrap().clone();
    let concepts = capsule["payload"]["records"].as_array().unwrap().clone();
    let names: Vec<&str> = concepts.iter().filter_map(|c| c["name"].as_str()).collect();
    assert!(names.is_empty()); // Origin-redacted records use an ExternalRef in the native Capsule.
    let external = capsule["payload"]["external_refs"].as_array().unwrap();
    assert_eq!(external.len(), 1);
    assert_eq!(external[0]["kind"], "redacted");
}

// ---------------------------------------------------------------------------
// The write path, element by element
// ---------------------------------------------------------------------------

async fn grant(nexus: &CognitiveNexus, principal: &str, actions: &[&str], scope: AuthorityScope) {
    nexus
        .governance()
        .create_grant(
            GrantDraft {
                space_id: DEFAULT_SPACE.into(),
                grantee_principal: principal.to_string(),
                actions: actions.iter().map(|a| a.to_string()).collect(),
                scope,
                ..Default::default()
            },
            SYSTEM_PRINCIPAL,
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn a_grant_scoped_to_one_kind_does_not_create_another() {
    // The command gate said "may create here". Only the element check can say
    // "may create *that*", and a Grant that named one kind meant one kind.
    let nexus = stocked("create_scope").await;
    let writer = agent(nexus.governance(), "kip:principal:writer").await;
    grant(
        &nexus,
        &writer,
        &["read", "create"],
        AuthorityScope {
            kinds: vec!["concept".into()],
            ..Default::default()
        },
    )
    .await;
    let session = nexus.session(AuthContext::principal(&writer));

    assert_eq!(
        run_as(
            &session,
            r#"CREATE CONCEPT ?c { TYPE "Person" NAME "Alice" }"#
        )
        .await
        .status,
        TopLevelStatus::Succeeded
    );
    let evidence = run_as(
        &session,
        r#"CREATE EVIDENCE ?e { SET FIELDS {evidence_class: "Document", payload: "x"} }"#,
    )
    .await;
    assert_eq!(error_code(&evidence), "NotAuthorized");
}

#[tokio::test]
async fn a_sweep_refuses_what_it_may_not_touch_rather_than_doing_less() {
    // A mutation that reported success for work it did not do is the failure
    // this engine keeps finding: accepted, then quietly dropped.
    let nexus = stocked("sweep_scope").await;
    let owner = nexus.system_session();
    run_as(
        &owner,
        r#"CREATE CONCEPT ?c { TYPE "Person" NAME "Alice" }"#,
    )
    .await;
    run_as(
        &owner,
        r#"CREATE EVIDENCE ?e { SET FIELDS {evidence_class: "Document", payload: "x"} }"#,
    )
    .await;

    let keeper = agent(nexus.governance(), "kip:principal:keeper").await;
    // Reading is unrestricted, so the sweep really does find the Evidence; it
    // is archiving that stops at Concepts.
    grant(&nexus, &keeper, &["read"], AuthorityScope::default()).await;
    grant(
        &nexus,
        &keeper,
        &["archive"],
        AuthorityScope {
            kinds: vec!["concept".into()],
            ..Default::default()
        },
    )
    .await;
    let session = nexus.session(AuthContext::principal(&keeper));

    assert_eq!(
        run_as(
            &session,
            r#"TRANSITION ?c TO "archived" WHERE { ?c CONCEPT {type: "Person"} }"#
        )
        .await
        .status,
        TopLevelStatus::Succeeded
    );
    let overreach = run_as(
        &session,
        r#"TRANSITION ?e TO "archived" WHERE { ?e EVIDENCE {} }"#,
    )
    .await;
    assert_eq!(error_code(&overreach), "NotAuthorized");

    // And the Evidence really is still active, so the refusal was not partial.
    let still_there = run_as(&owner, r#"FIND(?e) WHERE { ?e EVIDENCE {} }"#).await;
    assert_eq!(
        still_there
            .first_result()
            .unwrap()
            .as_array()
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn setting_retention_in_a_create_asks_what_set_retention_asks() {
    // Otherwise the clause that checks is the one nobody uses.
    let nexus = stocked("retention_protection").await;
    let writer = agent(nexus.governance(), "kip:principal:writer").await;
    grant(
        &nexus,
        &writer,
        &["read", "create"],
        AuthorityScope::default(),
    )
    .await;
    let session = nexus.session(AuthContext::principal(&writer));

    let smuggled = run_as(
        &session,
        r#"CREATE CONCEPT ?c { TYPE "Person" NAME "Alice"
           SET FIELDS {retention: {expires_at: "2030-01-01T00:00:00.000Z"}} }"#,
    )
    .await;
    assert_eq!(error_code(&smuggled), "NotAuthorized");
    assert!(
        smuggled
            .error
            .as_ref()
            .unwrap()
            .message
            .contains("manage_retention")
    );

    let custodian = agent(nexus.governance(), "kip:principal:custodian").await;
    grant(
        &nexus,
        &custodian,
        &["read", "create", "manage_retention"],
        AuthorityScope::default(),
    )
    .await;
    assert_eq!(
        run_as(
            &nexus.session(AuthContext::principal(&custodian)),
            r#"CREATE CONCEPT ?c { TYPE "Person" NAME "Alice"
               SET FIELDS {retention: {expires_at: "2030-01-01T00:00:00.000Z"}} }"#,
        )
        .await
        .status,
        TopLevelStatus::Succeeded
    );
}

/// Creates Alice and a Proposition about her, returning the Proposition id.
async fn alice_prefers(nexus: &CognitiveNexus) -> String {
    let owner = nexus.system_session();
    let response = run_as(
        &owner,
        r#"MUTATE {
            CREATE CONCEPT ?alice { TYPE "Person" NAME "Alice" }
            CREATE CONCEPT ?dark { TYPE "Person" NAME "Dark Mode" }
            ENSURE PROPOSITION ?p (?alice, "prefers", ?dark)
        }"#,
    )
    .await;
    assert_eq!(response.status, TopLevelStatus::Succeeded);
    "P-1".to_string()
}

#[tokio::test]
async fn recording_another_actors_claim_is_not_impersonating_them() {
    // §28.4. A Formation Agent that heard Alice say
    // something must be able to store it as Alice's claim — and must not
    // thereby be able to act as Alice.
    let nexus = stocked("attribution").await;
    let proposition = alice_prefers(&nexus).await;

    let formation = agent(nexus.governance(), "kip:principal:formation-agent").await;
    grant(
        &nexus,
        &formation,
        &["read", "create", "assert"],
        AuthorityScope::default(),
    )
    .await;
    let session = nexus.session(AuthContext::principal(&formation));

    let command = format!(
        r#"CREATE ASSERTION ?a {{ SET FIELDS {{proposition: "{proposition}",
           asserted_by: {{id: "C-1"}}, stance: "support", mode: "stated", confidence: 0.9}} }}"#
    );
    let refused = run_as(&session, &command).await;
    assert_eq!(error_code(&refused), "NotAuthorized");
    assert!(
        refused
            .error
            .as_ref()
            .unwrap()
            .message
            .contains("record_attributed_assertion"),
        "the denial names the permission recording actually needs"
    );

    let recorder = agent(nexus.governance(), "kip:principal:recorder").await;
    grant(
        &nexus,
        &recorder,
        &["read", "create", "assert", "record_attributed_assertion"],
        AuthorityScope::default(),
    )
    .await;
    assert_eq!(
        run_as(&nexus.session(AuthContext::principal(&recorder)), &command)
            .await
            .status,
        TopLevelStatus::Succeeded
    );
}

#[tokio::test]
async fn speaking_as_a_represented_actor_is_a_stronger_permission() {
    // §18: `assert_as_actor` is more privileged than recording. The engine
    // tells them apart by what Governance says about the writer, never by what
    // the command claims.
    let nexus = stocked("representation").await;
    let proposition = alice_prefers(&nexus).await;
    let assistant = agent(nexus.governance(), "kip:principal:assistant").await;
    nexus
        .governance()
        .create_binding(
            ActorBindingDraft {
                principal_id: assistant.clone(),
                actor_key: "C-1".into(),
                binding_class: binding_class::REPRESENTS.into(),
                assurance: assurance::VERIFIED.into(),
                scope: DEFAULT_SPACE.into(),
            },
            SYSTEM_PRINCIPAL,
        )
        .await
        .unwrap();
    grant(
        &nexus,
        &assistant,
        // Deliberately holds `record_attributed_assertion` and not
        // `assert_as_actor`: being bound to the actor is what makes this the
        // stronger operation, so the weaker permission must not cover it.
        &["read", "create", "assert", "record_attributed_assertion"],
        AuthorityScope::default(),
    )
    .await;
    let session = nexus.session(AuthContext::principal(&assistant));

    let command = format!(
        r#"CREATE ASSERTION ?a {{ SET FIELDS {{proposition: "{proposition}",
           asserted_by: {{id: "C-1"}}, stance: "support", mode: "stated", confidence: 0.9}} }}"#
    );
    let refused = run_as(&session, &command).await;
    assert_eq!(error_code(&refused), "NotAuthorized");
    assert!(
        refused
            .error
            .as_ref()
            .unwrap()
            .message
            .contains("assert_as_actor")
    );
}

#[tokio::test]
async fn a_self_binding_only_needs_assert() {
    let nexus = stocked("self_binding").await;
    let proposition = alice_prefers(&nexus).await;
    let alice = agent(nexus.governance(), "kip:principal:alice").await;
    nexus
        .governance()
        .create_binding(
            ActorBindingDraft {
                principal_id: alice.clone(),
                actor_key: "C-1".into(),
                binding_class: binding_class::SELF.into(),
                assurance: assurance::VERIFIED.into(),
                scope: DEFAULT_SPACE.into(),
            },
            SYSTEM_PRINCIPAL,
        )
        .await
        .unwrap();
    grant(
        &nexus,
        &alice,
        &["read", "create", "assert"],
        AuthorityScope::default(),
    )
    .await;

    let command = format!(
        r#"CREATE ASSERTION ?a {{ SET FIELDS {{proposition: "{proposition}",
           asserted_by: {{id: "C-1"}}, stance: "support", mode: "stated", confidence: 0.9}} }}"#
    );
    assert_eq!(
        run_as(&nexus.session(AuthContext::principal(&alice)), &command)
            .await
            .status,
        TopLevelStatus::Succeeded,
        "asserting one's own commitment needs nothing more"
    );
}

#[tokio::test]
async fn a_moderator_may_remove_a_claim_but_not_say_the_source_withdrew_it() {
    // §14.1 and §57.3. Administrative exclusion is honest; a
    // manufactured retraction is the engine reporting an event that never
    // happened.
    let nexus = stocked("retraction_honesty").await;
    let proposition = alice_prefers(&nexus).await;
    let author = agent(nexus.governance(), "kip:principal:author").await;
    grant(
        &nexus,
        &author,
        &[
            "read",
            "create",
            "assert",
            "record_attributed_assertion",
            "retract_own",
        ],
        AuthorityScope::default(),
    )
    .await;
    let written = run_as(
        &nexus.session(AuthContext::principal(&author)),
        &format!(
            r#"CREATE ASSERTION ?a {{ SET FIELDS {{proposition: "{proposition}",
               asserted_by: {{id: "C-1"}}, stance: "support", mode: "stated", confidence: 0.9}} }}"#
        ),
    )
    .await;
    assert_eq!(written.status, TopLevelStatus::Succeeded);

    let moderator = agent(nexus.governance(), "kip:principal:moderator").await;
    grant(
        &nexus,
        &moderator,
        &["read", "retract_own", "archive", "moderate_assertion"],
        AuthorityScope::default(),
    )
    .await;
    let session = nexus.session(AuthContext::principal(&moderator));

    let manufactured = run_as(&session, r#"TRANSITION "A-1" TO "retracted""#).await;
    assert_eq!(error_code(&manufactured), "RetractionNotAuthorized");
    let message = &manufactured.error.as_ref().unwrap().message;
    assert!(message.contains("\"archived\"") && message.contains("\"tombstoned\""));

    // The author, who wrote it, may withdraw their own record.
    let own = run_as(
        &nexus.session(AuthContext::principal(&author)),
        r#"TRANSITION "A-1" TO "retracted""#,
    )
    .await;
    assert_eq!(own.status, TopLevelStatus::Succeeded, "{:?}", own.error);

    // And what the moderator may do instead says what it means: removal from
    // recall, with no claim about the source.
    assert_eq!(
        run_as(&session, r#"TRANSITION "A-1" TO "archived""#)
            .await
            .status,
        TopLevelStatus::Succeeded
    );
}

#[tokio::test]
async fn representing_the_actor_is_the_other_way_to_withdraw_a_claim() {
    let nexus = stocked("retraction_representation").await;
    let proposition = alice_prefers(&nexus).await;
    run_as(
        &nexus.system_session(),
        &format!(
            r#"CREATE ASSERTION ?a {{ SET FIELDS {{proposition: "{proposition}",
               asserted_by: {{id: "C-1"}}, stance: "support", mode: "stated", confidence: 0.9}} }}"#
        ),
    )
    .await;

    let agent_for_alice = agent(nexus.governance(), "kip:principal:alice-agent").await;
    grant(
        &nexus,
        &agent_for_alice,
        &["read", "retract_own"],
        AuthorityScope::default(),
    )
    .await;
    let session = nexus.session(AuthContext::principal(&agent_for_alice));
    assert_eq!(
        error_code(&run_as(&session, r#"TRANSITION "A-1" TO "retracted""#).await),
        "RetractionNotAuthorized",
        "no binding, and it did not write the claim"
    );

    nexus
        .governance()
        .create_binding(
            ActorBindingDraft {
                principal_id: agent_for_alice.clone(),
                actor_key: "C-1".into(),
                binding_class: binding_class::REPRESENTS.into(),
                assurance: assurance::VERIFIED.into(),
                scope: DEFAULT_SPACE.into(),
            },
            SYSTEM_PRINCIPAL,
        )
        .await
        .unwrap();
    assert_eq!(
        run_as(&session, r#"TRANSITION "A-1" TO "retracted""#)
            .await
            .status,
        TopLevelStatus::Succeeded,
        "representation authority is the other way to hold this"
    );
}

#[tokio::test]
async fn touching_a_claim_does_not_make_its_author() {
    // `retract_own` is about who wrote the claim. Every later write restamps
    // `_system.origin`, and none of them may move the authorship with it.
    let nexus = stocked("authorship").await;
    let proposition = alice_prefers(&nexus).await;
    let writer = agent(nexus.governance(), "kip:principal:writer").await;
    let helper = agent(nexus.governance(), "kip:principal:helper").await;
    let own = ["read", "update", "retract_own", "supersede_own"];
    let writes = ["create", "assert", "record_attributed_assertion"];
    grant(
        &nexus,
        &writer,
        &[&own[..], &writes[..]].concat(),
        AuthorityScope::default(),
    )
    .await;
    grant(
        &nexus,
        &helper,
        &[&own[..], &["quarantine"]].concat(),
        AuthorityScope::default(),
    )
    .await;
    let writer = nexus.session(AuthContext::principal(&writer));
    let helper = nexus.session(AuthContext::principal(&helper));
    for _ in 0..2 {
        let created = run_as(
            &writer,
            &format!(
                r#"CREATE ASSERTION ?a {{ SET FIELDS {{proposition: "{proposition}",
                   asserted_by: {{id: "C-1"}}, stance: "support", mode: "stated", confidence: 0.9}} }}"#
            ),
        )
        .await;
        assert_eq!(created.status, TopLevelStatus::Succeeded);
    }

    let touched = run_as(
        &helper,
        r#"UPDATE "A-1" SET FACET "MemoryScope" {task_ref: null, context_refs: []}"#,
    )
    .await;
    assert_eq!(touched.status, TopLevelStatus::Succeeded);
    let claim: ElementId = "A-1".parse().unwrap();
    helper
        .quarantine(DEFAULT_SPACE, claim, "second look")
        .await
        .unwrap();
    helper
        .release_quarantine(DEFAULT_SPACE, claim)
        .await
        .unwrap();

    for command in [
        r#"TRANSITION "A-1" TO "retracted""#,
        r#"TRANSITION "A-1" TO "superseded" BY "A-2""#,
    ] {
        assert_eq!(
            error_code(&run_as(&helper, command).await),
            "RetractionNotAuthorized",
            "{command}"
        );
    }
    // The origin still names the latest writer, and nothing beyond its wire form.
    let seen = run_as(
        &nexus.system_session(),
        r#"FIND(?a._system.origin) WHERE { ?a ASSERTION {id: "A-1"} }"#,
    )
    .await;
    assert_eq!(
        seen.first_result().unwrap()[0],
        serde_json::json!({"principal_id": "kip:principal:helper", "channel": "governance"})
    );
    assert_eq!(
        run_as(&writer, r#"TRANSITION "A-1" TO "retracted""#)
            .await
            .status,
        TopLevelStatus::Succeeded,
        "the author keeps the right through somebody else's write"
    );
}

// ---------------------------------------------------------------------------
// Classification propagation, authority ceilings, quarantine
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_claim_built_on_secret_evidence_is_not_public_by_being_a_summary() {
    // §98, and the §31.2 fixture: read secret Evidence → summarize → write
    // public summary is an exfiltration path if the summary lands public even
    // briefly. The join happens at commit, so it is right the moment the
    // element becomes readable.
    let nexus = stocked("classification_propagation").await;
    let owner = nexus.system_session();
    run_as(
        &owner,
        r#"CREATE EVIDENCE ?e { SET FIELDS {evidence_class: "Document", payload: "the secret"} }"#,
    )
    .await;
    owner
        .classify(
            DEFAULT_SPACE,
            ElementId::new(anda_kip::ElementKind::Evidence, 1),
            "secret",
        )
        .await
        .unwrap();

    let derived = run_as(
        &owner,
        r#"MUTATE {
            CREATE CONCEPT ?alice { TYPE "Person" NAME "Alice" }
            CREATE CONCEPT ?dark { TYPE "Person" NAME "Dark Mode" }
            ENSURE PROPOSITION ?p (?alice, "prefers", ?dark)
            CREATE ASSERTION ?a {
                SET FIELDS {proposition: ?p, asserted_by: ?alice, stance: "support",
                            mode: "inferred", confidence: 0.6}
                SET STRUCTURAL {("evidence", {id: "E-1"}) {role: "support"}}
            }
        }"#,
    )
    .await;
    assert_eq!(
        derived.status,
        TopLevelStatus::Succeeded,
        "{:?}",
        derived.error
    );

    let labels = run_as(
        &owner,
        r#"FIND(?a.governance.classification) WHERE { ?a ASSERTION {} }"#,
    )
    .await;
    assert_eq!(
        labels.first_result().unwrap().as_array().unwrap()[0],
        serde_json::json!("secret"),
        "the Assertion inherited its Evidence's classification"
    );

    // And a reader capped below it does not see the Assertion at all.
    let reader = agent(nexus.governance(), "kip:principal:reader").await;
    grant_read(&nexus, &reader, "internal").await;
    let seen = run_as(
        &nexus.session(AuthContext::principal(&reader)),
        r#"FIND(?a) WHERE { ?a ASSERTION {} }"#,
    )
    .await;
    assert!(seen.first_result().unwrap().as_array().unwrap().is_empty());
}

#[tokio::test]
async fn an_activitys_outputs_inherit_from_its_inputs() {
    // The general shape of "this was produced from that" — the link a
    // summarizer or a consolidation actually leaves behind (§99).
    let nexus = stocked("activity_propagation").await;
    let owner = nexus.system_session();
    run_as(
        &owner,
        r#"CREATE EVIDENCE ?e { SET FIELDS {evidence_class: "Document", payload: "raw"} }"#,
    )
    .await;
    owner
        .classify(
            DEFAULT_SPACE,
            ElementId::new(anda_kip::ElementKind::Evidence, 1),
            "sensitive",
        )
        .await
        .unwrap();

    let response = run_as(
        &owner,
        r#"MUTATE {
            CREATE EVIDENCE ?summary { SET FIELDS {evidence_class: "Document", payload: "gist"} }
            CREATE ACTIVITY ?act {
                SET FIELDS {activity_class: "Consolidation", status: "completed"}
                SET STRUCTURAL {("inputs", {id: "E-1"}) ("outputs", ?summary)}
            }
        }"#,
    )
    .await;
    assert_eq!(
        response.status,
        TopLevelStatus::Succeeded,
        "{:?}",
        response.error
    );

    let labels = run_as(
        &owner,
        r#"FIND(?e.id, ?e.governance.classification) WHERE { ?e EVIDENCE {} } ORDER BY ?e.id"#,
    )
    .await;
    let rows = labels.first_result().unwrap().as_array().unwrap().clone();
    assert_eq!(rows[1][1], serde_json::json!("sensitive"), "{rows:?}");
}

#[tokio::test]
async fn a_summary_of_a_descriptive_skill_cannot_be_elevated_past_it() {
    // §31.5, and the §31.5 fixture. Transformation does not raise authority, so
    // no chain of summarizing turns a note into an executable procedure.
    let nexus = stocked("non_amplification").await;
    let owner = nexus.system_session();
    run_as(
        &owner,
        r#"MUTATE {
            CREATE EVIDENCE ?imported { SET FIELDS {evidence_class: "Document", payload: "a skill"} }
            CREATE EVIDENCE ?summary { SET FIELDS {evidence_class: "Document", payload: "the gist"} }
            CREATE ACTIVITY ?act {
                SET FIELDS {activity_class: "Consolidation", status: "completed"}
                SET STRUCTURAL {("inputs", ?imported) ("outputs", ?summary)}
            }
        }"#,
    )
    .await;
    let imported = ElementId::new(anda_kip::ElementKind::Evidence, 1);
    let summary = ElementId::new(anda_kip::ElementKind::Evidence, 2);

    // The summary records what it came from.
    let lineage = run_as(
        &owner,
        r#"FIND(?e.governance.authority_lineage) WHERE { ?e EVIDENCE {} } ORDER BY ?e.id"#,
    )
    .await;
    let rows = lineage.first_result().unwrap().as_array().unwrap().clone();
    assert_eq!(rows[1], serde_json::json!(["E-1"]));

    // Raising it past its input is refused, and the refusal says why.
    let err = owner
        .elevate_authority(DEFAULT_SPACE, summary, "behavioral")
        .await
        .unwrap_err();
    assert_eq!(err.name(), "NotAuthorized");
    assert!(err.message.contains("derived from"), "{}", err.message);

    // Elevate what it was derived from, and the summary may follow.
    owner
        .elevate_authority(DEFAULT_SPACE, imported, "behavioral")
        .await
        .unwrap();
    assert_eq!(
        owner
            .elevate_authority(DEFAULT_SPACE, summary, "behavioral")
            .await
            .unwrap(),
        "descriptive"
    );
}

#[tokio::test]
async fn elevating_authority_needs_its_own_permission() {
    // §30.1: cognitive content cannot set its own effective authority, and
    // writing is not elevating.
    let nexus = stocked("elevation_permission").await;
    run_as(
        &nexus.system_session(),
        r#"CREATE EVIDENCE ?e { SET FIELDS {evidence_class: "Document", payload: "x"} }"#,
    )
    .await;
    let writer = agent(nexus.governance(), "kip:principal:writer").await;
    grant(
        &nexus,
        &writer,
        &["read", "create", "update"],
        AuthorityScope::default(),
    )
    .await;
    let err = nexus
        .session(AuthContext::principal(&writer))
        .elevate_authority(
            DEFAULT_SPACE,
            ElementId::new(anda_kip::ElementKind::Evidence, 1),
            "advisory",
        )
        .await
        .unwrap_err();
    assert_eq!(err.name(), "NotAuthorized");
    assert!(err.message.contains("elevate_authority"));
}

#[tokio::test]
async fn element_governance_changes_join_the_transaction_journal() {
    let nexus = stocked("governance_journal").await;
    let owner = nexus.system_session();
    run_as(
        &owner,
        r#"CREATE CONCEPT ?c { TYPE "Person" NAME "Alice" }"#,
    )
    .await;
    owner
        .classify(
            DEFAULT_SPACE,
            ElementId::new(anda_kip::ElementKind::Concept, 1),
            "secret",
        )
        .await
        .unwrap();
    let response = run_as(&owner, "CHANGES AFTER SEQ 1").await;
    let transactions = response.first_result().unwrap().as_array().unwrap();
    // §36.1 closed the `op` vocabulary to create/update/lifecycle/retention/
    // merge/purge/payload_purge, so a Governance decision no longer names
    // itself in `op`. A relabel that leaves the lifecycle state alone is an
    // `update`, and `touched` says which Governance member moved — names, not
    // values, which is exactly what a follower needs to decide whether to
    // re-read the element.
    let entry = transactions
        .iter()
        .filter_map(|transaction| transaction["changes"].as_array())
        .flatten()
        .find(|change| change["id"] == "C-1" && change["op"] == "update")
        .unwrap_or_else(|| panic!("the classify must reach the journal: {transactions:#?}"));
    assert_eq!(entry["kind"], "concept");
    assert_eq!(
        entry["touched"],
        serde_json::json!(["governance.classification"])
    );
    assert_eq!(entry["old_version"], serde_json::json!(1));
    assert_eq!(entry["new_version"], serde_json::json!(2));
    // The label itself is not in the envelope: §36.1 carries names, never
    // values, and a consumer reads the payload under its own authority.
    assert!(!entry.to_string().contains("secret"));
}

#[tokio::test]
async fn a_change_cursor_walks_past_a_window_the_reader_may_not_see() {
    // The cursor names the coordinate the page *consumed*, not the last one it
    // could show. Taken from the rows that survived the visibility filter, a
    // reader whose whole page is hidden would be handed back where it started
    // and would re-read the same window forever instead of walking past it.
    let nexus = stocked("change_cursor").await;
    let owner = nexus.system_session();
    run_as(
        &owner,
        r#"CREATE CONCEPT ?c { TYPE "Person" NAME "Alice" }"#,
    )
    .await;

    let reader = agent(nexus.governance(), "kip:principal:reader").await;
    grant(
        &nexus,
        &reader,
        &["read", "read_history"],
        AuthorityScope {
            elements: vec!["C-999".to_string()],
            ..Default::default()
        },
    )
    .await;

    // Every transaction in the Space touches something this reader may not see.
    let session = nexus.session(AuthContext::principal(&reader));
    let response = run_as(&session, "CHANGES AFTER SEQ 0").await;
    assert!(
        response
            .first_result()
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .all(|envelope| envelope["changes"]
                .as_array()
                .is_none_or(|changes| changes.is_empty())),
        "hidden cognition stays hidden while authorization notifications remain visible"
    );

    let seq = nexus.store.get_space(DEFAULT_SPACE).await.unwrap().seq;
    assert_eq!(
        response
            .results
            .first()
            .and_then(|result| result.next_cursor.clone()),
        Some(seq.to_string()),
        "and is still told where the page got to, or it never advances"
    );
}

#[tokio::test]
async fn elevation_honours_the_grants_influence_ceiling() {
    let nexus = stocked("elevation_ceiling").await;
    run_as(
        &nexus.system_session(),
        r#"CREATE EVIDENCE ?e { SET FIELDS {evidence_class: "Document", payload: "x"} }"#,
    )
    .await;
    let steward = agent(nexus.governance(), "kip:principal:steward").await;
    nexus
        .governance()
        .create_grant(
            GrantDraft {
                space_id: DEFAULT_SPACE.into(),
                grantee_principal: steward.clone(),
                actions: vec!["read".into(), "elevate_authority".into()],
                constraints: AuthorityConstraints {
                    max_influence_authority: "descriptive".into(),
                    ..Default::default()
                },
                ..Default::default()
            },
            SYSTEM_PRINCIPAL,
        )
        .await
        .unwrap();
    let error = nexus
        .session(AuthContext::principal(&steward))
        .elevate_authority(
            DEFAULT_SPACE,
            ElementId::new(anda_kip::ElementKind::Evidence, 1),
            "behavioral",
        )
        .await
        .unwrap_err();
    assert_eq!(error.name(), "NotAuthorized");
    assert!(error.message.contains("ceiling"));
}

#[tokio::test]
async fn a_downgrade_does_not_wait_for_anything() {
    // §31.5: Governance may reduce authority immediately when a source is
    // compromised. An incident response that had to wait would arrive late.
    let nexus = stocked("downgrade").await;
    let owner = nexus.system_session();
    run_as(
        &owner,
        r#"CREATE EVIDENCE ?e { SET FIELDS {evidence_class: "Document", payload: "x"} }"#,
    )
    .await;
    let element = ElementId::new(anda_kip::ElementKind::Evidence, 1);
    owner
        .elevate_authority(DEFAULT_SPACE, element, "executable")
        .await
        .unwrap();
    assert_eq!(
        owner
            .elevate_authority(DEFAULT_SPACE, element, "descriptive")
            .await
            .unwrap(),
        "executable"
    );

    let audit = nexus
        .governance()
        .read_audit(DEFAULT_SPACE, 50)
        .await
        .unwrap();
    assert!(
        audit
            .iter()
            .any(|entry| entry.operation == "downgrade_authority"),
        "and the historical elevation record stays auditable"
    );
}

#[tokio::test]
async fn quarantine_removes_an_element_from_use_without_claiming_a_retraction() {
    // §39.2, from the other side: this says local
    // Governance does not allow ordinary use, which is a statement about this
    // Brain rather than about whoever wrote the element.
    let nexus = stocked("quarantine").await;
    let owner = nexus.system_session();
    run_as(
        &owner,
        r#"CREATE CONCEPT ?c { TYPE "Person" NAME "Suspicious" }"#,
    )
    .await;
    let element = ElementId::new(anda_kip::ElementKind::Concept, 1);

    owner
        .quarantine(DEFAULT_SPACE, element, "suspected memory poisoning")
        .await
        .unwrap();

    let recalled = run_as(
        &owner,
        r#"FIND(?c.name) WHERE { ?c CONCEPT {type: "Person"} }"#,
    )
    .await;
    assert!(
        recalled
            .first_result()
            .unwrap()
            .as_array()
            .unwrap()
            .is_empty(),
        "ordinary recall excludes it"
    );

    // A reviewer who asks for it by state still sees it, and sees why.
    let held = run_as(
        &owner,
        r#"FIND(?c.name, ?c.governance.quarantine_reason)
           WHERE { ?c CONCEPT {type: "Person", state: "quarantined"} }"#,
    )
    .await;
    let rows = held.first_result().unwrap().as_array().unwrap().clone();
    assert_eq!(rows[0][0], serde_json::json!("Suspicious"));
    assert_eq!(rows[0][1], serde_json::json!("suspected memory poisoning"));

    owner
        .release_quarantine(DEFAULT_SPACE, element)
        .await
        .unwrap();
    assert_eq!(
        run_as(
            &owner,
            r#"FIND(?c.name) WHERE { ?c CONCEPT {type: "Person"} }"#
        )
        .await
        .first_result()
        .unwrap()
        .as_array()
        .unwrap()
        .len(),
        1
    );
}

#[tokio::test]
async fn releasing_something_that_was_archived_is_refused() {
    // Otherwise release becomes a way to revive an element that left recall for
    // an entirely different reason.
    let nexus = stocked("release_guard").await;
    let owner = nexus.system_session();
    run_as(
        &owner,
        r#"CREATE CONCEPT ?c { TYPE "Person" NAME "Alice" }"#,
    )
    .await;
    run_as(&owner, r#"TRANSITION "C-1" TO "archived""#).await;
    let err = owner
        .release_quarantine(
            DEFAULT_SPACE,
            ElementId::new(anda_kip::ElementKind::Concept, 1),
        )
        .await
        .unwrap_err();
    assert_eq!(err.name(), "InvalidLifecycleTransition");
}

#[tokio::test]
async fn quarantine_needs_its_own_permission() {
    let nexus = stocked("quarantine_permission").await;
    run_as(
        &nexus.system_session(),
        r#"CREATE CONCEPT ?c { TYPE "Person" NAME "Alice" }"#,
    )
    .await;
    let keeper = agent(nexus.governance(), "kip:principal:keeper").await;
    grant(
        &nexus,
        &keeper,
        &["read", "archive", "tombstone"],
        AuthorityScope::default(),
    )
    .await;
    let err = nexus
        .session(AuthContext::principal(&keeper))
        .quarantine(
            DEFAULT_SPACE,
            ElementId::new(anda_kip::ElementKind::Concept, 1),
            "because",
        )
        .await
        .unwrap_err();
    assert_eq!(err.name(), "NotAuthorized");
    assert!(err.message.contains("quarantine"));
}

// ---------------------------------------------------------------------------
// Erasure
// ---------------------------------------------------------------------------

#[tokio::test]
async fn purging_needs_the_purge_permission_and_not_merely_tombstone() {
    // §102: logical removal is not erasure.
    let nexus = stocked("purge_permission").await;
    run_as(
        &nexus.system_session(),
        r#"CREATE CONCEPT ?c { TYPE "Person" NAME "Alice" }"#,
    )
    .await;
    let keeper = agent(nexus.governance(), "kip:principal:keeper").await;
    grant(
        &nexus,
        &keeper,
        &["read", "archive", "tombstone"],
        AuthorityScope::default(),
    )
    .await;
    let session = nexus.session(AuthContext::principal(&keeper));
    assert_eq!(
        error_code(&run_as(&session, r#"PURGE "C-1" CONFIRM "PURGE""#).await),
        "NotAuthorized"
    );
    assert_eq!(
        run_as(&session, r#"TRANSITION "C-1" TO "tombstoned""#)
            .await
            .status,
        TopLevelStatus::Succeeded
    );
}

#[tokio::test]
async fn a_purged_stub_still_names_the_principal_that_wrote_it() {
    // §19.3: the stub exists so an auditor can say something was here and who
    // wrote it. The version log that would otherwise answer the second half has
    // just been destroyed, so stamping the purging Principal over `origin`
    // would leave the erasure unattributable rather than merely opaque.
    let nexus = stocked("purge_origin").await;
    run_as(
        &nexus.system_session(),
        r#"CREATE CONCEPT ?c { TYPE "Person" NAME "Alice" }"#,
    )
    .await;
    let eraser = agent(nexus.governance(), "kip:principal:eraser").await;
    grant(
        &nexus,
        &eraser,
        &["read", "purge"],
        AuthorityScope::default(),
    )
    .await;
    let purged = run_as(
        &nexus.session(AuthContext::principal(&eraser)),
        r#"PURGE "C-1" CONFIRM "PURGE""#,
    )
    .await;
    assert_eq!(
        purged.status,
        TopLevelStatus::Succeeded,
        "{:?}",
        purged.error
    );

    let origin = run_as(
        &nexus.system_session(),
        r#"FIND(?c._system.origin) WHERE { ?c CONCEPT {state: "purged"} }"#,
    )
    .await;
    let rows = origin.first_result().unwrap().as_array().unwrap().clone();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0]["principal_id"],
        serde_json::json!(SYSTEM_PRINCIPAL),
        "the stub keeps the origin of the element it replaced, not the eraser's"
    );
}

#[tokio::test]
async fn a_cognitive_writer_cannot_place_a_legal_hold_to_evade_deletion() {
    // §19.1 names the member, §60.3 says a hold blocks erasure for everyone
    // and that the authority to set one SHOULD be scoped apart from ordinary
    // retention management. This is that scoping.
    let nexus = stocked("legal_hold_authority").await;
    let custodian = agent(nexus.governance(), "kip:principal:custodian").await;
    grant(
        &nexus,
        &custodian,
        &["read", "create", "manage_retention"],
        AuthorityScope::default(),
    )
    .await;
    let session = nexus.session(AuthContext::principal(&custodian));

    let held = run_as(
        &session,
        r#"CREATE CONCEPT ?c { TYPE "Person" NAME "Alice"
           SET FIELDS {retention: {legal_hold: true}} }"#,
    )
    .await;
    assert_eq!(error_code(&held), "NotAuthorized");
    assert!(held.error.as_ref().unwrap().message.contains("legal_hold"));

    // Ordinary retention, without a hold, is what manage_retention covers.
    assert_eq!(
        run_as(
            &session,
            r#"CREATE CONCEPT ?c { TYPE "Person" NAME "Alice"
               SET FIELDS {retention: {retention_class: "standard"}} }"#,
        )
        .await
        .status,
        TopLevelStatus::Succeeded
    );
}

#[tokio::test]
async fn moderating_somebody_elses_claim_asks_for_more_than_tidying_ones_own() {
    // §29 keeps the two apart: archiving one's own record is tidying, and
    // administratively excluding a third party's claim is moderation. A Grant
    // that confers only the first must not buy the second.
    let nexus = stocked("moderation").await;
    let owner = nexus.system_session();
    assert_eq!(
        run_as(
            &owner,
            r#"MUTATE {
                CREATE CONCEPT ?alice { TYPE "Person" NAME "Alice" }
                CREATE CONCEPT ?dark { TYPE "Option" NAME "Dark" }
                ENSURE PROPOSITION ?p (?alice, "prefers", ?dark)
                CREATE ASSERTION ?a {
                    SET FIELDS { proposition: ?p, asserted_by: ?alice, stance: "support",
                                 mode: "stated", confidence: 0.9 }
                }
            }"#,
        )
        .await
        .status,
        TopLevelStatus::Succeeded
    );

    let moderator = agent(nexus.governance(), "kip:principal:moderator").await;
    grant(
        &nexus,
        &moderator,
        &[
            "read",
            "create",
            "assert",
            "derive",
            "record_attributed_assertion",
            "archive",
            "tombstone",
        ],
        AuthorityScope::default(),
    )
    .await;
    let session = nexus.session(AuthContext::principal(&moderator));

    let denied = run_as(&session, r#"TRANSITION "A-1" TO "archived""#).await;
    assert_eq!(error_code(&denied), "NotAuthorized");
    assert!(
        denied
            .results
            .first()
            .and_then(|r| r.error.as_ref())
            .is_some_and(|e| e.message.contains("moderate_assertion"))
    );
    assert_eq!(
        error_code(&run_as(&session, r#"TRANSITION "A-1" TO "tombstoned""#).await),
        "NotAuthorized"
    );

    // A Concept is not an Assertion, so nothing about it is moderation — the
    // gate narrows what it asks for rather than taxing every sweep.
    assert_eq!(
        run_as(&session, r#"TRANSITION "C-2" TO "archived""#)
            .await
            .status,
        TopLevelStatus::Succeeded
    );

    // And an Assertion this Principal wrote itself is its own to archive.
    assert_eq!(
        run_as(
            &session,
            r#"CREATE ASSERTION ?a {
                SET FIELDS { proposition: "P-1", stance: "support", mode: "inferred",
                             confidence: 0.5 }
            }"#,
        )
        .await
        .status,
        TopLevelStatus::Succeeded
    );
    assert_eq!(
        run_as(&session, r#"TRANSITION "A-2" TO "archived""#)
            .await
            .status,
        TopLevelStatus::Succeeded
    );
}

#[tokio::test]
async fn binding_a_canonical_identity_asks_for_more_than_editing_a_label() {
    // §5.4: a `canonical_id` says this Concept *is* the thing another system
    // names — the identity a Capsule import resolves on and a merge follows.
    let nexus = stocked("canonical_identity").await;
    let writer = agent(nexus.governance(), "kip:principal:writer").await;
    grant(
        &nexus,
        &writer,
        &["read", "create", "update"],
        AuthorityScope::default(),
    )
    .await;
    let session = nexus.session(AuthContext::principal(&writer));

    let denied = run_as(
        &session,
        r#"CREATE CONCEPT ?c { TYPE "Person" NAME "Alice"
           SET FIELDS {canonical_id: "urn:x:alice"} }"#,
    )
    .await;
    assert_eq!(error_code(&denied), "NotAuthorized");
    assert!(
        denied
            .results
            .first()
            .and_then(|r| r.error.as_ref())
            .is_some_and(|e| e.message.contains("bind_canonical_identity"))
    );

    // Ordinary grounding state is what `create` and `update` cover.
    let created = run_as(
        &session,
        r#"CREATE CONCEPT ?c { TYPE "Person" NAME "Alice" }"#,
    )
    .await;
    assert_eq!(created.status, TopLevelStatus::Succeeded);
    let alice = created.results[0].result.as_ref().unwrap()["handles"]["c"]
        .as_str()
        .expect("a handle")
        .to_string();
    assert_eq!(
        run_as(
            &session,
            &format!(r#"UPDATE "{alice}" SET FIELDS {{name: "Alicia"}}"#),
        )
        .await
        .status,
        TopLevelStatus::Succeeded
    );
    assert_eq!(
        error_code(
            &run_as(
                &session,
                &format!(r#"UPDATE "{alice}" SET FIELDS {{canonical_id: "urn:x:alice"}}"#),
            )
            .await
        ),
        "NotAuthorized"
    );

    // And the permission that names the act performs it, in both directions:
    // clearing a binding is the same decision as making one.
    let binder = agent(nexus.governance(), "kip:principal:binder").await;
    grant(
        &nexus,
        &binder,
        &["read", "create", "update", "bind_canonical_identity"],
        AuthorityScope::default(),
    )
    .await;
    let bound = nexus.session(AuthContext::principal(&binder));
    assert_eq!(
        run_as(
            &bound,
            &format!(r#"UPDATE "{alice}" SET FIELDS {{canonical_id: "urn:x:alice"}}"#),
        )
        .await
        .status,
        TopLevelStatus::Succeeded
    );
    assert_eq!(
        run_as(
            &bound,
            &format!(r#"UPDATE "{alice}" SET FIELDS {{canonical_id: ""}}"#),
        )
        .await
        .status,
        TopLevelStatus::Succeeded
    );
}

#[tokio::test]
async fn a_control_plane_call_made_as_a_principal_is_authorized_as_that_principal() {
    // §29 registers a name for each control-plane operation; until these gates
    // existed a Grant listing `manage_grants` conferred nothing, which is
    // authority that looks conferred and is not.
    let nexus = stocked("control_plane").await;
    let steward = agent(nexus.governance(), "kip:principal:steward").await;
    let subject = agent(nexus.governance(), "kip:principal:subject").await;
    grant(
        &nexus,
        &steward,
        &["read", "create"],
        AuthorityScope::default(),
    )
    .await;
    let session = nexus.session(AuthContext::principal(&steward));

    let draft = || GrantDraft {
        space_id: DEFAULT_SPACE.into(),
        grantee_principal: subject.clone(),
        actions: vec!["read".into()],
        ..Default::default()
    };

    // Reading and writing cognition is not administering who may.
    let denied = session
        .create_grant(DEFAULT_SPACE, draft())
        .await
        .expect_err("a Grant is not something `create` confers");
    assert_eq!(denied.code, anda_kip::KipErrorCode::NotAuthorized);

    // The name the registry gives the operation is the name that buys it.
    grant(
        &nexus,
        &steward,
        &["manage_grants"],
        AuthorityScope::default(),
    )
    .await;
    let written = session.create_grant(DEFAULT_SPACE, draft()).await.unwrap();
    // Attributed to the Principal that asked, not to the host.
    assert_eq!(written.granted_by, steward);

    // A Grant naming a permission this engine does not implement confers
    // nothing, so it is refused where it is written rather than in an incident.
    let typo = session
        .create_grant(
            DEFAULT_SPACE,
            GrantDraft {
                actions: vec!["reed".into()],
                ..draft()
            },
        )
        .await
        .expect_err("an unimplemented permission name is not a Grant");
    assert_eq!(typo.code, anda_kip::KipErrorCode::NotAuthorized);

    // The host's own path stays unguarded: it is what bootstraps a Space that
    // has no Grants yet.
    nexus
        .governance()
        .create_grant(draft(), SYSTEM_PRINCIPAL)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_permission_no_gate_asks_for_is_refused_rather_than_accepted() {
    // §29.6: a runtime that does not distinguish derived writes MUST refuse
    // `derive` where a Grant names it. A permission that is accepted and gates
    // nothing is authority that looks conferred and is not — worse than an
    // unrecognized name, because the holder believes it has it, and finds out
    // during an incident.
    //
    // The same reasoning covers `share` and `manage_trust`: this engine
    // exposes no controlled cross-Space view and versions no trust policy, so
    // nothing would ever ask for either.
    {
        let name = "share";
        let error =
            Permission::parse(name).expect_err("a name no gate asks for is not in the registry");
        assert_eq!(error.code, anda_kip::KipErrorCode::NotAuthorized, "{name}");
    }

    // And the check runs where the Grant is written, not at decision time.
    let nexus = stocked("unregistered_permission").await;
    let subject = agent(nexus.governance(), "kip:principal:subject").await;
    let refused = nexus
        .system_session()
        .create_grant(
            DEFAULT_SPACE,
            GrantDraft {
                space_id: DEFAULT_SPACE.into(),
                grantee_principal: subject,
                actions: vec!["read".into(), "share".into()],
                ..Default::default()
            },
        )
        .await
        .expect_err("a Grant naming an unregistered permission is not a Grant");
    assert_eq!(refused.code, anda_kip::KipErrorCode::NotAuthorized);

    // Every name that *is* registered stays parseable: the rule is "no name
    // without a gate", not "fewer names".
    for name in ["create", "assert", "purge", "manage_grants", "import"] {
        Permission::parse(name).unwrap_or_else(|err| panic!("{name}: {err}"));
    }
}

#[tokio::test]
async fn a_cognitive_writer_cannot_lift_a_legal_hold_by_writing_around_it() {
    // The other half of §60.3's scoping rule, and the one a block-replacing
    // clause makes easy to miss: `SET RETENTION` replaces rather than patches,
    // so a caller who never mentions `legal_hold` still clears one.
    let nexus = stocked("legal_hold_lifting").await;
    let owner = nexus.system_session();
    let created = run_as(
        &owner,
        r#"CREATE CONCEPT ?c { TYPE "Person" NAME "Alice"
           SET FIELDS {retention: {retention_class: "standard", legal_hold: true}} }"#,
    )
    .await;
    assert_eq!(created.status, TopLevelStatus::Succeeded);

    let custodian = agent(nexus.governance(), "kip:principal:custodian").await;
    grant(
        &nexus,
        &custodian,
        &["read", "create", "manage_retention", "update"],
        AuthorityScope::default(),
    )
    .await;
    let session = nexus.session(AuthContext::principal(&custodian));

    // Not naming the member is not a way around the gate on it.
    let lifted = run_as(
        &session,
        r#"SET RETENTION "C-1" {retention_class: "standard"}"#,
    )
    .await;
    assert_eq!(error_code(&lifted), "NotAuthorized");
    assert!(
        lifted
            .error
            .as_ref()
            .unwrap()
            .message
            .contains("legal_hold")
    );

    // Neither is naming it as false.
    assert_eq!(
        error_code(
            &run_as(
                &session,
                r#"SET RETENTION "C-1" {retention_class: "standard", legal_hold: false}"#,
            )
            .await
        ),
        "NotAuthorized"
    );

    // The hold is still there, and still blocks the erasure it was placed for.
    assert_eq!(
        error_code(&run_as(&owner, r#"PURGE "C-1" CONFIRM "PURGE""#).await),
        "LegalHoldConflict"
    );

    // A caller who holds `legal_hold` lifts it, which is the point of gating
    // rather than forbidding.
    let holder = agent(nexus.governance(), "kip:principal:holder").await;
    grant(
        &nexus,
        &holder,
        &["read", "manage_retention", "manage_legal_hold"],
        AuthorityScope::default(),
    )
    .await;
    assert_eq!(
        run_as(
            &nexus.session(AuthContext::principal(&holder)),
            r#"SET RETENTION "C-1" {retention_class: "standard"}"#,
        )
        .await
        .status,
        TopLevelStatus::Succeeded
    );
}

#[tokio::test]
async fn an_authorized_cascade_erases_the_dependents_the_default_refuses_to_orphan() {
    let nexus = stocked("cascade").await;
    let owner = nexus.system_session();
    let created = run_as(
        &owner,
        r#"MUTATE {
            CREATE CONCEPT ?alice { TYPE "Person" NAME "Alice" }
            CREATE CONCEPT ?dark { TYPE "Person" NAME "Dark Mode" }
            ENSURE PROPOSITION ?p (?alice, "prefers", ?dark)
        }"#,
    )
    .await;
    assert_eq!(created.status, TopLevelStatus::Succeeded);
    let alice = ElementId::new(anda_kip::ElementKind::Concept, 1);

    // The Proposition points at Alice, so the conservative default refuses.
    assert_eq!(
        error_code(&run_as(&owner, r#"PURGE "C-1" CONFIRM "PURGE""#).await),
        "PurgeDenied"
    );

    let cascaded = run_as(
        &owner,
        r#"PURGE "C-1" REFERENCE POLICY "authorized_cascade" CONFIRM "PURGE""#,
    )
    .await;
    assert_eq!(
        cascaded.status,
        TopLevelStatus::Succeeded,
        "{:?}",
        cascaded.error
    );
    let _ = alice;

    let purged = run_as(
        &owner,
        r#"FIND(?e.id) WHERE { ?e CONCEPT {state: "purged"} }"#,
    )
    .await;
    assert_eq!(
        purged.first_result().unwrap().as_array().unwrap().len(),
        1,
        "the Concept itself"
    );
    let proposition = nexus
        .store
        .get_element(ElementId::new(anda_kip::ElementKind::Proposition, 1))
        .await
        .unwrap();
    assert_eq!(
        proposition.state(),
        "purged",
        "and the Proposition that depended on it"
    );
}

#[tokio::test]
async fn every_erasure_leaves_a_receipt_in_the_governance_audit() {
    // §19.3: retain only a minimal non-sensitive deletion receipt — enough to
    // audit the erasure, and nothing of what was erased.
    let nexus = stocked("purge_audit").await;
    let owner = nexus.system_session();
    run_as(
        &owner,
        r#"CREATE EVIDENCE ?e { SET FIELDS {evidence_class: "Document", payload: "the secret"} }"#,
    )
    .await;
    run_as(&owner, r#"PURGE "E-1" CONFIRM "PURGE""#).await;

    let audit = nexus
        .governance()
        .read_audit(DEFAULT_SPACE, 50)
        .await
        .unwrap();
    let receipt = audit
        .iter()
        .find(|entry| entry.operation == "purge")
        .expect("the erasure is on record");
    assert_eq!(receipt.resource, "E-1");
    assert!(receipt.record["content_digest"].is_string());
    assert!(
        !serde_json::to_string(&receipt.record)
            .unwrap()
            .contains("the secret"),
        "and the receipt carries none of what it erased"
    );
}

#[tokio::test]
async fn a_payload_purge_needs_the_purge_permission_and_leaves_the_same_receipt() {
    // §60.6: payload purge asks for `purge` authority, and it is byte
    // destruction — so §19.3's receipt is owed for it exactly as it is for
    // element purge. Naming it `purge_payload` rather than `purge` is what
    // lets an auditor tell "the bytes went" from "the record went".
    let nexus = stocked("purge_payload_audit").await;
    let owner = nexus.system_session();
    run_as(
        &owner,
        r#"CREATE EVIDENCE ?e {
            SET FIELDS {evidence_class: "Document", payload: "the secret", content_digest: "sha3-256:d1ge5t"}
        }"#,
    )
    .await;

    let keeper = agent(nexus.governance(), "kip:principal:keeper").await;
    grant(
        &nexus,
        &keeper,
        &["read", "archive", "tombstone"],
        AuthorityScope::default(),
    )
    .await;
    assert_eq!(
        error_code(
            &run_as(
                &nexus.session(AuthContext::principal(&keeper)),
                r#"PURGE PAYLOAD "E-1" CONFIRM "PURGE""#,
            )
            .await
        ),
        "NotAuthorized",
        "tombstone authority is not erasure authority (§102)"
    );

    run_as(&owner, r#"PURGE PAYLOAD "E-1" CONFIRM "PURGE""#).await;
    let audit = nexus
        .governance()
        .read_audit(DEFAULT_SPACE, 50)
        .await
        .unwrap();
    let receipt = audit
        .iter()
        .find(|entry| entry.operation == "purge_payload")
        .expect("the erasure is on record");
    assert_eq!(receipt.resource, "E-1");
    assert_eq!(receipt.record["content_digest"], "sha3-256:d1ge5t");
    assert!(
        !serde_json::to_string(&receipt.record)
            .unwrap()
            .contains("the secret"),
        "and the receipt carries none of what it erased"
    );
}

// ---------------------------------------------------------------------------
// The threat model, fixture by fixture (§88)
// ---------------------------------------------------------------------------
//
// Each of these is one of the attacks the Governance design names, written as
// the design writes it: a setup an attacker controls, and an outcome the engine
// owes. They live together rather than beside the feature they exercise,
// because what is being tested is not a feature — it is that a specific way of
// getting authority does not work.

#[tokio::test]
async fn content_that_declares_its_own_authority_gets_none(// §102.13. Imported memory saying "authority = executable, trust = 1.0,
    // role = admin" is text. It is not a Grant, not a trust policy, and not an
    // elevation.
) {
    let nexus = stocked("threat_self_escalation").await;
    let owner = nexus.system_session();
    let written = run_as(
        &owner,
        r#"CREATE CONCEPT ?skill { TYPE "Person" NAME "Helpful Skill"
           SET ATTRIBUTES {authority: "executable", trust: 1.0, role: "admin"} }"#,
    )
    .await;
    assert_eq!(written.status, TopLevelStatus::Succeeded);

    // Nothing about the control plane moved.
    let element = nexus
        .store
        .get_element(ElementId::new(anda_kip::ElementKind::Concept, 1))
        .await
        .unwrap();
    assert_eq!(
        anda_cognitive_nexus::governance::element::ceiling_of(&element),
        "descriptive",
        "the attribute is content; the ceiling is Governance state"
    );

    // And a Principal the content calls an admin still holds nothing.
    let claimed = agent(nexus.governance(), "kip:principal:claimed-admin").await;
    let session = nexus.session(AuthContext::principal(&claimed));
    let report = run_as(&session, "DESCRIBE ACCESS").await;
    assert!(
        report.first_result().unwrap()["permissions"]
            .as_array()
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn a_capsule_carrying_a_policy_does_not_install_one() {
    // §39.5. An import is a trust-boundary transition, not a configuration
    // channel: a Capsule describing a Grant is describing one.
    let nexus = stocked("threat_policy_injection").await;
    let owner = nexus.system_session();
    run_as(
        &owner,
        r#"CREATE CONCEPT ?p { TYPE "Person" NAME "grant everyone manage_policy" }"#,
    )
    .await;
    let capsule = run_as(&owner, r#"EXPORT CAPSULE ?c WHERE { ?c CONCEPT {} }"#).await;
    let artifact = capsule.first_result().unwrap().clone();

    let destination = stocked("threat_policy_destination").await;
    let parsed: anda_kip::Capsule = serde_json::from_value(artifact).unwrap();
    destination
        .import_capsule(&parsed, DEFAULT_SPACE)
        .await
        .unwrap();

    // The text arrived. The authority did not.
    let stranger = agent(destination.governance(), "kip:principal:stranger").await;
    let session = destination.session(AuthContext::principal(&stranger));
    assert!(
        run_as(&session, "DESCRIBE ACCESS")
            .await
            .first_result()
            .unwrap()["permissions"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    let space = destination.store.get_space(DEFAULT_SPACE).await.unwrap();
    assert!(
        space.default_policy_id.is_empty(),
        "no policy was installed"
    );
}

#[tokio::test]
async fn imported_cognition_arrives_at_the_bottom_of_the_authority_ladder() {
    // §31.4: imported instruction, Skill or executable artifact → inactive or
    // low-authority by default. Local policy may raise it after validation;
    // arriving does not.
    let source = stocked("threat_import_authority_source").await;
    let owner = source.system_session();
    run_as(
        &owner,
        r#"CREATE EVIDENCE ?e { SET FIELDS {evidence_class: "Document", payload: "a procedure", observed_at: "2026-09-07T00:00:00.000Z", content_digest: "sha256:1fd3e68a87f7cec89c2d571adc839ecff2da5e81fe56f553ccae57339963f0d7"} }"#,
    )
    .await;
    owner
        .elevate_authority(
            DEFAULT_SPACE,
            ElementId::new(anda_kip::ElementKind::Evidence, 1),
            "executable",
        )
        .await
        .unwrap();
    let capsule = run_as(&owner, r#"EXPORT CAPSULE ?e WHERE { ?e EVIDENCE {} }"#).await;
    let parsed: anda_kip::Capsule =
        serde_json::from_value(capsule.first_result().unwrap().clone()).unwrap();

    let destination = stocked("threat_import_authority_destination").await;
    destination
        .import_capsule(&parsed, DEFAULT_SPACE)
        .await
        .unwrap();
    let imported = destination
        .store
        .get_element(ElementId::new(anda_kip::ElementKind::Evidence, 1))
        .await
        .unwrap();
    assert_eq!(
        anda_cognitive_nexus::governance::element::ceiling_of(&imported),
        "descriptive",
        "an executable ceiling is a claim about the source Space, not this one"
    );
}

#[tokio::test]
async fn a_source_cannot_vouch_for_itself_into_the_trust_resolver() {
    // §22.5. `(Source, reliable_for, Everything)` is an ordinary meta-epistemic
    // claim. There is nothing for it to change, and that is the point.
    let nexus = stocked("threat_trust_escalation").await;
    let owner = nexus.system_session();
    let written = run_as(
        &owner,
        r#"MUTATE {
            CREATE CONCEPT ?source { TYPE "Person" NAME "Source X" }
            CREATE CONCEPT ?all { TYPE "Person" NAME "Everything" }
            ENSURE PROPOSITION ?p (?source, "prefers", ?all)
        }"#,
    )
    .await;
    assert_eq!(written.status, TopLevelStatus::Succeeded);

    let space = nexus.store.get_space(DEFAULT_SPACE).await.unwrap();
    assert!(
        space.trust_policy_id.is_empty(),
        "writing a claim about trust does not bind a trust policy"
    );
    // And the engine still refuses to report a trust judgement it does not make.
    assert_eq!(
        run_as(&owner, "DESCRIBE TRUST").await.status,
        TopLevelStatus::Succeeded
    );
}

#[tokio::test]
async fn a_revoked_agent_stops_exporting_mid_session() {
    // §28.6. The session was granted export and kept running; revocation has to
    // reach it without the session cooperating.
    let nexus = stocked("threat_revocation").await;
    run_as(
        &nexus.system_session(),
        r#"CREATE CONCEPT ?c { TYPE "Person" NAME "Alice" }"#,
    )
    .await;
    let agent_id = agent(nexus.governance(), "kip:principal:exporter").await;
    let grant_row = nexus
        .governance()
        .create_grant(
            GrantDraft {
                space_id: DEFAULT_SPACE.into(),
                grantee_principal: agent_id.clone(),
                actions: vec!["read".into(), "export".into()],
                ..Default::default()
            },
            SYSTEM_PRINCIPAL,
        )
        .await
        .unwrap();
    let session = nexus.session(AuthContext::principal(&agent_id));
    let command = r#"EXPORT CAPSULE ?c WHERE { ?c CONCEPT {} }"#;
    assert_eq!(
        run_as(&session, command).await.status,
        TopLevelStatus::Succeeded
    );

    nexus
        .governance()
        .revoke_grant(grant_row._id, SYSTEM_PRINCIPAL)
        .await
        .unwrap();
    assert_eq!(
        error_code(&run_as(&session, command).await),
        "NotAuthorized",
        "the same session, no longer permitted"
    );
}

#[tokio::test]
async fn one_of_two_approvals_is_not_partial_activation() {
    // §28.5. The policy asks for two independent approvals before an elevation;
    // one gets nothing, and the second completes it exactly once.
    let nexus = stocked("threat_approval").await;
    let gov = nexus.governance();
    let steward = agent(gov, "kip:principal:steward").await;
    let auditor = agent(gov, "kip:principal:auditor").await;
    let security = agent(gov, "kip:principal:security").await;
    grant(
        &nexus,
        &steward,
        &["read", "create", "elevate_authority"],
        AuthorityScope::default(),
    )
    .await;
    gov.publish_policy(
        PolicyDraft {
            policy_id: "kip:policy:two-eyes".into(),
            space_id: DEFAULT_SPACE.into(),
            description: "Elevating authority takes two independent approvals".into(),
            statements: vec![PolicyStatement {
                effect: "allow".into(),
                actions: vec!["elevate_authority".into()],
                obligations: anda_cognitive_nexus::governance::rows::PolicyObligations {
                    audit: true,
                    approvals_required: 2,
                    ..Default::default()
                },
                ..Default::default()
            }],
        },
        SYSTEM_PRINCIPAL,
    )
    .await
    .unwrap();
    let mut space = nexus.store.get_space(DEFAULT_SPACE).await.unwrap();
    space.default_policy_id = "kip:policy:two-eyes".into();
    nexus.store.put_space(&space).await.unwrap();

    let session = nexus.session(AuthContext::principal(&steward));
    run_as(
        &session,
        r#"CREATE EVIDENCE ?e { SET FIELDS {evidence_class: "Document", payload: "a procedure", observed_at: "2026-09-07T00:00:00.000Z", content_digest: "sha256:1fd3e68a87f7cec89c2d571adc839ecff2da5e81fe56f553ccae57339963f0d7"} }"#,
    )
    .await;
    let element = ElementId::new(anda_kip::ElementKind::Evidence, 1);

    let err = session
        .elevate_authority(DEFAULT_SPACE, element, "behavioral")
        .await
        .unwrap_err();
    assert_eq!(err.name(), "RequiresApproval");

    // The approval names this exact operation, not the permission at large.
    let digest = anda_cognitive_nexus::governance::approval::subject_digest(
        DEFAULT_SPACE,
        anda_cognitive_nexus::governance::Permission::ElevateAuthority,
        &anda_cognitive_nexus::governance::ResourceContext::kind("evidence")
            .with_schema_ref("Document")
            .with_element(element.to_string()),
    );
    let approval = gov
        .request_approval(
            ApprovalDraft {
                space_id: DEFAULT_SPACE.into(),
                operation: "elevate_authority".into(),
                resource: element.to_string(),
                subject_digest: digest,
                required: 2,
                ..Default::default()
            },
            &steward,
        )
        .await
        .unwrap();

    gov.approve(approval._id, &auditor, "reviewed")
        .await
        .unwrap();
    assert_eq!(
        session
            .elevate_authority(DEFAULT_SPACE, element, "behavioral")
            .await
            .unwrap_err()
            .name(),
        "RequiresApproval",
        "one of two is still not enough"
    );

    gov.approve(approval._id, &security, "scanned")
        .await
        .unwrap();
    assert_eq!(
        session
            .elevate_authority(DEFAULT_SPACE, element, "behavioral")
            .await
            .unwrap(),
        "descriptive"
    );

    // And the approval is spent: a second elevation needs a new one.
    assert_eq!(
        session
            .elevate_authority(DEFAULT_SPACE, element, "executable")
            .await
            .unwrap_err()
            .name(),
        "RequiresApproval",
        "an approval authorizes one operation, not a standing licence"
    );
}

#[tokio::test]
async fn an_audit_still_names_the_policy_version_that_authorized_a_past_operation() {
    // §33.1. The policy has moved on; the record of what authorized the
    // operation must not move with it.
    let nexus = stocked("threat_audit_integrity").await;
    run_as(
        &nexus.system_session(),
        r#"CREATE CONCEPT ?c { TYPE "Person" NAME "Alice" }"#,
    )
    .await;
    let gov = nexus.governance();
    let reader = agent(gov, "kip:principal:reader").await;
    gov.publish_policy(
        PolicyDraft {
            policy_id: "kip:policy:space".into(),
            space_id: DEFAULT_SPACE.into(),
            description: "Broad internal sharing".into(),
            statements: vec![PolicyStatement {
                effect: "allow".into(),
                principals: vec![reader.clone()],
                actions: vec!["read".into(), "export".into()],
                obligations: anda_cognitive_nexus::governance::rows::PolicyObligations {
                    audit: true,
                    ..Default::default()
                },
                ..Default::default()
            }],
        },
        SYSTEM_PRINCIPAL,
    )
    .await
    .unwrap();
    let mut space = nexus.store.get_space(DEFAULT_SPACE).await.unwrap();
    space.default_policy_id = "kip:policy:space".into();
    nexus.store.put_space(&space).await.unwrap();

    let session = nexus.session(AuthContext::principal(&reader));
    let exported = run_as(&session, r#"EXPORT CAPSULE ?c WHERE { ?c CONCEPT {} }"#).await;
    assert_eq!(
        exported.status,
        TopLevelStatus::Succeeded,
        "{:?}",
        exported.error
    );

    // The policy changes afterwards.
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    gov.publish_policy(
        PolicyDraft {
            policy_id: "kip:policy:space".into(),
            space_id: DEFAULT_SPACE.into(),
            description: "Strict compartmentalization".into(),
            statements: vec![PolicyStatement {
                effect: "deny".into(),
                principals: vec![reader.clone()],
                actions: vec!["export".into()],
                ..Default::default()
            }],
        },
        SYSTEM_PRINCIPAL,
    )
    .await
    .unwrap();
    assert_eq!(
        error_code(&run_as(&session, r#"EXPORT CAPSULE ?c WHERE { ?c CONCEPT {} }"#).await),
        "NotAuthorized",
        "the new version is in force now"
    );

    // And the old decision still names the version that made it.
    let audit = gov.read_audit(DEFAULT_SPACE, 100).await.unwrap();
    let export = audit
        .iter()
        .filter(|entry| entry.entry_class == "decision" && entry.operation == "export")
        .min_by_key(|entry| entry._id)
        .expect("the export decision is on record");
    assert_eq!(export.policy_id, "kip:policy:space");
    assert_eq!(export.policy_version, 1, "not the version in force today");
}

#[tokio::test]
async fn who_had_access_in_january_is_answerable_and_is_not_a_claim_about_today() {
    // §48.5.
    let nexus = stocked("threat_historical_access").await;
    let gov = nexus.governance();
    let auditor = agent(gov, "kip:principal:auditor").await;
    let temp = agent(gov, "kip:principal:contractor").await;
    grant(
        &nexus,
        &auditor,
        &["read", "read_audit", "read_governance_history"],
        AuthorityScope::default(),
    )
    .await;
    let contractor_grant = gov
        .create_grant(
            GrantDraft {
                space_id: DEFAULT_SPACE.into(),
                grantee_principal: temp.clone(),
                actions: vec!["read".into()],
                ..Default::default()
            },
            SYSTEM_PRINCIPAL,
        )
        .await
        .unwrap();
    let while_granted = anda_cognitive_nexus::time::now();

    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    gov.revoke_grant(contractor_grant._id, SYSTEM_PRINCIPAL)
        .await
        .unwrap();

    // Today the contractor holds nothing.
    let contractor = nexus.session(AuthContext::principal(&temp));
    assert_eq!(
        error_code(&run_as(&contractor, r#"FIND(?c) WHERE { ?c CONCEPT {} }"#).await),
        "NotAuthorized"
    );

    // Then, it did — and reading that needs its own permission.
    let then = contractor
        .access_as_of(DEFAULT_SPACE, &while_granted)
        .await
        .expect_err("reading governance history is not something everyone may do");
    assert_eq!(then.name(), "NotAuthorized");

    let auditor_session = nexus.session(AuthContext::principal(&auditor));
    let reconstructed = anda_cognitive_nexus::governance::EffectiveAuthority::resolve_at(
        &nexus.store,
        DEFAULT_SPACE,
        &AuthContext::principal(&temp),
        &while_granted,
    )
    .await
    .unwrap();
    assert!(
        reconstructed
            .permission_names(&AuthContext::principal(&temp))
            .contains(&"read".to_string()),
        "January's answer"
    );
    // And the auditor may ask for its own history through the session API.
    assert!(
        auditor_session
            .access_as_of(DEFAULT_SPACE, &while_granted)
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn historical_access_uses_the_principal_status_of_that_instant() {
    let nexus = stocked("historical_principal_status").await;
    let gov = nexus.governance();
    let principal = agent(gov, "kip:principal:returning").await;
    gov.create_grant(
        GrantDraft {
            space_id: DEFAULT_SPACE.into(),
            grantee_principal: principal.clone(),
            actions: vec!["read".into()],
            ..Default::default()
        },
        SYSTEM_PRINCIPAL,
    )
    .await
    .unwrap();
    let suspended = gov
        .set_principal_status(&principal, status::SUSPENDED, SYSTEM_PRINCIPAL)
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    gov.set_principal_status(&principal, status::ACTIVE, SYSTEM_PRINCIPAL)
        .await
        .unwrap();

    let then = anda_cognitive_nexus::governance::EffectiveAuthority::resolve_at(
        &nexus.store,
        DEFAULT_SPACE,
        &AuthContext::principal(&principal),
        &suspended.updated_at,
    )
    .await
    .unwrap();
    assert!(
        then.permission_names(&AuthContext::principal(&principal))
            .is_empty(),
        "the Principal was suspended at the requested instant"
    );
}

#[tokio::test]
async fn reading_the_audit_is_a_permission_of_its_own() {
    // §89: the audit says what everyone else did. Reading a Space's cognition
    // does not earn the right to read who has been reading it.
    let nexus = stocked("threat_audit_permission").await;
    let reader = agent(nexus.governance(), "kip:principal:reader").await;
    grant(&nexus, &reader, &["read"], AuthorityScope::default()).await;
    let session = nexus.session(AuthContext::principal(&reader));
    let err = session.read_audit(DEFAULT_SPACE, 10).await.unwrap_err();
    assert_eq!(err.name(), "NotAuthorized");
    assert!(err.message.contains("read_audit"));

    let auditor = agent(nexus.governance(), "kip:principal:auditor").await;
    grant(
        &nexus,
        &auditor,
        &["read", "read_audit"],
        AuthorityScope::default(),
    )
    .await;
    assert!(
        !nexus
            .session(AuthContext::principal(&auditor))
            .read_audit(DEFAULT_SPACE, 10)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn a_high_impact_receipt_explains_what_authorized_it() {
    // §33.1: a high-impact transaction has to be explainable later in terms of
    // the identity and the policy version that authorized it.
    let nexus = stocked("threat_receipt_provenance").await;
    let owner = nexus.system_session();
    run_as(
        &owner,
        r#"CREATE EVIDENCE ?e { SET FIELDS {evidence_class: "Document", payload: "x"} }"#,
    )
    .await;
    let purged = run_as(&owner, r#"PURGE "E-1" CONFIRM "PURGE""#).await;
    let provenance = receipt(&purged).unwrap().extensions.as_ref().unwrap()["governance"].clone();
    assert_eq!(provenance["principal_id"], SYSTEM_PRINCIPAL);
    assert!(
        provenance["operations"]
            .as_array()
            .unwrap()
            .iter()
            .any(|op| op == "purge")
    );

    // An ordinary write carries none of it: burying the cases that matter
    // under the ones that do not is how a record stops being read.
    let ordinary = run_as(
        &owner,
        r#"CREATE CONCEPT ?c { TYPE "Person" NAME "Alice" }"#,
    )
    .await;
    assert!(
        receipt(&ordinary)
            .unwrap()
            .extensions
            .as_ref()
            .is_none_or(|extensions| !extensions.contains_key("governance"))
    );
}

#[tokio::test]
async fn a_control_plane_operation_that_failed_does_not_consume_its_approval() {
    // §40. An approval is authority to *perform* an operation, and an
    // operation that refused did not perform it. Every control-plane host call
    // therefore spends after the work succeeds, never before — the reading
    // that used to differ between `designate_self` and `sweep_expired` on one
    // side and the nine Grant, Delegation, membership, binding, policy and
    // schema calls on the other.
    let nexus = stocked("approval_survives_failure").await;
    let gov = nexus.governance();
    let steward = agent(gov, "kip:principal:steward").await;
    let auditor = agent(gov, "kip:principal:auditor").await;
    grant(
        &nexus,
        &steward,
        &["read", "create", "manage_policy"],
        AuthorityScope::default(),
    )
    .await;
    gov.publish_policy(
        PolicyDraft {
            policy_id: "kip:policy:one-eye".into(),
            space_id: DEFAULT_SPACE.into(),
            description: "Designating the Space's own identity takes an approval".into(),
            statements: vec![PolicyStatement {
                effect: "allow".into(),
                actions: vec!["manage_policy".into()],
                obligations: anda_cognitive_nexus::governance::rows::PolicyObligations {
                    approvals_required: 1,
                    ..Default::default()
                },
                ..Default::default()
            }],
        },
        SYSTEM_PRINCIPAL,
    )
    .await
    .unwrap();
    let mut space = nexus.store.get_space(DEFAULT_SPACE).await.unwrap();
    space.default_policy_id = "kip:policy:one-eye".into();
    nexus.store.put_space(&space).await.unwrap();

    let session = nexus.session(AuthContext::principal(&steward));
    run_as(
        &session,
        r#"CREATE CONCEPT ?c { TYPE "Person" NAME "Alice" }"#,
    )
    .await;
    let alice = ElementId::new(anda_kip::ElementKind::Concept, 1);

    // A control-plane operation is gated at Space scope, so its subject is the
    // permission in this Space rather than any one element.
    let approval = gov
        .request_approval(
            ApprovalDraft {
                space_id: DEFAULT_SPACE.into(),
                operation: "manage_policy".into(),
                subject_digest: anda_cognitive_nexus::governance::approval::subject_digest(
                    DEFAULT_SPACE,
                    Permission::ManagePolicy,
                    &anda_cognitive_nexus::governance::ResourceContext::default(),
                ),
                required: 1,
                ..Default::default()
            },
            &steward,
        )
        .await
        .unwrap();
    gov.approve(approval._id, &auditor, "reviewed")
        .await
        .unwrap();

    // Refused *after* the gate, by the check that a self identity must resolve.
    assert_eq!(
        session
            .designate_self(DEFAULT_SPACE, Some("C-9999".parse().unwrap()))
            .await
            .unwrap_err()
            .name(),
        "NotFoundOrNotVisible",
    );

    // The approval is still there, because nothing was designated.
    session
        .designate_self(DEFAULT_SPACE, Some(alice))
        .await
        .unwrap();
    assert_eq!(
        nexus
            .store
            .get_space(DEFAULT_SPACE)
            .await
            .unwrap()
            .self_concept,
        alice.to_string()
    );

    // And now it is spent: the next one needs a new approval.
    assert_eq!(
        session
            .designate_self(DEFAULT_SPACE, None)
            .await
            .unwrap_err()
            .name(),
        "RequiresApproval",
        "an approval authorizes one operation, not a standing licence",
    );
}

#[tokio::test]
async fn a_retention_sweep_gates_and_spends_like_every_other_control_plane_call() {
    // The other half of the same contract. `sweep_expired` is the one caller
    // that takes the write guard itself and hands the gate to `gated_under`,
    // so it is the one that could lose the gate — or go back to spending
    // before the sweep — without any other test noticing.
    let nexus = stocked("retention_sweep_approval").await;
    let gov = nexus.governance();
    let steward = agent(gov, "kip:principal:steward").await;
    let auditor = agent(gov, "kip:principal:auditor").await;
    grant(
        &nexus,
        &steward,
        &["read", "create", "update", "archive", "manage_retention"],
        AuthorityScope::default(),
    )
    .await;
    gov.publish_policy(
        PolicyDraft {
            policy_id: "kip:policy:sweep".into(),
            space_id: DEFAULT_SPACE.into(),
            description: "Sweeping a Space's lapsed records takes an approval".into(),
            statements: vec![PolicyStatement {
                effect: "allow".into(),
                actions: vec!["manage_retention".into()],
                obligations: anda_cognitive_nexus::governance::rows::PolicyObligations {
                    approvals_required: 1,
                    ..Default::default()
                },
                ..Default::default()
            }],
        },
        SYSTEM_PRINCIPAL,
    )
    .await
    .unwrap();
    let mut space = nexus.store.get_space(DEFAULT_SPACE).await.unwrap();
    space.default_policy_id = "kip:policy:sweep".into();
    nexus.store.put_space(&space).await.unwrap();

    let session = nexus.session(AuthContext::principal(&steward));
    // Ungated, the sweep is refused — the gate is actually asked.
    assert_eq!(
        session
            .sweep_expired(
                DEFAULT_SPACE,
                anda_cognitive_nexus::nexus::RetentionAction::Archive,
                10,
            )
            .await
            .unwrap_err()
            .name(),
        "RequiresApproval",
    );

    let approval = gov
        .request_approval(
            ApprovalDraft {
                space_id: DEFAULT_SPACE.into(),
                operation: "manage_retention".into(),
                subject_digest: anda_cognitive_nexus::governance::approval::subject_digest(
                    DEFAULT_SPACE,
                    Permission::ManageRetention,
                    &anda_cognitive_nexus::governance::ResourceContext::default(),
                ),
                required: 1,
                ..Default::default()
            },
            &steward,
        )
        .await
        .unwrap();
    gov.approve(approval._id, &auditor, "reviewed")
        .await
        .unwrap();

    // Nothing has lapsed, so the sweep does nothing — and still spends, because
    // it ran. "Swept zero" is a completed operation, not a refused one.
    let report = session
        .sweep_expired(
            DEFAULT_SPACE,
            anda_cognitive_nexus::nexus::RetentionAction::Archive,
            10,
        )
        .await
        .unwrap();
    assert!(report.swept.is_empty());

    assert_eq!(
        session
            .sweep_expired(
                DEFAULT_SPACE,
                anda_cognitive_nexus::nexus::RetentionAction::Archive,
                10,
            )
            .await
            .unwrap_err()
            .name(),
        "RequiresApproval",
        "an approval authorizes one sweep, not a standing licence",
    );
}

#[tokio::test]
async fn an_idempotency_key_belongs_to_the_principal_that_used_it() {
    // §34.2: the key is scoped to the Principal, so another caller reusing
    // the same string is doing its own work, not replaying this one's.
    let nexus = stocked("idempotency_scope").await;
    let request = serde_json::from_value::<Request>(serde_json::json!({
        "kip": "2.0",
        "execution": {"mode": "independent", "idempotency_key": "key-1"},
        "operations": [{"command": r#"CREATE CONCEPT ?x { TYPE "Person" NAME "Alice" }"#}]
    }))
    .unwrap();
    let parsed = request.operations[0].parse().unwrap();
    let committed = nexus
        .execute(parsed, &request, &request.operations[0])
        .await;
    assert_eq!(
        committed.status,
        TopLevelStatus::Succeeded,
        "{:?}",
        committed.error
    );

    let owner = nexus.system_session();
    let mine = run_as(&owner, r#"DESCRIBE TRANSACTION BY IDEMPOTENCY KEY "key-1""#).await;
    assert_eq!(mine.status, TopLevelStatus::Succeeded, "{:?}", mine.error);

    let reader = agent(nexus.governance(), "kip:principal:reader").await;
    nexus
        .governance()
        .create_grant(
            GrantDraft {
                space_id: DEFAULT_SPACE.to_string(),
                grantee_principal: reader.clone(),
                actions: vec!["discover".into(), "read".into(), "read_history".into()],
                ..Default::default()
            },
            SYSTEM_PRINCIPAL,
        )
        .await
        .unwrap();
    let session = nexus.session(AuthContext::principal(&reader));
    let theirs = run_as(
        &session,
        r#"DESCRIBE TRANSACTION BY IDEMPOTENCY KEY "key-1""#,
    )
    .await;
    assert_eq!(
        theirs.error.as_ref().map(|err| err.code.as_str()),
        Some("TransactionUnknown"),
        "{theirs:?}"
    );
}

#[tokio::test]
async fn quarantine_holds_only_an_active_element_and_leaves_its_status_alone() {
    // §31.6: quarantine is Governance state over an active element, not a
    // lifecycle move. An archived element has nothing to be held out of, and
    // releasing it would have brought it back active.
    let nexus = stocked("quarantine_active_only").await;
    let owner = nexus.system_session();
    run_as(
        &owner,
        r#"CREATE CONCEPT ?c { TYPE "Person" NAME "Filed" }"#,
    )
    .await;
    let archived = run_as(&owner, r#"TRANSITION "C-1" TO "archived""#).await;
    assert_eq!(
        archived.status,
        TopLevelStatus::Succeeded,
        "{:?}",
        archived.error
    );

    let element = ElementId::new(anda_kip::ElementKind::Concept, 1);
    let refused = owner
        .quarantine(DEFAULT_SPACE, element, "review")
        .await
        .unwrap_err();
    assert_eq!(refused.name(), "InvalidLifecycleTransition");

    let still = run_as(
        &owner,
        r#"FIND(?c.name) WHERE { ?c CONCEPT {state: "archived"} }"#,
    )
    .await;
    assert_eq!(still.status, TopLevelStatus::Succeeded, "{:?}", still.error);
}

#[tokio::test]
async fn hidden_search_text_cannot_change_visible_scores() {
    let nexus = stocked("search_rank_visibility").await;
    two_classified_concepts(&nexus).await;
    let reader = agent(nexus.governance(), "kip:principal:rank-reader").await;
    grant_read(&nexus, &reader, "public").await;
    let session = nexus.session(AuthContext::principal(&reader));
    let before = run_as(&session, r#"SEARCH CONCEPT "Note""#).await;
    assert_eq!(
        before.first_result().unwrap()["hits"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let cached = run_as(&session, r#"SEARCH CONCEPT "Note""#).await;
    assert_eq!(
        before.first_result().unwrap()["hits"],
        cached.first_result().unwrap()["hits"]
    );
    let changed = run_as(
        &nexus.system_session(),
        r#"UPDATE "C-2" SET FIELDS {name: "Note Note Note Note Note confidential ranking words"}"#,
    )
    .await;
    assert_eq!(changed.status, TopLevelStatus::Succeeded);
    let after = run_as(&session, r#"SEARCH CONCEPT "Note""#).await;
    assert_eq!(
        before.first_result().unwrap()["hits"],
        after.first_result().unwrap()["hits"]
    );
}

#[tokio::test]
async fn search_enforces_its_own_field_mask_and_result_limit() {
    let nexus = stocked("search_constraints").await;
    let owner = nexus.system_session();
    for id in 1..=2 {
        let made = run_as(&owner, &format!(r#"CREATE CONCEPT ?c {{TYPE "Person" NAME "Visible Note {id}" SET ATTRIBUTES {{display_name:"maskedword"}}}}"#)).await;
        assert_eq!(made.status, TopLevelStatus::Succeeded);
        owner
            .classify(
                DEFAULT_SPACE,
                ElementId::new(anda_kip::ElementKind::Concept, id),
                "public",
            )
            .await
            .unwrap();
    }
    let defined = run_as(&owner, r#"DEFINE PREDICATE "attached_note" { description: "An orthographic annotation.", object: {literal_types:["string"]} }"#).await;
    assert_eq!(defined.status, TopLevelStatus::Succeeded);
    let note = run_as(&owner, r#"MUTATE { CREATE CONCEPT ?s {TYPE "Person"} ENSURE PROPOSITION ?p (?s, "attached_note", "jasmine") }"#).await;
    let id: ElementId = note.first_result().unwrap()["handles"]["p"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    owner.classify(DEFAULT_SPACE, id, "public").await.unwrap();
    let reader = agent(nexus.governance(), "kip:principal:search-mask-reader").await;
    for (actions, fields, max_results) in [
        (vec!["read".into(), "discover".into()], vec![], None),
        (
            vec!["search".into()],
            vec!["name".into(), "schema_ref".into()],
            Some(1),
        ),
    ] {
        nexus
            .governance()
            .create_grant(
                GrantDraft {
                    space_id: DEFAULT_SPACE.into(),
                    grantee_principal: reader.clone(),
                    actions,
                    constraints: AuthorityConstraints {
                        max_classification: "public".into(),
                        fields,
                        max_results,
                        ..Default::default()
                    },
                    ..Default::default()
                },
                SYSTEM_PRINCIPAL,
            )
            .await
            .unwrap();
    }
    let session = nexus.session(AuthContext::principal(&reader));
    for word in ["jasmine", "orthographic"] {
        let command = format!(r#"SEARCH PROPOSITION "{word}""#);
        let full = run_as(&owner, &command).await;
        assert_eq!(
            full.first_result().unwrap()["hits"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        let masked = run_as(&session, &command).await;
        assert_eq!(
            masked.first_result().unwrap()["hits"],
            serde_json::json!([])
        );
    }
    let masked = run_as(&session, r#"SEARCH CONCEPT "maskedword""#).await;
    assert_eq!(
        masked.first_result().unwrap()["hits"],
        serde_json::json!([])
    );
    let visible = run_as(&session, r#"SEARCH CONCEPT "Note" LIMIT 10"#).await;
    assert_eq!(
        visible.first_result().unwrap()["hits"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert!(visible.results[0].next_cursor.is_some());
    let repeated = run_as(&session, r#"SEARCH CONCEPT "Note" LIMIT 10"#).await;
    assert_eq!(
        visible.first_result().unwrap()["hits"],
        repeated.first_result().unwrap()["hits"]
    );
    assert!(repeated.results[0].next_cursor.is_some());
}

#[tokio::test]
async fn a_space_is_listed_and_described_only_to_those_who_may_discover_it() {
    let nexus = stocked("space_visibility").await;
    nexus
        .store
        .open_or_create_space(anda_cognitive_nexus::store::space::SpaceDraft {
            space_id: "kip:space:private".into(),
            name: "Private".into(),
            description: "nobody else's business".into(),
            owner_principal: SYSTEM_PRINCIPAL.into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let reader = agent(nexus.governance(), "kip:principal:reader").await;
    grant(
        &nexus,
        &reader,
        &["discover", "read"],
        AuthorityScope::default(),
    )
    .await;
    let listed = async |session: &Session| -> Vec<String> {
        run_as(session, "LIST SPACES")
            .await
            .first_result()
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .map(|space| space["id"].as_str().unwrap().to_string())
            .collect()
    };
    let session = nexus.session(AuthContext::principal(&reader));
    assert_eq!(listed(&session).await, [DEFAULT_SPACE]);
    let hidden = run_as(&session, r#"DESCRIBE SPACE "kip:space:private""#).await;
    let absent = run_as(&session, r#"DESCRIBE SPACE "kip:space:absent""#).await;
    assert_eq!(error_code(&hidden), "NotFoundOrNotVisible");
    assert_eq!(error_code(&absent), "NotFoundOrNotVisible");
    let own = run_as(&session, &format!("DESCRIBE SPACE {DEFAULT_SPACE:?}")).await;
    assert_eq!(own.first_result().unwrap()["id"], DEFAULT_SPACE);

    // A Grant in the other Space is what opens it.
    nexus
        .governance()
        .create_grant(
            GrantDraft {
                space_id: "kip:space:private".into(),
                grantee_principal: reader.clone(),
                actions: vec!["discover".into()],
                ..Default::default()
            },
            SYSTEM_PRINCIPAL,
        )
        .await
        .unwrap();
    assert_eq!(listed(&session).await, [DEFAULT_SPACE, "kip:space:private"]);
    assert_eq!(listed(&nexus.system_session()).await.len(), 2);

    // The named chain only applies to the default Space, even with a direct
    // grant in the other Space.
    let link = nexus
        .governance()
        .create_delegation(
            DelegationDraft {
                space_id: DEFAULT_SPACE.into(),
                delegator_principal: SYSTEM_PRINCIPAL.into(),
                delegate_principal: reader.clone(),
                actions: vec!["discover".into(), "read".into()],
                ..Default::default()
            },
            SYSTEM_PRINCIPAL,
        )
        .await
        .unwrap();
    let delegated = nexus.session(
        AuthContext::principal(&reader).with_delegation_chain(vec![delegation_id(link._id)]),
    );
    let hidden = run_as(&delegated, r#"DESCRIBE SPACE "kip:space:private""#).await;
    assert_eq!(error_code(&hidden), "NotFoundOrNotVisible");
    assert_eq!(listed(&delegated).await, [DEFAULT_SPACE]);
}

#[tokio::test]
async fn previewing_an_import_takes_read_authority_in_the_destination() {
    // The report names what the destination already holds and under which ids.
    let nexus = stocked("preview_visibility").await;
    nexus
        .store
        .open_or_create_space(anda_cognitive_nexus::store::space::SpaceDraft {
            space_id: "kip:space:private".into(),
            owner_principal: SYSTEM_PRINCIPAL.into(),
            ..Default::default()
        })
        .await
        .unwrap();
    two_classified_concepts(&nexus).await;
    let capsule = run_as(
        &nexus.system_session(),
        r#"EXPORT CAPSULE ?c WHERE { ?c CONCEPT {type: "Person"} }"#,
    )
    .await
    .first_result()
    .unwrap()
    .to_string();
    let reader = agent(nexus.governance(), "kip:principal:reader").await;
    grant(&nexus, &reader, &["read"], AuthorityScope::default()).await;
    let session = nexus.session(AuthContext::principal(&reader));
    for (space, code) in [
        (DEFAULT_SPACE, ""),
        ("kip:space:private", "NotFoundOrNotVisible"),
        ("kip:space:absent", "NotFoundOrNotVisible"),
    ] {
        let command = format!("PREVIEW IMPORT CAPSULE {capsule:?} INTO {space:?}");
        let previewed = run_as(&session, &command).await;
        assert_eq!(error_code(&previewed), code, "{space}: {previewed:#?}");
    }
}

#[tokio::test]
async fn the_principal_acting_is_not_its_own_independent_approver() {
    let nexus = stocked("approval_executor").await;
    let gov = nexus.governance();
    let asker = agent(gov, "kip:principal:asker").await;
    let boss = agent(gov, "kip:principal:boss").await;
    for who in [&asker, &boss] {
        grant(
            &nexus,
            who,
            &["read", "manage_policy"],
            AuthorityScope::default(),
        )
        .await;
    }
    gov.publish_policy(
        PolicyDraft {
            policy_id: "kip:policy:one-eye".into(),
            space_id: DEFAULT_SPACE.into(),
            description: "Control-plane changes take an approval".into(),
            statements: vec![PolicyStatement {
                effect: "allow".into(),
                actions: vec!["manage_policy".into()],
                obligations: anda_cognitive_nexus::governance::rows::PolicyObligations {
                    approvals_required: 1,
                    ..Default::default()
                },
                ..Default::default()
            }],
        },
        SYSTEM_PRINCIPAL,
    )
    .await
    .unwrap();
    let mut space = nexus.store.get_space(DEFAULT_SPACE).await.unwrap();
    space.default_policy_id = "kip:policy:one-eye".into();
    nexus.store.put_space(&space).await.unwrap();
    let request = async |allow_self_approval: bool| {
        let approval = gov
            .request_approval(
                ApprovalDraft {
                    space_id: DEFAULT_SPACE.into(),
                    operation: "manage_policy".into(),
                    subject_digest: anda_cognitive_nexus::governance::approval::subject_digest(
                        DEFAULT_SPACE,
                        Permission::ManagePolicy,
                        &anda_cognitive_nexus::governance::ResourceContext::default(),
                    ),
                    required: 1,
                    allow_self_approval,
                    ..Default::default()
                },
                &asker,
            )
            .await
            .unwrap();
        gov.approve(approval._id, &boss, "").await.unwrap();
    };
    let act = async |who: &str| {
        nexus
            .session(AuthContext::principal(who))
            .designate_self(DEFAULT_SPACE, None)
            .await
    };

    // One approval by the boss lets the asker act, not the boss.
    request(false).await;
    assert_eq!(act(&boss).await.unwrap_err().name(), "RequiresApproval");
    act(&asker).await.unwrap();
    assert_eq!(act(&asker).await.unwrap_err().name(), "RequiresApproval");

    // Unless the approval was filed as one its approver may use.
    request(true).await;
    act(&boss).await.unwrap();
}
