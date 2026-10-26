//! Schema Package lifecycle tests against a real Anda DB.
//!
//! The unit tests check resolution rules in isolation; these check the part
//! that only exists once state is durable — that a published version really is
//! immutable, that installing is not activating, and that a historical
//! environment version is still reconstructible after the Space has moved on.

use anda_cognitive_nexus::{
    CognitiveNexus, Store,
    nexus::DEFAULT_SPACE,
    schema::{
        Intent, PackageState, SchemaLock, SchemaPackage, env::CORE_PACKAGE_REF, symbol::SymbolKind,
    },
    store::space::SpaceDraft,
};
use anda_db::database::{AndaDB, DBConfig};
use object_store::memory::InMemory;
use std::sync::Arc;

const SPACE: &str = "space-test";
const COGNITIVE_MEMORY: &str = anda_cognitive_nexus::profiles::COGNITIVE_MEMORY;
const GENERAL_DOMAIN: &str = anda_cognitive_nexus::profiles::GENERAL_DOMAIN;
const PROFILE_ID: &str = "kip://profiles/cognitive-memory";

const ACME_HR: &str = r#"{
    "format": "KIP-Schema-Package",
    "manifest": {"package_id": "kip://acme/hr", "version": "1.0.0"},
    "definitions": {
        "concept_types": {
            "Person": {"kind": "ConceptType", "description": "An employee."}
        }
    }
}"#;

async fn fresh_store(name: &str) -> Store {
    let db = AndaDB::connect(
        Arc::new(InMemory::new()),
        DBConfig {
            name: name.to_string(),
            description: "schema tests".to_string(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let store = Store::open(Arc::new(db)).await.unwrap();
    store
        .open_or_create_space(SpaceDraft {
            space_id: SPACE.to_string(),
            owner_principal: "principal-1".to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    store
}

fn lock(entries: &[(&str, &str, PackageState)]) -> SchemaLock {
    let mut lock = SchemaLock::default();
    for (id, version, state) in entries {
        lock.packages.insert(id.to_string(), version.to_string());
        lock.states.insert(id.to_string(), *state);
    }
    lock
}

#[tokio::test]
async fn installing_a_package_does_not_activate_it() {
    // Spec §20.12 and §88: activation is a Governance operation. If arriving
    // data could activate its own schema, it could redefine what the Space's
    // existing data means.
    let store = fresh_store("install_is_not_activate").await;
    let profile = SchemaPackage::parse(COGNITIVE_MEMORY).unwrap();
    let package_ref = store.install_package(&profile, "test").await.unwrap();
    assert_eq!(
        package_ref.to_string(),
        "kip://profiles/cognitive-memory@2.0.0"
    );

    // Installed, and inert: the Space still resolves only Core.
    let before = store.schema_environment(SPACE).await.unwrap();
    assert_eq!(before.version, 0);
    assert!(
        before
            .resolve_symbol(SymbolKind::ConceptType, "Person", Intent::Write)
            .is_err()
    );

    let after = store
        .activate_schema(SPACE, lock(&[(PROFILE_ID, "2.0.0", PackageState::Active)]))
        .await
        .unwrap();
    assert_eq!(after.version, 1);
    assert_eq!(
        after
            .resolve_symbol(SymbolKind::ConceptType, "Person", Intent::Write)
            .unwrap()
            .to_string(),
        "kip://profiles/cognitive-memory@2.0.0/Person"
    );

    // And the Space now reports it as current.
    let current = store.schema_environment(SPACE).await.unwrap();
    assert_eq!(current.version, 1);
    assert_eq!(current.state(PROFILE_ID), PackageState::Active);
}

#[tokio::test]
async fn a_package_may_not_shadow_a_reserved_core_symbol() {
    // Spec §20.13: `kip://core` is implicitly active in every Schema
    // Environment and cannot be deactivated, replaced, or shadowed. A package
    // defining `Assertion` as a Concept type, or `evidence` as a structural
    // field, puts two meanings behind one word in one resolution scope — and
    // the reader that resolves the wrong one cannot tell.
    let store = fresh_store("core_shadowing").await;

    // Each variant installs under its own id: a package reference identifies
    // one content forever, so reusing the Profile's would fail on the digest
    // rather than on the rule under test.
    let mut minted = 0;
    let mut variant = || {
        minted += 1;
        let mut package = SchemaPackage::parse(COGNITIVE_MEMORY).unwrap();
        package.manifest.package_id = format!("kip://test/shadowing-{minted}");
        package.manifest.package_ref = String::new();
        package
    };

    let mut shadows_a_kind = variant();
    let person = shadows_a_kind.definitions.concept_types["Person"].clone();
    shadows_a_kind
        .definitions
        .concept_types
        .insert("Assertion".to_string(), person);
    let err = store
        .install_package(&shadows_a_kind, "test")
        .await
        .unwrap_err();
    assert_eq!(err.name(), "ConstraintViolation");
    assert!(err.message.contains("Assertion"), "{}", err.message);

    // A structural field resolves by source kind *and* name, so `inputs` is a
    // shadow exactly where an Activity could carry it.
    let borrowed = |package: &SchemaPackage| {
        package
            .definitions
            .structural_fields
            .values()
            .next()
            .cloned()
            .expect("the profile defines structural fields")
    };

    let mut shadows_a_field = variant();
    let mut field = borrowed(&shadows_a_field);
    field.source.kinds = vec!["Activity".to_string()];
    field.source.concept_types.clear();
    shadows_a_field
        .definitions
        .structural_fields
        .insert("inputs".to_string(), field);
    let err = store
        .install_package(&shadows_a_field, "test")
        .await
        .unwrap_err();
    assert_eq!(err.name(), "ConstraintViolation");
    assert!(err.message.contains("inputs"), "{}", err.message);

    // A source that constrains nothing admits every kind, Activity included.
    let mut unconstrained = variant();
    let mut field = borrowed(&unconstrained);
    field.source.kinds.clear();
    field.source.concept_types.clear();
    unconstrained
        .definitions
        .structural_fields
        .insert("outputs".to_string(), field);
    let err = store
        .install_package(&unconstrained, "test")
        .await
        .unwrap_err();
    assert_eq!(err.name(), "ConstraintViolation");

    // But a Concept owns no Core structural field, so a Profile `evidence`
    // carried only by Concepts shadows nothing: the two planes stay apart,
    // which is what `structural-core-fields.json` exists to pin.
    let mut concept_plane = variant();
    let mut field = borrowed(&concept_plane);
    field.source.kinds = vec!["Concept".to_string()];
    field.source.concept_types.clear();
    concept_plane
        .definitions
        .structural_fields
        .insert("evidence".to_string(), field);
    concept_plane.integrity = None; // This test publishes a new unsigned package variant.
    store.install_package(&concept_plane, "test").await.unwrap();

    // A Predicate named `source` is a claim about origin, not a shadow: the
    // two namespaces are checked apart, and over-refusing would take a
    // perfectly good predicate name away from every Profile.
    let mut predicate = variant();
    let (_, def) = predicate
        .definitions
        .predicates
        .iter()
        .next()
        .map(|(name, def)| (name.clone(), def.clone()))
        .expect("the profile defines predicates");
    predicate
        .definitions
        .predicates
        .insert("source".to_string(), def);
    predicate.integrity = None; // An unsigned test package with intentionally changed definitions.
    store.install_package(&predicate, "test").await.unwrap();
}

#[tokio::test]
async fn a_published_version_cannot_be_replaced_with_different_content() {
    // Spec §20.11, §20.4: the same-version replacement attack. Every element
    // bound to `@2.0.0` would change meaning with no transaction recording it.
    let store = fresh_store("immutable_versions").await;
    let profile = SchemaPackage::parse(COGNITIVE_MEMORY).unwrap();
    store.install_package(&profile, "test").await.unwrap();

    // Re-installing byte-identical content is fine — installation is
    // idempotent, because startup paths run more than once.
    store.install_package(&profile, "test").await.unwrap();

    let mut tampered = SchemaPackage::parse(COGNITIVE_MEMORY).unwrap();
    tampered
        .definitions
        .concept_types
        .remove("Person")
        .expect("the profile defines Person");
    let err = store.install_package(&tampered, "test").await.unwrap_err();
    assert_eq!(err.name(), "DigestMismatch");
    assert!(err.message.contains("immutable") || err.message.contains("digest"));

    // The original content survived the attempt.
    let installed = store.installed_packages().await.unwrap();
    assert!(
        installed["kip://profiles/cognitive-memory@2.0.0"]
            .defines(SymbolKind::ConceptType, "Person")
    );
}

#[tokio::test]
async fn a_historical_environment_version_stays_reconstructible() {
    // Spec §20.9, §20.4: a transaction records the environment it ran under,
    // and rolling defaults forward must not change what past reads meant.
    let store = fresh_store("historical_env").await;
    store
        .install_package(&SchemaPackage::parse(COGNITIVE_MEMORY).unwrap(), "test")
        .await
        .unwrap();
    store
        .install_package(&SchemaPackage::parse(ACME_HR).unwrap(), "test")
        .await
        .unwrap();

    store
        .activate_schema(SPACE, lock(&[(PROFILE_ID, "2.0.0", PackageState::Active)]))
        .await
        .unwrap();
    store
        .activate_schema(
            SPACE,
            lock(&[
                (PROFILE_ID, "2.0.0", PackageState::Active),
                ("kip://acme/hr", "1.0.0", PackageState::Active),
            ]),
        )
        .await
        .unwrap();

    // Today, `Person` is ambiguous.
    let current = store.schema_environment(SPACE).await.unwrap();
    assert_eq!(current.version, 2);
    assert_eq!(
        current
            .resolve_symbol(SymbolKind::ConceptType, "Person", Intent::Write)
            .unwrap_err()
            .name(),
        "SchemaSymbolAmbiguous"
    );

    // At version 1 it was not, and that answer is still recoverable.
    let historical = store.schema_environment_at(SPACE, 1).await.unwrap();
    assert_eq!(
        historical
            .resolve_symbol(SymbolKind::ConceptType, "Person", Intent::Write)
            .unwrap()
            .to_string(),
        "kip://profiles/cognitive-memory@2.0.0/Person"
    );

    // Version 0 is the pre-activation environment: Core, and nothing else.
    let genesis = store.schema_environment_at(SPACE, 0).await.unwrap();
    assert!(
        genesis
            .resolve_symbol(SymbolKind::ConceptType, "Person", Intent::Write)
            .is_err()
    );

    let missing = store.schema_environment_at(SPACE, 99).await.unwrap_err();
    assert_eq!(missing.name(), "HistoricalSchemaUnavailable");
}

#[tokio::test]
async fn activating_an_uninstalled_package_leaves_the_space_untouched() {
    // Spec §20.9: activation is atomic at the environment boundary. A
    // half-applied upgrade would surface later as a missing symbol somewhere
    // unrelated to the upgrade.
    let store = fresh_store("atomic_activation").await;
    store
        .install_package(&SchemaPackage::parse(COGNITIVE_MEMORY).unwrap(), "test")
        .await
        .unwrap();
    store
        .activate_schema(SPACE, lock(&[(PROFILE_ID, "2.0.0", PackageState::Active)]))
        .await
        .unwrap();

    let err = store
        .activate_schema(
            SPACE,
            lock(&[
                (PROFILE_ID, "2.0.0", PackageState::Active),
                ("kip://acme/nowhere", "1.0.0", PackageState::Active),
            ]),
        )
        .await
        .unwrap_err();
    assert_eq!(err.name(), "SchemaPackageUnavailable");

    let current = store.schema_environment(SPACE).await.unwrap();
    assert_eq!(
        current.version, 1,
        "the failed activation minted no version"
    );
    assert!(
        current
            .resolve_symbol(SymbolKind::ConceptType, "Person", Intent::Write)
            .is_ok()
    );
}

#[tokio::test]
async fn core_is_installable_and_introspectable_without_being_activated() {
    // Spec §20.13: conformance to Core does not depend on package activation,
    // but having the artifact installed is what lets META describe it beside
    // every other package.
    let store = fresh_store("core_package").await;
    let installed = store.install_core_package().await.unwrap();
    assert_eq!(installed.to_string(), CORE_PACKAGE_REF.to_string());
    // Idempotent.
    store.install_core_package().await.unwrap();

    let packages = store.installed_packages().await.unwrap();
    assert_eq!(packages.len(), 1);
    let core = &packages[&CORE_PACKAGE_REF.to_string()];
    assert!(
        core.definitions
            .registry_extensions
            .contains_key("evidence_classes")
    );
    // Core types nothing: Concept types are schema-defined (Core Data Model
    // §49), so a Space with only Core cannot type a Concept.
    assert!(core.definitions.concept_types.is_empty());
}

#[tokio::test]
async fn the_schema_registries_survive_a_reopen() {
    let store = fresh_store("schema_reopen").await;
    store
        .install_package(&SchemaPackage::parse(COGNITIVE_MEMORY).unwrap(), "test")
        .await
        .unwrap();
    store
        .activate_schema(SPACE, lock(&[(PROFILE_ID, "2.0.0", PackageState::Active)]))
        .await
        .unwrap();
    store.flush(1_755_000_000_000).await.unwrap();
    store.reopen().await.unwrap();

    let current = store.schema_environment(SPACE).await.unwrap();
    assert_eq!(current.version, 1);
    assert!(
        current
            .resolve_symbol(SymbolKind::PredicateType, "prefers", Intent::Write)
            .is_ok()
    );
    // The unique constraint on `package_ref` is index state; if the reopen
    // dropped it, a replacement would be accepted rather than refused.
    let mut tampered = SchemaPackage::parse(COGNITIVE_MEMORY).unwrap();
    tampered.definitions.predicates.clear();
    assert!(store.install_package(&tampered, "test").await.is_err());
}

/// The `cognitive-memory@2.0.0` revision 0.14.0–0.14.4 bundled (KIP 11a82ec):
/// the current bytes without three explicit `temporal_conflict` defaults and
/// with the schema pins of that revision.
fn released_profile() -> SchemaPackage {
    let mut artifact: serde_json::Value = serde_json::from_str(COGNITIVE_MEMORY).unwrap();
    for name in ["prefers", "caused_by", "same_as"] {
        let predicate = artifact["definitions"]["predicates"][name]
            .as_object_mut()
            .unwrap();
        assert!(predicate.remove("temporal_conflict").is_some());
    }
    for pin in artifact["manifest"]["validation_schemas"]
        .as_array_mut()
        .unwrap()
    {
        pin["content_digest"] = match pin["id"].as_str().unwrap() {
            "urn:kip:2.0:schema:projection" => {
                "sha256:e6db68772133abd5f5685b710d407a88cf11155c323db798378309f18fdfee68"
            }
            "urn:kip:2.0:schema:cognitive-records" => {
                "sha256:3a844f410f19f7cae6c81253d46260f0e17d7c4a097d1f40ed79cb2f95b7c8c1"
            }
            "urn:kip:2.0:schema:schema-package" => {
                "sha256:226e45427d6498bdeab706999688fbd13a7f2dc35fdc0c7873f4dbb9e2920fcd"
            }
            _ => continue,
        }
        .into();
    }
    artifact["integrity"]["content_digest"] =
        "sha256:734aa0fd93b6258d433a6f71915d9d5118552e2ea0458a3050d368dcfcc1d1b3".into();
    SchemaPackage::parse(&artifact.to_string()).unwrap()
}

/// The `general@1.0.0` revision released beside it, which pinned that profile.
fn released_general() -> SchemaPackage {
    let mut artifact: serde_json::Value = serde_json::from_str(GENERAL_DOMAIN).unwrap();
    artifact["dependencies"][1]["content_digest"] =
        "sha256:734aa0fd93b6258d433a6f71915d9d5118552e2ea0458a3050d368dcfcc1d1b3".into();
    artifact["integrity"]["content_digest"] =
        "sha256:454f59b9d54dbeded59a24e167e5c5cbf880e015622ba7b713d43ab521e55b87".into();
    SchemaPackage::parse(&artifact.to_string()).unwrap()
}

#[tokio::test]
async fn opening_upgrades_the_bundled_revisions_an_earlier_release_installed() {
    // The draft revises the bundled packages without a version bump. A store
    // an earlier release bootstrapped holds the old bytes, and every host start
    // re-installs the bundle, so without the upgrade that store never opens.
    let db = Arc::new(
        AndaDB::connect(
            Arc::new(InMemory::new()),
            DBConfig {
                name: "bundled_upgrade".to_string(),
                description: "schema tests".to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap(),
    );
    let store = Store::open(db.clone()).await.unwrap();
    // Installing verifies each declared digest against the bytes, so these
    // are the released revisions, not look-alikes.
    store
        .install_package(&released_profile(), "bundled")
        .await
        .unwrap();
    store
        .install_package(&released_general(), "bundled")
        .await
        .unwrap();
    let current = SchemaPackage::parse(COGNITIVE_MEMORY).unwrap();
    let err = store
        .install_package(&current, "bundled")
        .await
        .unwrap_err();
    assert_eq!(err.name(), "DigestMismatch");

    let nexus = CognitiveNexus::connect(db).await.unwrap();
    nexus
        .install_and_activate(
            &[("bundled", COGNITIVE_MEMORY), ("bundled", GENERAL_DOMAIN)],
            DEFAULT_SPACE,
        )
        .await
        .unwrap();
    let installed = store.installed_packages().await.unwrap();
    let digest = |package_ref: &str| {
        installed[package_ref]
            .integrity
            .as_ref()
            .unwrap()
            .content_digest
            .clone()
    };
    assert_eq!(
        digest("kip://profiles/cognitive-memory@2.0.0"),
        anda_cognitive_nexus::profiles::COGNITIVE_MEMORY_DIGEST
    );
    assert_eq!(
        digest("kip://domains/general@1.0.0"),
        "sha256:ef27799f6aa0b4960103af8a61334ed40e5452ce69eca1bdcba89d390782253f"
    );
}

#[tokio::test]
async fn opening_leaves_an_unlisted_revision_refused() {
    // Only the listed released revisions are replaced; any other content under
    // a bundled reference is still the same-version replacement of §20.11.
    let store = fresh_store("bundled_unlisted").await;
    let mut other = SchemaPackage::parse(COGNITIVE_MEMORY).unwrap();
    other.definitions.predicates.clear();
    other.integrity = None;
    store.install_package(&other, "test").await.unwrap();
    store.upgrade_bundled_packages().await.unwrap();
    let current = SchemaPackage::parse(COGNITIVE_MEMORY).unwrap();
    let err = store.install_package(&current, "test").await.unwrap_err();
    assert_eq!(err.name(), "DigestMismatch");
}
