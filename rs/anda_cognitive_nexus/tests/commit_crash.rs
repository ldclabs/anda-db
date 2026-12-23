//! A commit is stored in several writes, and none of them is followed by a
//! flush. These tests cut the power before each of those writes in turn: the
//! next open must show the whole transaction or none of it, and never lose one
//! the caller was told had committed.

use anda_cognitive_nexus::{
    CognitiveNexus,
    nexus::DEFAULT_SPACE,
    profiles::COGNITIVE_MEMORY,
    schema::{PackageState, SchemaLock, SchemaPackage},
};
use anda_db::database::{AndaDB, DBConfig};
use anda_kip::{Executor, Json, Request, TopLevelStatus};
use anda_object_store::fault::{FaultHandle, FaultStore};
use object_store::memory::InMemory;
use std::sync::Arc;

async fn open(image: InMemory) -> (CognitiveNexus, Arc<FaultStore<InMemory>>, FaultHandle) {
    let (store, faults) = FaultStore::wrap(image);
    let store = Arc::new(store);
    let db = AndaDB::connect(
        store.clone(),
        DBConfig {
            name: "commit_crash".into(),
            description: "commit crash tests".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let nexus = CognitiveNexus::connect(Arc::new(db)).await.unwrap();
    (nexus, store, faults)
}

async fn run(nexus: &CognitiveNexus, command: &str) -> anda_kip::Response {
    let request = Request::single(command);
    let parsed = anda_kip::parse_kip(command).unwrap();
    nexus
        .execute(parsed, &request, &request.operations[0])
        .await
}

async fn ok(nexus: &CognitiveNexus, command: &str) -> Json {
    let response = run(nexus, command).await;
    assert_eq!(
        response.status,
        TopLevelStatus::Succeeded,
        "{command}\n{response:#?}"
    );
    response.first_result().cloned().unwrap()
}

/// What a reader can see, and what the store keeps beside it.
async fn state(nexus: &CognitiveNexus) -> Vec<u64> {
    let mut state = Vec::new();
    for query in [
        r#"FIND(COUNT(?c)) WHERE { ?c CONCEPT {name: "Zed"} }"#,
        r#"FIND(COUNT(?c)) WHERE { ?c CONCEPT {name: "Zoo"} }"#,
        r#"FIND(COUNT(?p)) WHERE { ?p (?a, "prefers", ?b) }"#,
        r#"FIND(COUNT(?a)) WHERE { ?a ASSERTION {} }"#,
        r#"FIND(COUNT(?c)) WHERE { ?c CONCEPT {name: "Ada", description: "changed"} }"#,
        r#"FIND(COUNT(?e)) WHERE { ?e EVIDENCE {state: "purged"} }"#,
    ] {
        state.push(ok(nexus, query).await[0].as_u64().unwrap());
    }
    let store = &nexus.store;
    state.push(store.get_space(DEFAULT_SPACE).await.unwrap().seq);
    state.push(store.transactions().len() as u64);
    state.push(store.element_versions().len() as u64);
    state.push(store.commit_log().len() as u64);
    // The commit's own audit entries; the decision to let a purge run is
    // logged before the transaction, whatever becomes of it.
    let audit = store
        .governance
        .read_audit(DEFAULT_SPACE, usize::MAX)
        .await
        .unwrap();
    state.push(
        audit
            .iter()
            .filter(|entry| entry.entry_class == "mutation")
            .count() as u64,
    );
    state
}

#[tokio::test]
async fn a_commit_interrupted_before_any_write_lands_whole_or_not_at_all() {
    let (nexus, seed, _) = open(InMemory::new()).await;
    let mut lock = SchemaLock::default();
    for (source, id, version) in [
        (COGNITIVE_MEMORY, "kip://profiles/cognitive-memory", "2.0.0"),
        (
            include_str!("support/options.json"),
            "kip://test/options",
            "1.0.0",
        ),
    ] {
        nexus
            .install_package(&SchemaPackage::parse(source).unwrap(), "test")
            .await
            .unwrap();
        lock.packages.insert(id.into(), version.into());
        lock.states.insert(id.into(), PackageState::Active);
    }
    nexus.activate_schema(DEFAULT_SPACE, lock).await.unwrap();
    let seeded = ok(
        &nexus,
        r#"MUTATE {
            CREATE CONCEPT ?ada { TYPE "Person" NAME "Ada" SET ATTRIBUTES {description: "old"} }
            CREATE EVIDENCE ?old { SET FIELDS {evidence_class: "observation", payload: "secret"} }
        }"#,
    )
    .await;
    // Neither flushed nor closed: the image is itself what a crash leaves.
    let image = seed.inner().fork();
    drop(nexus);

    let command = format!(
        r#"MUTATE {{
            CREATE CONCEPT ?zed {{ TYPE "Person" NAME "Zed" }}
            CREATE CONCEPT ?zoo {{ TYPE "Option" NAME "Zoo" }}
            ENSURE PROPOSITION ?likes (?zed, "prefers", ?zoo)
            CREATE ASSERTION ?claim {{
                SET FIELDS {{proposition: ?likes, asserted_by: ?zed, mode: "stated", stance: "support"}}
            }}
            UPDATE {ada} SET ATTRIBUTES {{description: "changed"}}
            PURGE {old} CONFIRM "PURGE"
        }}"#,
        ada = seeded["handles"]["ada"],
        old = seeded["handles"]["old"],
    );
    let before = state(&open(image.fork()).await.0).await;
    let (uncut, _, faults) = open(image.fork()).await;
    faults.reset();
    ok(&uncut, &command).await;
    let writes = faults.mutation_count();
    let after = state(&uncut).await;
    assert_ne!(before, after);
    assert!(
        writes > 10,
        "the command must take several writes: {writes}"
    );

    let (mut rolled_back, mut landed) = (0, 0);
    for cut in 0..=writes {
        let (nexus, store, faults) = open(image.fork()).await;
        faults.reset();
        faults.crash_after_mutations(cut);
        let committed = run(&nexus, &command).await.status == TopLevelStatus::Succeeded;
        drop(nexus);

        let (reopened, ..) = open(store.inner().fork()).await;
        let found = state(&reopened).await;
        if found == after {
            landed += 1;
        } else {
            assert_eq!(found, before, "half a transaction after {cut} writes");
            assert!(
                !committed,
                "an acknowledged commit was lost after {cut} writes"
            );
            // And nothing left behind stands in the way of trying again.
            ok(&reopened, &command).await;
            let retried = state(&reopened).await;
            assert_eq!(retried[..6], after[..6], "retry after {cut} writes");
            rolled_back += 1;
        }
    }
    assert!(rolled_back > 0 && landed > 0, "{rolled_back} / {landed}");
}

#[tokio::test]
async fn a_statement_that_does_not_commit_writes_nothing() {
    let (nexus, store, faults) = open(InMemory::new()).await;
    let person = SchemaPackage::parse(COGNITIVE_MEMORY).unwrap();
    nexus.install_package(&person, "test").await.unwrap();
    let mut lock = SchemaLock::default();
    lock.packages
        .insert("kip://profiles/cognitive-memory".into(), "2.0.0".into());
    lock.states.insert(
        "kip://profiles/cognitive-memory".into(),
        PackageState::Active,
    );
    nexus.activate_schema(DEFAULT_SPACE, lock).await.unwrap();

    faults.reset();
    let preview = r#"PREVIEW KML "CREATE CONCEPT ?c { TYPE \"Person\" NAME \"Ada\" }""#;
    ok(&nexus, preview).await;
    let refused = run(
        &nexus,
        r#"MUTATE {
            CREATE CONCEPT ?c { TYPE "Person" NAME "Ada" }
            CREATE CONCEPT ?d { TYPE "Nothing" NAME "Bob" }
        }"#,
    )
    .await;
    assert_eq!(refused.status, TopLevelStatus::Failed);
    assert_eq!(faults.mutation_count(), 0, "{:?}", faults.mutation_log());
    assert!(nexus.store.concepts().is_empty());

    // An earlier engine kept a placeholder row instead, which a crash left.
    let space = nexus.store.get_space(DEFAULT_SPACE).await.unwrap();
    let cx = anda_cognitive_nexus::store::write::WriteContext::tentative(&space, Json::Null);
    let mut left_over = anda_cognitive_nexus::store::rows::ConceptRow {
        state: "pending".into(),
        ..Default::default()
    };
    nexus
        .store
        .insert(&cx.unwrap(), &mut left_over)
        .await
        .unwrap();
    assert_eq!(nexus.store.concepts().len(), 1);
    drop(nexus);
    let (nexus, ..) = open(store.inner().fork()).await;
    assert!(nexus.store.concepts().is_empty());
}
