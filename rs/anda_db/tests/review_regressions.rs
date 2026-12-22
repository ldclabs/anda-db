//! Regression coverage for the 2026-09-06, 2026-09-24 and 2026-12-22 core reviews.
use anda_db::{
    collection::{Collection, CollectionConfig},
    database::{AndaDB, DBConfig},
    error::{CollectionState, DBError},
    index::{HnswConfig, jieba_tokenizer, virtual_searchable_text},
    query::{Filter, Query, RangeQuery, Search},
    schema::{AndaDBSchema, Document, Fv, Vector, vector_from_f32},
    storage::{Storage, StorageConfig},
    unix_ms,
};
use anda_object_store::{FaultGate, FaultHandle, FaultKind, FaultOp, FaultRule, FaultStore};
use futures::TryStreamExt;
use object_store::{ObjectStore, ObjectStoreExt, memory::InMemory, path::Path};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc, time::Duration};

#[derive(Debug, Clone, Serialize, Deserialize, AndaDBSchema)]
struct Doc {
    _id: u64,
    #[unique]
    key: String,
    body: String,
    embedding: Vector,
}
fn doc(key: &str, body: &str) -> Doc {
    Doc {
        _id: 0,
        key: key.into(),
        body: body.into(),
        embedding: vector_from_f32(vec![1., 2.]),
    }
}
fn cfg() -> DBConfig {
    DBConfig {
        name: "reviewdb".into(),
        storage: StorageConfig {
            compress_level: 0,
            ..Default::default()
        },
        ..Default::default()
    }
}
fn cc() -> CollectionConfig {
    CollectionConfig {
        name: "docs".into(),
        ..Default::default()
    }
}
fn eq(key: &str) -> Filter {
    Filter::Field(("key".into(), RangeQuery::Eq(Fv::Text(key.into()))))
}
fn fail_callback() -> DBError {
    DBError::Generic {
        name: "review".into(),
        source: "callback failed after initialization".into(),
    }
}
async fn plain(db: &AndaDB) -> Arc<Collection> {
    db.open_or_create_collection(Doc::schema().unwrap(), cc(), async |_| Ok(()))
        .await
        .unwrap()
}

#[tokio::test]
async fn unique_key_is_reserved_until_document_commit() {
    let (store, faults) = FaultStore::wrap(InMemory::new());
    let db = AndaDB::connect(Arc::new(store), cfg()).await.unwrap();
    let c = db
        .open_or_create_collection(Doc::schema().unwrap(), cc(), async |c| {
            c.create_btree_index(&["key"]).await
        })
        .await
        .unwrap();
    let a = c.add_from(&doc("x", "first")).await.unwrap();
    c.flush(unix_ms()).await.unwrap();
    let gate = FaultGate::new();
    faults.push_rule(FaultRule {
        op: FaultOp::Put,
        path_contains: Some("data/1.cbor".into()),
        skip: 0,
        times: 1,
        kind: FaultKind::PauseBefore(gate.clone()),
    });
    let writer = c.clone();
    let updating = tokio::spawn(async move {
        writer
            .update(a, BTreeMap::from([("key".into(), Fv::Text("y".into()))]))
            .await
    });
    gate.wait_entered().await;
    let writer = c.clone();
    let mut adding = tokio::spawn(async move { writer.add_from(&doc("x", "second")).await });
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(30), &mut adding)
            .await
            .is_err(),
        "the old key must stay reserved while its document PUT is pending"
    );
    updating.abort();
    assert!(updating.await.unwrap_err().is_cancelled());
    assert!(adding.await.unwrap().unwrap_err().is_poisoned());
    let fresh = db
        .open_collection("docs".into(), async |_| Ok(()))
        .await
        .unwrap();
    assert_eq!(fresh.ids(), vec![a]);
    assert_eq!(fresh.query_all_ids(eq("x")).await.unwrap(), vec![a]);
    fresh
        .update(a, BTreeMap::from([("key".into(), Fv::Text("y".into()))]))
        .await
        .unwrap();
    assert!(fresh.add_from(&doc("x", "second")).await.is_ok());
}

#[tokio::test]
async fn regression_extension_publishes_unflushed_new_index() {
    let db = AndaDB::connect(Arc::new(InMemory::new()), cfg())
        .await
        .unwrap();
    let c = plain(&db).await;
    let id = c.add_from(&doc("x", "text")).await.unwrap();
    db.close_collection("docs").await.unwrap();
    let result = db
        .open_collection("docs".into(), async |c| {
            c.create_btree_index(&["key"]).await?;
            c.save_extension("initialized".into(), Fv::Bool(true))
                .await?;
            Err(fail_callback())
        })
        .await;
    assert!(result.is_err());
    let c = db
        .open_collection("docs".into(), async |c| {
            c.create_btree_index_nx(&["key"]).await
        })
        .await
        .unwrap();
    assert!(c.contains(id));
    assert_eq!(c.query_all_ids(eq("x")).await.unwrap(), vec![id]);
}

#[tokio::test]
async fn btree_nx_propagates_backfill_conflicts() {
    let db = AndaDB::connect(Arc::new(InMemory::new()), cfg())
        .await
        .unwrap();
    let c = plain(&db).await;
    c.add_from(&doc("same", "one")).await.unwrap();
    c.add_from(&doc("same", "two")).await.unwrap();
    db.close_collection("docs").await.unwrap();
    let result = db
        .open_collection("docs".into(), async |c| {
            c.create_btree_index_nx(&["key"]).await
        })
        .await;
    assert!(matches!(result, Err(DBError::AlreadyExists { .. })));
}

#[tokio::test]
async fn recovery_read_failure_does_not_advance_checkpoint() {
    let (store, faults) = FaultStore::wrap(InMemory::new());
    let store = Arc::new(store);
    {
        let db = AndaDB::connect(store.clone(), cfg()).await.unwrap();
        let c = plain(&db).await;
        c.add_from(&doc("a", "one")).await.unwrap();
        c.add_from(&doc("b", "two")).await.unwrap();
    }
    faults.push_rule(FaultRule::fail_once(FaultOp::Get, "data/1.cbor"));
    let db = AndaDB::connect(store, cfg()).await.unwrap();
    assert!(
        db.open_collection("docs".into(), async |_| Ok(()))
            .await
            .is_err()
    );
    let c = plain(&db).await;
    assert_eq!(c.ids(), vec![1, 2]);
    assert_eq!(c.reconcile_storage().await.unwrap(), (0, 0));
}

#[tokio::test]
async fn corrupt_zstd_document_is_quarantined_during_recovery() {
    let store = Arc::new(InMemory::new());
    {
        let db = AndaDB::connect(store.clone(), cfg()).await.unwrap();
        let c = plain(&db).await;
        c.add_from(&doc("corrupt", "frame")).await.unwrap();
        // Leave the add above the durable checkpoint, then replace only its
        // object bytes with a deterministic malformed zstd frame.
        store
            .put(
                &Path::from("reviewdb/docs/data/1.cbor"),
                b"\x28\xb5\x2f\xfdinvalid".to_vec().into(),
            )
            .await
            .unwrap();
    }

    let db = AndaDB::connect(store, cfg()).await.unwrap();
    let c = db
        .open_collection("docs".into(), async |_| Ok(()))
        .await
        .expect("deterministically corrupt documents must not brick collection open");
    assert!(c.is_empty());
    let issues = c.recovery_issues();
    assert!(
        issues
            .get(&1)
            .is_some_and(|issue| issue.contains("Serialization error")),
        "the corrupt object must remain visible through recovery diagnostics"
    );
}

#[tokio::test]
async fn accepted_large_document_can_be_updated_and_recovered() {
    let store = Arc::new(InMemory::new());
    {
        let db = AndaDB::connect(store.clone(), cfg()).await.unwrap();
        let c = plain(&db).await;
        let id = c.add_from(&doc("a", &"z".repeat(1_100_000))).await.unwrap();
        c.flush(unix_ms()).await.unwrap();
        c.update(id, BTreeMap::from([("key".into(), Fv::Text("b".into()))]))
            .await
            .unwrap();
    }
    let db = AndaDB::connect(store, cfg()).await.unwrap();
    let c = plain(&db).await;
    assert_eq!(c.get_as::<Doc>(1).await.unwrap().key, "b");
    assert!(c.remove(1).await.unwrap().is_some());
}

#[tokio::test]
async fn regression_custom_tokenizer_not_restored_to_loaded_bm25() {
    let db = AndaDB::connect(Arc::new(InMemory::new()), cfg())
        .await
        .unwrap();
    let c = db
        .open_or_create_collection(Doc::schema().unwrap(), cc(), async |c| {
            c.set_tokenizer(jieba_tokenizer());
            c.create_bm25_index_nx(&["body"]).await
        })
        .await
        .unwrap();
    c.add_from(&doc("a", "南京市长江大桥")).await.unwrap();
    let q = Query {
        search: Some(Search {
            text: Some("南京市长江大桥".into()),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert_eq!(c.search_ids(q.clone()).await.unwrap().len(), 1);
    db.close_collection("docs").await.unwrap();
    let c = db
        .open_collection("docs".into(), async |c| {
            c.set_tokenizer(jieba_tokenizer());
            c.create_bm25_index_nx(&["body"]).await
        })
        .await
        .unwrap();
    assert!(c.tokenize("南京市长江大桥").len() > 1);
    assert_eq!(c.search_ids(q).await.unwrap(), vec![1]);
    c.update(
        1,
        BTreeMap::from([("body".into(), Fv::Text("上海交通大学".into()))]),
    )
    .await
    .unwrap();
    assert_eq!(
        c.search_ids(Query {
            search: Some(Search {
                text: Some("上海交通大学".into()),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap(),
        vec![1]
    );
    c.remove(1).await.unwrap();
    assert!(
        c.get_bm25_index(&["body"])
            .unwrap()
            .search("上海交通大学", 10, None)
            .is_empty()
    );
}

#[tokio::test]
async fn regression_open_callback_add_runs_before_allocator_recovery() {
    let store = Arc::new(InMemory::new());
    {
        let db = AndaDB::connect(store.clone(), cfg()).await.unwrap();
        plain(&db).await.add_from(&doc("a", "one")).await.unwrap();
    }
    let db = AndaDB::connect(store, cfg()).await.unwrap();
    let result = db
        .open_collection("docs".into(), async |c| {
            c.add_from(&doc("b", "two")).await?;
            Ok(())
        })
        .await;
    let c = result.unwrap();
    assert_eq!(c.ids(), vec![1, 2]);
    assert_eq!(c.get_as::<Doc>(1).await.unwrap().key, "a");
    assert_eq!(c.get_as::<Doc>(2).await.unwrap().key, "b");
}

#[tokio::test]
async fn regression_dead_id_removal_has_no_replay_record() {
    let store = Arc::new(InMemory::new());
    // Without a cache the handle has to notice that the object is gone.
    let mut uncached = cfg();
    uncached.storage.cache_max_capacity = 0;
    {
        let db = AndaDB::connect(store.clone(), uncached).await.unwrap();
        let c = db
            .open_or_create_collection(Doc::schema().unwrap(), cc(), async |c| {
                c.create_btree_index(&["key"]).await
            })
            .await
            .unwrap();
        c.add_from(&doc("a", "one")).await.unwrap();
        c.flush(unix_ms()).await.unwrap();
        store
            .delete(&Path::from("reviewdb/docs/data/1.cbor"))
            .await
            .unwrap();
        assert!(c.remove(1).await.unwrap().is_none());
        assert!(!c.contains(1));
        // No flush: the successful maintenance removal needs crash recovery.
    }
    let db = AndaDB::connect(store, cfg()).await.unwrap();
    let c = db
        .open_collection("docs".into(), async |_| Ok(()))
        .await
        .unwrap();
    assert!(c.query_all_ids(eq("a")).await.unwrap().is_empty());
    assert!(c.add_from(&doc("a", "replacement")).await.is_ok());
}

#[tokio::test]
async fn regression_unknown_extension_commit_does_not_poison() {
    let (store, faults) = FaultStore::wrap(InMemory::new());
    let db = AndaDB::connect(Arc::new(store), cfg()).await.unwrap();
    let c = plain(&db).await;
    faults.push_rule(FaultRule {
        op: FaultOp::Put,
        path_contains: Some("docs/meta.cbor".into()),
        skip: 0,
        times: 1,
        kind: FaultKind::ErrorAfter,
    });
    assert!(c.save_extension("x".into(), Fv::Bool(true)).await.is_err());
    assert_eq!(c.state(), CollectionState::Poisoned);
    let same = db
        .open_collection("docs".into(), async |_| Ok(()))
        .await
        .unwrap();
    assert!(
        !Arc::ptr_eq(&c, &same),
        "reopen must replace the poisoned generation"
    );
    same.save_extension("y".into(), Fv::Bool(true))
        .await
        .unwrap();
}

#[tokio::test]
async fn regression_relocated_database_uses_original_collection_prefix() {
    use futures::TryStreamExt;
    let store = Arc::new(InMemory::new());
    {
        let db = AndaDB::connect(store.clone(), cfg()).await.unwrap();
        plain(&db)
            .await
            .add_from(&doc("old", "original"))
            .await
            .unwrap();
        db.close().await.unwrap();
    }
    let objects: Vec<_> = store
        .list(Some(&Path::from("reviewdb")))
        .try_collect()
        .await
        .unwrap();
    for object in objects {
        let target = Path::from(
            object
                .location
                .as_ref()
                .replacen("reviewdb/", "restored/", 1),
        );
        store.copy(&object.location, &target).await.unwrap();
    }
    let mut relocated_cfg = cfg();
    relocated_cfg.name = "restored".into();
    let db = AndaDB::connect(store.clone(), relocated_cfg).await.unwrap();
    assert_eq!(
        db.name(),
        "restored",
        "the opened prefix must be authoritative"
    );
    let c = db
        .open_collection("docs".into(), async |_| Ok(()))
        .await
        .unwrap();
    c.add_from(&doc("new", "should target restored copy"))
        .await
        .unwrap();
    assert!(
        store
            .head(&Path::from("reviewdb/docs/data/2.cbor"))
            .await
            .is_err()
    );
    assert!(
        store
            .head(&Path::from("restored/docs/data/2.cbor"))
            .await
            .is_ok()
    );
}

#[test]
fn regression_json_text_extraction_depends_on_first_array_element() {
    let value = Fv::Json(serde_json::json!([0, "searchable", ["nested"]]));
    assert_eq!(
        virtual_searchable_text(&[Some(&value)]).as_deref(),
        Some("searchable\nnested")
    );
}

#[tokio::test]
async fn regression_foreign_document_schema_yields_wrong_index_values() {
    use anda_db::schema::{Fe, Ft, Schema};
    fn schema(reverse: bool) -> Schema {
        let mut s = Schema::builder();
        let names = if reverse { ["b", "a"] } else { ["a", "b"] };
        for name in names {
            s.add_field(Fe::new(name.into(), Ft::Text).unwrap())
                .unwrap();
        }
        s.build().unwrap()
    }
    let db = AndaDB::connect(Arc::new(InMemory::new()), cfg())
        .await
        .unwrap();
    let c = db
        .create_collection(schema(false), cc(), async |c| {
            c.create_btree_index(&["a"]).await
        })
        .await
        .unwrap();
    let mut foreign = Document::new(Arc::new(schema(true)));
    foreign.set_id(0);
    foreign.set_field("a", Fv::Text("A".into())).unwrap();
    foreign.set_field("b", Fv::Text("B".into())).unwrap();
    assert!(matches!(c.add(foreign).await, Err(DBError::Schema { .. })));
    assert!(c.is_empty());
    let mut equivalent = Document::new(Arc::new(schema(false)));
    equivalent.set_id(0);
    equivalent.set_field("a", Fv::Text("A".into())).unwrap();
    equivalent.set_field("b", Fv::Text("B".into())).unwrap();
    let id = c.add(equivalent).await.unwrap();
    assert_eq!(
        c.get(id).await.unwrap().get_field("a"),
        Some(&Fv::Text("A".into()))
    );
}

#[tokio::test]
async fn add_accepts_documents_from_a_compatible_older_schema() {
    use anda_db::schema::{Fe, Ft, Schema};

    let mut old = Schema::builder();
    old.add_field(Fe::new("title".into(), Ft::Text).unwrap())
        .unwrap();
    old.add_field(Fe::new("retired".into(), Ft::Text).unwrap())
        .unwrap();
    let old = old.build().unwrap();

    let mut current = Schema::builder();
    current
        .add_field(Fe::new("title".into(), Ft::Option(Box::new(Ft::Text))).unwrap())
        .unwrap();
    current
        .add_field(Fe::new("added".into(), Ft::Option(Box::new(Ft::Text))).unwrap())
        .unwrap();
    current.with_version(old.version() + 1);
    let mut current = current.build().unwrap();
    current.upgrade_with(&old).unwrap();

    let db = AndaDB::connect(Arc::new(InMemory::new()), cfg())
        .await
        .unwrap();
    let c = db
        .create_collection(current, cc(), async |_| Ok(()))
        .await
        .unwrap();
    let mut older_doc = Document::new(Arc::new(old));
    older_doc.set_id(0);
    older_doc
        .set_field("title", Fv::Text("compatible".into()))
        .unwrap();
    older_doc
        .set_field("retired", Fv::Text("drop me".into()))
        .unwrap();

    let id = c.add(older_doc).await.unwrap();
    let stored = c.get(id).await.unwrap();
    assert_eq!(
        stored.get_field("title"),
        Some(&Fv::Text("compatible".into()))
    );
    assert_eq!(stored.get_field("added"), None);
    assert_eq!(stored.get_field("retired"), None);
}

#[tokio::test]
async fn bounded_boolean_pages_match_a_reference_set() {
    let db = AndaDB::connect(Arc::new(InMemory::new()), cfg())
        .await
        .unwrap();
    let c = db
        .create_collection(Doc::schema().unwrap(), cc(), async |c| {
            c.create_btree_index(&["body"]).await
        })
        .await
        .unwrap();
    for i in 0..150 {
        c.add_from(&doc(&format!("key{i}"), &format!("group{}", i % 7)))
            .await
            .unwrap();
    }
    fn id_range(q: RangeQuery<Fv>) -> Filter {
        Filter::Field(("_id".into(), q))
    }
    for seed in 0..30u64 {
        let a = id_range(RangeQuery::Between(Fv::U64(seed + 1), Fv::U64(seed + 100)));
        let b = Filter::Field((
            "body".into(),
            RangeQuery::Eq(Fv::Text(format!("group{}", seed % 7))),
        ));
        let forms = [
            Filter::Or(vec![Box::new(a.clone()), Box::new(b.clone())]),
            Filter::Or(vec![Box::new(b.clone()), Box::new(a.clone())]),
            Filter::And(vec![Box::new(a.clone()), Box::new(b.clone())]),
            Filter::And(vec![Box::new(b.clone()), Box::new(a.clone())]),
            Filter::And(vec![
                Box::new(a.clone()),
                Box::new(Filter::Not(Box::new(b.clone()))),
            ]),
        ];
        for (which, filter) in forms.into_iter().enumerate() {
            let expected: Vec<_> = (1..=150u64)
                .filter(|id| {
                    let inside = (seed + 1..=seed + 100).contains(id);
                    let group = (id - 1) % 7 == seed % 7;
                    match which {
                        0 | 1 => inside || group,
                        2 | 3 => inside && group,
                        _ => inside && !group,
                    }
                })
                .collect();
            assert_eq!(c.query_all_ids(filter.clone()).await.unwrap(), expected);
            for limit in [0, 1, 7, 20, 1000] {
                assert_eq!(
                    c.query_ids(filter.clone(), Some(limit)).await.unwrap(),
                    expected.iter().take(limit).copied().collect::<Vec<_>>()
                );
                assert_eq!(
                    c.query_last_ids(filter.clone(), Some(limit)).await.unwrap(),
                    expected[expected.len().saturating_sub(limit)..].to_vec()
                );
            }
        }
    }
}

#[tokio::test]
async fn selective_search_finds_matches_beyond_the_global_candidate_window() {
    use anda_db::query::SearchOptions;
    let db = AndaDB::connect(Arc::new(InMemory::new()), cfg())
        .await
        .unwrap();
    let c = db
        .create_collection(Doc::schema().unwrap(), cc(), async |c| {
            c.create_btree_index(&["key"]).await?;
            c.create_bm25_index(&["body"]).await?;
            c.create_hnsw_index(
                "embedding",
                HnswConfig {
                    dimension: 2,
                    ..Default::default()
                },
            )
            .await
        })
        .await
        .unwrap();
    for i in 0..120 {
        c.add_from(&doc(&format!("key{i}"), "memory"))
            .await
            .unwrap();
    }
    for search in [
        Search {
            text: Some("memory".into()),
            ..Default::default()
        },
        Search {
            vector: Some(vec![1., 2.]),
            ..Default::default()
        },
        Search {
            text: Some("memory".into()),
            vector: Some(vec![1., 2.]),
            ..Default::default()
        },
    ] {
        let query = Query {
            search: Some(search),
            filter: Some(eq("key119")),
            limit: Some(1),
        };
        assert_eq!(c.search_ids(query).await.unwrap(), vec![120]);
    }
    let query = Query {
        search: Some(Search {
            text: Some("memory".into()),
            ..Default::default()
        }),
        filter: Some(eq("key119")),
        limit: Some(1),
    };
    assert!(
        c.search_ids_with_options(
            query.clone(),
            SearchOptions {
                prefilter_limit: 0,
                adaptive: false,
                ..Default::default()
            }
        )
        .await
        .unwrap()
        .is_empty()
    );
    assert_eq!(
        c.search_ids_with_options(
            query,
            SearchOptions {
                prefilter_limit: 0,
                adaptive: true,
                ..Default::default()
            }
        )
        .await
        .unwrap(),
        vec![120]
    );
}

#[tokio::test]
async fn deleting_another_index_does_not_publish_a_staged_index() {
    let db = AndaDB::connect(Arc::new(InMemory::new()), cfg())
        .await
        .unwrap();
    let c = db
        .create_collection(Doc::schema().unwrap(), cc(), async |c| {
            c.create_bm25_index(&["body"]).await
        })
        .await
        .unwrap();
    c.add_from(&doc("key", "memory")).await.unwrap();
    db.close_collection("docs").await.unwrap();
    assert!(
        db.open_collection("docs".into(), async |c| {
            c.create_hnsw_index(
                "embedding",
                HnswConfig {
                    dimension: 2,
                    ..Default::default()
                },
            )
            .await?;
            c.remove_bm25_index(&["body"]).await?;
            Err(fail_callback())
        })
        .await
        .is_err()
    );
    let c = db
        .open_collection("docs".into(), async |c| {
            c.create_hnsw_index_nx(
                "embedding",
                HnswConfig {
                    dimension: 2,
                    ..Default::default()
                },
            )
            .await
        })
        .await
        .unwrap();
    assert_eq!(
        c.search_ids(Query {
            search: Some(Search {
                vector: Some(vec![1., 2.]),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap(),
        vec![1]
    );
}

#[tokio::test]
async fn unique_key_recovery_covers_update_and_delete_before_and_after_commit() {
    for deleting in [false, true] {
        for after in [false, true] {
            let (store, faults) = FaultStore::wrap(InMemory::new());
            let db = AndaDB::connect(Arc::new(store), cfg()).await.unwrap();
            let c = db
                .create_collection(Doc::schema().unwrap(), cc(), async |c| {
                    c.create_btree_index(&["key"]).await
                })
                .await
                .unwrap();
            c.add_from(&doc("x", "first")).await.unwrap();
            c.flush(unix_ms()).await.unwrap();
            let gate = FaultGate::new();
            faults.push_rule(FaultRule {
                op: if deleting {
                    FaultOp::Delete
                } else {
                    FaultOp::Put
                },
                path_contains: Some("data/1.cbor".into()),
                skip: 0,
                times: 1,
                kind: if after {
                    FaultKind::PauseAfter(gate.clone())
                } else {
                    FaultKind::PauseBefore(gate.clone())
                },
            });
            let owner = c.clone();
            let mutation = tokio::spawn(async move {
                if deleting {
                    owner.remove(1).await.map(|_| ())
                } else {
                    owner
                        .update(1, BTreeMap::from([("key".into(), Fv::Text("y".into()))]))
                        .await
                        .map(|_| ())
                }
            });
            gate.wait_entered().await;
            let waiter = c.clone();
            let mut waiter =
                tokio::spawn(async move { waiter.add_from(&doc("x", "second")).await });
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(20), &mut waiter)
                    .await
                    .is_err()
            );
            mutation.abort();
            assert!(mutation.await.unwrap_err().is_cancelled());
            assert!(waiter.await.unwrap().unwrap_err().is_poisoned());
            let fresh = db
                .open_collection("docs".into(), async |_| Ok(()))
                .await
                .unwrap();
            let added = fresh.add_from(&doc("x", "second")).await;
            assert_eq!(added.is_ok(), after);
            if !after {
                assert_eq!(fresh.query_all_ids(eq("x")).await.unwrap(), vec![1]);
            } else {
                assert_eq!(
                    fresh.query_all_ids(eq("x")).await.unwrap(),
                    vec![added.unwrap()]
                );
            }
        }
    }
}

#[tokio::test]
async fn unrelated_unique_keys_can_commit_concurrently() {
    use std::hash::{Hash, Hasher};
    fn stripe(value: &str) -> u64 {
        let mut h = std::collections::hash_map::DefaultHasher::new();
        "key".hash(&mut h);
        value.hash(&mut h);
        h.finish() % 256
    }
    let other = (0..1000)
        .map(|i| format!("independent{i}"))
        .find(|key| stripe(key) != stripe("x") && stripe(key) != stripe("y"))
        .unwrap();
    let (store, faults) = FaultStore::wrap(InMemory::new());
    let db = AndaDB::connect(Arc::new(store), cfg()).await.unwrap();
    let c = db
        .create_collection(Doc::schema().unwrap(), cc(), async |c| {
            c.create_btree_index(&["key"]).await
        })
        .await
        .unwrap();
    c.add_from(&doc("x", "first")).await.unwrap();
    let gate = FaultGate::new();
    faults.push_rule(FaultRule {
        op: FaultOp::Put,
        path_contains: Some("data/1.cbor".into()),
        skip: 0,
        times: 1,
        kind: FaultKind::PauseBefore(gate.clone()),
    });
    let owner = c.clone();
    let updating = tokio::spawn(async move {
        owner
            .update(1, BTreeMap::from([("key".into(), Fv::Text("y".into()))]))
            .await
    });
    gate.wait_entered().await;
    let owner = c.clone();
    let mut independent =
        tokio::spawn(async move { owner.add_from(&doc(&other, "independent")).await });
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(2), &mut independent)
            .await
            .unwrap()
            .unwrap()
            .is_ok()
    );
    gate.release();
    updating.await.unwrap().unwrap();
    assert!(c.add_from(&doc("x", "replacement")).await.is_ok());
}

#[tokio::test]
async fn document_mapping_ignores_non_encoding_schema_metadata() {
    use anda_db::schema::{Fe, Ft, Schema};
    let mut original = Schema::builder();
    original
        .add_field(Fe::new("value".into(), Ft::Text).unwrap())
        .unwrap();
    let db = AndaDB::connect(Arc::new(InMemory::new()), cfg())
        .await
        .unwrap();
    let c = db
        .create_collection(original.build().unwrap(), cc(), async |_| Ok(()))
        .await
        .unwrap();
    let mut described = Schema::builder();
    described.with_version(2);
    described
        .add_field(
            Fe::new("value".into(), Ft::Text)
                .unwrap()
                .with_description("updated documentation".into()),
        )
        .unwrap();
    let mut document = Document::new(Arc::new(described.build().unwrap()));
    document.set_id(0);
    document
        .set_field("value", Fv::Text("same bytes".into()))
        .unwrap();
    let id = c.add(document).await.unwrap();
    assert_eq!(
        c.get(id).await.unwrap().get_field("value"),
        Some(&Fv::Text("same bytes".into()))
    );
}

// 2026-09-24 review.

fn small_object_cfg(name: &str) -> DBConfig {
    DBConfig {
        name: name.into(),
        storage: StorageConfig {
            compress_level: 0,
            max_small_object_size: 64 * 1024,
            ..Default::default()
        },
        ..Default::default()
    }
}

fn oversized_value() -> Fv {
    Fv::Bytes(vec![7; 128 * 1024])
}

/// An extension that cannot fit the metadata object used to stay in memory,
/// failing every later `flush`/`close` of the whole database.
#[tokio::test]
async fn oversized_database_extension_is_rejected_without_blocking_flush() {
    let db = AndaDB::connect(Arc::new(InMemory::new()), small_object_cfg("extdb"))
        .await
        .unwrap();
    let err = db
        .save_extension("big".into(), oversized_value())
        .await
        .unwrap_err();
    assert!(matches!(err, DBError::PayloadTooLarge { .. }), "{err:?}");
    db.set_extension("big".into(), oversized_value());
    assert!(
        db.set_extension_with("big".into(), |_| Some(oversized_value()))
            .is_none()
    );
    assert!(db.get_extension("big").is_none());

    db.save_extension("small".into(), Fv::U64(1)).await.unwrap();
    db.flush().await.unwrap();
    db.close().await.unwrap();
}

/// The collection-level variant poisoned the handle on its next flush.
#[tokio::test]
async fn oversized_collection_extension_is_rejected_without_poisoning() {
    let db = AndaDB::connect(Arc::new(InMemory::new()), small_object_cfg("extcol"))
        .await
        .unwrap();
    let c = plain(&db).await;
    let err = c
        .save_extension("big".into(), oversized_value())
        .await
        .unwrap_err();
    assert!(matches!(err, DBError::PayloadTooLarge { .. }), "{err:?}");
    c.set_extension("big".into(), oversized_value());
    assert!(c.get_extension("big").is_none());

    c.add_from(&doc("k", "body")).await.unwrap();
    c.flush(unix_ms()).await.unwrap();
    assert!(!c.is_poisoned());
    db.close().await.unwrap();
}

/// Every database flush used to rewrite `storage_meta.cbor`, even with
/// nothing changed and even while the database was read-only. Changed
/// database metadata is still persisted by a read-only flush.
#[tokio::test]
async fn idle_database_flushes_write_nothing() {
    let db = AndaDB::connect(Arc::new(InMemory::new()), cfg())
        .await
        .unwrap();
    let c = plain(&db).await;
    c.add_from(&doc("k", "body")).await.unwrap();
    db.flush().await.unwrap();

    let puts = db.stats().total_put_count;
    for _ in 0..3 {
        tokio::time::sleep(Duration::from_millis(2)).await;
        db.flush().await.unwrap();
    }
    assert_eq!(db.stats().total_put_count, puts);

    db.set_read_only(true);
    tokio::time::sleep(Duration::from_millis(2)).await;
    db.flush().await.unwrap();
    assert_eq!(db.stats().total_put_count, puts);

    db.set_extension("pending".into(), Fv::U64(1));
    db.flush().await.unwrap();
    assert!(db.stats().total_put_count > puts);
    db.close().await.unwrap();
}

/// A second remove of the same id that waited on the document lock used to
/// read the deleted object as a dead id: one more intent and a purge sweep.
#[tokio::test]
async fn concurrent_duplicate_remove_skips_the_dead_id_path() {
    let (store, faults) = FaultStore::wrap(InMemory::new());
    let db = AndaDB::connect(Arc::new(store), cfg()).await.unwrap();
    let c = plain(&db).await;
    let id = c.add_from(&doc("k", "body")).await.unwrap();
    c.flush(unix_ms()).await.unwrap();

    let gate = FaultGate::new();
    faults.push_rule(FaultRule {
        op: FaultOp::Delete,
        path_contains: Some(format!("data/{id}.cbor")),
        skip: 0,
        times: 1,
        kind: FaultKind::PauseBefore(gate.clone()),
    });
    let first = tokio::spawn({
        let c = c.clone();
        async move { c.remove(id).await }
    });
    gate.wait_entered().await;
    let second = tokio::spawn({
        let c = c.clone();
        async move { c.remove(id).await }
    });
    // Let the second remove pass admission and queue on the document lock.
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    gate.release();

    assert!(first.await.unwrap().unwrap().is_some());
    assert!(second.await.unwrap().unwrap().is_none());
    let intents = faults
        .mutation_log()
        .iter()
        .filter(|(op, path)| *op == FaultOp::Put && path.contains("mutation_intents/"))
        .count();
    assert_eq!(intents, 1);
    assert!(!c.is_poisoned());
}

async fn indexed(db: &AndaDB) -> Result<Arc<Collection>, DBError> {
    db.open_or_create_collection(Doc::schema()?, cc(), async |c| {
        c.create_btree_index_nx(&["key"]).await?;
        c.create_bm25_index_nx(&["body"]).await
    })
    .await
}

/// A crash while a collection was being created left objects that no database
/// metadata referenced, and every later open failed with `AlreadyExists`.
#[tokio::test]
async fn interrupted_creation_does_not_block_the_name() {
    let mut interrupted = 0;
    for crash_point in 0.. {
        let backend = Arc::new(InMemory::new());
        let (store, faults) = FaultStore::wrap(backend.clone());
        let db = AndaDB::connect(Arc::new(store), cfg()).await.unwrap();
        faults.crash_after_mutations(crash_point);
        let created = indexed(&db).await.is_ok();
        drop(db);

        let db = AndaDB::connect(backend.clone(), cfg()).await.unwrap();
        let c = indexed(&db)
            .await
            .unwrap_or_else(|err| panic!("crash point {crash_point}: {err:?}"));
        c.add_from(&doc("k", "body")).await.unwrap();
        db.close().await.unwrap();
        assert!(db.metadata().pending_collections.is_empty());
        if created {
            break;
        }
        interrupted += 1;
    }
    assert!(interrupted > 5, "{interrupted}");
}

/// A crash while a collection was being deleted either blocked its name or
/// let the next collection of that name find the deleted documents again.
#[tokio::test]
async fn interrupted_deletion_does_not_block_the_name_or_resurrect_documents() {
    let mut interrupted = 0;
    for crash_point in 0.. {
        let backend = Arc::new(InMemory::new());
        let (store, faults) = FaultStore::wrap(backend.clone());
        let db = AndaDB::connect(Arc::new(store), cfg()).await.unwrap();
        let c = indexed(&db).await.unwrap();
        for i in 0..8 {
            c.add_from(&doc(&format!("old{i}"), "body")).await.unwrap();
        }
        db.flush().await.unwrap();
        faults.crash_after_mutations(crash_point);
        let deleted = db.delete_collection("docs").await.is_ok();
        let unregistered = !db.contains_collection("docs");
        drop((c, db));

        let db = AndaDB::connect(backend.clone(), cfg()).await.unwrap();
        let c = indexed(&db)
            .await
            .unwrap_or_else(|err| panic!("crash point {crash_point}: {err:?}"));
        // The unregistering write is the point of no return.
        let expected = if crash_point == 0 {
            assert!(unregistered);
            8
        } else {
            0
        };
        assert_eq!(c.len(), expected, "crash point {crash_point}");
        c.add_from(&doc("new", "body")).await.unwrap();
        assert_eq!(c.reconcile_storage().await.unwrap(), (0, 0));
        assert_eq!(c.len(), expected + 1);
        db.close().await.unwrap();
        if deleted {
            break;
        }
        interrupted += 1;
    }
    assert!(interrupted > 10, "{interrupted}");
}

/// Objects under a name that was never marked as pending may be a collection
/// whose registration was lost. Creation must refuse, not clear them.
#[tokio::test]
async fn unregistered_collections_are_never_cleared_implicitly() {
    let store = Arc::new(InMemory::new());
    let db = AndaDB::connect(store.clone(), cfg()).await.unwrap();
    let c = indexed(&db).await.unwrap();
    c.add_from(&doc("kept", "body")).await.unwrap();
    db.close().await.unwrap();
    store
        .delete(&Path::from("reviewdb/db_meta.cbor"))
        .await
        .unwrap();

    for _ in 0..2 {
        let db = AndaDB::connect(store.clone(), cfg()).await.unwrap();
        for _ in 0..2 {
            assert!(matches!(
                indexed(&db).await,
                Err(DBError::AlreadyExists { .. })
            ));
        }
        db.close().await.unwrap();
        assert!(
            store
                .head(&Path::from("reviewdb/docs/data/1.cbor"))
                .await
                .is_ok()
        );
    }

    let db = AndaDB::connect(store.clone(), cfg()).await.unwrap();
    db.delete_collection("docs").await.unwrap();
    assert!(indexed(&db).await.unwrap().is_empty());
    db.close().await.unwrap();
}

#[tokio::test]
async fn creation_preserves_unregistered_data_without_collection_metadata() {
    let store = Arc::new(InMemory::new());
    let db = AndaDB::connect(store.clone(), cfg()).await.unwrap();
    let path = Path::from("reviewdb/docs/data/1.cbor");
    store
        .put(&path, b"old document".to_vec().into())
        .await
        .unwrap();

    assert!(matches!(
        indexed(&db).await,
        Err(DBError::AlreadyExists { .. })
    ));
    assert!(!db.metadata().pending_collections.contains("docs"));
    assert!(store.head(&path).await.is_ok());
    db.delete_collection("docs").await.unwrap();
    assert!(indexed(&db).await.unwrap().is_empty());
}

#[tokio::test]
async fn failed_creation_drains_outstanding_writes_before_retry() {
    let (store, faults) = FaultStore::wrap(InMemory::new());
    let db = AndaDB::connect(Arc::new(store), cfg()).await.unwrap();
    let gate = FaultGate::new();
    faults.push_rule(FaultRule {
        kind: FaultKind::PauseBefore(gate.clone()),
        ..FaultRule::fail_once(FaultOp::Put, "docs/ids.cbor")
    });
    faults.push_rule(FaultRule::fail_once(FaultOp::Put, "docs/storage_meta.cbor"));
    let mut creating = Box::pin(indexed(&db));
    tokio::select! {
        _ = gate.wait_entered() => {}
        result = &mut creating => panic!("returned with a PUT pending: {result:?}"),
    }
    assert!(futures::poll!(&mut creating).is_pending());
    gate.release();
    assert!(creating.await.is_err());
    assert!(indexed(&db).await.unwrap().is_empty());
}

#[tokio::test]
async fn retried_creation_survives_crash_after_failed_registration() {
    let backend = Arc::new(InMemory::new());
    let (store, faults) = FaultStore::wrap(backend.clone());
    let db = AndaDB::connect(Arc::new(store), cfg()).await.unwrap();
    // Persist the pending marker, then fail the final registration.
    faults.push_rule(FaultRule {
        skip: 1,
        ..FaultRule::fail_once(FaultOp::Put, "db_meta.cbor")
    });
    assert!(indexed(&db).await.is_err());
    assert!(db.get_open_collection("docs").is_none());
    let c = indexed(&db).await.unwrap();
    let id = c.add_from(&doc("kept", "body")).await.unwrap();
    c.flush(unix_ms()).await.unwrap();
    drop((c, db));

    let db = AndaDB::connect(backend, cfg()).await.unwrap();
    let c = indexed(&db).await.unwrap();
    assert_eq!(c.query_all_ids(eq("kept")).await.unwrap(), [id]);
}

#[tokio::test]
async fn cleanup_after_lost_registration_ack_is_recoverable() {
    let backend = Arc::new(InMemory::new());
    let (store, faults) = FaultStore::wrap(backend.clone());
    let db = AndaDB::connect(Arc::new(store), cfg()).await.unwrap();
    faults.push_rule(FaultRule {
        skip: 1,
        kind: FaultKind::ErrorAfter,
        ..FaultRule::fail_once(FaultOp::Put, "db_meta.cbor")
    });
    assert!(indexed(&db).await.is_err());
    // Stop after the retry cleared the prefix, before recreating it.
    faults.push_rule(FaultRule::fail_once(FaultOp::Put, "docs/meta.cbor"));
    assert!(indexed(&db).await.is_err());
    drop(db);
    let db = AndaDB::connect(backend, cfg()).await.unwrap();
    assert!(indexed(&db).await.unwrap().is_empty());
}

/// A written document used to leave the cache, so reading it back and every
/// update of the same document started with a fetch.
#[tokio::test]
async fn written_documents_are_read_back_without_a_fetch() {
    let backend = Arc::new(InMemory::new());
    let db = AndaDB::connect(backend.clone(), cfg()).await.unwrap();
    let c = indexed(&db).await.unwrap();
    let id = c.add_from(&doc("k", "v0")).await.unwrap();
    let fetched = c.storage_stats().total_fetch_count;
    assert_eq!(c.get_as::<Doc>(id).await.unwrap().body, "v0");
    for body in ["v1", "v2"] {
        c.update(id, BTreeMap::from([("body".into(), Fv::Text(body.into()))]))
            .await
            .unwrap();
        assert_eq!(c.get_as::<Doc>(id).await.unwrap().body, body);
    }
    assert_eq!(c.storage_stats().total_fetch_count, fetched);
    c.remove(id).await.unwrap();
    assert!(c.get(id).await.is_err());
    db.close().await.unwrap();

    // The cache never outlives what is stored.
    let db = AndaDB::connect(backend, cfg()).await.unwrap();
    assert!(indexed(&db).await.unwrap().is_empty());
}

fn record_puts(faults: &FaultHandle) -> usize {
    faults
        .mutation_log()
        .iter()
        .filter(|(op, path)| *op == FaultOp::Put && path.contains("mutation_intents/"))
        .count()
}

/// Recovery only needs to know which documents changed, so repeated changes
/// of one document share one record until a flush retires it.
#[tokio::test]
async fn a_document_is_recorded_once_between_two_flushes() {
    let backend = Arc::new(InMemory::new());
    let (store, faults) = FaultStore::wrap(backend.clone());
    let db = AndaDB::connect(Arc::new(store), cfg()).await.unwrap();
    let c = indexed(&db).await.unwrap();
    let a = c.add_from(&doc("a0", "alpha")).await.unwrap();
    let b = c.add_from(&doc("b0", "beta")).await.unwrap();
    c.flush(unix_ms()).await.unwrap();
    assert_eq!(record_puts(&faults), 0);

    let set_key = async |c: &Collection, id, key: &str| {
        c.update(id, BTreeMap::from([("key".into(), Fv::Text(key.into()))]))
            .await
            .unwrap();
    };
    for key in ["a1", "a2", "a3"] {
        set_key(&c, a, key).await;
    }
    assert_eq!(record_puts(&faults), 1);
    c.flush(unix_ms()).await.unwrap();
    // The flush retired the record, so the next change needs a new one.
    for key in ["a4", "a5"] {
        set_key(&c, a, key).await;
    }
    c.remove(b).await.unwrap();
    assert_eq!(record_puts(&faults), 3);
    drop((c, db));

    // Crash: the indexes on disk still describe a3 and b0.
    let db = AndaDB::connect(backend.clone(), cfg()).await.unwrap();
    let c = indexed(&db).await.unwrap();
    for stale in ["a0", "a1", "a2", "a3", "a4", "b0"] {
        assert!(c.query_all_ids(eq(stale)).await.unwrap().is_empty());
        c.add_from(&doc(stale, "free again")).await.unwrap();
    }
    assert_eq!(c.query_all_ids(eq("a5")).await.unwrap(), [a]);
    assert!(!c.contains(b));
    db.close().await.unwrap();
    let left: Vec<_> = backend.list(None).try_collect().await.unwrap();
    assert!(
        !left
            .iter()
            .any(|o| o.location.as_ref().contains("mutation_intents/")),
    );
}

/// A record whose deletion failed may be gone all the same. Its document
/// must be recorded again before it changes.
#[tokio::test]
async fn a_failed_retirement_does_not_leave_later_changes_unrecorded() {
    let backend = Arc::new(InMemory::new());
    let (store, faults) = FaultStore::wrap(backend.clone());
    let db = AndaDB::connect(Arc::new(store), cfg()).await.unwrap();
    let c = indexed(&db).await.unwrap();
    let id = c.add_from(&doc("k0", "body")).await.unwrap();
    let set_key = async |key: &str| {
        c.update(id, BTreeMap::from([("key".into(), Fv::Text(key.into()))]))
            .await
            .unwrap();
    };
    set_key("k1").await;
    faults.push_rule(FaultRule {
        op: FaultOp::Delete,
        path_contains: Some("mutation_intents/".into()),
        skip: 0,
        times: 1,
        kind: FaultKind::ErrorAfter,
    });
    assert!(c.flush(unix_ms()).await.unwrap());
    set_key("k2").await;
    assert_eq!(record_puts(&faults), 2);
    drop((c, db));

    let db = AndaDB::connect(backend, cfg()).await.unwrap();
    let c = indexed(&db).await.unwrap();
    assert!(c.query_all_ids(eq("k1")).await.unwrap().is_empty());
    assert_eq!(c.query_all_ids(eq("k2")).await.unwrap(), [id]);
    db.close().await.unwrap();
}

/// A flush commits with the collection metadata, after everything the
/// checkpoint in it covers. Statistics wait for the shutdown.
#[tokio::test]
async fn flushes_and_reopens_touch_only_what_they_need() {
    let backend = Arc::new(InMemory::new());
    let (store, faults) = FaultStore::wrap(backend.clone());
    let db = AndaDB::connect(Arc::new(store), cfg()).await.unwrap();
    let c = indexed(&db).await.unwrap();
    for i in 0..3 {
        c.add_from(&doc(&format!("k{i}"), "body")).await.unwrap();
    }
    c.flush(unix_ms()).await.unwrap();
    c.update(1, BTreeMap::from([("key".into(), Fv::Text("new".into()))]))
        .await
        .unwrap();
    c.add_from(&doc("k3", "body")).await.unwrap();

    faults.reset();
    assert!(c.flush(unix_ms()).await.unwrap());
    let log = faults.mutation_log();
    let puts: Vec<&str> = log
        .iter()
        .filter(|(op, _)| *op == FaultOp::Put)
        .map(|(_, path)| path.strip_prefix("reviewdb/docs/").unwrap())
        .collect();
    assert_eq!(puts.last(), Some(&"meta.cbor"));
    assert_eq!(puts.iter().filter(|path| **path == "ids.cbor").count(), 1);
    assert!(!puts.contains(&"storage_meta.cbor"), "{puts:?}");
    assert_eq!(c.stats().check_point, 4);
    assert_eq!(c.storage_stats().check_point, 4);
    db.close().await.unwrap();
    drop((c, db));

    // Reserved but unused ids were given back: nothing is probed.
    let (store, faults) = FaultStore::wrap(backend);
    let db = AndaDB::connect(Arc::new(store), cfg()).await.unwrap();
    let c = indexed(&db).await.unwrap();
    assert_eq!(c.len(), 4);
    assert_eq!(c.storage_stats().check_point, 4);
    let probed = faults
        .event_log()
        .iter()
        .filter(|event| format!("{event:?}").contains("docs/data/"))
        .count();
    assert_eq!(probed, 0);
    db.flush().await.unwrap();
    db.close().await.unwrap();
    assert_eq!(faults.mutation_count(), 0, "{:?}", faults.mutation_log());
    drop((c, db));
}

/// Candidate filtering must exclude deleted and non-existent ids for every
/// filter shape, including `_id` and `Not`.
#[tokio::test]
async fn filter_candidate_ids_excludes_deleted_and_missing_ids() {
    let db = AndaDB::connect(Arc::new(InMemory::new()), cfg())
        .await
        .unwrap();
    let c = indexed(&db).await.unwrap();
    let a = c.add_from(&doc("k0", "body")).await.unwrap();
    let b = c.add_from(&doc("k1", "body")).await.unwrap();
    let d = c.add_from(&doc("k2", "body")).await.unwrap();
    c.remove(b).await.unwrap();

    let candidates = [d, b, a, 99];
    let id_ge = Filter::Field(("_id".into(), RangeQuery::Ge(Fv::U64(1))));
    assert_eq!(
        c.filter_candidate_ids(id_ge.clone(), &candidates)
            .await
            .unwrap(),
        vec![d, a]
    );
    let not_a = Filter::Not(Box::new(eq("k0")));
    assert_eq!(
        c.filter_candidate_ids(not_a.clone(), &candidates)
            .await
            .unwrap(),
        vec![d]
    );
    let and_filter = Filter::And(vec![Box::new(id_ge), Box::new(not_a)]);
    assert_eq!(
        c.filter_candidate_ids(and_filter, &candidates)
            .await
            .unwrap(),
        vec![d]
    );
    let missing_index = Filter::Field(("missing".into(), RangeQuery::Eq(Fv::U64(1))));
    assert!(matches!(
        c.filter_candidate_ids(missing_index, &[b]).await,
        Err(DBError::Index { .. })
    ));
    db.close().await.unwrap();
}

/// A failed metadata flush while marking a collection as pending must not let
/// a retry on the same handle skip persisting the marker before writing
/// collection objects.
#[tokio::test]
async fn retried_creation_persists_pending_marker_after_metadata_flush_error() {
    let backend = Arc::new(InMemory::new());
    let (store, faults) = FaultStore::wrap(backend.clone());
    let db = AndaDB::connect(Arc::new(store), cfg()).await.unwrap();

    // First attempt fails while persisting `pending_collections`.
    faults.push_rule(FaultRule::fail_once(FaultOp::Put, "db_meta.cbor"));
    assert!(indexed(&db).await.is_err());

    // Retry on the same handle crashes after writing `docs/meta.cbor`.
    faults.push_rule(FaultRule::fail_once(FaultOp::Put, "docs/ids.cbor"));
    assert!(indexed(&db).await.is_err());
    drop(db);

    // Reboot: the pending marker must be durable so creation cleans up and succeeds.
    let db = AndaDB::connect(backend, cfg()).await.unwrap();
    let c = indexed(&db).await.unwrap();
    c.add_from(&doc("k", "body")).await.unwrap();
    db.close().await.unwrap();
}

/// A clean close after a crash must persist the collection checkpoint into
/// `storage_meta.cbor` even when no new mutations ran during the reopened session.
#[tokio::test]
async fn clean_close_after_crash_persists_storage_checkpoint() {
    let backend = Arc::new(InMemory::new());
    let db = AndaDB::connect(backend.clone(), cfg()).await.unwrap();
    let c = indexed(&db).await.unwrap();
    for i in 0..3 {
        c.add_from(&doc(&format!("k{i}"), "body")).await.unwrap();
    }
    c.flush(unix_ms()).await.unwrap();
    assert_eq!(c.stats().check_point, 3);
    drop((c, db));

    let raw = Storage::connect("reviewdb/docs".into(), backend.clone(), cfg().storage)
        .await
        .unwrap();
    assert_eq!(raw.stats().check_point, 0);

    let db = AndaDB::connect(backend.clone(), cfg()).await.unwrap();
    let c = indexed(&db).await.unwrap();
    assert_eq!(c.len(), 3);
    db.close().await.unwrap();
    drop((c, db));

    let raw = Storage::connect("reviewdb/docs".into(), backend, cfg().storage)
        .await
        .unwrap();
    assert_eq!(raw.stats().check_point, 3);
}
