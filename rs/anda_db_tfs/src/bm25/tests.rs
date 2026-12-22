use super::{
    legacy::{LegacyBucket, MAX_BUCKET_ID},
    search::compare_scored_docs,
    *,
};
use std::collections::HashMap;
use std::sync::Arc;

/// In-memory model of the durable store: one metadata object plus one
/// object per `(bucket_id, generation)`, mirroring the production
/// object-store layout.
#[derive(Default, Clone)]
struct MemStore {
    metadata: Vec<u8>,
    buckets: HashMap<BucketObject, Vec<u8>>,
}

fn small_buckets(bucket_overload_size: usize) -> Option<BM25Config> {
    Some(BM25Config {
        bucket_overload_size,
        ..Default::default()
    })
}

/// Flushes `index` into `store` the way the production adapter does:
/// buckets first, then the manifest commit, then best-effort deletion of
/// the obsolete objects.
async fn flush_to(
    index: &BM25Index<TokenizerChain>,
    store: &mut MemStore,
    now_ms: u64,
) -> FlushOutcome {
    let mut meta_buf: Vec<u8> = Vec::new();
    let buckets = &mut store.buckets;
    let outcome = index
        .flush_with(
            now_ms,
            4,
            |data| {
                meta_buf = data;
                std::future::ready(Ok(()))
            },
            |object, data| {
                buckets.insert(object, data);
                std::future::ready(Ok(()))
            },
        )
        .await
        .unwrap();
    if outcome.saved {
        store.metadata = meta_buf;
        for object in &outcome.obsolete {
            store.buckets.remove(object);
        }
    }
    outcome
}

/// Loads a complete index from `store`.
async fn load_from(store: &MemStore) -> BM25Index<TokenizerChain> {
    try_load(store).await.unwrap()
}

async fn try_load(store: &MemStore) -> Result<BM25Index<TokenizerChain>, BM25Error> {
    BM25Index::load_all(default_tokenizer(), &store.metadata[..], 4, |object| {
        std::future::ready(Ok(store.buckets.get(&object).cloned()))
    })
    .await
}

fn found(index: &BM25Index<TokenizerChain>, query: &str) -> Vec<u64> {
    let mut ids: Vec<u64> = index
        .search(query, usize::MAX, None)
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    ids.sort_unstable();
    ids
}

// 创建一个简单的测试索引
fn create_test_index() -> BM25Index<TokenizerChain> {
    let index = BM25Index::new("anda_db_tfs_bm25".to_string(), default_tokenizer(), None);

    // 添加一些测试文档
    index
        .insert(1, "The quick brown fox jumps over the lazy dog", 0)
        .unwrap();
    index
        .insert(2, "A fast brown fox runs past the lazy dog", 0)
        .unwrap();
    index.insert(3, "The lazy dog sleeps all day", 0).unwrap();
    index
        .insert(4, "Quick brown foxes are rare in the wild", 0)
        .unwrap();

    index
}

#[test]
fn test_insert() {
    let index = create_test_index();
    assert_eq!(index.len(), 4);

    // 测试添加新文档
    index
        .insert(5, "A new document about cats and dogs", 0)
        .unwrap();
    assert_eq!(index.len(), 5);

    // 测试添加已存在的文档ID
    let result = index.insert(3, "This should fail", 0);
    assert!(matches!(
        result,
        Err(BM25Error::AlreadyExists { id: 3, .. })
    ));

    // 测试添加空文档
    let result = index.insert(6, "", 0);
    assert!(matches!(
        result,
        Err(BM25Error::TokenizeFailed { id: 6, .. })
    ));
}

#[test]
fn test_remove() {
    let index = create_test_index();
    assert_eq!(index.len(), 4);

    // 测试移除存在的文档
    let removed = index.remove(2, "A fast brown fox runs past the lazy dog", 0);
    assert!(removed);
    assert_eq!(index.len(), 3);

    // 测试移除不存在的文档
    let removed = index.remove(99, "This document doesn't exist", 0);
    assert!(!removed);
    assert_eq!(index.len(), 3);
}

#[test]
fn test_remove_with_wrong_text_does_not_leak_into_search() {
    let index = create_test_index();

    // remove() currently relies on caller providing the original text.
    // Even if postings are not fully cleaned, search must not return deleted documents.
    let removed = index.remove(2, "totally different text", 0);
    assert!(removed);
    assert_eq!(index.len(), 3);

    let results = index.search("fox", 10, None);
    assert!(!results.iter().any(|(id, _)| *id == 2));
}

#[test]
fn test_search() {
    let index = create_test_index();

    // 测试基本搜索功能
    let results = index.search("fox", 10, None);
    assert_eq!(results.len(), 3); // 应该找到3个包含"fox"的文档

    // 检查结果排序 - 文档1和2应该排在前面，因为它们都包含"fox"
    assert!(results.iter().any(|(id, _)| *id == 1));
    assert!(results.iter().any(|(id, _)| *id == 2));
    assert!(results.iter().any(|(id, _)| *id == 4));

    // 测试多词搜索
    let results = index.search("quick fox dog", 10, None);
    assert!(results[0].0 == 1); // 文档1应该排在最前面，因为它同时包含"quick", "fox", "dog"

    // 测试top_k限制
    let results = index.search("dog", 2, None);
    assert_eq!(results.len(), 2); // 应该只返回2个结果，尽管有3个文档包含"dog"

    // 测试空查询
    let results = index.search("", 10, None);
    assert_eq!(results.len(), 0);

    // 测试无匹配查询
    let results = index.search("elephant giraffe", 10, None);
    assert_eq!(results.len(), 0);
}

#[test]
fn test_search_top_k_zero_returns_empty() {
    let index = create_test_index();

    let basic = index.search("fox", 0, None);
    assert!(basic.is_empty());

    let advanced = index.search_advanced("fox OR dog", 0, None);
    assert!(advanced.is_empty());
}

#[test]
fn test_empty_index() {
    let tokenizer = default_tokenizer();
    let index = BM25Index::new("anda_db_tfs_bm25".to_string(), tokenizer, None);

    assert_eq!(index.len(), 0);
    assert!(index.is_empty());

    // 测试空索引的搜索
    let results = index.search("test", 10, None);
    assert_eq!(results.len(), 0);
}

#[tokio::test]
async fn test_serialization() {
    let index = create_test_index();

    // 保存索引
    let mut store = MemStore::default();
    flush_to(&index, &mut store, 0).await;

    // 加载索引
    let loaded_index = load_from(&store).await;

    // 验证加载的索引
    assert_eq!(loaded_index.len(), index.len());

    // 验证搜索结果
    let mut original_results = index.search("fox", 10, None);
    let mut loaded_results = loaded_index.search("fox", 10, None);

    assert_eq!(original_results.len(), loaded_results.len());
    original_results.sort_by_key(|a| a.0);
    loaded_results.sort_by_key(|a| a.0);
    // 比较文档ID和分数（允许浮点数有小误差）
    for i in 0..original_results.len() {
        assert_eq!(original_results[i].0, loaded_results[i].0);
        assert!((original_results[i].1 - loaded_results[i].1).abs() < 0.001);
    }
}

#[tokio::test]
async fn test_flush_does_not_commit_metadata_when_bucket_write_fails() {
    let index = create_test_index();
    assert!(index.has_pending_flush());
    assert!(index.has_pending_flush());

    // Bucket persistence fails: flush must NOT have committed the
    // manifest (buckets are written before the metadata commit).
    let mut metadata_buf = Vec::new();
    let err = index
        .flush(&mut metadata_buf, 1, async |_, _| {
            Err::<(), BoxError>("bucket write failed".into())
        })
        .await
        .unwrap_err();
    assert!(matches!(err, BM25Error::Generic { .. }));
    assert!(metadata_buf.is_empty());
    assert!(index.has_pending_flush());
    assert!(index.has_pending_flush());

    // The next flush retries both buckets and metadata.
    let mut metadata_buf = Vec::new();
    assert!(
        index
            .flush(&mut metadata_buf, 2, async |_, _| Ok(()))
            .await
            .unwrap()
            .saved
    );
    assert!(!metadata_buf.is_empty());
    assert!(!index.has_pending_flush());
    assert!(!index.has_pending_flush());
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FlushEvent {
    Bucket(u32),
    Metadata,
}

/// Builds the scenario used by the crash-window tests: doc 1 is persisted,
/// then doc 2 is added to its bucket and doc 3 to a fresh one. Returns the
/// index and the durable store holding the committed doc-1-only snapshot.
async fn build_migration_scenario() -> (BM25Index<TokenizerChain>, MemStore) {
    let index = BM25Index::new(
        "manifest_migration".to_string(),
        default_tokenizer(),
        small_buckets(64),
    );
    index.insert(1, "alpha bravo", 0).unwrap();

    let mut store = MemStore::default();
    flush_to(&index, &mut store, 1).await;
    index
        .insert(2, "alpha xray yankee zulu whiskey victor uniform tango", 2)
        .unwrap();
    index.insert(3, "alpha sierra", 2).unwrap();
    assert_eq!(index.stats().max_bucket_id, 1);

    (index, store)
}

/// The manifest commit must be the last write of a flush: every dirty
/// bucket object precedes the metadata, and each is written to a fresh
/// generation-suffixed object.
#[tokio::test]
async fn test_flush_writes_all_buckets_before_manifest_commit() {
    let (index, _store) = build_migration_scenario().await;

    let events = std::cell::RefCell::new(Vec::<FlushEvent>::new());
    index
        .flush_with(
            3,
            4,
            |_data| {
                events.borrow_mut().push(FlushEvent::Metadata);
                std::future::ready(Ok(()))
            },
            |object, _data| {
                assert!(
                    object.generation > 0,
                    "bucket writes must target generation-suffixed objects"
                );
                events
                    .borrow_mut()
                    .push(FlushEvent::Bucket(object.bucket_id));
                std::future::ready(Ok(()))
            },
        )
        .await
        .unwrap();

    let events = events.into_inner();
    assert!(
        events.len() == 3,
        "expected several bucket writes: {events:?}"
    );
    assert_eq!(
        events.last(),
        Some(&FlushEvent::Metadata),
        "the manifest commit must come last: {events:?}"
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| **e == FlushEvent::Metadata)
            .count(),
        1
    );
}

/// A crash after every new-generation bucket object is written but before
/// the manifest commit must leave the previous snapshot fully intact —
/// the new objects are unreferenced garbage.
#[tokio::test]
async fn test_flush_crash_before_manifest_commit_keeps_previous_snapshot() {
    let (index, store) = build_migration_scenario().await;

    // Crash window: bucket objects reach the store, the manifest doesn't.
    let mut crashed = store.clone();
    {
        let buckets = &mut crashed.buckets;
        let err = index
            .flush_with(
                3,
                4,
                |_| std::future::ready(Err::<(), BoxError>("crash before manifest".into())),
                |object, data| {
                    buckets.insert(object, data);
                    std::future::ready(Ok(()))
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(err, BM25Error::Generic { .. }));
    }

    // Reload from the old manifest plus the orphaned new objects: the
    // orphans are invisible and the previous snapshot is complete.
    let loaded = load_from(&crashed).await;
    assert_eq!(loaded.len(), 1);
    for term in ["alpha", "bravo"] {
        assert!(
            loaded.search(term, 10, None).iter().any(|(id, _)| *id == 1),
            "doc 1 must still be found via '{term}' after the crash"
        );
    }
    assert!(
        loaded.search("zulu", 10, None).is_empty(),
        "uncommitted doc 2 must stay invisible"
    );

    // The interrupted flush retries cleanly and converges.
    let mut recovered_store = crashed;
    assert!(flush_to(&index, &mut recovered_store, 4).await.saved);
    let recovered = load_from(&recovered_store).await;
    assert_eq!(recovered.len(), 3);
    for (doc, term) in [(1, "alpha"), (1, "bravo"), (2, "zulu"), (3, "sierra")] {
        assert!(
            recovered
                .search(term, 10, None)
                .iter()
                .any(|(id, _)| *id == doc),
            "doc {doc} must be found via '{term}' after recovery"
        );
    }
}

/// Cancellation (the flush future is dropped at an await point) before
/// the manifest commit must leave everything retryable: no metadata
/// version is claimed, no bucket is marked clean, and a retry followed by
/// a reload converges on the complete new snapshot.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_cancelled_flush_before_commit_stays_retryable() {
    let (index, store) = build_migration_scenario().await;
    let index = Arc::new(index);
    let persisted = Arc::new(std::sync::Mutex::new(store));
    let metadata_entered = Arc::new(tokio::sync::Notify::new());

    let flushing = {
        let index = index.clone();
        let persisted = persisted.clone();
        let metadata_entered = metadata_entered.clone();
        tokio::spawn(async move {
            index
                .flush_with(
                    3,
                    4,
                    move |_data| {
                        let metadata_entered = metadata_entered.clone();
                        async move {
                            metadata_entered.notify_one();
                            std::future::pending::<Result<(), BoxError>>().await
                        }
                    },
                    move |object, data| {
                        persisted.lock().unwrap().buckets.insert(object, data);
                        std::future::ready(Ok(()))
                    },
                )
                .await
        })
    };

    metadata_entered.notified().await;
    flushing.abort();
    assert!(
        flushing
            .await
            .expect_err("flush should be cancelled")
            .is_cancelled()
    );
    assert!(
        index.has_pending_flush(),
        "cancellation before the commit must not claim the metadata version"
    );
    assert!(
        index.has_pending_flush(),
        "cancellation before the commit must keep every bucket dirty"
    );

    // Before the retry, the durable store still loads the old snapshot.
    let crashed = persisted.lock().unwrap().clone();
    let loaded = load_from(&crashed).await;
    assert_eq!(loaded.len(), 1);

    // The retry persists one complete new snapshot.
    let mut retry_store = crashed;
    assert!(flush_to(&index, &mut retry_store, 4).await.saved);
    let reopened = load_from(&retry_store).await;
    for (doc, term) in [(1, "alpha"), (1, "bravo"), (2, "zulu"), (3, "sierra")] {
        assert!(
            reopened
                .search(term, 10, None)
                .iter()
                .any(|(id, _)| *id == doc),
            "doc {doc} must be found via '{term}' after abort and retry"
        );
    }
}

/// After the manifest commit, the replaced objects are garbage. A crash
/// (or plain failure) before they are deleted must not affect reloads:
/// the manifest never references them.
#[tokio::test]
async fn test_reload_unaffected_when_obsolete_deletion_fails() {
    let (index, mut store) = build_migration_scenario().await;

    // Flush, but "crash" between the manifest commit and the cleanup:
    // keep every obsolete object in the store.
    let outcome;
    let mut meta_buf: Vec<u8> = Vec::new();
    {
        let buckets = &mut store.buckets;
        outcome = index
            .flush_with(
                3,
                4,
                |data| {
                    meta_buf = data;
                    std::future::ready(Ok(()))
                },
                |object, data| {
                    buckets.insert(object, data);
                    std::future::ready(Ok(()))
                },
            )
            .await
            .unwrap();
    }
    assert!(outcome.saved);
    assert!(
        !outcome.obsolete.is_empty(),
        "the rewritten bucket's previous object must be reported obsolete"
    );
    for object in &outcome.obsolete {
        assert!(
            store.buckets.contains_key(object),
            "test setup: obsolete {object:?} must still exist in the store"
        );
    }
    store.metadata = meta_buf;

    // Reload with the leaked garbage still present: invisible.
    let loaded = load_from(&store).await;
    assert_eq!(loaded.len(), 3);
    for (doc, term) in [(1, "alpha"), (1, "bravo"), (2, "zulu"), (3, "sierra")] {
        assert!(
            loaded
                .search(term, 10, None)
                .iter()
                .any(|(id, _)| *id == doc),
            "doc {doc} must be found via '{term}' with garbage objects present"
        );
    }
    assert!(
        !loaded.has_pending_flush(),
        "leaked garbage must not dirty anything on load"
    );
}

#[test]
fn test_search_count_only_counts_scored_queries() {
    let index = create_test_index();
    assert_eq!(index.stats().search_count, 0);

    // top_k == 0 short-circuits and is not counted.
    assert!(index.search("fox", 0, None).is_empty());
    assert!(
        index
            .try_search_advanced("fox", 0, None)
            .unwrap()
            .is_empty()
    );
    assert_eq!(index.stats().search_count, 0);

    // Parse failures are not counted.
    let flood = "(".repeat(100) + "x";
    assert!(index.try_search_advanced(&flood, 10, None).is_err());
    assert_eq!(index.stats().search_count, 0);

    // Successful searches are counted.
    assert!(!index.search("fox", 10, None).is_empty());
    assert!(!index.search_advanced("fox AND lazy", 10, None).is_empty());
    assert_eq!(index.stats().search_count, 2);
}

#[test]
fn test_token_counters_stay_consistent_under_concurrent_insert_remove() {
    use std::thread;

    let index = Arc::new(BM25Index::new(
        "avg_convergence".to_string(),
        default_tokenizer(),
        None,
    ));
    // A stable base corpus so the index is never empty.
    index
        .insert(1, "base document alpha bravo charlie", 0)
        .unwrap();
    index.insert(2, "base document delta echo", 0).unwrap();

    const ITERS: usize = 300;
    let mut handles = Vec::new();
    for t in 0..4u64 {
        let index = index.clone();
        handles.push(thread::spawn(move || {
            let id = 100 + t;
            let text = format!("churn document number {id} with token payload");
            for _ in 0..ITERS {
                index.insert(id, &text, 0).unwrap();
                assert!(index.remove(id, &text, 0));
            }
        }));
    }
    for handle in handles {
        handle.join().unwrap();
    }

    // Once all writers drained, the counters account for exactly the
    // documents still present.
    let live = index.get_doc_tokens(1).unwrap() + index.get_doc_tokens(2).unwrap();
    assert_eq!(index.len(), 2);
    assert_eq!(index.stats().avg_doc_tokens, live as f32 / 2.0);
}

#[test]
fn test_bm25_params() {
    // 使用默认参数
    let default_index = create_test_index();

    // 搜索相同的查询
    let default_results = default_index.search("fox", 10, None);
    let custom_results = default_index.search("fox", 10, Some(BM25Params { k1: 1.5, b: 0.75 }));

    // 验证结果数量相同但分数不同
    assert_eq!(default_results.len(), custom_results.len());

    // 至少有一个文档的分数应该不同
    let mut scores_different = false;
    for i in 0..default_results.len() {
        if (default_results[i].1 - custom_results[i].1).abs() > 0.001 {
            scores_different = true;
            break;
        }
    }
    assert!(scores_different);
}

#[test]
fn test_invalid_bm25_params_do_not_produce_non_finite_scores() {
    let index = create_test_index();
    // A document longer than average that mentions the query term twice:
    // the only shape for which an unclamped `k1` overflows *both* sides of
    // the ratio and yields `NaN` rather than a harmless `0.0`.
    index
        .insert(
            5,
            "The fox and the other fox watched the quick brown fox run past the lazy dog again",
            0,
        )
        .unwrap();

    // `f32::MAX` (and any other large-but-finite `k1`) passes an
    // `is_finite` guard, yet overflows the unclamped formula to
    // `inf / inf = NaN`; `b` outside `[0, 1]` distorts the length
    // normalization the same way.
    let hostile = [
        BM25Params {
            k1: f32::NAN,
            b: f32::INFINITY,
        },
        BM25Params {
            k1: f32::MAX,
            b: 1.0,
        },
        BM25Params {
            k1: f32::MAX,
            b: f32::MAX,
        },
        BM25Params { k1: 1e30, b: 1.0 },
        BM25Params { k1: -1e30, b: -5.0 },
    ];

    for params in hostile {
        let results = index.search("fox", 10, Some(params.clone()));
        assert!(!results.is_empty(), "no results for {params:?}");
        assert!(
            results.iter().all(|(_, score)| score.is_finite()),
            "non-finite score for {params:?}: {results:?}"
        );
    }
}

/// Regression: a hostile-but-finite `k1` used to make `score_term` emit
/// `NaN` for every document longer than average, which then fed
/// `select_nth_unstable_by` a non-transitive comparator (`NaN` compared
/// equal to everything, so ordering fell back to id order against it while
/// the remaining pairs stayed score-ordered). That can panic with
/// "user-provided comparison function does not correctly implement a total
/// order" and otherwise returns arbitrary, partly non-finite rankings.
///
/// The corpus is large enough for `top_k_results` to take the partial-sort
/// path, and the documents deliberately straddle the average length with
/// term frequencies `>= 2`.
#[test]
fn test_large_finite_bm25_params_keep_ranking_total_and_finite() {
    let index = BM25Index::new("hostile_params".to_string(), default_tokenizer(), None);
    for id in 0..2_000u64 {
        // Half the corpus is long with a repeated query term (tf >= 2 and
        // doc_len > avg), the other half is short.
        let text = if id % 2 == 0 {
            format!("alpha alpha beta gamma delta epsilon zeta doc{id} padding padding padding")
        } else {
            format!("alpha doc{id}")
        };
        index.insert(id, &text, 0).unwrap();
    }

    let results = index.search(
        "alpha",
        1_000,
        Some(BM25Params {
            k1: f32::MAX,
            b: 1.0,
        }),
    );

    assert_eq!(results.len(), 1_000);
    assert!(
        results.iter().all(|(_, score)| score.is_finite()),
        "hostile k1 produced non-finite scores: {} of {}",
        results.iter().filter(|(_, s)| !s.is_finite()).count(),
        results.len()
    );
    assert!(
        results.windows(2).all(|w| w[0].1 >= w[1].1),
        "results are not sorted by descending score"
    );
}

/// `compare_scored_docs` must be a total order for *every* input, so no
/// future scoring change can trip the standard-library sorts. The triple
/// below is the exact cycle the old comparator produced: `cmp(x, n)` and
/// `cmp(n, y)` both said `Less` while `cmp(x, y)` said `Greater`.
#[test]
fn test_compare_scored_docs_is_a_total_order_with_nan() {
    let x = (1u64, 1.0f32);
    let n = (2u64, f32::NAN);
    let y = (3u64, 2.0f32);
    let entries = [
        x,
        n,
        y,
        (4, f32::INFINITY),
        (5, f32::NEG_INFINITY),
        (6, 1.0),
    ];

    for a in entries {
        for b in entries {
            for c in entries {
                let ab = compare_scored_docs(&a, &b);
                let bc = compare_scored_docs(&b, &c);
                let ac = compare_scored_docs(&a, &c);
                // Antisymmetry.
                assert_eq!(
                    ab.reverse(),
                    compare_scored_docs(&b, &a),
                    "not antisymmetric for {a:?} / {b:?}"
                );
                // Transitivity.
                if ab != std::cmp::Ordering::Greater && bc != std::cmp::Ordering::Greater {
                    assert_ne!(
                        ac,
                        std::cmp::Ordering::Greater,
                        "cycle: {a:?} <= {b:?} <= {c:?} but {a:?} > {c:?}"
                    );
                }
            }
        }
    }

    // NaN scores rank last, never first.
    let mut entries = [n, x, y];
    entries.sort_unstable_by(compare_scored_docs);
    assert_eq!(entries[0].0, 3);
    assert_eq!(entries[2].0, 2);
}

#[test]
fn test_search_advanced() {
    let index = create_test_index();

    // 测试简单的 Term 查询
    let results = index.search_advanced("fox", 10, None);
    assert_eq!(results.len(), 3); // 应该找到3个包含"fox"的文档

    // 测试 AND 查询
    let results = index.search_advanced("fox AND lazy", 10, None);
    assert_eq!(results.len(), 2); // 文档1和2同时包含"fox"和"lazy"
    assert!(results.iter().any(|(id, _)| *id == 1));
    assert!(results.iter().any(|(id, _)| *id == 2));

    // 测试 OR 查询
    let results = index.search_advanced("quick OR fast", 10, None);
    assert_eq!(results.len(), 3); // 文档1包含"quick"，文档2包含"fast"，文档4包含"quick"
    assert!(results.iter().any(|(id, _)| *id == 1));
    assert!(results.iter().any(|(id, _)| *id == 2));
    assert!(results.iter().any(|(id, _)| *id == 4));

    // 测试 NOT 查询
    let results = index.search_advanced("dog AND NOT lazy", 10, None);
    assert_eq!(results.len(), 0); // 所有包含"dog"的文档也包含"lazy"

    // 测试复杂的嵌套查询
    let results = index.search_advanced("(quick OR fast) AND fox", 10, None);
    assert_eq!(results.len(), 3); // 文档1、2和4

    // 测试更复杂的嵌套查询
    let results = index.search_advanced("(brown AND fox) AND NOT (rare OR sleeps)", 10, None);
    assert_eq!(results.len(), 2); // 文档1和2，排除了包含"rare"的文档4和包含"sleeps"的文档3
    assert!(results.iter().any(|(id, _)| *id == 1));
    assert!(results.iter().any(|(id, _)| *id == 2));

    // 测试空查询
    let results = index.search_advanced("", 10, None);
    assert_eq!(results.len(), 0);

    // 测试无匹配查询
    let results = index.search_advanced("elephant AND giraffe", 10, None);
    assert_eq!(results.len(), 0);
}

#[test]
fn test_search_advanced_with_parentheses() {
    let index = create_test_index();

    // 测试带括号的复杂查询
    let results = index.search_advanced("(fox AND quick) OR (dog AND sleeps)", 10, None);
    assert_eq!(results.len(), 3); // 文档1, 3, 4
    assert!(results.iter().any(|(id, _)| *id == 1));
    assert!(results.iter().any(|(id, _)| *id == 3));
    assert!(results.iter().any(|(id, _)| *id == 4));

    // 测试多层嵌套括号
    let results = index.search_advanced(
        "((brown AND fox) OR (lazy AND sleeps)) AND NOT rare",
        10,
        None,
    );
    assert_eq!(results.len(), 3); // 文档1、2和3，排除了包含"rare"的文档4
    assert!(results.iter().any(|(id, _)| *id == 1));
    assert!(results.iter().any(|(id, _)| *id == 2));
    assert!(results.iter().any(|(id, _)| *id == 3));

    // 测试带括号的 NOT 查询
    let results = index.search_advanced("dog AND NOT (quick OR fast)", 10, None);
    assert_eq!(results.len(), 1); // 只有文档3，因为它包含"dog"但不包含"quick"或"fast"
    assert_eq!(results[0].0, 3);
}

#[test]
fn test_search_advanced_score_ordering() {
    let index = create_test_index();

    // 测试分数排序 - 包含更多匹配词的文档应该排在前面
    let results = index.search_advanced("quick OR fox OR dog", 10, None);
    assert!(results.len() >= 3);

    // 文档1应该排在最前面，因为它同时包含所有三个词
    assert_eq!(results[0].0, 1);

    // 测试 top_k 限制
    let results = index.search_advanced("dog", 2, None);
    assert_eq!(results.len(), 2); // 应该只返回2个结果，尽管有3个文档包含"dog"
}

#[test]
fn test_search_vs_search_advanced() {
    let index = create_test_index();

    // 对于简单查询，search 和 search_advanced 应该返回相似的结果
    let simple_results = index.search("fox", 10, None);
    let advanced_results = index.search_advanced("fox", 10, None);

    assert_eq!(simple_results.len(), advanced_results.len());

    // 检查文档ID是否匹配（不检查分数，因为实现可能略有不同）
    let simple_ids: Vec<u64> = simple_results.iter().map(|(id, _)| *id).collect();
    let advanced_ids: Vec<u64> = advanced_results.iter().map(|(id, _)| *id).collect();

    assert_eq!(simple_ids.len(), advanced_ids.len());
    for id in simple_ids {
        assert!(advanced_ids.contains(&id));
    }

    // 测试多词查询 - search 将它们视为 OR，search_advanced 也应该如此
    let simple_results = index.search("quick fox", 10, None);
    let advanced_results = index.search_advanced("quick OR fox", 10, None);

    // 检查文档ID是否匹配
    let simple_ids: Vec<u64> = simple_results.iter().map(|(id, _)| *id).collect();
    let advanced_ids: Vec<u64> = advanced_results.iter().map(|(id, _)| *id).collect();

    assert_eq!(simple_ids.len(), advanced_ids.len());
    for id in simple_ids {
        assert!(advanced_ids.contains(&id));
    }
}

#[test]
fn test_search_not_alone() {
    let index = create_test_index();
    // NOT fox => 返回所有不含 fox 的文档 (文档3)
    let results = index.search_advanced("NOT fox", 10, None);
    let ids: Vec<u64> = results.iter().map(|(id, _)| *id).collect();
    assert_eq!(ids, vec![3]);
}

#[test]
fn test_double_negation_inside_and() {
    let index = create_test_index();

    // dog AND NOT (NOT lazy) === dog AND lazy => 文档1、2、3
    let results = index.search_advanced("dog AND NOT (NOT lazy)", 10, None);
    let mut ids: Vec<u64> = results.iter().map(|(id, _)| *id).collect();
    ids.sort_unstable();
    assert_eq!(ids, vec![1, 2, 3]);

    // NOT (NOT fox) === fox => 文档1、2、4
    let results = index.search_advanced("NOT (NOT fox)", 10, None);
    let mut ids: Vec<u64> = results.iter().map(|(id, _)| *id).collect();
    ids.sort_unstable();
    assert_eq!(ids, vec![1, 2, 4]);
}

#[test]
fn test_not_first_in_and_matches_not_last() {
    let index = create_test_index();

    // NOT lazy AND fox === fox AND NOT lazy => 只有文档4
    let a = index.search_advanced("NOT lazy AND fox", 10, None);
    let b = index.search_advanced("fox AND NOT lazy", 10, None);
    let mut ids_a: Vec<u64> = a.iter().map(|(id, _)| *id).collect();
    let mut ids_b: Vec<u64> = b.iter().map(|(id, _)| *id).collect();
    ids_a.sort_unstable();
    ids_b.sort_unstable();
    assert_eq!(ids_a, vec![4]);
    assert_eq!(ids_a, ids_b);
}

#[test]
fn test_and_with_only_not_subqueries() {
    let index = create_test_index();

    // NOT fox AND NOT rare => 不含 fox 也不含 rare 的文档 (文档3)
    let results = index.search_advanced("NOT fox AND NOT rare", 10, None);
    let ids: Vec<u64> = results.iter().map(|(id, _)| *id).collect();
    assert_eq!(ids, vec![3]);
}

#[test]
fn test_concurrent_insert_remove_shared_token() {
    use std::thread;

    // Regression test: remove() must not drop a posting that a concurrent
    // insert just appended to (the empty-check and the removal must be
    // atomic). Two writers share the token "shared"; the reader-side
    // assertion in thread B would fail if the posting got lost.
    let index = Arc::new(BM25Index::new(
        "concurrent_shared".to_string(),
        default_tokenizer(),
        None,
    ));

    const ITERS: usize = 500;
    let a = {
        let index = index.clone();
        thread::spawn(move || {
            for _ in 0..ITERS {
                index.insert(2, "shared alpha", 0).unwrap();
                assert!(index.remove(2, "shared alpha", 0));
            }
        })
    };
    let b = {
        let index = index.clone();
        thread::spawn(move || {
            for _ in 0..ITERS {
                index.insert(3, "shared beta", 0).unwrap();
                let results = index.search("shared", 10, None);
                assert!(
                    results.iter().any(|(id, _)| *id == 3),
                    "doc 3 must stay searchable while it exists"
                );
                assert!(index.remove(3, "shared beta", 0));
            }
        })
    };

    a.join().unwrap();
    b.join().unwrap();

    // After all churn the index must still accept and find new documents.
    index.insert(10, "shared final", 0).unwrap();
    let results = index.search("shared", 10, None);
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].0, 10);
}

#[test]
fn test_reinsert_after_remove_with_wrong_text() {
    let index = BM25Index::new("reinsert".to_string(), default_tokenizer(), None);
    index.insert(1, "dog dog cat", 0).unwrap();

    assert!(index.remove(1, "bird", 0));

    index.insert(1, "dog dog dog mouse", 0).unwrap();

    let results = index.search("dog", 10, None);
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].0, 1);
    assert!(
        results[0].1.is_finite() && results[0].1 > 0.0,
        "score must be positive, got {}",
        results[0].1
    );

    assert!(index.remove(1, "dog dog dog mouse", 0));
    assert!(index.search("dog", 10, None).is_empty());
}

#[tokio::test]
async fn test_compaction_never_loses_concurrent_inserts() {
    let index = BM25Index::new(
        "compact_concurrent_insert".to_string(),
        default_tokenizer(),
        Some(BM25Config {
            bm25: BM25Params::default(),
            bucket_overload_size: 64,
        }),
    );
    // Seed enough tokens that each compaction has real work to do.
    for id in 0..64u64 {
        index.insert(id, &format!("seed{id:04}"), 0).unwrap();
    }

    // Start a compaction alongside each batch. A busy compactor can repeatedly
    // reacquire the exclusive lock while the writer is waiting for it.
    const BATCHES: u64 = 8;
    const BATCH_SIZE: u64 = 50;
    for batch in 0..BATCHES {
        let start = std::sync::Barrier::new(2);
        std::thread::scope(|threads| {
            threads.spawn(|| {
                start.wait();
                for id in batch * BATCH_SIZE..(batch + 1) * BATCH_SIZE {
                    index
                        .insert(1_000 + id, &format!("live{id:04}"), 0)
                        .unwrap();
                }
            });
            start.wait();
            index.compact_buckets();
        });
    }

    let mut store = MemStore::default();
    flush_to(&index, &mut store, 1).await;
    let reloaded = load_from(&store).await;
    let missing: Vec<String> = (0..BATCHES * BATCH_SIZE)
        .map(|id| format!("live{id:04}"))
        .filter(|token| reloaded.search(token, 1, None).is_empty())
        .collect();
    assert!(
        missing.is_empty(),
        "{} concurrently inserted terms were lost, e.g. {:?}",
        missing.len(),
        &missing[..missing.len().min(5)]
    );
    assert_eq!(reloaded.len(), index.len());
}

/// The corpus used by the `purge_ids` tests. Terms deliberately overlap so
/// that purging hits three different posting shapes: lists that disappear
/// entirely (`unicorn`), lists that merely shrink (`shared`), and lists the
/// purge must not touch at all (`walrus`).
const PURGE_DOCS: [(u64, &str); 6] = [
    (1, "shared alpha unicorn"),
    (2, "shared beta narwhal"),
    (3, "shared gamma walrus"),
    (4, "shared delta walrus"),
    (5, "shared epsilon quokka"),
    (6, "shared zeta quokka"),
];

#[test]
fn test_bare_word_or_scores_like_search() {
    let index = create_test_index();
    assert_eq!(
        index.search_advanced("quick fox dog", 10, None),
        index.search("quick fox dog", 10, None)
    );
    // A repeated word is scored once, as `search` does.
    assert_eq!(
        index.search_advanced("fox fox", 10, None),
        index.search("fox", 10, None)
    );
    // A mixed OR still merges per subquery.
    let mixed = index.search_advanced("sleeps OR (fox AND dog)", 10, None);
    let mut ids: Vec<u64> = mixed.into_iter().map(|(id, _)| id).collect();
    ids.sort_unstable();
    assert_eq!(ids, vec![1, 2, 3]);
}

#[test]
fn test_top_level_double_negation() {
    let index = create_test_index();
    let mut ids: Vec<u64> = index
        .search_advanced("NOT NOT fox", 10, None)
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    ids.sort_unstable();
    assert_eq!(ids, vec![1, 2, 4]);
}

#[test]
fn test_tokenize_failed_truncates_text() {
    let index = BM25Index::new("truncate".to_string(), default_tokenizer(), None);
    // Single-byte tokens are dropped, so this text yields no token.
    let text = "a ".repeat(1000);
    match index.insert(1, &text, 0) {
        Err(BM25Error::TokenizeFailed { text: kept, .. }) => {
            assert!(kept.len() < 320, "{}", kept.len());
            assert!(kept.starts_with("a a a "));
            assert!(kept.ends_with("[2000 bytes total]"), "{kept}");
        }
        other => panic!("unexpected: {other:?}"),
    }
}

#[test]
fn a_scoped_search_scores_as_a_fresh_index_of_the_scope() {
    let scoped_docs = [
        (1, "apple banana apple"),
        (2, "banana cherry"),
        (3, "apple cherry durian elderberry"),
    ];
    let outside_docs = [
        (10, "apple apple apple apple"),
        (11, "apple"),
        (12, "banana banana"),
        (
            13,
            "a very long document about fig grape honeydew kiwi lemon mango",
        ),
    ];
    let whole = BM25Index::new("scoped_whole".to_string(), default_tokenizer(), None);
    let fresh = BM25Index::new("scoped_fresh".to_string(), default_tokenizer(), None);
    for (id, text) in scoped_docs {
        whole.insert(id, text, 0).unwrap();
        fresh.insert(id, text, 0).unwrap();
    }
    for (id, text) in outside_docs {
        whole.insert(id, text, 0).unwrap();
    }

    for query in ["apple", "banana cherry", "apple durian", "missing"] {
        let expected = fresh.search(query, 10, None);
        // Unknown ids and duplicates in the scope change nothing.
        let actual = whole.search_scoped(query, 10, None, &[3, 1, 2, 2, 99]);
        assert_eq!(expected.len(), actual.len(), "{query}");
        for ((expected_id, expected_score), (actual_id, actual_score)) in
            expected.iter().zip(&actual)
        {
            assert_eq!(expected_id, actual_id, "{query}");
            assert!((expected_score - actual_score).abs() < 1e-6, "{query}");
        }
        // The outside documents do move a global in-ids search.
        if query == "apple" {
            let global = whole
                .try_search_in_ids(query, 10, None, &[1, 2, 3], false)
                .unwrap();
            assert!((global[0].1 - actual[0].1).abs() > 1e-6);
        }
    }
    assert!(whole.search_scoped("apple", 10, None, &[]).is_empty());
    assert!(whole.search_scoped("apple", 0, None, &[1]).is_empty());
}

#[test]
fn prepared_scope_reports_its_version_and_top_k_keeps_lexical_boundary_ties() {
    let index = BM25Index::new("prepared".into(), default_tokenizer(), None);
    let ids = (1..=30).collect::<Vec<u64>>();
    for &id in &ids {
        index.insert(id, "shared", 0).unwrap();
    }
    let compare = |a: &(u64, f32), b: &(u64, f32)| {
        b.1.total_cmp(&a.1)
            .then_with(|| a.0.to_string().cmp(&b.0.to_string()))
    };
    let scope = index.prepare_scope(&ids);
    let first = index.search_prepared_by("shared", 5, None, &scope, compare);
    assert_eq!(
        first.iter().map(|hit| hit.0).collect::<Vec<_>>(),
        vec![1, 10, 11, 12, 13]
    );
    assert_eq!(scope.version(), index.stats().version);
    assert!(index.remove(1, "shared", 1));
    // A scope is what it was prepared as: the caller notices the version
    // moved and prepares again.
    assert_ne!(scope.version(), index.stats().version);
    let fresh = index.prepare_scope(&ids);
    assert_eq!(fresh.len(), 29);
    let again = index.search_prepared_by("shared", 5, None, &fresh, compare);
    assert_eq!(again[0].0, 10);
}

#[tokio::test]
async fn prepared_scope_follows_unchanged_documents_across_reopen() {
    let index = create_test_index();
    let scope = index.prepare_scope(&[2]);
    let expected = index.search_scoped("dog", 10, None, &[2]);

    // Only a document outside the scope changes. On disk, 3 takes 2's old slot.
    assert!(index.remove(1, "The quick brown fox jumps over the lazy dog", 1));
    let mut store = MemStore::default();
    flush_to(&index, &mut store, 2).await;
    let reopened = load_from(&store).await;
    assert_eq!(
        reopened.search_prepared_by("dog", 10, None, &scope, compare_scored_docs),
        expected
    );
}

#[test]
fn sparse_scope_weight_includes_its_bitmap() {
    let index = BM25Index::new("sparse".into(), default_tokenizer(), None);
    for id in 0..1024 {
        index.insert(id, "shared", 0).unwrap();
    }
    assert!(index.prepare_scope(&[1023]).cache_weight() >= 1024 / 8);
}

/// Writes `docs` the way releases before 0.15 did: every bucket holds the
/// complete postings of some tokens.
fn legacy_buckets(docs: &[(u64, &str)], tokens_per_bucket: usize) -> Vec<LegacyBucket> {
    let mut postings: BTreeMap<String, Vec<(u64, usize)>> = BTreeMap::new();
    let mut lengths = FxHashMap::default();
    for (id, text) in docs {
        let tokens = collect_tokens(&mut default_tokenizer(), text, None);
        lengths.insert(*id, tokens.values().sum());
        for (token, freq) in tokens {
            postings.entry(token).or_default().push((*id, freq));
        }
    }
    let postings: Vec<_> = postings.into_iter().collect();
    postings
        .chunks(tokens_per_bucket)
        .enumerate()
        .map(|(bucket_id, chunk)| LegacyBucket {
            doc_tokens: chunk
                .iter()
                .flat_map(|(_, postings)| postings)
                .map(|(id, _)| (*id, lengths[id]))
                .collect(),
            postings: chunk
                .iter()
                .map(|(token, postings)| (token.clone(), (bucket_id as u32, postings.clone())))
                .collect(),
        })
        .collect()
}

/// Stores legacy buckets with the manifest of 0.8 and later, or in the older
/// layout, whose metadata has no manifest and whose objects have generation 0.
fn legacy_store(buckets: &[LegacyBucket], stats: BM25Stats, manifest: bool) -> MemStore {
    #[derive(Serialize)]
    struct Root {
        metadata: Metadata,
    }
    #[derive(Serialize)]
    struct Metadata {
        name: String,
        config: BM25Config,
        stats: BM25Stats,
        #[serde(skip_serializing_if = "Option::is_none")]
        buckets: Option<BTreeMap<u32, u64>>,
    }
    // A bucket's generation is the metadata version of the flush that wrote it.
    let generation = if manifest { stats.version - 1 } else { 0 };
    let ids = 0..buckets.len() as u32;
    MemStore {
        buckets: ids
            .clone()
            .zip(buckets)
            .map(|(bucket_id, bucket)| {
                let object = BucketObject {
                    bucket_id,
                    generation,
                };
                (object, cbor2::to_vec(bucket).unwrap())
            })
            .collect(),
        metadata: cbor2::to_vec(&Root {
            metadata: Metadata {
                name: "legacy".to_string(),
                config: small_buckets(128).unwrap(),
                stats: BM25Stats {
                    max_bucket_id: ids.end.saturating_sub(1),
                    ..stats
                },
                buckets: manifest.then(|| ids.map(|id| (id, generation)).collect()),
            },
        })
        .unwrap(),
    }
}

const LEGACY_DOCS: [(u64, &str); 5] = [
    (12, "the quick brown fox jumps over the lazy dog"),
    (3, "a fast brown fox runs past the lazy dog"),
    (900, "the lazy dog sleeps all day under the warm sun"),
    (41, "quick quick quick foxes are rare in the wild"),
    (7, "many foxes hunt at night when the moon is bright"),
];

/// Buckets split by token convert to buckets split by document with identical
/// scores, and the first flush replaces every old object.
#[tokio::test]
async fn legacy_buckets_convert_and_are_replaced_by_the_next_flush() {
    let reference = BM25Index::new("reference".to_string(), default_tokenizer(), None);
    for (id, text) in LEGACY_DOCS {
        reference.insert(id, text, 5).unwrap();
    }
    let buckets = legacy_buckets(&LEGACY_DOCS, 4);
    assert!(buckets.len() > 3);
    for manifest in [true, false] {
        let mut store = legacy_store(&buckets, reference.stats(), manifest);
        let old_objects: BTreeSet<BucketObject> = store.buckets.keys().copied().collect();

        let converted = load_from(&store).await;
        assert!(converted.has_pending_flush());
        assert!(converted.stats().max_bucket_id > 0);
        assert_eq!(converted.stats().max_document_id, 900);
        let outcome = flush_to(&converted, &mut store, 9).await;
        assert_eq!(BTreeSet::from_iter(outcome.obsolete), old_objects);
        assert!(store.buckets.values().all(|data| data[0] == bucket::FORMAT));

        let reloaded = load_from(&store).await;
        assert!(!reloaded.has_pending_flush());
        for index in [&converted, &reloaded] {
            assert_eq!(index.len(), 5);
            for query in ["fox", "quick lazy", "the dog sleeps", "missing"] {
                assert_eq!(
                    index.search(query, 10, None),
                    reference.search(query, 10, None),
                    "{query}"
                );
            }
            for (id, _) in LEGACY_DOCS {
                assert_eq!(index.get_doc_tokens(id), reference.get_doc_tokens(id));
            }
        }
        // Converted documents are removed like any other.
        assert!(reloaded.remove(41, LEGACY_DOCS[3].1, 10));
        assert_eq!(found(&reloaded, "quick"), vec![12]);
    }
}

#[tokio::test]
async fn legacy_leftovers_are_dropped() {
    let mut buckets = legacy_buckets(&[(1, "alpha bravo"), (2, "alpha charlie")], 1);
    // A token in two buckets: the copy in the highest one is current.
    let alpha = buckets[0].postings["alpha"].clone();
    buckets[0].postings.get_mut("alpha").unwrap().1.push((3, 1));
    buckets.push(LegacyBucket {
        postings: FxHashMap::from_iter([("alpha".to_string(), alpha)]),
        // The copied length for 1 is stale. Its two surviving postings count.
        doc_tokens: FxHashMap::from_iter([(1, 1), (2, 2)]),
    });
    // A posting of a removed document, and a count without postings.
    buckets[1].postings.get_mut("bravo").unwrap().1.push((4, 1));
    buckets[1].doc_tokens.insert(5, 9);

    let store = legacy_store(&buckets, BM25Stats::default(), false);
    let index = load_from(&store).await;
    assert_eq!(index.len(), 2);
    assert_eq!(found(&index, "alpha"), vec![1, 2]);
    assert_eq!(found(&index, "bravo"), vec![1]);
    assert_eq!(index.stats().avg_doc_tokens, 2.0);
    assert!(index.remove(1, "alpha", 1));
    assert!(found(&index, "bravo").is_empty());
}

#[tokio::test]
async fn metadata_without_a_manifest_differs_from_an_empty_manifest() {
    let stats = |max_bucket_id| BM25Stats {
        max_bucket_id,
        ..Default::default()
    };
    // Without one, bucket ids are probed; holes are fine, a corrupt watermark
    // is not.
    let buckets = legacy_buckets(&[(1, "alpha bravo charlie")], 1);
    let mut store = legacy_store(&buckets, stats(0), false);
    store.buckets.retain(|object, _| object.bucket_id != 1);
    assert_eq!(found(&load_from(&store).await, "alpha charlie"), vec![1]);

    let probed = std::cell::Cell::new(0);
    let index = BM25Index::new("empty".to_string(), default_tokenizer(), None);
    let mut store = MemStore::default();
    flush_to(&index, &mut store, 1).await;
    let loaded = BM25Index::load_all(default_tokenizer(), &store.metadata[..], 1, |_| {
        probed.set(probed.get() + 1);
        std::future::ready(Ok(None))
    })
    .await
    .unwrap();
    assert_eq!(probed.get(), 0);
    assert!(loaded.is_empty());

    // Only an absent field denotes a legacy index. An explicit null is corrupt.
    let mut root: BTreeMap<String, BTreeMap<String, cbor2::Value>> =
        cbor2::from_slice(&store.metadata).unwrap();
    root.get_mut("metadata")
        .unwrap()
        .insert("buckets".into(), cbor2::Value::Null);
    store.metadata = cbor2::to_vec(&root).unwrap();
    assert!(matches!(
        try_load(&store).await,
        Err(BM25Error::Serialization { .. })
    ));
}

#[test]
fn bucket_rejects_inconsistent_document_lengths() {
    let mut bucket = Bucket::default();
    bucket.insert(
        1,
        collect_tokens(&mut default_tokenizer(), "alpha bravo", None),
    );
    bucket.lengths[0] = 1;
    assert!(Bucket::decode(&bucket.encode()).is_err());
}

#[tokio::test]
async fn corrupt_input_is_an_error() {
    let mut store = MemStore {
        metadata: b"not cbor".to_vec(),
        ..Default::default()
    };
    assert!(matches!(
        try_load(&store).await,
        Err(BM25Error::Serialization { .. })
    ));

    let index = create_test_index();
    flush_to(&index, &mut store, 1).await;
    let object = *store.buckets.keys().next().unwrap();
    let data = store.buckets[&object].clone();
    // Cut or altered anywhere, a bucket may only decode to something a search
    // can use without panicking.
    for at in 0..data.len() {
        store.buckets.insert(object, data[..at].to_vec());
        assert!(try_load(&store).await.is_err(), "cut at {at}");
        for flip in [0x01, 0x80, 0xff] {
            let mut altered = data.clone();
            altered[at] ^= flip;
            store.buckets.insert(object, altered);
            if let Ok(index) = try_load(&store).await {
                index.search("fox lazy dog", 10, None);
                index.search_advanced("quick AND NOT dog", 10, None);
                index.purge_ids(&BTreeSet::from([1, 2, 3, 4]), 0);
            }
        }
    }
    store.buckets.remove(&object);
    let missing = try_load(&store).await.err().unwrap();
    assert!(missing.to_string().contains("missing referenced bucket 0"));
}

#[test]
fn a_corrupt_legacy_watermark_is_rejected() {
    let store = legacy_store(&[], BM25Stats::default(), false);
    let mut root: BTreeMap<String, BM25Metadata> = cbor2::from_slice(&store.metadata).unwrap();
    let mut metadata = root.remove("metadata").unwrap();
    metadata.stats.max_bucket_id = MAX_BUCKET_ID + 1;
    #[derive(Serialize)]
    struct Metadata {
        name: String,
        config: BM25Config,
        stats: BM25Stats,
    }
    let store = MemStore {
        metadata: cbor2::to_vec(&BTreeMap::from([(
            "metadata",
            Metadata {
                name: metadata.name,
                config: metadata.config,
                stats: metadata.stats,
            },
        )]))
        .unwrap(),
        ..Default::default()
    };
    let err = futures::executor::block_on(try_load(&store)).err().unwrap();
    assert!(err.to_string().contains("max_bucket_id"), "{err}");
}

/// The point of the layout: what a flush writes depends on what changed, not
/// on the size of the index or on how common the words are.
#[tokio::test]
async fn a_change_rewrites_only_the_buckets_it_touches() {
    let index = BM25Index::new(
        "write_amplification".to_string(),
        default_tokenizer(),
        small_buckets(1024),
    );
    let text = |id: u64| format!("common words in every document number{id}");
    for id in 0..1_000 {
        index.insert(id, &text(id), 0).unwrap();
    }
    let mut store = MemStore::default();
    flush_to(&index, &mut store, 1).await;
    let count = store.buckets.len();
    assert!(count > 10);
    for data in store.buckets.values() {
        assert!(data.len() < 1024 + 64, "{}", data.len());
    }

    let written = |outcome: &FlushOutcome, before: usize, store: &MemStore| {
        outcome.obsolete.len() + store.buckets.len() - before
    };
    index.insert(1_000, &text(1_000), 2).unwrap();
    let outcome = flush_to(&index, &mut store, 2).await;
    assert_eq!(written(&outcome, count, &store), 1);

    // An update moves the document from its bucket to the newest one.
    let before = store.buckets.len();
    assert!(index.remove(3, &text(3), 3));
    index.insert(3, &text(3), 3).unwrap();
    let outcome = flush_to(&index, &mut store, 3).await;
    assert!(written(&outcome, before, &store) <= 2, "{outcome:?}");
    let reloaded = load_from(&store).await;
    assert_eq!(reloaded.len(), 1_001);
    assert_eq!(found(&reloaded, "number3"), vec![3]);
}

/// Updating one document over and over leaves neither its old slots nor a
/// trail of sparse buckets behind.
#[tokio::test]
async fn repeated_updates_do_not_grow_the_index() {
    let index = BM25Index::new(
        "updates".to_string(),
        default_tokenizer(),
        small_buckets(512),
    );
    for id in 0..60 {
        index
            .insert(id, &format!("filler text {id:04}"), 0)
            .unwrap();
    }
    let mut store = MemStore::default();
    flush_to(&index, &mut store, 1).await;
    let size = |store: &MemStore| store.buckets.values().map(Vec::len).sum::<usize>();
    let before = size(&store);
    let mut text = "revision 0".to_string();
    index.insert(1_000, &text, 1).unwrap();
    for revision in 1..200 {
        assert!(index.remove(1_000, &text, revision));
        text = format!("revision {revision}");
        index.insert(1_000, &text, revision).unwrap();
        flush_to(&index, &mut store, revision).await;
        let state = index.state.read();
        for bucket in state.buckets.values() {
            assert_eq!(bucket.live, bucket.ids.len());
            assert_eq!(bucket.size, bucket.encode().len());
        }
    }
    assert!(size(&store) < before + 64, "{} -> {}", before, size(&store));
    let reloaded = load_from(&store).await;
    assert_eq!(found(&reloaded, "revision"), vec![1_000]);
    assert_eq!(found(&reloaded, "199"), vec![1_000]);
    assert_eq!(found(&reloaded, "filler").len(), 60);
}

/// Buckets whose documents are all gone leave the manifest, and an index can
/// become empty and be used again.
#[tokio::test]
async fn emptied_buckets_leave_the_store() {
    let index = BM25Index::new("empty".to_string(), default_tokenizer(), small_buckets(64));
    for id in 0..20 {
        index.insert(id, &format!("shared word{id:03}"), 0).unwrap();
    }
    let mut store = MemStore::default();
    flush_to(&index, &mut store, 1).await;
    assert!(store.buckets.len() > 3);

    assert_eq!(index.purge_ids(&(0..19).collect(), 2), 19);
    flush_to(&index, &mut store, 2).await;
    assert_eq!(store.buckets.len(), 1);
    assert!(index.remove(19, "nothing of the original text", 3));
    let outcome = flush_to(&index, &mut store, 3).await;
    assert_eq!(outcome.obsolete.len(), 1);
    assert!(store.buckets.is_empty());

    let reloaded = load_from(&store).await;
    assert!(reloaded.is_empty());
    assert_eq!(reloaded.stats().avg_doc_tokens, 0.0);
    assert!(reloaded.search("shared", 10, None).is_empty());
    reloaded.insert(5, "shared again", 4).unwrap();
    flush_to(&reloaded, &mut store, 4).await;
    assert_eq!(found(&load_from(&store).await, "shared"), vec![5]);
}

/// Compaction joins neighbours, commits like any other change, and finds
/// nothing to do afterwards.
#[tokio::test]
async fn compaction_joins_buckets_and_reports_the_old_objects() {
    let index = BM25Index::new(
        "compact".to_string(),
        default_tokenizer(),
        small_buckets(64),
    );
    for (id, text) in LEGACY_DOCS {
        index.insert(id, text, 0).unwrap();
    }
    let mut store = MemStore::default();
    flush_to(&index, &mut store, 1).await;
    assert!(store.buckets.len() > 3);
    let old_objects: BTreeSet<BucketObject> = store.buckets.keys().copied().collect();

    let mut roomy = load_from(&store).await;
    roomy.config.bucket_overload_size = 1 << 20;
    let hits = roomy.search("quick lazy fox", 10, None);
    let scope = roomy.prepare_scope(&[3, 7, 12]);
    let scoped = roomy.search_prepared_by("the fox", 10, None, &scope, compare_scored_docs);
    assert_eq!(roomy.compact_buckets(), (old_objects.len(), 1));
    assert_eq!(roomy.search("quick lazy fox", 10, None), hits);
    // The documents moved, and the prepared scope follows them.
    assert_eq!(
        roomy.search_prepared_by("the fox", 10, None, &scope, compare_scored_docs),
        scoped
    );
    let outcome = flush_to(&roomy, &mut store, 2).await;
    assert_eq!(BTreeSet::from_iter(outcome.obsolete), old_objects);
    assert_eq!(roomy.compact_buckets(), (1, 1));
    assert!(!roomy.has_pending_flush());
    assert_eq!(
        load_from(&store).await.search("quick lazy fox", 10, None),
        hits
    );
}

fn assert_matches_reference(purged: &BM25Index<TokenizerChain>, survivors: &[u64]) {
    let reference = BM25Index::new("reference".to_string(), default_tokenizer(), None);
    for (id, text) in PURGE_DOCS {
        if survivors.contains(&id) {
            reference.insert(id, text, 1).unwrap();
        } else {
            assert_eq!(purged.get_doc_tokens(id), None);
        }
    }
    assert_eq!(purged.len(), survivors.len());
    assert_eq!(
        purged.stats().avg_doc_tokens,
        reference.stats().avg_doc_tokens
    );
    for word in PURGE_DOCS.iter().flat_map(|(_, text)| text.split(' ')) {
        assert_eq!(
            purged.search(word, 10, None),
            reference.search(word, 10, None),
            "{word}"
        );
    }
}

/// `purge_ids` removes documents whose text is lost, exactly like `remove`
/// would, and touches no other bucket.
#[tokio::test]
async fn purge_ids_equals_never_having_indexed_the_documents() {
    for limit in [64, 1 << 20] {
        let index = BM25Index::new(
            "purge".to_string(),
            default_tokenizer(),
            small_buckets(limit),
        );
        for (id, text) in PURGE_DOCS {
            index.insert(id, text, 1).unwrap();
        }
        let mut store = MemStore::default();
        flush_to(&index, &mut store, 10).await;
        let before = store.buckets.clone();

        assert_eq!(index.purge_ids(&BTreeSet::from([2, 4, 99]), 42), 2);
        assert_eq!(index.purge_ids(&BTreeSet::from([2, 4]), 43), 0);
        assert_eq!(index.stats().last_deleted, 42);
        assert_eq!(index.stats().delete_count, 2);
        assert_matches_reference(&index, &[1, 3, 5, 6]);

        flush_to(&index, &mut store, 100).await;
        let kept = before
            .keys()
            .filter(|object| store.buckets.contains_key(object));
        assert_eq!(kept.count() > 0, limit == 64);
        assert_matches_reference(&load_from(&store).await, &[1, 3, 5, 6]);
    }
}

/// A lone NOT is evaluated over the whole index, whatever its size.
#[test]
fn a_complement_of_the_whole_index_is_not_limited() {
    let index = BM25Index::new("complement".to_string(), default_tokenizer(), None);
    for id in 0..12_000u64 {
        let text = if id % 1_000 == 7 { "rare" } else { "common" };
        index.insert(id, text, 0).unwrap();
    }
    let hits = index.try_search_advanced("NOT common", 100, None).unwrap();
    let expected: Vec<(u64, f32)> = (0..12).map(|n| (n * 1_000 + 7, 0.0)).collect();
    assert_eq!(hits, expected);
    let hits = index.try_search_advanced("rare OR NOT rare", usize::MAX, None);
    assert_eq!(hits.unwrap().len(), 12_000);
}

/// Tokenizing happens before the index is locked: it takes most of the time
/// of a write, and searches should not wait for it.
#[test]
fn writes_and_scoped_searches_tokenize_before_locking_the_index() {
    #[derive(Clone)]
    struct Probe(TokenizerChain, Arc<RwLock<Option<Arc<BM25Index<Probe>>>>>);
    impl Tokenizer for Probe {
        type TokenStream<'a> = BoxTokenStream<'a>;
        fn token_stream<'a>(&'a mut self, text: &'a str) -> Self::TokenStream<'a> {
            if let Some(index) = self.1.read().as_ref() {
                assert!(index.state.try_write().is_some());
                if text == "alpha beta" {
                    assert_eq!(index.purge_ids(&BTreeSet::from([2]), 1), 1);
                }
            }
            self.0.token_stream(text)
        }
    }
    let slot = Arc::new(RwLock::new(None));
    let tokenizer = Probe(default_tokenizer(), slot.clone());
    let index = Arc::new(BM25Index::new("probe".to_string(), tokenizer, None));
    *slot.write() = Some(index.clone());
    index.insert(1, "alpha", 0).unwrap();
    assert_eq!(index.search("alpha", 10, None).len(), 1);
    // Removing 2 during tokenization must affect both hits and corpus statistics.
    index.insert(2, "beta", 0).unwrap();
    let hits = index.search_scoped("alpha beta", 10, None, &[1, 2]);
    assert_eq!(hits, index.search("alpha", 10, None));
    assert!(index.remove(1, "alpha", 0));
    *slot.write() = None;
}

/// Removed slots must not inflate a bucket's measured size during repacking:
/// both `compact_buckets` and `flush` must merge sparse buckets in one pass.
#[tokio::test]
async fn repack_ignores_dead_slots_when_merging_buckets() {
    let limit = 512;
    let build = |flush_pad_removal: bool| async move {
        let index = BM25Index::new(
            "dead_slot_repack".to_string(),
            default_tokenizer(),
            small_buckets(limit),
        );
        // Fill bucket 0 to ~428 encoded bytes (leaving ~84 bytes of headroom):
        // flush once halfway so the exact encoded size replaces the estimate.
        let mut next_id = 0u64;
        let mut store = MemStore::default();
        for batch in [14, 3] {
            for _ in 0..batch {
                index
                    .insert(next_id, &format!("alpha{next_id:04} beta{next_id:04}"), 0)
                    .unwrap();
                next_id += 1;
            }
            flush_to(&index, &mut store, 1).await;
        }
        assert_eq!(store.buckets.len(), 1);
        let b0_size = store.buckets.values().next().unwrap().len();
        assert!(b0_size > 400 && b0_size < limit - 50, "b0_size={b0_size}");

        // Push bucket 0 over `limit` with one removable doc so the next inserts
        // open bucket 1.
        let pad_id = next_id;
        next_id += 1;
        let pad_text = "padding01 padding02 padding03 padding04 padding05 padding06 padding07 padding08 padding09 padding10";
        index.insert(pad_id, pad_text, 0).unwrap();

        let b1_start = next_id;
        for _ in 0..80 {
            index.insert(next_id, "common", 0).unwrap();
            next_id += 1;
        }
        let survivor = next_id - 1;
        flush_to(&index, &mut store, 2).await;
        assert_eq!(store.buckets.len(), 2);

        // Free ~100 bytes in bucket 0 so bucket 1's single survivor fits, while
        // bucket 1's 79 dead headers (~160 bytes) would overflow `limit`.
        assert!(index.remove(pad_id, pad_text, 3));
        if flush_pad_removal {
            flush_to(&index, &mut store, 4).await;
            assert_eq!(store.buckets.len(), 2);
        }
        let dead: BTreeSet<u64> = (b1_start..survivor).collect();
        assert_eq!(index.purge_ids(&dead, 5), dead.len());
        (index, store, survivor)
    };

    // Case 1: clean bucket 0 + sparse dirty bucket 1 -> one `compact_buckets`
    // call merges them and repeating it is a no-op.
    let (index, mut store, survivor) = build(true).await;
    assert_eq!(index.compact_buckets(), (2, 1));
    assert_eq!(index.compact_buckets(), (1, 1));
    assert_eq!(found(&index, "common"), vec![survivor]);
    flush_to(&index, &mut store, 6).await;
    assert_eq!(store.buckets.len(), 1);
    assert_eq!(found(&load_from(&store).await, "common"), vec![survivor]);

    // Case 2: two dirty buckets after bulk deletions -> one `flush` merges
    // them into a single bucket.
    let (index, mut store, survivor) = build(false).await;
    flush_to(&index, &mut store, 6).await;
    assert_eq!(store.buckets.len(), 1);
    assert_eq!(found(&load_from(&store).await, "common"), vec![survivor]);
}

/// A pre-0.15 index whose legacy buckets hold no live documents (for example,
/// a v0.14 index after all documents were removed) must still flush to retire
/// the old bucket objects from the manifest.
#[tokio::test]
async fn empty_legacy_buckets_are_retired_on_flush() {
    let empty_bucket = LegacyBucket {
        postings: FxHashMap::default(),
        doc_tokens: FxHashMap::from_iter([(99, 3)]),
    };
    let stats = BM25Stats {
        version: 5,
        ..Default::default()
    };
    for manifest in [true, false] {
        let mut store = legacy_store(std::slice::from_ref(&empty_bucket), stats.clone(), manifest);
        let old_objects: BTreeSet<BucketObject> = store.buckets.keys().copied().collect();
        assert_eq!(old_objects.len(), 1);

        let converted = load_from(&store).await;
        assert!(converted.is_empty());
        assert!(converted.has_pending_flush());

        let outcome = flush_to(&converted, &mut store, 10).await;
        assert!(outcome.saved);
        assert_eq!(BTreeSet::from_iter(outcome.obsolete), old_objects);
        assert!(store.buckets.is_empty());
        assert!(!converted.has_pending_flush());

        let reloaded = load_from(&store).await;
        assert!(reloaded.is_empty());
        assert!(!reloaded.has_pending_flush());
    }
}

/// If a caller violates the concurrency contract and mutates a bucket during a
/// flush, `encode_bucket` must reject the version mismatch rather than writing
/// a bucket with uncompacted removed slots.
#[tokio::test]
async fn flush_rejects_bucket_mutated_during_write() {
    let index = BM25Index::new(
        "mutated_during_flush".to_string(),
        default_tokenizer(),
        small_buckets(64),
    );
    let mut id = 0u64;
    while index.stats().max_bucket_id == 0 {
        index.insert(id, &format!("alpha word{id:03}"), 0).unwrap();
        id += 1;
    }
    let second_bucket_doc = id;
    index
        .insert(second_bucket_doc, "beta gamma delta", 0)
        .unwrap();

    let mut mutated = false;
    let err = index
        .flush_with(
            1,
            1,
            |_| async { panic!("metadata must not commit after concurrent mutation") },
            |object, _| {
                if !mutated && object.bucket_id == 0 {
                    mutated = true;
                    assert!(index.remove(second_bucket_doc, "beta gamma delta", 2));
                }
                std::future::ready(Ok(()))
            },
        )
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("bucket changed during flush"),
        "{err}"
    );
}

#[test]
fn search_and_short_circuit_and_scoped_zero_top_k() {
    let index = create_test_index();
    assert!(index.search_scoped("fox", 0, None, &[1, 2]).is_empty());
    assert!(index.search_scoped("fox", 10, None, &[]).is_empty());
    assert_eq!(index.stats().search_count, 0);

    // Multi-clause AND where an intermediate clause empties the intersection.
    assert!(
        index
            .search_advanced("quick AND sleeps AND lazy", 10, None)
            .is_empty()
    );
    assert!(
        index
            .search_advanced("quick AND absent AND lazy", 10, None)
            .is_empty()
    );
    assert_eq!(found(&index, "fox"), vec![1, 2, 4]);
    assert!(
        index
            .try_search_in_ids("fox", 10, None, &[999], false)
            .unwrap()
            .is_empty()
    );
}
