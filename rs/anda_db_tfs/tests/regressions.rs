use anda_db_tfs::{
    BM25Config, BM25Error, BM25Index, BoxError, BucketObject, QueryType, Tokenizer,
    default_tokenizer,
};
use futures::executor::block_on;
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, Write},
};
use support::RawTokenizer;

#[path = "../examples/support/atomic_file.rs"]
mod atomic_file;
mod support;

#[derive(Default)]
struct Store {
    metadata: Vec<u8>,
    buckets: BTreeMap<BucketObject, Vec<u8>>,
}

fn save<T: Tokenizer>(index: &BM25Index<T>, store: &mut Store) {
    let mut metadata = Vec::new();
    let out = block_on(index.flush(&mut metadata, 1, |key, data| {
        store.buckets.insert(key, data);
        std::future::ready(Ok(()))
    }))
    .unwrap();
    if out.saved {
        store.metadata = metadata;
        for key in out.obsolete {
            store.buckets.remove(&key);
        }
    }
}

fn load<T: Tokenizer>(tokenizer: T, store: &Store) -> Result<BM25Index<T>, BM25Error> {
    block_on(BM25Index::load_all(
        tokenizer,
        store.metadata.as_slice(),
        4,
        |key| std::future::ready(Ok(store.buckets.get(&key).cloned())),
    ))
}

fn ids(hits: Vec<(u64, f32)>) -> BTreeSet<u64> {
    hits.into_iter().map(|(id, _)| id).collect()
}

#[test]
fn boolean_operands_preserve_tokenizer_semantics() {
    let index = BM25Index::new("raw".into(), RawTokenizer, None);
    for (id, text) in [(1, "Rust"), (2, "alpha"), (3, "beta"), (4, "alpha beta")] {
        index.insert(id, text, 0).unwrap();
    }
    assert_eq!(
        index.search("Rust", 10, None),
        index.search_advanced("Rust", 10, None)
    );
    assert_eq!(
        ids(index.search_advanced("alpha OR beta", 10, None)),
        BTreeSet::from([2, 3])
    );
    assert_eq!(
        ids(index.search_advanced("Rust AND NOT alpha", 10, None)),
        BTreeSet::from([1])
    );
    assert_eq!(
        ids(index.search_advanced("NOT Rust", 10, None)),
        BTreeSet::from([2, 3, 4])
    );
}

#[test]
fn mixed_or_grouping_preserves_scores_and_ranking() {
    let index = BM25Index::new("or-grouping".into(), default_tokenizer(), None);
    for (id, text) in [(1, "run"), (2, "beta gamma"), (3, "run beta gamma")] {
        index.insert(id, text, 0).unwrap();
    }
    let expected = index.search_advanced("run OR (beta AND gamma)", 10, None);
    for query in [
        "run OR run OR (beta AND gamma)",
        "(run OR run) OR (beta AND gamma)",
        "run OR (run OR (beta AND gamma))",
        "(beta AND gamma) OR (run OR run)",
        "running OR runs OR (beta AND gamma)",
    ] {
        assert_eq!(index.search_advanced(query, 10, None), expected, "{query}");
        assert_eq!(
            index
                .try_search_in_ids(query, 10, None, &[1, 2], true)
                .unwrap(),
            expected
                .iter()
                .copied()
                .filter(|(id, _)| *id != 3)
                .collect::<Vec<_>>(),
            "{query}",
        );
    }
}

#[test]
fn compaction_is_stable_across_bucket_id_widths_and_reload() {
    for (count, limit) in [(1000, 64), (1000, 512), (20_000, 8192)] {
        let index = BM25Index::new(
            "stable-compaction".into(),
            default_tokenizer(),
            Some(BM25Config {
                bucket_overload_size: limit,
                ..Default::default()
            }),
        );
        for id in 0..count {
            index
                .insert(id, &format!("term{id:06} common group{:03}", id % 100), 0)
                .unwrap();
        }
        assert!(index.stats().max_bucket_id >= if limit == 64 { 256 } else { 15 });
        let hits = index.search("common term000099", 10, None);
        let mut store = Store::default();
        save(&index, &mut store);
        index.compact_buckets();
        save(&index, &mut store);
        let version = index.stats().version;
        for _ in 0..3 {
            let (before, after) = index.compact_buckets();
            assert_eq!(before, after);
            assert_eq!(index.stats().version, version);
            assert!(!index.has_pending_flush());
            let outcome = block_on(index.flush_with(
                2,
                4,
                |_| async { panic!("unchanged compaction committed metadata") },
                |_, _| async { panic!("unchanged compaction uploaded a bucket") },
            ));
            assert!(!outcome.unwrap().saved);
        }
        let loaded = load(default_tokenizer(), &store).unwrap();
        assert_eq!(loaded.search("common term000099", 10, None), hits);
        loaded.compact_buckets();
        assert!(!loaded.has_pending_flush());
        assert_eq!(loaded.stats().version, version);
    }
}

#[test]
fn guarded_parser_never_silently_changes_negation() {
    for parentheses in 0..=64 {
        for negations in 0..=65 {
            let input = format!(
                "{}{}fox{}",
                "(".repeat(parentheses),
                "NOT ".repeat(negations),
                ")".repeat(parentheses)
            );
            let parsed = QueryType::try_parse(&input);
            if parentheses + negations > 64 {
                assert!(parsed.is_err(), "{input}");
            } else {
                let mut expected = QueryType::Term("fox".into());
                for _ in 0..negations {
                    expected = QueryType::Not(Box::new(expected));
                }
                assert_eq!(parsed.unwrap(), expected, "{input}");
            }
        }
    }
}

struct FailingWriter;
impl Write for FailingWriter {
    fn write(&mut self, _: &[u8]) -> io::Result<usize> {
        Err(io::Error::other("injected storage failure"))
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn buffered_failure_preserves_dirty_state_and_can_retry() {
    let index = BM25Index::new("buffered".into(), RawTokenizer, None);
    index.insert(1, "alpha", 0).unwrap();
    let out = block_on(index.flush(
        io::BufWriter::with_capacity(65536, FailingWriter),
        1,
        |_, _| std::future::ready(Ok(())),
    ));
    assert!(out.is_err());
    assert!(index.has_pending_flush());
    let mut store = Store::default();
    save(&index, &mut store);
    let loaded = load(RawTokenizer, &store).unwrap();
    assert_eq!(loaded.len(), 1);
}

#[test]
fn candidate_scoring_keeps_global_idf_and_nested_boolean_semantics() {
    let index = BM25Index::new("candidate".into(), default_tokenizer(), None);
    for id in 0..200 {
        let text = format!(
            "common {} {}",
            if id % 17 == 0 { "rare rare" } else { "normal" },
            if id % 3 == 0 { "blue" } else { "red" }
        );
        index.insert(id, &text, 0).unwrap();
    }
    let common: BTreeMap<_, _> = index.search("common", 300, None).into_iter().collect();
    let rare: BTreeMap<_, _> = index.search("rare", 300, None).into_iter().collect();
    let matched = index.search_advanced("common AND rare", 300, None);
    assert_eq!(matched.len(), rare.len());
    for (id, score) in matched {
        assert!((score - common[&id] - rare[&id]).abs() < 1e-5);
    }
    for (query, expected) in [
        (
            "common AND NOT (blue OR NOT rare)",
            (0..200).filter(|id| id % 3 != 0 && id % 17 == 0).collect(),
        ),
        (
            "(rare OR blue) AND NOT NOT red",
            (0..200)
                .filter(|id| (id % 17 == 0 || id % 3 == 0) && id % 3 != 0)
                .collect(),
        ),
        (
            "NOT (rare AND NOT blue)",
            (0..200).filter(|id| id % 17 != 0 || id % 3 == 0).collect(),
        ),
    ] {
        assert_eq!(
            ids(index.search_advanced(query, 300, None)),
            expected,
            "{query}"
        );
    }
}

#[test]
fn atomic_file_adapter_preserves_metadata_on_noop_and_bucket_failure() {
    let dir = std::env::temp_dir().join(format!("tfs-file-regression-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("metadata.cbor");
    let index = BM25Index::new("file".into(), RawTokenizer, None);
    index.insert(1, "alpha", 0).unwrap();
    let mut store = Store::default();
    save(&index, &mut store);
    atomic_file::write_atomic(&path, &store.metadata).unwrap();
    let metadata = |data: Vec<u8>| {
        std::future::ready(atomic_file::write_atomic(&path, &data).map_err(Into::into))
    };
    assert!(
        !block_on(index.flush_with(2, 4, metadata, |_, _| std::future::ready(Ok(()))))
            .unwrap()
            .saved
    );
    assert_eq!(std::fs::read(&path).unwrap(), store.metadata);
    index.insert(2, "beta", 3).unwrap();
    let failure = block_on(index.flush_with(4, 4, metadata, |_, _| {
        std::future::ready(Err::<(), BoxError>("bucket failure".into()))
    }));
    assert!(failure.is_err());
    assert_eq!(std::fs::read(&path).unwrap(), store.metadata);
    std::fs::remove_dir_all(dir).unwrap();
}
