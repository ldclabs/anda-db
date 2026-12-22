//! Small objects live inside their metadata document; larger ones get a
//! payload file next to their key's siblings instead of a directory.

use anda_object_store::{
    EncryptedStoreBuilder, FaultKind, FaultOp, FaultRule, FaultStore, MetaStoreBuilder,
    MetadataLimits,
};
use bytes::Bytes;
use futures::TryStreamExt;
use object_store::{local::LocalFileSystem, memory::InMemory, path::Path, *};
use std::{sync::Arc, time::Duration};

const LIMIT: usize = 16 * 1024;
const SMALL: &[u8] = b"a small document";

type Backend = Arc<dyn ObjectStore>;

/// Both wrappers with default settings over the same backend.
fn open<T: ObjectStore + Clone>(backend: &T, encrypted: bool) -> Backend {
    if encrypted {
        Arc::new(EncryptedStoreBuilder::with_secret(backend.clone(), 100, [7; 32]).build())
    } else {
        Arc::new(MetaStoreBuilder::new(backend.clone(), 100).build())
    }
}

async fn paths(backend: &impl ObjectStore, prefix: &str) -> Vec<String> {
    let mut paths: Vec<_> = backend
        .list(Some(&Path::from(prefix)))
        .map_ok(|meta| meta.location.to_string())
        .try_collect()
        .await
        .unwrap();
    paths.sort();
    paths
}

async fn read(store: &impl ObjectStore, path: &Path) -> Bytes {
    store.get(path).await.unwrap().bytes().await.unwrap()
}

#[tokio::test]
async fn a_small_object_costs_one_backend_request_per_mutation() {
    for encrypted in [false, true] {
        let (fault, handle) = FaultStore::wrap(InMemory::new());
        let backend = Arc::new(fault);
        let store = open(&backend, encrypted);
        let path = Path::from("db/doc");
        for value in [&b"v1"[..], b"v2"] {
            let put = Bytes::from_static(value);
            store.put(&path, put.clone().into()).await.unwrap();
            assert_eq!(read(&store, &path).await, put);
            assert_eq!(read(&open(&backend, encrypted), &path).await, put);
        }
        store.delete(&path).await.unwrap();
        let log = handle.mutation_log();
        let meta = "meta/db/doc".to_string();
        assert_eq!(
            log,
            [
                (FaultOp::Put, meta.clone()),
                (FaultOp::Put, meta.clone()),
                (FaultOp::Delete, meta)
            ]
        );
    }
}

#[tokio::test]
async fn every_read_api_serves_small_objects() {
    let len = SMALL.len() as u64;
    for encrypted in [false, true] {
        let backend = InMemory::new();
        let writer = open(&backend, encrypted);
        let path = Path::from("db/doc");
        // Several segments, as produced by streaming serializers.
        let payload: PutPayload = SMALL.chunks(5).map(Bytes::from_static).collect();
        let put = writer.put(&path, payload).await.unwrap();
        for store in [writer.clone(), open(&backend, encrypted)] {
            let got = store.get(&path).await.unwrap();
            assert_eq!((got.meta.size, got.range.clone()), (len, 0..len));
            assert_eq!(got.meta.e_tag, put.e_tag);
            let modified = got.meta.last_modified;
            assert_eq!(got.bytes().await.unwrap(), SMALL);

            assert_eq!(store.get_range(&path, 2..7).await.unwrap(), SMALL[2..7]);
            assert_eq!(store.get_range(&path, 2..999).await.unwrap(), SMALL[2..]);
            assert!(store.get_range(&path, len..len + 1).await.is_err());
            for (range, expected) in [
                (GetRange::Suffix(8), &SMALL[8..]),
                (GetRange::Offset(3), &SMALL[3..]),
            ] {
                let options = GetOptions {
                    range: Some(range),
                    ..Default::default()
                };
                let got = store.get_opts(&path, options).await.unwrap();
                assert_eq!(got.bytes().await.unwrap(), expected);
            }
            let ranges = store
                .get_ranges(&path, &[4..6, 0..len, 4..6])
                .await
                .unwrap();
            assert_eq!(ranges, [&SMALL[4..6], SMALL, &SMALL[4..6]]);
            let beyond = 0..len + 1;
            assert!(store.get_ranges(&path, &[beyond]).await.is_err());

            let head = store.head(&path).await.unwrap();
            assert_eq!((head.size, head.last_modified), (len, modified));
            assert_eq!(head.e_tag, put.e_tag);
            let listed: Vec<_> = store.list(None).try_collect().await.unwrap();
            assert_eq!(listed, [head]);

            let options = GetOptions {
                if_none_match: put.e_tag.clone(),
                ..Default::default()
            };
            let err = store.get_opts(&path, options).await.unwrap_err();
            assert!(matches!(err, Error::NotModified { .. }), "{err}");
        }

        let empty = Path::from("db/empty");
        writer.put(&empty, Bytes::new().into()).await.unwrap();
        assert!(read(&writer, &empty).await.is_empty());
        assert!(read(&open(&backend, encrypted), &empty).await.is_empty());
        assert!(paths(&backend, "gen").await.is_empty());
    }
}

#[tokio::test]
async fn only_small_objects_without_backend_properties_are_inlined() {
    for encrypted in [false, true] {
        for (len, options, separate) in [
            (LIMIT, PutOptions::default(), false),
            (LIMIT + 1, PutOptions::default(), true),
            (
                10,
                Attributes::from_iter([(Attribute::ContentType, "text/plain")]).into(),
                true,
            ),
            (10, tagged(), true),
        ] {
            let backend = InMemory::new();
            let store = open(&backend, encrypted);
            let path = Path::from("db/doc");
            let value = vec![7; len];
            store
                .put_opts(&path, value.clone().into(), options)
                .await
                .unwrap();
            assert_eq!(read(&store, &path).await, value);
            assert_eq!(read(&open(&backend, encrypted), &path).await, value);
            assert_eq!(paths(&backend, "gen").await.len(), separate as usize);
        }
    }

    // The limit is configurable, and a store reads what others wrote.
    let backend = InMemory::new();
    let path = Path::from("db/doc");
    let off = MetaStoreBuilder::new(backend.clone(), 100)
        .with_inline_limit(0)
        .build();
    off.put(&path, SMALL.into()).await.unwrap();
    assert_eq!(paths(&backend, "gen").await.len(), 1);
    assert_eq!(read(&open(&backend, false), &path).await, SMALL);
    open(&backend, false)
        .put(&path, SMALL.into())
        .await
        .unwrap();
    let off = MetaStoreBuilder::new(backend.clone(), 100)
        .with_inline_limit(0)
        .build();
    assert_eq!(read(&off, &path).await, SMALL);
}

fn tagged() -> PutOptions {
    let mut tags = TagSet::default();
    tags.push("kind", "doc");
    tags.into()
}

#[tokio::test]
async fn tiny_ranges_release_the_inline_buffer() {
    for encrypted in [false, true] {
        let store = open(&InMemory::new(), encrypted);
        let path = Path::from("db/doc");
        store.put(&path, vec![7; LIMIT].into()).await.unwrap();
        let single = store.get_range(&path, 1..2).await.unwrap();
        let ranges = store.get_ranges(&path, &[2..3, 4..5]).await.unwrap();
        for bytes in [single].into_iter().chain(ranges) {
            assert_eq!(bytes.as_ref(), &[7]);
            assert!(bytes.try_into_mut().unwrap().capacity() <= 2);
        }
    }
}

#[tokio::test]
async fn a_small_put_can_use_a_separate_payload_to_fit_the_metadata_budget() {
    for encrypted in [false, true] {
        let backend = InMemory::new();
        let limits = MetadataLimits {
            max_metadata_bytes: if encrypted { 1024 } else { 200 },
            ..Default::default()
        };
        let store: Backend = if encrypted {
            Arc::new(
                EncryptedStoreBuilder::with_secret(backend.clone(), 100, [7; 32])
                    .with_chunk_size(8)
                    .with_metadata_limits(limits)
                    .build(),
            )
        } else {
            Arc::new(
                MetaStoreBuilder::new(backend.clone(), 100)
                    .with_metadata_limits(limits)
                    .build(),
            )
        };
        let path = Path::from("db/doc");
        let value = vec![7; if encrypted { 320 } else { 100 }];
        store.put(&path, value.clone().into()).await.unwrap();
        assert_eq!(paths(&backend, "gen").await.len(), 1);
        assert_eq!(read(&open(&backend, encrypted), &path).await, value);
    }
}

#[tokio::test]
async fn copying_an_inline_source_respects_the_current_limit() {
    for encrypted in [false, true] {
        let backend = InMemory::new();
        let [a, b, c] = ["db/a", "db/b", "db/c"].map(Path::from);
        open(&backend, encrypted)
            .put(&a, SMALL.into())
            .await
            .unwrap();
        let store: Backend = if encrypted {
            Arc::new(
                EncryptedStoreBuilder::with_secret(backend.clone(), 100, [7; 32])
                    .with_inline_limit(0)
                    .build(),
            )
        } else {
            Arc::new(
                MetaStoreBuilder::new(backend.clone(), 100)
                    .with_inline_limit(0)
                    .build(),
            )
        };
        store.copy(&a, &b).await.unwrap();
        store.rename(&a, &c).await.unwrap();
        assert_eq!(paths(&backend, "gen").await.len(), 2);
        let reopened = open(&backend, encrypted);
        for path in [&b, &c] {
            assert_eq!(read(&reopened, path).await, SMALL);
        }
    }
}

#[tokio::test]
async fn an_object_can_grow_and_shrink_across_the_limit() {
    for encrypted in [false, true] {
        let (fault, handle) = FaultStore::wrap(InMemory::new());
        let backend = Arc::new(fault);
        let store = open(&backend, encrypted);
        let path = Path::from("db/doc");
        for len in [LIMIT * 2, 10, LIMIT * 3, LIMIT * 2, 0] {
            let value = vec![len as u8; len];
            store.put(&path, value.clone().into()).await.unwrap();
            assert_eq!(read(&store, &path).await, value);
            assert_eq!(read(&open(&backend, encrypted), &path).await, value);
            let payloads = paths(&backend, "gen").await.len();
            assert_eq!(payloads, (len > LIMIT) as usize);
        }

        // A payload whose cleanup failed belongs to no commit any more, even
        // though its key exists. Garbage collection must recognize that.
        store.put(&path, vec![1; LIMIT * 2].into()).await.unwrap();
        handle.push_rule(FaultRule::fail_once(FaultOp::Delete, "gen/"));
        store.put(&path, SMALL.into()).await.unwrap();
        assert_eq!(paths(&backend, "gen").await.len(), 1);
        tokio::time::sleep(Duration::from_millis(3)).await;
        let deleted = if encrypted {
            let store = EncryptedStoreBuilder::with_secret(backend.clone(), 100, [7; 32]).build();
            store.collect_garbage().await
        } else {
            let store = MetaStoreBuilder::new(backend.clone(), 100).build();
            store.collect_garbage().await
        };
        assert_eq!(deleted.unwrap(), 1);
        assert!(paths(&backend, "gen").await.is_empty());
        assert_eq!(read(&store, &path).await, SMALL);
    }
}

#[tokio::test]
async fn copies_of_small_objects_stay_small() {
    for encrypted in [false, true] {
        let backend = InMemory::new();
        let store = open(&backend, encrypted);
        let [a, b, c] = ["db/a", "db/b", "db/c"].map(Path::from);
        let put = store.put(&a, SMALL.into()).await.unwrap();
        store.copy_if_not_exists(&a, &b).await.unwrap();
        assert_ne!(store.head(&b).await.unwrap().e_tag, put.e_tag);
        for result in [
            store.copy_if_not_exists(&a, &b).await,
            store.rename_if_not_exists(&a, &b).await,
        ] {
            assert!(matches!(result, Err(Error::AlreadyExists { .. })));
        }
        store.rename(&b, &c).await.unwrap();
        let reopened = open(&backend, encrypted);
        for path in [&a, &c] {
            assert_eq!(read(&reopened, path).await, SMALL);
        }
        assert_eq!(paths(&backend, "meta").await, ["meta/db/a", "meta/db/c"]);
        assert!(paths(&backend, "gen").await.is_empty());
    }
}

#[tokio::test]
async fn an_interrupted_put_of_a_small_object_is_all_or_nothing() {
    for encrypted in [false, true] {
        for (kind, expected) in [
            (FaultKind::Crash, &b"old"[..]),
            (FaultKind::ErrorAfter, b"new"),
        ] {
            let inner = Arc::new(InMemory::new());
            let (fault, handle) = FaultStore::wrap(inner.clone());
            let store = open(&Arc::new(fault), encrypted);
            let path = Path::from("db/doc");
            store.put(&path, "old".into()).await.unwrap();
            handle.push_rule(FaultRule {
                op: FaultOp::Put,
                path_contains: None,
                skip: 0,
                times: 1,
                kind,
            });
            assert!(store.put(&path, "new".into()).await.is_err());
            handle.reset();
            assert_eq!(read(&store, &path).await, expected);
            assert_eq!(read(&open(&inner, encrypted), &path).await, expected);
        }
    }
}

#[tokio::test]
async fn an_encrypted_small_object_is_confidential_and_authenticated() {
    let backend = InMemory::new();
    let store = open(&backend, true);
    let path = Path::from("db/doc");
    store.put(&path, SMALL.into()).await.unwrap();
    let meta = Path::from("meta/db/doc");
    let document = read(&backend, &meta).await;
    assert!(!document.windows(5).any(|part| part == &SMALL[..5]));

    // The ciphertext is the last field of the document.
    let mut damaged = document.to_vec();
    *damaged.last_mut().unwrap() ^= 1;
    backend.put(&meta, damaged.into()).await.unwrap();
    let err = open(&backend, true).get(&path).await.unwrap_err();
    assert!(err.to_string().contains("decrypt failed"), "{err}");

    // Neither another key nor another path accepts the document.
    backend.put(&meta, document.clone().into()).await.unwrap();
    let other = Path::from("meta/db/other");
    backend.put(&other, document.into()).await.unwrap();
    let foreign = EncryptedStoreBuilder::with_secret(backend.clone(), 100, [8; 32]).build();
    for result in [
        foreign.get(&path).await,
        open(&backend, true).get(&Path::from("db/other")).await,
    ] {
        let err = result.unwrap_err().to_string();
        assert!(err.contains("metadata authentication failed"), "{err}");
    }
    assert_eq!(read(&open(&backend, true), &path).await, SMALL);
}

#[tokio::test]
async fn deleted_keys_leave_no_directories_behind() {
    fn directories(path: &std::path::Path) -> usize {
        std::fs::read_dir(path)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.is_dir())
            .map(|path| 1 + directories(&path))
            .sum()
    }
    for encrypted in [false, true] {
        for len in [10, LIMIT * 2] {
            let root = tempfile::tempdir().unwrap();
            let local = Arc::new(LocalFileSystem::new_with_prefix(root.path()).unwrap());
            let store = open(&local, encrypted);
            let mut counts = Vec::new();
            for i in 0..20 {
                let path = Path::from(format!("db/docs/{i}.cbor"));
                store.put(&path, vec![7; len].into()).await.unwrap();
                assert_eq!(read(&store, &path).await.len(), len);
                store.delete(&path).await.unwrap();
                counts.push(directories(root.path()));
            }
            assert_eq!(counts, vec![counts[0]; 20]);
        }
    }
}

/// Before 0.15 a payload was `gen/<location>/<generation>`, at any size.
#[tokio::test]
async fn payloads_in_the_old_directory_form_are_read_and_replaced() {
    #[derive(serde::Serialize)]
    struct Document<'a> {
        s: u64,
        e: &'a str,
        g: &'a str,
        m: u64,
    }
    let backend = InMemory::new();
    let path = Path::from("db/1.cbor");
    let generation = "00000198c0000000-0123456789abcdef0123456789abcdef-0000000000000001";
    let payload = Path::from(format!("gen/db/1.cbor/{generation}"));
    let document = Document {
        s: SMALL.len() as u64,
        e: "tag",
        g: generation,
        m: 0x198c0000001,
    };
    backend.put(&payload, SMALL.into()).await.unwrap();
    backend
        .put(
            &Path::from("meta/db/1.cbor"),
            cbor2::to_vec(&document).unwrap().into(),
        )
        .await
        .unwrap();

    let store = MetaStoreBuilder::new(backend.clone(), 100).build();
    assert_eq!(read(&store, &path).await, SMALL);
    assert_eq!(store.collect_garbage().await.unwrap(), 0);
    let copy = Path::from("db/2.cbor");
    store.copy(&path, &copy).await.unwrap();
    assert_eq!(read(&store, &copy).await, SMALL);

    let e_tag = store.head(&path).await.unwrap().e_tag;
    assert_eq!(e_tag.as_deref(), Some("tag"));
    let update = PutMode::Update(UpdateVersion {
        e_tag,
        version: None,
    });
    store
        .put_opts(&path, "replaced".into(), update.into())
        .await
        .unwrap();
    assert_eq!(read(&store, &path).await, "replaced");
    assert!(backend.head(&payload).await.is_err());
}
