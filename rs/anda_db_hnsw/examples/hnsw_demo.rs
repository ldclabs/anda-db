//! Single-writer demo: stores an index in a directory, with atomic commits.
//! Optional first argument: a fresh directory. Default: a new temporary directory.
use anda_db_hnsw::{BoxError, HnswConfig, HnswIndex, HnswObject};
use anda_object_store::MetaStoreBuilder;
use object_store::{
    ObjectStore, ObjectStoreExt, PutMode, PutOptions, UpdateVersion, local::LocalFileSystem,
    path::Path as ObjectPath,
};
use rand::{RngExt, SeedableRng};
use std::{
    path::PathBuf,
    sync::Arc,
    time::{Instant, SystemTime, UNIX_EPOCH},
};

const METADATA: &str = "metadata.cbor";

fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock")
        .as_millis() as u64
}

/// The generation is part of the name, so a committed object never changes.
fn path(object: HnswObject) -> ObjectPath {
    ObjectPath::from(match object {
        HnswObject::Vectors {
            segment,
            generation,
        } => format!("vectors_{segment}_{generation}.cbor"),
        HnswObject::Links { part, generation } => format!("links_{part}_{generation}.cbor"),
        HnswObject::LegacyIds => "ids.cbor".to_string(),
        HnswObject::LegacyNode { id } => format!("node_{id}.cbor"),
    })
}

/// Flushes the index and returns whether there was something to write.
/// `version` protects the metadata write. Segment uploads happen first,
/// so the caller must ensure there is only one writer.
async fn save(
    index: &HnswIndex,
    store: &dyn ObjectStore,
    version: &mut Option<UpdateVersion>,
) -> Result<bool, BoxError> {
    let outcome = index
        .flush_with(
            unix_ms(),
            HnswIndex::DEFAULT_CONCURRENCY,
            async |data| {
                let mode = version.clone().map_or(PutMode::Create, PutMode::Update);
                let options = PutOptions::from(mode);
                let result = store
                    .put_opts(&METADATA.into(), data.into(), options)
                    .await?;
                *version = Some(UpdateVersion {
                    e_tag: result.e_tag,
                    version: result.version,
                });
                Ok(())
            },
            async |object, data| {
                store.put(&path(object), data.into()).await?;
                Ok(())
            },
        )
        .await?;
    for object in outcome.obsolete {
        store.delete(&path(object)).await?;
    }
    Ok(outcome.saved)
}

async fn load(store: &dyn ObjectStore) -> Result<HnswIndex, BoxError> {
    let metadata = store.get(&METADATA.into()).await?.bytes().await?;
    let concurrency = HnswIndex::DEFAULT_CONCURRENCY;
    let index = HnswIndex::load_all(&metadata[..], concurrency, async |object| {
        match store.get(&path(object)).await {
            Ok(result) => Ok(Some(result.bytes().await?.to_vec())),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(error) => Err(error.into()),
        }
    });
    Ok(index.await?)
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    structured_logger::Builder::new().init();
    let dir = std::env::args_os()
        .nth(1)
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            std::env::temp_dir().join(format!(
                "anda_hnsw_demo_{}_{}",
                std::process::id(),
                unix_ms()
            ))
        });
    tokio::fs::create_dir_all(&dir).await?;
    if std::fs::read_dir(&dir)?.next().transpose()?.is_some() {
        return Err("The demo requires a fresh directory; existing data was left untouched".into());
    }
    let local = LocalFileSystem::new_with_prefix(&dir)?.with_fsync(true);
    let store: Arc<dyn ObjectStore> = Arc::new(MetaStoreBuilder::new(local, 10_000).build());
    let mut version = None;
    const DIM: usize = 384;
    const N: u64 = 1000;
    let index = HnswIndex::try_new_seeded(
        "demo".into(),
        Some(HnswConfig {
            dimension: DIM,
            // Builds a graph that a thousand vectors do not need.
            graph_threshold: 0,
            ..Default::default()
        }),
        42,
    )?;
    let mut random = rand::rngs::StdRng::seed_from_u64(42);
    let start = Instant::now();
    for id in 0..N {
        let vector = (0..DIM).map(|_| random.random::<f32>()).collect();
        index.insert_f32(id, vector, unix_ms())?;
    }
    println!("Inserted {N} vectors in {:?}", start.elapsed());
    assert!(save(&index, &store, &mut version).await?);

    for id in (0..N).step_by(10) {
        assert!(index.remove(id, unix_ms()));
    }
    assert!(save(&index, &store, &mut version).await?);
    assert!(!save(&index, &store, &mut version).await?);

    let loaded = load(&store).await?;
    assert_eq!(loaded.len(), 900);
    let query: Vec<f32> = (0..DIM).map(|_| random.random::<f32>()).collect();
    let results = loaded.search_f32(&query, 10)?;
    assert!(results.iter().all(|(id, _)| id % 10 != 0));
    println!(
        "Reloaded {} vectors; query returned {} hits. Files: {}",
        loaded.len(),
        results.len(),
        dir.display()
    );
    Ok(())
}
