//! Anda DB Server binary: CLI parsing, storage bootstrap, and graceful
//! shutdown. See the crate docs ([`anda_db_server`]) for the API reference.
//!
//! ```bash
//! # In-memory storage (data is lost on exit)
//! cargo run -p anda_db_server
//!
//! # Local filesystem storage
//! cargo run -p anda_db_server -- local --path ./debug/db
//!
//! # S3-compatible storage, configured via AWS_* environment variables
//! cargo run -p anda_db_server -- s3
//!
//! # With API key authentication (this is the admin key; per-database keys
//! # are provisioned at runtime with db.create / db.set_api_key)
//! cargo run -p anda_db_server -- --api-key my-secret local --path ./debug/db
//! ```

use anda_db_server::{AppState, ServerOptions, build_router, state::check_startup_api_key};
use anda_object_store::{GarbageCollectionOptions, MetaStore, MetaStoreBuilder};
use axum::BoxError;
use clap::{Parser, Subcommand};
use object_store::{
    ObjectStore, aws::AmazonS3Builder, local::LocalFileSystem, memory::InMemory, path::Path,
};
use std::{net::SocketAddr, sync::Arc, time::Duration};
use structured_logger::{Builder, async_json::new_writer, get_env_level};
use tokio::signal;
use tokio_util::sync::CancellationToken;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

const APP_NAME: &str = env!("CARGO_PKG_NAME");
const APP_VERSION: &str = env!("CARGO_PKG_VERSION");

#[derive(Parser)]
#[command(author, version, about, long_about = None)]
struct Cli {
    /// Address and port to listen on
    #[clap(long, env = "ADDR", default_value = "127.0.0.1:8080")]
    addr: String,

    /// Admin API key, presented as `Authorization: Bearer <key>`. It
    /// authorizes the root scope and every database; per-database keys are
    /// provisioned at runtime with `db.create` / `db.set_api_key` and require
    /// this key to be set. Required when listening on a non-loopback address
    /// unless --insecure-no-api-key is passed.
    #[clap(long, env = "API_KEY")]
    api_key: Option<String>,

    /// Allow running without API_KEY on a non-loopback address, leaving the
    /// whole RPC API open to anyone who can reach the server (dangerous)
    #[clap(long, env = "INSECURE_NO_API_KEY")]
    insecure_no_api_key: bool,

    /// Name of the primary database (created on first start; also stores
    /// the registry of databases to reopen)
    #[clap(long, env = "PRIMARY_DB", default_value = "anda_db")]
    primary_db: String,

    /// Background flush interval in seconds for every open database
    #[clap(long, env = "FLUSH_INTERVAL_SECS", default_value = "30")]
    flush_interval_secs: u64,

    /// Per-request processing timeout in seconds for the RPC endpoints
    #[clap(long, env = "REQUEST_TIMEOUT_SECS", default_value = "300")]
    request_timeout_secs: u64,

    /// Maximum number of non-cancel-safe mutating RPCs executed concurrently
    #[clap(long, env = "MAX_CONCURRENT_MUTATIONS", default_value = "32")]
    max_concurrent_mutations: usize,

    /// Maximum accepted request body size in bytes
    #[clap(long, env = "MAX_BODY_SIZE", default_value = "2097152")]
    max_body_size: usize,

    /// Maximum number of non-primary databases registered on this server.
    /// Each one keeps a permanent background flush task.
    #[clap(long, env = "MAX_DATABASES", default_value = "64")]
    max_databases: usize,

    /// Maximum shared object-cache size in bytes per open database (0 disables caching)
    #[clap(long, env = "CACHE_MAX_BYTES", default_value = "67108864")]
    cache_max_bytes: u64,

    /// Grace period for in-flight RPC drain; a final durable DB close may take longer
    #[clap(long, env = "SHUTDOWN_TIMEOUT_SECS", default_value = "30")]
    shutdown_timeout_secs: u64,

    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Subcommand)]
enum Commands {
    /// In-memory storage; all data is lost when the server exits (default)
    Memory,
    /// Local filesystem storage
    Local {
        /// Path to the database directory
        #[clap(long, env = "LOCAL_DB_PATH", default_value = "./db")]
        path: String,
    },
    /// S3-compatible storage configured via AWS_* environment variables
    /// (AWS_BUCKET, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_ENDPOINT, ...)
    S3,
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    dotenv::dotenv().ok();
    let cli = Cli::parse();

    // Fail fast — before touching storage — when the listener would expose
    // an unauthenticated RPC API (or the API key is an empty string).
    let addr: SocketAddr = cli.addr.parse()?;
    check_startup_api_key(cli.api_key.as_deref(), &addr, cli.insecure_no_api_key)?;

    // Acquire the listener before opening any writer or starting flush tasks.
    // Each database namespace must have exactly one live writer process.
    let listener = tokio::net::TcpListener::bind(addr).await?;

    Builder::with_level(&get_env_level().to_string())
        .with_target_writer("*", new_writer(tokio::io::stdout()))
        .init();

    let mut local = None;
    let object_store: Arc<dyn ObjectStore> = match cli.command {
        None | Some(Commands::Memory) => Arc::new(InMemory::new()),
        Some(Commands::Local { path }) => {
            std::fs::create_dir_all(&path)?;
            let store = LocalFileSystem::new_with_prefix(path)?.with_fsync(true);
            // The local filesystem backend needs the metadata wrapper for
            // conditional-put support used by the storage layer.
            let store = MetaStoreBuilder::new(store, 100_000).build();
            local = Some(store.clone());
            Arc::new(store)
        }
        Some(Commands::S3) => Arc::new(AmazonS3Builder::from_env().build()?),
    };

    let state = AppState::connect(
        object_store,
        ServerOptions {
            name: APP_NAME.to_string(),
            version: APP_VERSION.to_string(),
            primary_db: cli.primary_db,
            api_key: cli.api_key,
            flush_interval: Duration::from_secs(cli.flush_interval_secs.max(1)),
            request_timeout: Duration::from_secs(cli.request_timeout_secs.max(1)),
            max_concurrent_mutations: cli.max_concurrent_mutations.max(1),
            shutdown_timeout: Duration::from_secs(cli.shutdown_timeout_secs.max(1)),
            max_body_size: cli.max_body_size.max(1024),
            max_databases: cli.max_databases.max(1),
            storage: anda_db::storage::StorageConfig {
                cache_max_bytes: Some(cli.cache_max_bytes),
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .await
    .map_err(|err| err.message)?;

    // A termination signal cancels the token; graceful shutdown then drains
    // in-flight connections, bounded by `shutdown_timeout_secs` so a hung
    // client cannot keep the process alive forever.
    let shutdown = CancellationToken::new();
    let gc_task = local.map(|store| {
        let cancel = shutdown.clone();
        let state = state.clone();
        tokio::spawn(async move {
            tokio::select! {
                _ = cancel.cancelled() => {}
                _ = collect_garbage(store, &state) => {}
            }
        })
    });

    let app = build_router(state.clone());
    log::warn!("{APP_NAME}@{APP_VERSION} listening on {addr:?}");

    tokio::spawn({
        let shutdown = shutdown.clone();
        let state = state.clone();
        async move {
            shutdown_signal().await;
            // Close RPC admission before notifying axum. Requests that were
            // already admitted are either cancel-safe reads (cancelled here)
            // or tracked mutations drained by `AppState::shutdown`.
            state.begin_shutdown();
            shutdown.cancel();
        }
    });

    let drain = Duration::from_secs(cli.shutdown_timeout_secs.max(1));
    let serve = axum::serve(listener, app).with_graceful_shutdown({
        let shutdown = shutdown.clone();
        async move { shutdown.cancelled().await }
    });
    let result = tokio::select! {
        result = serve => result,
        _ = async {
            shutdown.cancelled().await;
            tokio::time::sleep(drain).await;
        } => {
            log::warn!("graceful shutdown drain deadline exceeded, closing now");
            Ok(())
        }
    };

    // Stop background garbage collection before final flush/close, including
    // when the server loop exits with an error without a termination signal.
    shutdown.cancel();
    if let Some(task) = gc_task {
        let _ = task.await;
    }

    // Drain tracked mutations, then flush and close every open database even
    // when the server loop returned an error. `shutdown` enforces its own
    // mutation-drain deadline. If it expires, shutdown uses an explicit
    // crash-style task abort and skips the final database flush.
    state.shutdown().await.map_err(|err| err.message)?;
    result?;
    Ok(())
}

/// Only open databases share this writer's in-flight payload registry.
async fn collect_garbage(store: MetaStore<impl ObjectStore>, state: &AppState) {
    for name in state.db_names().await {
        let options = GarbageCollectionOptions {
            prefix: Some(Path::from(name.as_str())),
            ..Default::default()
        };
        match store.collect_garbage_with_options(options).await {
            Ok(0) => {}
            Ok(n) => log::info!("deleted {n} unreferenced payload files in {name}"),
            Err(err) => log::warn!("failed to collect storage garbage in {name}: {err}"),
        }
    }
}

/// Resolves when SIGINT (Ctrl+C) or SIGTERM is received.
async fn shutdown_signal() {
    let ctrl_c = async {
        signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("failed to install signal handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }

    log::warn!("received termination signal, starting graceful shutdown");
}

#[tokio::test]
async fn startup_gc_only_collects_open_databases() {
    use anda_db_server::state::OpenMode;
    use object_store::ObjectStoreExt;

    let raw = InMemory::new();
    let store = MetaStoreBuilder::new(raw.clone(), 100).build();
    let options = ServerOptions {
        primary_db: "primary".into(),
        ..Default::default()
    };
    let state = AppState::connect(Arc::new(store.clone()), options)
        .await
        .unwrap();
    state
        .register_db(OpenMode::Create, "second", None, None)
        .await
        .unwrap();
    let [first, second, other] =
        ["data/primary/a", "data/second/b", "data/other/c"].map(Path::from);
    for key in [&first, &second, &other] {
        raw.put(key, "payload".into()).await.unwrap();
    }
    collect_garbage(store, &state).await;
    assert!(raw.head(&first).await.is_err());
    assert!(raw.head(&second).await.is_err());
    assert!(raw.head(&other).await.is_ok());
    state.shutdown().await.unwrap();
}
