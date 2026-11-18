//! PostgreSQL-backed routing metadata storage for the shard proxy.
//!
//! The store keeps two layers of routing information:
//! - database-to-shard assignments, which are effectively stable identifiers
//! - shard-to-backend assignments, which can change during upgrades or moves
//!
//! Local in-memory caches (a bounded [`moka`] cache for db→shard lookups, a
//! [`DashMap`] for the small shard→backend table) are used for fast
//! request-time lookups, while PostgreSQL remains the source of truth and
//! distributes incremental updates through `LISTEN/NOTIFY`.

use dashmap::{DashMap, mapref::entry::Entry};
use moka::{Expiry, future::Cache};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use sqlx::postgres::PgListener;
use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, PoisonError, RwLock, Weak};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use crate::proxy::validate_backend_addr;

/// How long a positive db→shard cache entry is trusted before it is
/// re-validated against PostgreSQL.
///
/// This TTL is the convergence bound for the one accepted race: a lookup may
/// read a pre-commit snapshot from PostgreSQL and insert it after a
/// concurrent administrative change invalidated the entry. Routing changes
/// are therefore eventually consistent within this TTL (NOTIFY events keep
/// the cache fresh well before it in the common case).
const DB_CACHE_POSITIVE_TTL: Duration = Duration::from_secs(30);

/// How long a negative ("no such database") cache entry suppresses
/// PostgreSQL lookups. Short, so a fresh assignment becomes visible quickly
/// even if its NOTIFY event was missed.
const DB_CACHE_NEGATIVE_TTL: Duration = Duration::from_secs(5);

/// Maximum number of db→shard cache entries (positive or negative). The
/// cache must be bounded: every unauthenticated request with an unknown
/// database name inserts a negative entry, so an unbounded map would let an
/// attacker grow proxy memory without limit by probing random names.
const DB_CACHE_CAPACITY: u64 = 100_000;

/// Largest shard id that fits the `INT` (signed 32-bit) `shard_id` columns.
///
/// The routing layer works in `u32` while PostgreSQL stores `i32`, so both
/// directions of the conversion are checked: an unchecked `as` cast reads
/// `-1` back as shard `4294967295` (routing to a shard no operator
/// configured) and writes `u32::MAX` as `-1` (invisible to external tooling).
pub const MAX_SHARD_ID: u32 = i32::MAX as u32;

/// Converts a routing-layer shard id into the signed column type, refusing
/// values that would be stored negative.
fn shard_id_to_sql(shard_id: u32) -> Result<i32, sqlx::Error> {
    i32::try_from(shard_id).map_err(|_| {
        sqlx::Error::Configuration(
            format!("shard_id {shard_id} exceeds the maximum {MAX_SHARD_ID} storable in the shard_id column")
                .into(),
        )
    })
}

/// Converts a stored shard id back into the routing-layer type, refusing a
/// negative value that predates the `CHECK (shard_id >= 0)` constraint or was
/// written by external tooling.
fn shard_id_from_sql(shard_id: i32) -> Option<u32> {
    u32::try_from(shard_id).ok()
}

/// Mapping from database name to its assigned shard ID.
/// This binding can be updated by administrators when needed.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DbShard {
    /// Logical database name used by clients.
    pub db_name: String,
    /// Target shard identifier that owns the database.
    pub shard_id: u32,
}

/// Mapping from shard ID to its current backend address.
/// This binding can change, e.g. during instance upgrades or migrations.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardBackend {
    /// Stable shard identifier.
    pub shard_id: u32,
    /// Base URL of the shard backend that should receive proxied traffic.
    pub backend_addr: String,
}

/// A cached db→shard lookup result. Both positive and negative entries
/// expire (see [`DB_CACHE_POSITIVE_TTL`] / [`DB_CACHE_NEGATIVE_TTL`]) so
/// missed NOTIFY events and stale racing inserts have bounded impact.
#[derive(Debug, Clone, Copy)]
enum DbCacheEntry {
    /// The database is assigned to this shard.
    Found { shard_id: u32, cached_at: Instant },
    /// PostgreSQL had no row for this database name.
    NotFound { cached_at: Instant },
}

impl DbCacheEntry {
    fn found(shard_id: u32) -> Self {
        Self::Found {
            shard_id,
            cached_at: Instant::now(),
        }
    }

    fn not_found() -> Self {
        Self::NotFound {
            cached_at: Instant::now(),
        }
    }

    /// Returns the cached result if the entry is still fresh.
    fn get(&self) -> Option<Option<u32>> {
        match *self {
            Self::Found {
                shard_id,
                cached_at,
            } if cached_at.elapsed() < DB_CACHE_POSITIVE_TTL => Some(Some(shard_id)),
            Self::NotFound { cached_at } if cached_at.elapsed() < DB_CACHE_NEGATIVE_TTL => {
                Some(None)
            }
            _ => None,
        }
    }

    /// Physical lifetime of this entry in the bounded cache; matches the
    /// logical TTL that [`DbCacheEntry::get`] enforces on hits.
    fn ttl(&self) -> Duration {
        match self {
            Self::Found { .. } => DB_CACHE_POSITIVE_TTL,
            Self::NotFound { .. } => DB_CACHE_NEGATIVE_TTL,
        }
    }
}

/// Per-variant expiration for the bounded db→shard cache: positive entries
/// live [`DB_CACHE_POSITIVE_TTL`], negative entries only
/// [`DB_CACHE_NEGATIVE_TTL`], so a flood of unknown database names is
/// physically evicted quickly instead of merely expiring logically while
/// still occupying memory.
struct DbCacheExpiry;

impl Expiry<String, DbCacheEntry> for DbCacheExpiry {
    fn expire_after_create(
        &self,
        _key: &String,
        value: &DbCacheEntry,
        _created_at: Instant,
    ) -> Option<Duration> {
        Some(value.ttl())
    }

    fn expire_after_update(
        &self,
        _key: &String,
        value: &DbCacheEntry,
        _updated_at: Instant,
        _duration_until_expiry: Option<Duration>,
    ) -> Option<Duration> {
        Some(value.ttl())
    }
}

/// Builds the bounded db→shard cache: capacity-limited and expired per entry
/// variant, so memory stays bounded even under random-name probing.
fn new_db_cache() -> Cache<String, DbCacheEntry> {
    Cache::builder()
        .max_capacity(DB_CACHE_CAPACITY)
        .expire_after(DbCacheExpiry)
        .build()
}

/// RAII lease for one database's lookup gate.
///
/// The gate table stores only a [`Weak`] reference, while every active or
/// waiting lookup owns one lease. On drop (including cancellation), the last
/// lease removes its weak entry under the same DashMap entry lock used by gate
/// acquisition. This makes an active gate continuously discoverable without
/// retaining attacker-controlled database names after their lookups finish.
struct LookupGateLease {
    key: String,
    gate: Arc<Mutex<()>>,
    gates: Arc<DashMap<String, Weak<Mutex<()>>>>,
}

impl Drop for LookupGateLease {
    fn drop(&mut self) {
        if let Entry::Occupied(entry) = self.gates.entry(self.key.clone()) {
            let same_gate = entry.get().ptr_eq(&Arc::downgrade(&self.gate));
            // The entry lock prevents a new caller from upgrading the weak
            // reference between this count and removal. Existing callers own
            // their own Arc, so a count of one proves this lease is last.
            if same_gate && Arc::strong_count(&self.gate) == 1 {
                entry.remove();
            }
        }
    }
}

/// Fully resolved routing information returned to the proxy layer.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResolvedRoute {
    /// Resolved database name when the lookup started from a logical database.
    pub db_name: Option<String>,
    /// Shard identifier selected for the request.
    pub shard_id: u32,
    /// Backend base URL that will receive the forwarded request.
    pub backend_addr: String,
}

// Incremental events sent via PostgreSQL NOTIFY payloads.
#[derive(Serialize, Deserialize)]
#[serde(tag = "op")]
enum DbShardEvent {
    #[serde(rename = "assign")]
    Assign { db_name: String, shard_id: u32 },
    #[serde(rename = "unassign")]
    Unassign { db_name: String },
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "op")]
enum BackendEvent {
    #[serde(rename = "upsert")]
    Upsert {
        shard_id: u32,
        backend_addr: String,
        /// Wire-compatibility field for 0.10 listeners. The proxy no longer
        /// implements backend read-only routing, but old listeners require
        /// this field to deserialize an upsert notification.
        #[serde(default)]
        read_only: bool,
    },
    #[serde(rename = "delete")]
    Delete { shard_id: u32 },
}

/// Persistent shard routing store backed by PostgreSQL with in-memory caches.
///
/// Two-table design:
/// - `db_shards`: db_name → shard_id (large, mostly stable; can be updated)
/// - `shard_backends`: shard_id → backend_addr (small, mutable for upgrades)
///
/// Uses PostgreSQL `LISTEN/NOTIFY` so that multiple proxy instances stay in sync.
#[derive(Clone)]
pub struct ShardStore {
    pool: PgPool,
    /// db_name → cached lookup result (positive or negative). Bounded
    /// ([`DB_CACHE_CAPACITY`]) and physically expired per entry variant, so
    /// unauthenticated requests probing random names cannot grow memory
    /// without limit.
    ///
    /// Writers never back-fill this cache from request payloads: routing
    /// changes only invalidate, and misses re-resolve against PostgreSQL.
    /// The positive TTL bounds the one remaining stale-insert race.
    db_cache: Cache<String, DbCacheEntry>,
    /// Per-database single-flight gates for cold cache misses. Values are weak
    /// references: active leases keep their gate alive and discoverable, while
    /// the last lease removes the key immediately so random names cannot grow
    /// this map without bound.
    lookup_gates: Arc<DashMap<String, Weak<Mutex<()>>>>,
    /// shard_id → ShardBackend. The whole map is replaced under one write
    /// lock, so a reload never exposes a window in which a live backend is
    /// missing and requests answer 404 "database not found".
    backend_cache: Arc<RwLock<HashMap<u32, ShardBackend>>>,
}

impl ShardStore {
    /// Create the store, ensure tables exist, and load the initial data into caches.
    pub async fn new(pool: PgPool) -> Result<Self, sqlx::Error> {
        // `CHECK (shard_id >= 0)` keeps the signed column inside the range
        // the routing layer can represent. It only applies to tables created
        // by this statement; a pre-existing deployment keeps its unchecked
        // column, which is why every read also converts defensively.
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS db_shards (
                db_name     TEXT    PRIMARY KEY,
                shard_id    INT     NOT NULL CHECK (shard_id >= 0),
                created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
            )
            "#,
        )
        .execute(&pool)
        .await?;

        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS shard_backends (
                shard_id      INT     PRIMARY KEY CHECK (shard_id >= 0),
                backend_addr  TEXT    NOT NULL,
                updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
            )
            "#,
        )
        .execute(&pool)
        .await?;

        let store = Self {
            pool,
            db_cache: new_db_cache(),
            lookup_gates: Arc::new(DashMap::new()),
            backend_cache: Arc::new(RwLock::new(HashMap::new())),
        };
        store.reload_all().await?;
        Ok(store)
    }

    // ── Cache reload ────────────────────────────────────────────────────────

    async fn reload_all(&self) -> Result<(), sqlx::Error> {
        self.reload_backend_cache().await?;
        Ok(())
    }

    /// Reload the shard-backend cache from PostgreSQL.
    ///
    /// This is primarily used during startup and listener reconnects so the
    /// proxy can recover from missed notifications while it was offline.
    ///
    /// The replacement map is built first and swapped in under one write
    /// lock: clearing the live cache before refilling it would make every
    /// request during the resync answer 404 "no backend found" instead of the
    /// 503 that a routing-store problem is supposed to produce.
    ///
    /// Rows are validated exactly as the administrative API validates them.
    /// A row written directly by a DBA, a migration, or an older build is
    /// rejected and logged rather than loaded verbatim — a single bad address
    /// would otherwise fail every request for every database on that shard.
    async fn reload_backend_cache(&self) -> Result<(), sqlx::Error> {
        let rows: Vec<(i32, String)> =
            sqlx::query_as("SELECT shard_id, backend_addr FROM shard_backends")
                .fetch_all(&self.pool)
                .await?;
        let mut next = HashMap::with_capacity(rows.len());
        for (shard_id, backend_addr) in rows {
            let Some(shard_id) = shard_id_from_sql(shard_id) else {
                log::error!("ignoring shard_backends row with negative shard_id {shard_id}");
                continue;
            };
            if let Err(err) = validate_backend_addr(&backend_addr) {
                log::error!("ignoring shard_backends row for shard {shard_id}: {err}");
                continue;
            }
            next.insert(
                shard_id,
                ShardBackend {
                    shard_id,
                    backend_addr,
                },
            );
        }
        *self
            .backend_cache
            .write()
            .unwrap_or_else(PoisonError::into_inner) = next;
        Ok(())
    }

    /// Returns the cached backend for a shard, if any.
    fn backend(&self, shard_id: u32) -> Option<ShardBackend> {
        self.backend_cache
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&shard_id)
            .cloned()
    }

    // ── Lookups ─────────────────────────────────────────────────────────────

    /// Look up the shard for a database name, using the cache first.
    ///
    /// On a fresh cache miss the result — including "not assigned" — is
    /// cached, so unknown database names cannot stampede PostgreSQL.
    /// PostgreSQL errors are propagated instead of being folded into
    /// "not found".
    async fn lookup_db_shard(&self, db_name: &str) -> Result<Option<u32>, sqlx::Error> {
        self.lookup_db_shard_with(db_name, || async {
            sqlx::query_as::<_, (i32,)>("SELECT shard_id FROM db_shards WHERE db_name = $1")
                .bind(db_name)
                .fetch_optional(&self.pool)
                .await
                .map(|row| {
                    row.and_then(|(shard_id,)| match shard_id_from_sql(shard_id) {
                        Some(shard_id) => Some(shard_id),
                        // A negative assignment cannot address any shard the
                        // operator configured; treat it as unassigned instead
                        // of wrapping it into a huge positive shard id.
                        None => {
                            log::error!(
                                "db_shards row for {db_name:?} has a negative shard_id {shard_id}"
                            );
                            None
                        }
                    })
                })
        })
        .await
    }

    /// Shared lookup implementation, separated from the PostgreSQL query so
    /// single-flight interleavings can be tested deterministically without a
    /// live database.
    ///
    /// A routing change committed while the SQL query is in flight can make
    /// this insert a just-stale snapshot; that staleness is deliberately
    /// bounded by [`DB_CACHE_POSITIVE_TTL`] instead of being chased with
    /// generation counters.
    async fn lookup_db_shard_with<F, Fut>(
        &self,
        db_name: &str,
        load: F,
    ) -> Result<Option<u32>, sqlx::Error>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<Option<u32>, sqlx::Error>>,
    {
        if let Some(entry) = self.db_cache.get(db_name).await
            && let Some(cached) = entry.get()
        {
            return Ok(cached);
        }

        let gate = self.lookup_gate(db_name);
        let _guard = gate.gate.lock().await;

        // Another waiter may have populated the cache while this request
        // waited for the per-key gate.
        if let Some(entry) = self.db_cache.get(db_name).await
            && let Some(cached) = entry.get()
        {
            return Ok(cached);
        }

        let loaded = load().await?;
        let entry = match loaded {
            Some(shard_id) => DbCacheEntry::found(shard_id),
            None => DbCacheEntry::not_found(),
        };
        self.db_cache.insert(db_name.to_string(), entry).await;
        Ok(loaded)
    }

    /// Acquire the identity-stable gate for `db_name`.
    ///
    /// Gate lookup and replacement of an expired weak reference happen under
    /// one DashMap entry lock. [`LookupGateLease::drop`] uses the same lock for
    /// identity-aware cleanup, closing the remove-versus-upgrade race that
    /// would otherwise permit two live mutexes for the same key.
    fn lookup_gate(&self, db_name: &str) -> LookupGateLease {
        let key = db_name.to_string();
        let gate = match self.lookup_gates.entry(key.clone()) {
            Entry::Occupied(mut entry) => match entry.get().upgrade() {
                Some(gate) => gate,
                None => {
                    let gate = Arc::new(Mutex::new(()));
                    entry.insert(Arc::downgrade(&gate));
                    gate
                }
            },
            Entry::Vacant(entry) => {
                let gate = Arc::new(Mutex::new(()));
                entry.insert(Arc::downgrade(&gate));
                gate
            }
        };

        LookupGateLease {
            key,
            gate,
            gates: self.lookup_gates.clone(),
        }
    }

    /// Resolve a database name to its full route (shard + backend).
    ///
    /// Returns `Ok(None)` when the database has no assignment (or the shard
    /// has no backend) and `Err` when PostgreSQL could not be queried, so the
    /// proxy can answer 404 and 503 respectively.
    pub async fn resolve(&self, db_name: &str) -> Result<Option<ResolvedRoute>, sqlx::Error> {
        self.resolve_or_default(db_name, None).await
    }

    pub(crate) async fn resolve_or_default(
        &self,
        db_name: &str,
        default: Option<&ResolvedRoute>,
    ) -> Result<Option<ResolvedRoute>, sqlx::Error> {
        let Some(shard_id) = self.lookup_db_shard(db_name).await? else {
            return Ok(default.map(|route| ResolvedRoute {
                db_name: Some(db_name.to_string()),
                ..route.clone()
            }));
        };
        let Some(backend) = self.backend(shard_id) else {
            return Ok(None);
        };
        Ok(Some(ResolvedRoute {
            db_name: Some(db_name.to_string()),
            shard_id,
            backend_addr: backend.backend_addr,
        }))
    }

    /// Resolve routing information directly from a shard identifier.
    ///
    /// Used by management operations and extractors that supply a trusted shard ID.
    pub async fn resolve_by_shard(&self, shard_id: u32) -> Option<ResolvedRoute> {
        let backend = self.backend(shard_id)?;
        Some(ResolvedRoute {
            db_name: None,
            shard_id,
            backend_addr: backend.backend_addr,
        })
    }

    /// Fetch one database-to-shard assignment.
    ///
    /// The lookup uses the cache first and falls back to PostgreSQL on a
    /// miss. Query errors are propagated so callers can distinguish "not
    /// assigned" (`Ok(None)`) from "PostgreSQL unavailable" (`Err`).
    pub async fn get_db_shard(&self, db_name: &str) -> Result<Option<DbShard>, sqlx::Error> {
        Ok(self
            .lookup_db_shard(db_name)
            .await?
            .map(|shard_id| DbShard {
                db_name: db_name.to_string(),
                shard_id,
            }))
    }

    /// Return a snapshot of all cached shard backend entries.
    ///
    /// This method is used by the administrative API and intentionally reads
    /// from the in-memory cache so it stays cheap at request time.
    pub fn list_shard_backends(&self) -> Vec<ShardBackend> {
        self.backend_cache
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .cloned()
            .collect()
    }

    // ── db_shards mutations ───────────────────────────────────────────────────

    /// Assign a database to a shard.
    ///
    /// If the database already exists, its shard binding is updated. The
    /// write and its `NOTIFY` run in one transaction, so either both take
    /// effect or neither does, and other instances receive the event exactly
    /// when the row becomes visible.
    pub async fn assign_db(&self, db_name: &str, shard_id: u32) -> Result<(), sqlx::Error> {
        let stored_shard_id = shard_id_to_sql(shard_id)?;
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "INSERT INTO db_shards (db_name, shard_id) VALUES ($1, $2) \
             ON CONFLICT (db_name) DO UPDATE SET shard_id = EXCLUDED.shard_id",
        )
        .bind(db_name)
        .bind(stored_shard_id)
        .execute(&mut *tx)
        .await?;
        Self::notify_tx(
            &mut tx,
            "db_shards_changed",
            &DbShardEvent::Assign {
                db_name: db_name.to_string(),
                shard_id,
            },
        )
        .await?;
        tx.commit().await?;

        // Never back-fill the cache from the request payload: two racing
        // administrative writes could re-apply the older one after the newer
        // commit. Invalidate only; the next lookup re-resolves against
        // PostgreSQL.
        self.db_cache.invalidate(db_name).await;
        Ok(())
    }

    /// Remove a database-to-shard binding.
    ///
    /// Returns `true` when a row was deleted and `false` when the binding was
    /// already absent.
    pub async fn unassign_db(&self, db_name: &str) -> Result<bool, sqlx::Error> {
        let mut tx = self.pool.begin().await?;
        let result = sqlx::query("DELETE FROM db_shards WHERE db_name = $1")
            .bind(db_name)
            .execute(&mut *tx)
            .await?;
        Self::notify_tx(
            &mut tx,
            "db_shards_changed",
            &DbShardEvent::Unassign {
                db_name: db_name.to_string(),
            },
        )
        .await?;
        tx.commit().await?;

        // Invalidate only; see `assign_db`.
        self.db_cache.invalidate(db_name).await;
        Ok(result.rows_affected() > 0)
    }

    // ── shard_backends mutations (dynamic bindings) ─────────────────────────

    /// Add or update a shard backend entry.
    ///
    /// This operation is intentionally mutable so operators can redirect a
    /// shard to a new backend during maintenance, failover, or migration.
    pub async fn upsert_backend(&self, backend: &ShardBackend) -> Result<(), sqlx::Error> {
        let stored_shard_id = shard_id_to_sql(backend.shard_id)?;
        // The local mirror is refreshed by the self-delivered NOTIFY, which
        // validates the address again; rejecting it here keeps an invalid row
        // out of PostgreSQL in the first place.
        validate_backend_addr(&backend.backend_addr)
            .map_err(|err| sqlx::Error::Configuration(err.into()))?;
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            r#"
            INSERT INTO shard_backends (shard_id, backend_addr, updated_at)
            VALUES ($1, $2, now())
            ON CONFLICT (shard_id) DO UPDATE
                SET backend_addr = EXCLUDED.backend_addr,
                    updated_at = now()
            "#,
        )
        .bind(stored_shard_id)
        .bind(&backend.backend_addr)
        .execute(&mut *tx)
        .await?;
        Self::notify_tx(
            &mut tx,
            "shard_backends_changed",
            &BackendEvent::Upsert {
                shard_id: backend.shard_id,
                backend_addr: backend.backend_addr.clone(),
                read_only: false,
            },
        )
        .await?;
        tx.commit().await?;

        // The backend mirror is updated exclusively by the NOTIFY listener:
        // PostgreSQL delivers notifications in commit order, so the mirror
        // cannot regress the way racing local post-commit inserts could. The
        // self-delivered event applies this change within milliseconds.
        Ok(())
    }

    /// Remove a shard backend entry.
    ///
    /// Returns `true` when the entry existed and was removed.
    pub async fn delete_backend(&self, shard_id: u32) -> Result<bool, sqlx::Error> {
        let stored_shard_id = shard_id_to_sql(shard_id)?;
        let mut tx = self.pool.begin().await?;
        let result = sqlx::query("DELETE FROM shard_backends WHERE shard_id = $1")
            .bind(stored_shard_id)
            .execute(&mut *tx)
            .await?;
        Self::notify_tx(
            &mut tx,
            "shard_backends_changed",
            &BackendEvent::Delete { shard_id },
        )
        .await?;
        tx.commit().await?;

        // Applied by the NOTIFY listener in commit order; see `upsert_backend`.
        Ok(result.rows_affected() > 0)
    }

    // ── NOTIFY / LISTEN ─────────────────────────────────────────────────────

    /// Queue a PostgreSQL `NOTIFY` inside the given transaction; it is
    /// delivered to other proxy instances when the transaction commits, so
    /// cache updates cannot be observed before the data change itself.
    async fn notify_tx<T: Serialize>(
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        channel: &str,
        event: &T,
    ) -> Result<(), sqlx::Error> {
        // The event enums serialize infallibly; a failure here would be a bug
        // that must not be masked by an empty payload.
        let payload = serde_json::to_string(event).expect("event serialization must not fail");
        sqlx::query("SELECT pg_notify($1, $2)")
            .bind(channel)
            .bind(&payload)
            .execute(&mut **tx)
            .await?;
        Ok(())
    }

    /// Apply a database-assignment event received from PostgreSQL.
    ///
    /// Events only invalidate: inserting the payload could still race a
    /// concurrent lookup's older SQL snapshot, so the cache is never written
    /// from event data. The next request re-resolves against PostgreSQL.
    async fn apply_db_event(&self, payload: &str) {
        match serde_json::from_str::<DbShardEvent>(payload) {
            Ok(DbShardEvent::Assign { db_name, .. }) | Ok(DbShardEvent::Unassign { db_name }) => {
                self.db_cache.invalidate(&db_name).await;
            }
            Err(e) => {
                log::warn!("failed to parse db_shards_changed payload: {}", e);
            }
        }
    }

    /// Apply a shard-backend event received from PostgreSQL.
    ///
    /// The address is validated here as well as in the administrative API:
    /// a row written by any other writer reaches the cache only through this
    /// path, and one unusable address takes down every database on its shard.
    /// The shard id is range-checked like [`Self::reload_backend_cache`]
    /// checks rows: an id above [`MAX_SHARD_ID`] cannot exist in the signed
    /// `shard_id` column, so such an event (a hand-crafted `pg_notify`)
    /// cannot describe a real row and must not reach the cache.
    fn apply_backend_event(&self, payload: &str) {
        match serde_json::from_str::<BackendEvent>(payload) {
            Ok(BackendEvent::Upsert {
                shard_id,
                backend_addr,
                ..
            }) => {
                if shard_id > MAX_SHARD_ID {
                    log::error!(
                        "ignoring shard_backends event for out-of-range shard id {shard_id}"
                    );
                    return;
                }
                if let Err(err) = validate_backend_addr(&backend_addr) {
                    log::error!("ignoring shard_backends event for shard {shard_id}: {err}");
                    return;
                }
                self.backend_cache
                    .write()
                    .unwrap_or_else(PoisonError::into_inner)
                    .insert(
                        shard_id,
                        ShardBackend {
                            shard_id,
                            backend_addr,
                        },
                    );
            }
            Ok(BackendEvent::Delete { shard_id }) => {
                if shard_id > MAX_SHARD_ID {
                    log::error!(
                        "ignoring shard_backends event for out-of-range shard id {shard_id}"
                    );
                    return;
                }
                self.backend_cache
                    .write()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remove(&shard_id);
            }
            Err(e) => {
                log::warn!("failed to parse shard_backends_changed payload: {}", e);
            }
        }
    }

    /// Spawn a background task that listens for PostgreSQL NOTIFY events
    /// and applies incremental cache updates when the routing table changes.
    pub fn spawn_listener(self, cancel: CancellationToken) {
        tokio::spawn(async move {
            loop {
                if let Err(e) = self.listen_loop(&cancel).await {
                    log::error!("pg listener error, reconnecting: {}", e);
                    tokio::select! {
                        _ = tokio::time::sleep(std::time::Duration::from_secs(5)) => {}
                        _ = cancel.cancelled() => return,
                    }
                }
                if cancel.is_cancelled() {
                    return;
                }
            }
        });
    }

    /// Listen for PostgreSQL notifications until cancelled or the connection
    /// fails, in which case the caller can reconnect.
    async fn listen_loop(&self, cancel: &CancellationToken) -> Result<(), sqlx::Error> {
        let mut listener = PgListener::connect_with(&self.pool).await?;
        listener
            .listen_all(["db_shards_changed", "shard_backends_changed"])
            .await?;

        // Recover from any events missed while the listener was offline:
        // reload the (small) backend table and drop every db→shard entry so
        // the lazy path re-resolves against PostgreSQL. Without the clear, a
        // missed unassign/assign would keep routing a tenant to a shard that
        // no longer owns it.
        if let Err(e) = self.reload_backend_cache().await {
            log::error!("failed to reload backend cache on connect: {}", e);
        }
        self.db_cache.invalidate_all();

        loop {
            tokio::select! {
                // `try_recv`, not `recv`: `recv()` transparently reconnects
                // after a dropped connection and never reports it, silently
                // discarding every NOTIFY delivered during the gap — so this
                // cache resync would only ever run for errors that tear the
                // whole loop down, not for common network blips.
                notification = listener.try_recv() => {
                    match notification {
                        Ok(Some(n)) => {
                            let channel = n.channel();
                            let payload = n.payload();
                            log::info!("received notify on {}", channel);
                            match channel {
                                "db_shards_changed" => self.apply_db_event(payload).await,
                                "shard_backends_changed" => self.apply_backend_event(payload),
                                _ => {}
                            }
                        }
                        // The listener lost its connection (and, with sqlx's
                        // default eager reconnect, already re-established
                        // it). Events during the gap are gone: drop every
                        // db→shard entry and reload the backend table. A
                        // reload failure propagates to the outer rebuild
                        // path, which reconnects and resyncs again.
                        Ok(None) => {
                            log::warn!("pg listener reconnected, resyncing routing caches");
                            self.db_cache.invalidate_all();
                            self.reload_backend_cache().await?;
                        }
                        Err(e) => return Err(e),
                    }
                }
                _ = cancel.cancelled() => return Ok(()),
            }
        }
    }
}

#[cfg(test)]
impl ShardStore {
    /// Builds a store whose PostgreSQL pool is never connected, for tests
    /// that only exercise the in-memory caches and the routing decisions
    /// layered on top of them.
    pub(crate) fn for_tests() -> Self {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://user:pass@localhost/test")
            .expect("connect_lazy should parse URL");
        Self {
            pool,
            db_cache: new_db_cache(),
            lookup_gates: Arc::new(DashMap::new()),
            backend_cache: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Seeds the backend mirror directly, bypassing PostgreSQL.
    pub(crate) fn seed_backend(&self, backend: ShardBackend) {
        self.backend_cache
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(backend.shard_id, backend);
    }

    /// Seeds a negative db→shard cache entry so `resolve` can answer
    /// "not assigned" without a PostgreSQL round trip.
    pub(crate) async fn seed_missing_db(&self, db_name: &str) {
        self.db_cache
            .insert(db_name.to_string(), DbCacheEntry::not_found())
            .await;
    }

    /// Seeds a positive db→shard cache entry, bypassing PostgreSQL.
    pub(crate) async fn seed_db_shard(&self, db_name: &str, shard_id: u32) {
        self.db_cache
            .insert(db_name.to_string(), DbCacheEntry::found(shard_id))
            .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
    use tokio::sync::{Barrier, Semaphore};

    fn test_store() -> ShardStore {
        ShardStore::for_tests()
    }

    async fn cached_shard(store: &ShardStore, db_name: &str) -> Option<Option<u32>> {
        store
            .db_cache
            .get(db_name)
            .await
            .and_then(|entry| entry.get())
    }

    #[tokio::test]
    async fn apply_db_event_invalidates_cache() {
        let store = test_store();
        store
            .db_cache
            .insert("db_a".to_string(), DbCacheEntry::found(3))
            .await;
        store
            .db_cache
            .insert("db_b".to_string(), DbCacheEntry::not_found())
            .await;

        // Events never write payload data into the cache; they only drop the
        // affected entry so the next lookup re-resolves against PostgreSQL.
        store
            .apply_db_event(r#"{"op":"assign","db_name":"db_a","shard_id":9}"#)
            .await;
        assert!(store.db_cache.get("db_a").await.is_none());

        store
            .apply_db_event(r#"{"op":"unassign","db_name":"db_b"}"#)
            .await;
        assert!(store.db_cache.get("db_b").await.is_none());
    }

    #[tokio::test]
    async fn apply_db_event_invalid_payload_does_not_change_cache() {
        let store = test_store();
        store
            .db_cache
            .insert("db_keep".to_string(), DbCacheEntry::found(9))
            .await;

        store.apply_db_event("not-json").await;

        assert_eq!(cached_shard(&store, "db_keep").await, Some(Some(9)));
        store.db_cache.run_pending_tasks().await;
        assert_eq!(store.db_cache.entry_count(), 1);
    }

    #[test]
    fn db_cache_entries_expire() {
        let fresh_hit = DbCacheEntry::found(7);
        assert_eq!(fresh_hit.get(), Some(Some(7)));
        let fresh_miss = DbCacheEntry::not_found();
        assert_eq!(fresh_miss.get(), Some(None));

        let old = Instant::now() - DB_CACHE_POSITIVE_TTL;
        let stale_hit = DbCacheEntry::Found {
            shard_id: 7,
            cached_at: old,
        };
        assert_eq!(stale_hit.get(), None);
        let stale_miss = DbCacheEntry::NotFound {
            cached_at: Instant::now() - DB_CACHE_NEGATIVE_TTL,
        };
        assert_eq!(stale_miss.get(), None);
    }

    #[test]
    fn db_cache_expiry_uses_variant_ttl() {
        let expiry = DbCacheExpiry;
        let key = "db".to_string();
        let now = Instant::now();

        assert_eq!(
            expiry.expire_after_create(&key, &DbCacheEntry::found(1), now),
            Some(DB_CACHE_POSITIVE_TTL)
        );
        assert_eq!(
            expiry.expire_after_create(&key, &DbCacheEntry::not_found(), now),
            Some(DB_CACHE_NEGATIVE_TTL)
        );
        // A re-insert (e.g. a fresh positive lookup replacing a negative
        // entry) must reset the expiration according to the *new* variant.
        assert_eq!(
            expiry.expire_after_update(
                &key,
                &DbCacheEntry::found(1),
                now,
                Some(DB_CACHE_NEGATIVE_TTL)
            ),
            Some(DB_CACHE_POSITIVE_TTL)
        );
        assert_eq!(
            expiry.expire_after_update(
                &key,
                &DbCacheEntry::not_found(),
                now,
                Some(DB_CACHE_POSITIVE_TTL)
            ),
            Some(DB_CACHE_NEGATIVE_TTL)
        );
    }

    #[tokio::test]
    async fn db_cache_is_bounded_under_random_name_flood() {
        // Same shape as `new_db_cache`, but with a small capacity so the
        // test stays fast; the production cache only differs in the bound.
        let cache: Cache<String, DbCacheEntry> = Cache::builder()
            .max_capacity(64)
            .expire_after(DbCacheExpiry)
            .build();

        for i in 0..10_000u32 {
            cache
                .insert(format!("missing_{i}"), DbCacheEntry::not_found())
                .await;
        }
        cache.run_pending_tasks().await;
        assert!(
            cache.entry_count() <= 64,
            "cache must stay bounded, got {}",
            cache.entry_count()
        );
    }

    /// Documents the one accepted race of the invalidate-only design: a
    /// lookup whose SQL snapshot predates a concurrent routing change may
    /// insert that stale snapshot after the event's invalidation. The entry
    /// is bounded by [`DB_CACHE_POSITIVE_TTL`] (physically evicted by moka),
    /// after which the next lookup re-resolves against PostgreSQL.
    #[tokio::test]
    async fn racing_lookup_staleness_is_bounded_by_ttl() {
        let store = test_store();
        let started = Arc::new(Barrier::new(2));
        let release = Arc::new(Semaphore::new(0));
        let calls = Arc::new(AtomicUsize::new(0));

        let task = {
            let store = store.clone();
            let started = started.clone();
            let release = release.clone();
            let calls = calls.clone();
            tokio::spawn(async move {
                store
                    .lookup_db_shard_with("db_race", || {
                        let started = started.clone();
                        let release = release.clone();
                        calls.fetch_add(1, AtomicOrdering::SeqCst);
                        async move {
                            started.wait().await;
                            let permit = release.acquire().await.unwrap();
                            permit.forget();
                            Ok(Some(1))
                        }
                    })
                    .await
            })
        };

        started.wait().await;
        store
            .apply_db_event(r#"{"op":"assign","db_name":"db_race","shard_id":2}"#)
            .await;
        release.add_permits(1);

        // The racing lookup returns and caches its (now stale) snapshot.
        assert_eq!(task.await.unwrap().unwrap(), Some(1));
        assert_eq!(calls.load(AtomicOrdering::SeqCst), 1);
        assert_eq!(cached_shard(&store, "db_race").await, Some(Some(1)));

        // A later invalidation (event redelivery, reconnect resync, or TTL
        // expiry) makes the next lookup re-resolve and converge.
        store.db_cache.invalidate("db_race").await;
        let refreshed = store
            .lookup_db_shard_with("db_race", || async { Ok(Some(2)) })
            .await
            .unwrap();
        assert_eq!(refreshed, Some(2));
        assert_eq!(cached_shard(&store, "db_race").await, Some(Some(2)));
    }

    #[tokio::test]
    async fn concurrent_cold_misses_are_single_flight_per_database() {
        let store = test_store();
        let started = Arc::new(Barrier::new(2));
        let release = Arc::new(Semaphore::new(0));
        let calls = Arc::new(AtomicUsize::new(0));
        let mut tasks = tokio::task::JoinSet::new();

        for _ in 0..16 {
            let store = store.clone();
            let started = started.clone();
            let release = release.clone();
            let calls = calls.clone();
            tasks.spawn(async move {
                store
                    .lookup_db_shard_with("db_cold", || {
                        let started = started.clone();
                        let release = release.clone();
                        let call = calls.fetch_add(1, AtomicOrdering::SeqCst);
                        async move {
                            if call == 0 {
                                started.wait().await;
                                let permit = release.acquire().await.unwrap();
                                permit.forget();
                            }
                            Ok(Some(7))
                        }
                    })
                    .await
            });
        }

        started.wait().await;
        tokio::task::yield_now().await;
        release.add_permits(1);

        while let Some(result) = tasks.join_next().await {
            assert_eq!(result.unwrap().unwrap(), Some(7));
        }
        assert_eq!(calls.load(AtomicOrdering::SeqCst), 1);
        assert!(
            store.lookup_gates.is_empty(),
            "the last completed lookup must remove its gate key"
        );
    }

    #[tokio::test]
    async fn lookup_errors_are_not_cached() {
        let store = test_store();
        let calls = AtomicUsize::new(0);

        let first = store
            .lookup_db_shard_with("db_error", || {
                let call = calls.fetch_add(1, AtomicOrdering::SeqCst);
                async move {
                    if call == 0 {
                        Err(sqlx::Error::Protocol("injected lookup failure".into()))
                    } else {
                        Ok(Some(9))
                    }
                }
            })
            .await;
        assert!(first.is_err());
        assert!(store.db_cache.get("db_error").await.is_none());

        let second = store
            .lookup_db_shard_with("db_error", || {
                calls.fetch_add(1, AtomicOrdering::SeqCst);
                async { Ok(Some(9)) }
            })
            .await;
        assert_eq!(second.unwrap(), Some(9));
        assert_eq!(calls.load(AtomicOrdering::SeqCst), 2);
        assert!(
            store.lookup_gates.is_empty(),
            "error and success paths must both release their gate keys"
        );
    }

    #[tokio::test]
    async fn active_lookup_gate_survives_churn_beyond_old_cache_capacity() {
        let store = test_store();
        let first = store.lookup_gate("db_shared");

        // The previous bounded Moka gate cache could reject or evict an active
        // gate once random-name churn reached its admission capacity. Churn
        // beyond that old boundary: completed transient keys must disappear,
        // while the active key stays discoverable as the exact same mutex.
        for i in 0..=DB_CACHE_CAPACITY {
            drop(store.lookup_gate(&format!("db_random_{i}")));
        }
        assert_eq!(store.lookup_gates.len(), 1);

        let second = store.lookup_gate("db_shared");
        assert!(Arc::ptr_eq(&first.gate, &second.gate));

        // Identity-aware cleanup cannot remove the key while another lease is
        // active; the final lease removes it immediately.
        drop(first);
        assert_eq!(store.lookup_gates.len(), 1);
        drop(second);
        assert!(store.lookup_gates.is_empty());
    }

    #[tokio::test]
    async fn cancelled_lookup_releases_gate_key() {
        let store = test_store();
        let started = Arc::new(Barrier::new(2));
        let task = {
            let store = store.clone();
            let started = started.clone();
            tokio::spawn(async move {
                store
                    .lookup_db_shard_with("db_cancelled", || {
                        let started = started.clone();
                        async move {
                            started.wait().await;
                            std::future::pending::<Result<Option<u32>, sqlx::Error>>().await
                        }
                    })
                    .await
            })
        };

        started.wait().await;
        assert_eq!(store.lookup_gates.len(), 1);
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(
            store.lookup_gates.is_empty(),
            "route timeout cancellation must not retain attacker-controlled keys"
        );
    }

    #[tokio::test]
    async fn apply_backend_event_upsert_delete_and_resolve_by_shard() {
        let store = test_store();

        store.apply_backend_event(
            r#"{"op":"upsert","shard_id":7,"backend_addr":"http://127.0.0.1:7000"}"#,
        );

        let resolved = store
            .resolve_by_shard(7)
            .await
            .expect("route should be resolved after upsert");
        assert_eq!(resolved.db_name, None);
        assert_eq!(resolved.shard_id, 7);
        assert_eq!(resolved.backend_addr, "http://127.0.0.1:7000");

        store.apply_backend_event(r#"{"op":"delete","shard_id":7}"#);
        assert!(store.resolve_by_shard(7).await.is_none());
    }

    #[test]
    fn backend_upsert_notification_remains_compatible_with_0_10_listeners() {
        #[derive(serde::Deserialize)]
        #[serde(tag = "op")]
        enum LegacyBackendEvent {
            #[serde(rename = "upsert")]
            Upsert {
                shard_id: u32,
                backend_addr: String,
                read_only: bool,
            },
        }

        let payload = serde_json::to_string(&BackendEvent::Upsert {
            shard_id: 7,
            backend_addr: "http://127.0.0.1:7000".to_string(),
            read_only: false,
        })
        .unwrap();
        let LegacyBackendEvent::Upsert {
            shard_id,
            backend_addr,
            read_only,
        } = serde_json::from_str(&payload).expect("0.10 listener must accept the payload");
        assert_eq!(shard_id, 7);
        assert_eq!(backend_addr, "http://127.0.0.1:7000");
        assert!(!read_only);

        // New listeners also accept notifications emitted by early 0.11
        // builds, which omitted the compatibility field.
        assert!(
            serde_json::from_str::<BackendEvent>(
                r#"{"op":"upsert","shard_id":7,"backend_addr":"http://127.0.0.1:7000"}"#
            )
            .is_ok()
        );
    }

    /// A row written outside the administrative API (DBA, migration, older
    /// build) must not poison a whole shard: the NOTIFY path validates it and
    /// keeps the previous usable address instead.
    #[tokio::test]
    async fn apply_backend_event_rejects_addresses_the_client_cannot_serve() {
        let store = test_store();
        store.apply_backend_event(
            r#"{"op":"upsert","shard_id":3,"backend_addr":"http://127.0.0.1:9000"}"#,
        );

        for payload in [
            r#"{"op":"upsert","shard_id":3,"backend_addr":"https://db.internal"}"#,
            r#"{"op":"upsert","shard_id":3,"backend_addr":"db.internal:8080"}"#,
            r#"{"op":"upsert","shard_id":3,"backend_addr":"/relative/path"}"#,
            r#"{"op":"upsert","shard_id":3,"backend_addr":"not a uri"}"#,
        ] {
            store.apply_backend_event(payload);
            let resolved = store
                .resolve_by_shard(3)
                .await
                .expect("the previous valid backend must survive a rejected event");
            assert_eq!(
                resolved.backend_addr, "http://127.0.0.1:9000",
                "payload: {payload}"
            );
        }

        // A shard whose only row is invalid stays unrouted rather than
        // resolving to an address the proxy's HTTP client cannot use.
        store.apply_backend_event(r#"{"op":"upsert","shard_id":4,"backend_addr":"ftp://nope"}"#);
        assert!(store.resolve_by_shard(4).await.is_none());
    }

    /// A hand-crafted `pg_notify` payload can carry a shard id the signed
    /// `shard_id` column cannot store, so it cannot describe a real row. The
    /// NOTIFY path must ignore it exactly like `reload_backend_cache` ignores
    /// out-of-range rows.
    #[tokio::test]
    async fn apply_backend_event_ignores_out_of_range_shard_ids() {
        let store = test_store();

        for shard_id in [MAX_SHARD_ID + 1, u32::MAX] {
            store.apply_backend_event(&format!(
                r#"{{"op":"upsert","shard_id":{shard_id},"backend_addr":"http://127.0.0.1:9000"}}"#
            ));
            assert!(
                store.resolve_by_shard(shard_id).await.is_none(),
                "shard id {shard_id} must not enter the cache"
            );
        }
        assert!(store.list_shard_backends().is_empty());

        // The delete arm is guarded the same way: an entry seeded outside the
        // validated paths must not be touched by an event no real row can emit.
        store.seed_backend(ShardBackend {
            shard_id: MAX_SHARD_ID + 1,
            backend_addr: "http://127.0.0.1:9000".to_string(),
        });
        store.apply_backend_event(&format!(
            r#"{{"op":"delete","shard_id":{}}}"#,
            MAX_SHARD_ID + 1
        ));
        assert_eq!(store.list_shard_backends().len(), 1);
    }

    /// A `reload_backend_cache` clearing the live map before refilling it
    /// answers 404 for the whole resync window. Reads must never observe an
    /// intermediate state, so the replacement map is swapped in atomically.
    #[tokio::test]
    async fn backend_cache_reload_is_observed_atomically() {
        let store = test_store();
        store.seed_backend(ShardBackend {
            shard_id: 1,
            backend_addr: "http://127.0.0.1:8001".to_string(),
        });

        let reader = {
            let store = store.clone();
            tokio::spawn(async move {
                for _ in 0..2_000 {
                    assert!(
                        store.resolve_by_shard(1).await.is_some(),
                        "a live backend disappeared during a cache reload"
                    );
                    tokio::task::yield_now().await;
                }
            })
        };

        for i in 0..200 {
            let mut next = HashMap::new();
            next.insert(
                1,
                ShardBackend {
                    shard_id: 1,
                    backend_addr: format!("http://127.0.0.1:{}", 8001 + i % 3),
                },
            );
            *store
                .backend_cache
                .write()
                .unwrap_or_else(PoisonError::into_inner) = next;
            tokio::task::yield_now().await;
        }

        reader.await.expect("reader task panicked");
    }

    #[test]
    fn shard_id_conversions_are_checked_in_both_directions() {
        assert_eq!(shard_id_to_sql(0).unwrap(), 0);
        assert_eq!(shard_id_to_sql(MAX_SHARD_ID).unwrap(), i32::MAX);
        // Without the check this would be stored as -1 and become invisible
        // to external tooling.
        assert!(shard_id_to_sql(MAX_SHARD_ID + 1).is_err());
        assert!(shard_id_to_sql(u32::MAX).is_err());

        assert_eq!(shard_id_from_sql(0), Some(0));
        assert_eq!(shard_id_from_sql(i32::MAX), Some(MAX_SHARD_ID));
        // Without the check this would route to shard 4294967295.
        assert_eq!(shard_id_from_sql(-1), None);
    }

    #[tokio::test]
    async fn list_shard_backends_returns_cached_items() {
        let store = test_store();

        store.seed_backend(ShardBackend {
            shard_id: 1,
            backend_addr: "http://127.0.0.1:8001".to_string(),
        });
        store.seed_backend(ShardBackend {
            shard_id: 2,
            backend_addr: "http://127.0.0.1:8002".to_string(),
        });

        let backends = store.list_shard_backends();
        assert_eq!(backends.len(), 2);

        let by_id: HashMap<u32, ShardBackend> = backends
            .into_iter()
            .map(|backend| (backend.shard_id, backend))
            .collect();

        assert_eq!(
            by_id.get(&1).map(|backend| backend.backend_addr.as_str()),
            Some("http://127.0.0.1:8001")
        );
        assert_eq!(
            by_id.get(&2).map(|backend| backend.backend_addr.as_str()),
            Some("http://127.0.0.1:8002")
        );
    }
}
