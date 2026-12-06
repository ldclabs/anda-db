//! # The Cognitive Nexus
//!
//! The engine behind [`anda_kip::Executor`]. It owns three things the layers
//! below deliberately do not: which MemorySpace a request runs against, the
//! lock that makes a transaction atomically visible, and the poison recovery
//! that keeps a cancelled write from bricking the process.
//!
//! ## The lock is the atomicity
//!
//! `anda_db` has no multi-collection transaction, so a KML statement writes
//! several rows one at a time. What stops a reader from seeing half of that is
//! the Space lock: mutations take it exclusively and reads take it shared.
//! A global lock excludes all Space operations during recovery and catalog reads.
//! Within one process that is genuine atomic visibility (Spec §29). Across
//! processes there is nothing to coordinate — `anda_db` allows one live writer
//! per database — so the guarantee is not weaker than the storage underneath
//! it.
//!
//! Multi-collection commits use a durable redo plan. Recovery completes each
//! prepared plan before reads resume, then sweeps unused pending shells.

use anda_kip::{
    Command, CommandType, Executor, Json, KipError, Operation, Request, Response, SpaceSelector,
};
use async_trait::async_trait;
use futures::StreamExt;
use rustc_hash::FxHashMap;
use std::sync::Arc;
use tokio::sync::{Mutex, OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock, RwLockReadGuard};

use crate::governance::approval::Approved;
use crate::governance::rows::principal_class;
use crate::governance::rows::{
    ActorBindingRow, ApprovalRow, DelegationRow, GovernancePolicyRow, GrantRow, PrincipalGroupRow,
    PrincipalRow,
};
use crate::governance::store::{
    ActorBindingDraft, DelegationDraft, GrantDraft, GroupDraft, PolicyDraft, PrincipalDraft,
};
use crate::governance::{
    ANONYMOUS_PRINCIPAL, AuthContext, Authorization, EffectiveAuthority, Permission,
    ResourceContext, SYSTEM_PRINCIPAL, gate,
};
use crate::schema::{SchemaEnvironment, SchemaPackage};
use crate::store::Store;
use crate::store::space::SpaceDraft;

/// The default MemorySpace a request runs against when it names none.
pub const DEFAULT_SPACE: &str = "kip:space:default";

/// Shared guard over one MemorySpace's lock and the global Nexus lock.
///
/// Field declaration order guarantees the global lock drops before the Space
/// lock (reverse of the `space_lock -> lock` acquisition order).
pub(crate) struct SpaceReadGuard<'a> {
    _global: RwLockReadGuard<'a, ()>,
    _space: OwnedRwLockReadGuard<()>,
}

/// Exclusive lock over one MemorySpace paired with a shared global guard.
///
/// Allows single-space KML transactions on disjoint spaces to execute
/// concurrently while global operations (`flush`, governance, `DEFINE`, poison
/// recovery) acquire `lock.write()` exclusively. Field declaration order drops
/// the global lock before the Space lock.
pub(crate) struct SpaceWriteGuard<'a> {
    _global: RwLockReadGuard<'a, ()>,
    _space: OwnedRwLockWriteGuard<()>,
}

/// A KIP 2.0 Cognitive Nexus backed by Anda DB.
#[derive(Clone)]
pub struct CognitiveNexus {
    /// The storage layer, exposed so a host can reach the raw Core view.
    pub store: Store,
    /// The Space a request runs against when its envelope names none.
    default_space: String,
    pub(crate) lock: Arc<RwLock<()>>,
    /// Acquire the Space lock before checking recovery under the global lock.
    /// A writer ahead of us in the same Space may leave a prepared commit behind.
    space_locks: Arc<parking_lot::Mutex<FxHashMap<String, Arc<RwLock<()>>>>>,
    approval_lock: Arc<Mutex<()>>,
    pub(crate) resume_verifiers: Arc<crate::attention::resume::ResumeVerifiers>,
}

impl std::fmt::Debug for CognitiveNexus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CognitiveNexus")
            .field("default_space", &self.default_space)
            .finish_non_exhaustive()
    }
}

impl CognitiveNexus {
    fn space_lock(&self, space: &str) -> Arc<RwLock<()>> {
        let mut locks = self.space_locks.lock();
        if let Some(lock) = locks.get(space) {
            return Arc::clone(lock);
        }
        if locks.len() >= 256 {
            locks.retain(|_, lock| Arc::strong_count(lock) > 1);
        }
        let lock = Arc::new(RwLock::new(()));
        locks.insert(space.to_string(), Arc::clone(&lock));
        lock
    }

    fn healthy_global_read(
        &self,
    ) -> impl Future<Output = Result<RwLockReadGuard<'_, ()>, KipError>> + Send {
        Box::pin(async move {
            loop {
                let guard = self.lock.read().await;
                if !self.store.has_poisoned_handle()
                    && !self.store.has_pending_commit_recovery()
                    && !self.store.governance.control_recovery_needed()
                {
                    return Ok(guard);
                }
                drop(guard);
                let _write = self.lock.write().await;
                self.store.reopen_if_poisoned().await?;
            }
        })
    }

    /// Lock the target Space shared so disjoint spaces may write in parallel,
    /// then recover any prepared commit left by an earlier writer before reading.
    pub(crate) fn read_guard<'a>(
        &'a self,
        space: &str,
    ) -> impl Future<Output = Result<SpaceReadGuard<'a>, KipError>> + Send {
        let space_lock = self.space_lock(space);
        Box::pin(async move {
            let space_guard = space_lock.read_owned().await;
            let global = self.healthy_global_read().await?;
            Ok(SpaceReadGuard {
                _global: global,
                _space: space_guard,
            })
        })
    }

    /// Acquires an exclusive lock over one Space and shared global access
    /// (completing any pending recovery) for single-space KML writes.
    pub(crate) fn space_write_guard<'a>(
        &'a self,
        space: &str,
    ) -> impl Future<Output = Result<SpaceWriteGuard<'a>, KipError>> + Send {
        let space_lock = self.space_lock(space);
        Box::pin(async move {
            let space_guard = space_lock.write_owned().await;
            let global = self.healthy_global_read().await?;
            Ok(SpaceWriteGuard {
                _global: global,
                _space: space_guard,
            })
        })
    }
    /// Opens a Nexus on an existing database.
    ///
    /// Recovers durable commit plans before sweeping uncommitted pending shells.
    /// Control checkpoints distinguish a retained stream from interrupted delivery.
    pub fn connect(
        db: Arc<anda_db::database::AndaDB>,
    ) -> impl Future<Output = Result<Self, KipError>> + Send {
        Box::pin(async move {
            // A KIP 1.x database occupies the two collection names this engine is
            // about to open, with schemas that mean something else. Extract and
            // clear it first, or `Store::open` fails building an index on a field
            // the old schema never had — safe, but unreadable as a diagnosis.
            crate::migrate::prepare(&db).await?;
            let store = Store::open(db).await?;
            store.recover_commits().await?;
            store.sweep_pending().await?;
            store.install_core_package().await?;
            store.upgrade_bundled_packages().await?;
            store
                .governance
                .ensure_principal(PrincipalDraft {
                    principal_id: SYSTEM_PRINCIPAL.to_string(),
                    principal_class: principal_class::SYSTEM.to_string(),
                    display_name: "The Nexus itself".to_string(),
                    auth_provider: "engine".to_string(),
                    auth_subject: SYSTEM_PRINCIPAL.to_string(),
                })
                .await?;
            // Registered rather than special-cased, so that "unauthenticated" is a
            // Principal a policy can name — which is how a Space becomes publicly
            // readable on purpose (§28.2) instead of by an absent check.
            store
                .governance
                .ensure_principal(PrincipalDraft {
                    principal_id: ANONYMOUS_PRINCIPAL.to_string(),
                    principal_class: principal_class::ANONYMOUS.to_string(),
                    display_name: "An unauthenticated caller".to_string(),
                    auth_provider: "engine".to_string(),
                    auth_subject: String::new(),
                })
                .await?;
            store
                .open_or_create_space(SpaceDraft {
                    space_id: DEFAULT_SPACE.to_string(),
                    name: "Default MemorySpace".to_string(),
                    description: "The Space a request runs against when it names none.".to_string(),
                    owner_principal: SYSTEM_PRINCIPAL.to_string(),
                    ..Default::default()
                })
                .await?;
            store.adopt_unowned_spaces(SYSTEM_PRINCIPAL).await?;
            let spaces_col = store.spaces();
            let mut space_rows = futures::stream::iter(spaces_col.ids())
                .map(|id| {
                    let spaces_col = spaces_col.clone();
                    async move {
                        spaces_col
                            .get_as::<crate::store::rows::SpaceRow>(id)
                            .await
                            .map_err(crate::error::db_error)
                    }
                })
                .buffered(8);
            while let Some(space) = space_rows.next().await {
                let space = space?;
                store.ensure_control_history(&space).await?;
            }
            store.governance.recover_control_delivery().await?;
            let nexus = Self {
                store,
                default_space: DEFAULT_SPACE.to_string(),
                lock: Arc::new(RwLock::new(())),
                space_locks: Arc::new(parking_lot::Mutex::new(FxHashMap::default())),
                approval_lock: Arc::new(Mutex::new(())),
                resume_verifiers: Arc::new(Default::default()),
            };
            // A staged 1.x migration is finished here only when this Space already
            // has a Schema Environment — meaning a previous run activated the
            // host's packages and this is a restart, possibly one resuming an
            // interrupted load.
            //
            // On a *first* start there is nothing but Core, and finishing now would
            // decide the migration's vocabulary before the host has said what its
            // vocabulary is: every legacy type would be minted as a duplicate
            // symbol, and the host's `Person` and the migrated `Person` would
            // become two names for one word that no query can tell apart. So it
            // waits for `ensure_schema` instead.
            //
            // A failure here fails `connect`: a half-migrated brain that answers
            // queries is worse than one that refuses to start, because the answers
            // look ordinary.
            if nexus
                .store
                .get_space(DEFAULT_SPACE)
                .await?
                .schema_environment_version
                > 0
            {
                crate::migrate::load(&nexus).await?;
            }
            Ok(nexus)
        })
    }

    /// Finishes a staged KIP 1.x migration against the vocabulary now in force.
    ///
    /// A host that activates packages gets this for free from
    /// [`Self::ensure_schema`]. This is for one that activates nothing and still
    /// wants its 1.x rows converted — they will be, against a generated legacy
    /// package, which is the best mapping available when nothing better has been
    /// declared.
    ///
    /// Idempotent: a completed migration is a no-op, and an interrupted one
    /// resumes from where it stopped.
    pub fn finish_migration(&self) -> impl Future<Output = Result<(), KipError>> + Send {
        crate::migrate::load(self)
    }

    /// Wraps an already-open store, for a caller that has one.
    ///
    /// Takes no lock of its own beyond a fresh one, so this is for read paths
    /// that are already holding the caller's lock.
    pub(crate) fn attach(store: Store) -> Self {
        Self {
            store,
            default_space: DEFAULT_SPACE.to_string(),
            lock: Arc::new(RwLock::new(())),
            space_locks: Arc::new(parking_lot::Mutex::new(FxHashMap::default())),
            approval_lock: Arc::new(Mutex::new(())),
            resume_verifiers: Arc::new(Default::default()),
        }
    }

    /// Opens a session for an authenticated caller.
    ///
    /// The [`AuthContext`] must come from what the host observed about the
    /// connection, never from the request body — the envelope's own
    /// documentation calls its context non-authoritative, because an Agent
    /// under prompt injection can write anything into it (§10).
    pub fn session(&self, auth: AuthContext) -> Session {
        Session {
            nexus: self.clone(),
            auth: Arc::new(auth),
            #[cfg(feature = "simulation")]
            simulated_lifecycle_time: None,
            #[cfg(feature = "simulation")]
            simulated_evaluation_time: None,
        }
    }

    /// Declares what the host serves around this Nexus: a Memory Interface
    /// binding, durable Brain Runtime workers, receiver fencing (§67.4).
    ///
    /// A raw Nexus answers `false` for all three; this is how a host that
    /// serves them says so, before it shares the Nexus. The declaration is
    /// checked against this engine — a level whose Nexus level this engine
    /// does not claim is refused rather than advertised (Memory Interface §2)
    /// — and replaces any earlier one. It is process state, never persisted:
    /// a restarted host declares again what it serves.
    pub fn set_host_capabilities(
        &self,
        host: crate::meta::HostCapabilities,
    ) -> Result<(), KipError> {
        host.validate()?;
        self.store.set_host_capabilities(host);
        Ok(())
    }

    /// What the host has declared; empty for a raw Nexus.
    pub fn host_capabilities(&self) -> crate::meta::HostCapabilities {
        self.store.host_capabilities()
    }

    /// A session as the engine's own Principal (§28.2).
    pub fn system_session(&self) -> Session {
        self.session(AuthContext::system())
    }

    /// The Governance Control Plane.
    ///
    /// A **host** handle, and deliberately not an authorized one: whoever holds
    /// a `&CognitiveNexus` is the process that opened the database, and asking
    /// that process to prove to itself that it may configure its own Space
    /// would be theatre. Authorization is what happens to *callers*, and a
    /// caller reaches the engine through a session, never through this.
    ///
    /// Which is also why Governance mutation lives here rather than in KML: a
    /// language a model writes must not be a language that can change who
    /// controls the Space (§20.10).
    pub fn governance(&self) -> &crate::governance::store::GovernanceStore {
        &self.store.governance
    }

    /// Installs a Schema Package artifact. Installing does not activate it.
    pub fn install_package(
        &self,
        package: &SchemaPackage,
        source: &str,
    ) -> impl Future<Output = Result<crate::schema::PackageRef, KipError>> + Send {
        Box::pin(async move {
            let _guard = self.lock.write().await;
            self.store.install_package(package, source).await
        })
    }

    /// Activates a Schema Lock in a Space, minting the next environment version.
    pub fn activate_schema(
        &self,
        space_id: &str,
        lock: crate::schema::SchemaLock,
    ) -> impl Future<Output = Result<SchemaEnvironment, KipError>> + Send {
        Box::pin(async move {
            let _guard = self.lock.write().await;
            self.store.activate_schema(space_id, lock).await
        })
    }

    /// Installs each artifact and puts exactly those packages in force in a
    /// Space.
    ///
    /// This is the bootstrap a host runs on start: `artifacts` is `(source,
    /// JSON)`, where the source is recorded on the installed package row so
    /// `LIST PACKAGES` can say where an artifact entered. The resulting Schema
    /// Lock names exactly the packages given — a host owns its Space's lock, so
    /// dropping an artifact from the list deactivates it — and is activated
    /// only when it differs from the one already in force.
    ///
    /// Installing is still not activating (§20.12): this activates because the
    /// caller said which packages to activate, not because they were installed.
    pub fn install_and_activate(
        &self,
        artifacts: &[(&str, &str)],
        space_id: &str,
    ) -> impl Future<Output = Result<SchemaEnvironment, KipError>> + Send {
        Box::pin(async move {
            let mut lock = crate::schema::SchemaLock::default();
            for (source, artifact) in artifacts {
                let package = SchemaPackage::parse(artifact).map_err(|err| {
                    KipError::new(
                        err.code,
                        format!("schema package from {source}: {}", err.message),
                    )
                })?;
                let package_ref = self.install_package(&package, source).await?;
                lock.packages.insert(
                    package_ref.package_id.clone(),
                    package_ref.version.to_string(),
                );
                lock.states
                    .insert(package_ref.package_id, crate::schema::PackageState::Active);
            }
            self.ensure_schema(space_id, lock).await
        })
    }

    /// Activates `lock` in a Space, but only when it differs from the one
    /// already in force.
    ///
    /// This is what a host calls on every start. Every activation mints a new
    /// environment version (§20.8), so a host that unconditionally re-activated
    /// its baseline lock would walk the version forward on each restart —
    /// invalidating clients' `preconditions.schema_environment_version` and
    /// filling `HISTORY` with schema changes that changed nothing.
    pub fn ensure_schema(
        &self,
        space_id: &str,
        lock: crate::schema::SchemaLock,
    ) -> impl Future<Output = Result<SchemaEnvironment, KipError>> + Send {
        Box::pin(async move {
            self.activate_if_changed(space_id, lock).await?;
            // A 1.x migration staged by `connect` waits for exactly this moment: the
            // host has now said what its vocabulary is, so a legacy `Person` can be
            // carried onto the host's `Person` instead of becoming a second symbol
            // spelled the same way. Outside the write guard, because the load runs
            // its KML through the ordinary engine — which takes that guard itself.
            crate::migrate::load(self).await?;
            self.store.schema_environment(space_id).await
        })
    }

    /// Activates `lock` when it differs from the one in force, and nothing else.
    ///
    /// Separate from [`Self::ensure_schema`] because the migration load calls
    /// it: going through `ensure_schema` there would re-enter the load that is
    /// already running.
    pub(crate) fn activate_if_changed(
        &self,
        space_id: &str,
        lock: crate::schema::SchemaLock,
    ) -> impl Future<Output = Result<SchemaEnvironment, KipError>> + Send {
        Box::pin(async move {
            let _guard = self.lock.write().await;
            let current = self.store.shared_schema_environment(space_id).await?;
            let mut lock = lock;
            crate::migrate::retain_legacy_package(&current.lock, &mut lock);
            lock.retain_space_local(&current.lock);
            if current.lock == lock {
                return Ok((*current).clone());
            }
            self.store.activate_schema(space_id, lock).await
        })
    }

    /// Imports a Cognitive Capsule into a Space (§39.3, the `merge` mode).
    ///
    /// A host operation, not a KIP command: KML has no import clause and META
    /// is read-only, so the only thing an Agent can do through the protocol is
    /// `PREVIEW IMPORT CAPSULE`. Deciding that this Space accepts another
    /// Brain's cognition is the host's call, and leaving it outside the command
    /// surface keeps a prompt from making it.
    ///
    /// Re-importing the same artifact is idempotent: every record resolves back
    /// to the element the first import created.
    pub fn import_capsule(
        &self,
        capsule: &anda_kip::Capsule,
        space_id: &str,
    ) -> impl Future<Output = Result<crate::capsule::ImportReport, KipError>> + Send {
        Box::pin(async move {
            let _guard = self.lock.write().await;
            self.store.reopen_if_poisoned().await?;
            crate::capsule::import(
                self,
                capsule,
                space_id,
                false,
                AuthContext::system(),
                false,
                &[],
            )
            .await
        })
    }

    /// Imports a Capsule into quarantine rather than into recall (§39.2).
    ///
    /// The `isolate` mode, for cognition whose sender, schema or contents have
    /// not been reviewed: the records land durably and auditably, a reviewer
    /// with the right permission can read them, and nothing recalls, projects
    /// or acts on them until somebody releases each one. That is the honest
    /// answer to "should I accept this?" — accept it where it cannot do
    /// anything, and decide afterwards.
    pub fn import_capsule_isolated(
        &self,
        capsule: &anda_kip::Capsule,
        space_id: &str,
    ) -> impl Future<Output = Result<crate::capsule::ImportReport, KipError>> + Send {
        Box::pin(async move {
            let _guard = self.lock.write().await;
            self.store.reopen_if_poisoned().await?;
            crate::capsule::import(
                self,
                capsule,
                space_id,
                false,
                AuthContext::system(),
                true,
                &[],
            )
            .await
        })
    }

    /// The Space a request runs against.
    ///
    /// A Space named in the envelope must exist: creating one implicitly would
    /// let a typo silently start a second, empty memory rather than failing.
    async fn space_of(&self, request: &Request) -> Result<String, KipError> {
        let named = match &request.space {
            Some(SpaceSelector { id: Some(id), .. }) => id.clone(),
            Some(SpaceSelector { uri: Some(uri), .. }) => uri.clone(),
            _ => return Ok(self.default_space.clone()),
        };
        self.store.get_space(&named).await?;
        Ok(named)
    }

    /// Recovers interrupted native commits and poisoned handles under the
    /// same exclusive lock as writes. Trusted hosts use this after draining
    /// their cancelled workers; it does not rerun model or business actions.
    pub fn recover(&self) -> impl Future<Output = Result<(), KipError>> + Send {
        Box::pin(async move {
            let _guard = self.lock.write().await;
            self.store.reopen_if_poisoned().await
        })
    }

    /// Flushes and closes the underlying database.
    pub async fn close(&self) -> Result<(), KipError> {
        let _guard = self.lock.write().await;
        self.store.db.close().await.map_err(crate::error::db_error)
    }
}

/// One authenticated caller's view of a Nexus.
///
/// This is the type a multi-tenant host executes through: it authenticates the
/// caller itself, builds an [`AuthContext`] from what it observed, and every
/// command run here is authorized against the control plane before it touches
/// anything.
///
/// A session holds identity, not authority. Authority is resolved from the
/// control plane on each request, so a session that has been running since
/// January does not still hold what January's Grants said (§28.6).
#[derive(Clone)]
pub struct Session {
    pub(crate) nexus: CognitiveNexus,
    pub(crate) auth: Arc<AuthContext>,
    #[cfg(feature = "simulation")]
    simulated_lifecycle_time: Option<String>,
    #[cfg(feature = "simulation")]
    simulated_evaluation_time: Option<String>,
}

impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Session")
            .field("principal_id", &self.auth.principal_id)
            .finish_non_exhaustive()
    }
}

impl Session {
    /// Overrides only expiry eligibility for this trusted engine session.
    ///
    /// Available only with `simulation`, for isolated host-driven experiments.
    /// Ordinary KIP requests cannot set it. It affects `sweep_expired`;
    /// authentication, grants/policies, task leases, KQL's default valid time,
    /// transaction timestamps and Governance audit continue using real time.
    /// An Assertion's `expired` is computed from world time at every read
    /// (§14.3), so no clock here stores it.
    #[cfg(feature = "simulation")]
    pub fn with_simulated_lifecycle_time(mut self, at: &str) -> Result<Self, KipError> {
        if self.auth.principal_id != SYSTEM_PRINCIPAL
            || self.auth.auth_method != "engine"
            || !self.auth.delegation_chain.is_empty()
        {
            return Err(KipError::not_authorized(
                "simulated lifecycle time requires a direct engine system session",
            ));
        }
        self.simulated_lifecycle_time =
            Some(crate::time::normalize(at, "simulated lifecycle time")?);
        Ok(self)
    }

    /// Override only EvaluationRecord cutoff eligibility in an isolated host
    /// experiment. Audit/transaction time, observer timestamps, authentication,
    /// policy authority and leases remain on the real clock. This cannot be set
    /// by serialized KIP input or a delegated/service Principal.
    #[cfg(feature = "simulation")]
    pub fn with_simulated_evaluation_time(mut self, at: &str) -> Result<Self, KipError> {
        if self.auth.principal_id != SYSTEM_PRINCIPAL
            || self.auth.auth_method != "engine"
            || !self.auth.delegation_chain.is_empty()
        {
            return Err(KipError::not_authorized(
                "simulated evaluation time requires a direct engine system session",
            ));
        }
        self.simulated_evaluation_time =
            Some(crate::time::normalize(at, "simulated evaluation time")?);
        Ok(self)
    }

    /// Business eligibility only. Never pass this value into AuthContext,
    /// authority resolution, lease verification or transaction/audit creation.
    fn lifecycle_time(&self) -> String {
        #[cfg(feature = "simulation")]
        if let Some(at) = &self.simulated_lifecycle_time {
            return at.clone();
        }
        crate::time::now()
    }

    /// The identity this session runs as.
    pub fn auth(&self) -> &AuthContext {
        &self.auth
    }

    /// The Nexus underneath.
    pub fn nexus(&self) -> &CognitiveNexus {
        &self.nexus
    }

    /// What this Principal may do in a Space, resolved fresh.
    pub fn effective_authority(
        &self,
        space_id: &str,
    ) -> impl Future<Output = Result<EffectiveAuthority, KipError>> + Send {
        EffectiveAuthority::resolve(&self.nexus.store, space_id, &self.auth)
    }

    /// Reads the Governance audit for a Space (§29).
    ///
    /// Its own permission, because the audit says what everyone else did: a
    /// caller who may read a Space's cognition has not thereby earned the right
    /// to read who has been reading it.
    pub fn read_audit(
        &self,
        space_id: &str,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<crate::governance::rows::GovernanceAuditRow>, KipError>> + Send
    {
        Box::pin(async move {
            let _guard = self.nexus.read_guard(space_id).await?;
            let authority = self.authority(space_id, &self.auth).await?;
            authority
                .authorize(
                    Permission::ReadAudit,
                    &ResourceContext::default(),
                    &self.auth,
                )
                .into_result()?;
            self.nexus
                .store
                .governance
                .read_audit(space_id, limit)
                .await
        })
    }

    /// What this Principal could do in a Space at a past instant (§48.5).
    ///
    /// A historical answer, and nothing more: that a Principal could read
    /// something in January says nothing about whether it can today (§48.5).
    /// Reading it needs `read_governance_history`, which is separate from
    /// `read_audit` — one is what the control plane *was*, the other is what
    /// people *did*.
    pub fn access_as_of(
        &self,
        space_id: &str,
        at: &str,
    ) -> impl Future<Output = Result<EffectiveAuthority, KipError>> + Send {
        Box::pin(async move {
            let _guard = self.nexus.read_guard(space_id).await?;
            let now = self.authority(space_id, &self.auth).await?;
            now.authorize(
                Permission::ReadGovernanceHistory,
                &ResourceContext::default(),
                &self.auth,
            )
            .into_result()?;
            let at = crate::time::normalize(at, "AS OF")?;
            EffectiveAuthority::resolve_at(&self.nexus.store, space_id, &self.auth, &at).await
        })
    }

    /// Raises or lowers how strongly one element may influence action.
    ///
    /// Raising is bounded by the element's authority lineage, so no chain of
    /// summarizing turns a descriptive note into an executable one (§31.5).
    /// Lowering is deliberately as easy as the permission itself: an incident
    /// response that had to wait for an approval would arrive late (§31.5).
    ///
    /// Returns the ceiling the element carried before.
    pub fn elevate_authority(
        &self,
        space_id: &str,
        element: crate::id::ElementId,
        class: &str,
    ) -> impl Future<Output = Result<String, KipError>> + Send {
        Box::pin(async move {
            self.with_authority(space_id, async |authority| {
                crate::governance::element::elevate_authority(
                    &self.nexus.store,
                    space_id,
                    element,
                    class,
                    &authority,
                    &self.auth,
                )
                .await
            })
            .await
        })
    }

    /// Holds an element out of ordinary use, pending review (§39.2).
    ///
    /// Not a retraction: it says this Brain does not currently allow ordinary
    /// use of the element, which is a statement about this Brain and not about
    /// whoever wrote it (§39.2).
    pub fn quarantine(
        &self,
        space_id: &str,
        element: crate::id::ElementId,
        reason: &str,
    ) -> impl Future<Output = Result<(), KipError>> + Send {
        Box::pin(async move {
            self.with_authority(space_id, async |authority| {
                crate::governance::element::quarantine(
                    &self.nexus.store,
                    space_id,
                    element,
                    reason,
                    &authority,
                    &self.auth,
                )
                .await
            })
            .await
        })
    }

    /// Returns a quarantined element to ordinary use.
    pub fn release_quarantine(
        &self,
        space_id: &str,
        element: crate::id::ElementId,
    ) -> impl Future<Output = Result<(), KipError>> + Send {
        Box::pin(async move {
            self.with_authority(space_id, async |authority| {
                crate::governance::element::release(
                    &self.nexus.store,
                    space_id,
                    element,
                    &authority,
                    &self.auth,
                )
                .await
            })
            .await
        })
    }

    /// Returns an element the 1.x migration archived on a stamped TTL; only
    /// the migration's own repair reaches it.
    pub(crate) fn restore_migrated(
        &self,
        space_id: &str,
        element: crate::id::ElementId,
    ) -> impl Future<Output = Result<(), KipError>> + Send {
        Box::pin(async move {
            self.with_authority(space_id, async |authority| {
                crate::governance::element::restore_migrated(
                    &self.nexus.store,
                    space_id,
                    element,
                    &authority,
                    &self.auth,
                )
                .await
            })
            .await
        })
    }

    /// Acts on the elements whose retention has lapsed (§19.1, §19.2).
    ///
    /// `retention.expires_at` says when the *record* stops being kept. It is not
    /// `valid_time.until`, which says when the claim stops applying, and it is not
    /// archival, which says the element is out of ordinary recall while still
    /// being kept. Until this existed the field was written, indexed, and never
    /// read — a caller could set a 90-day expiry and the engine would keep the
    /// record forever without ever saying it would not honor it.
    ///
    /// This is an explicit sweep rather than a background timer, and the
    /// capability answer says so. A Nexus is a library inside somebody's process:
    /// a thread that deleted memory on its own schedule would act while no request
    /// was in flight and no Principal was accountable for it. The host decides
    /// when forgetting happens; the engine decides what may be forgotten.
    ///
    /// Four gates, in this order:
    ///
    /// 1. `manage_retention` at Space scope — reaching the whole Space's lifecycle
    ///    is not something an element-scoped Grant should confer;
    /// 2. the action's own permission per element (`archive`, `tombstone`,
    ///    `purge`), because expiry is not an exemption from what those cost;
    /// 3. `legal_hold`, which stops erasure for everyone (§60.3);
    /// 4. per-element authorization, so a sweep cannot reach what the caller
    ///    cannot see.
    ///
    /// A held or unauthorized element is **skipped and counted**, not silently
    /// dropped: the answer says how many were left and why, because "swept 4"
    /// when 9 expired is the shape of a compliance failure nobody notices.
    pub fn sweep_expired(
        &self,
        space_id: &str,
        action: RetentionAction,
        limit: usize,
    ) -> impl Future<Output = Result<RetentionSweep, KipError>> + Send {
        Box::pin(async move {
            // The guard is taken here rather than by `governed`, because the sweep
            // body needs the resolved authority and holding it across a second
            // acquisition would deadlock. `gated_under` therefore does the gate and
            // the spend against the authority this already resolved, and this does
            // the guard.
            let _guard = self.nexus.lock.write().await;
            self.nexus.store.reopen_if_poisoned().await?;
            let authority = self.authority(space_id, &self.auth).await?;
            self.gated_under(&authority, Permission::ManageRetention, async || {
                let now = self.lifecycle_time();
                let mut report = RetentionSweep::default();
                let expired = self.nexus.store.expired_elements(space_id, &now).await?;
                for id in expired {
                    if report.swept.len() >= limit {
                        report.remaining += 1;
                        continue;
                    }
                    let element = match self.nexus.store.get_element(id).await {
                        Ok(element) => element,
                        Err(_) => continue,
                    };
                    // §60.3: a hold blocks removal for everyone, including a sweep the
                    // holder authorized. Reported as held rather than as failed, because
                    // nothing went wrong — the record is being kept on purpose.
                    if element
                        .retention()
                        .get("legal_hold")
                        .and_then(anda_kip::Json::as_bool)
                        .unwrap_or(false)
                    {
                        report.held += 1;
                        continue;
                    }
                    let outcome = match action {
                        RetentionAction::Archive => {
                            crate::governance::element::archive_expired(
                                &self.nexus.store,
                                space_id,
                                id,
                                &authority,
                                &self.auth,
                            )
                            .await
                        }
                        RetentionAction::Tombstone => {
                            crate::governance::element::tombstone_expired(
                                &self.nexus.store,
                                space_id,
                                id,
                                &authority,
                                &self.auth,
                            )
                            .await
                        }
                    };
                    match outcome {
                        Ok(()) => report.swept.push(id.to_string()),
                        Err(_) => report.refused += 1,
                    }
                }
                Ok(report)
            })
            .await
        })
    }

    /// Designates the Concept this Space treats as its semantic `$self` (§5.6).
    ///
    /// A Governance operation and not a KML clause, because §5.6 makes the
    /// designation protected Space configuration: "ordinary KML MUST NOT
    /// create or change it". Cognitive content that could name the Brain's own
    /// identity would be content deciding who the Brain is, which is the
    /// laundering §88.8 is about.
    ///
    /// Every Capsule rule about source and destination `$self` (§38.4, §38.5)
    /// refers to this designation, and a Space that has designated none has no
    /// `$self` for those rules to map onto.
    ///
    /// Pass `None` to clear it.
    pub fn designate_self(
        &self,
        space_id: &str,
        concept: Option<crate::id::ElementId>,
    ) -> impl Future<Output = Result<(), KipError>> + Send {
        Box::pin(async move {
            self.governed(space_id, Permission::ManagePolicy, async || {
                let mut row = self.nexus.store.get_space(space_id).await?;
                row.self_concept = match concept {
                    Some(id) => {
                        // Refused rather than stored as a name nothing resolves: every
                        // `$self` rule downstream dereferences it, and a dangling one
                        // would make the Space's own identity a broken link.
                        let element = self.nexus.store.get_element(id).await?;
                        if element.kind() != anda_kip::ElementKind::Concept {
                            return Err(KipError::structural_reference_invalid(format!(
                                "{id} is a {:?}; a Space's self identity is a Concept (§5.6)",
                                element.kind()
                            )));
                        }
                        if element.space() != space_id {
                            return Err(KipError::structural_reference_invalid(format!(
                                "{id} belongs to another Space; a self identity is Space-local (§5.3)"
                            )));
                        }
                        id.to_string()
                    }
                    None => String::new(),
                };
                self.nexus.store.put_space(&row).await
            })
            .await
        })
    }

    // --- the governed control plane -------------------------------------
    //
    // §29 registers a name for each control-plane operation, and until these
    // existed no gate asked for any of them: a Grant listing `manage_grants`
    // conferred nothing, which is the failure mode the registry exists to
    // prevent — authority that looks conferred and is not, discovered during
    // an incident.
    //
    // These do not put the control plane in reach of cognition. No KML clause
    // and no META command resolves to any of them, which is what keeps a
    // prompt injection off the plane; they are host calls, and what changed is
    // that a host call made *as a Principal* is now authorized as that
    // Principal. `nexus.governance()` remains the host's own unguarded path,
    // for the bootstrap that has to happen before any Grant exists.

    /// Takes the one approval a control-plane operation needs, at Space scope.
    fn gate_control_plane(
        &self,
        authority: &EffectiveAuthority,
        permission: Permission,
    ) -> impl Future<Output = Result<Vec<Approved>, KipError>> + Send {
        Box::pin(async move {
            let resource = ResourceContext::default();
            let decision = authority.authorize(permission, &resource, &self.auth);
            self.gate(authority, &self.auth, vec![decision]).await
        })
    }

    /// Spends approvals only after the operation they authorized succeeded.
    fn spend(&self, approvals: Vec<Approved>) -> impl Future<Output = Result<(), KipError>> + Send {
        Box::pin(async move {
            for approved in approvals {
                approved.spend(&self.nexus.store).await?;
            }
            Ok(())
        })
    }

    /// Runs one control-plane operation, gated and under the write guard.
    ///
    /// The ceremony every host call below used to repeat: take the engine's
    /// write guard, recover a poisoned handle, take the one approval §29 asks
    /// for, run the operation, and spend the approval **only once it
    /// succeeded** — an approval is authority to perform the operation, and an
    /// operation that failed did not perform it.
    ///
    /// Writing it once is not only shorter. Each of the three steps fails
    /// silently when it is forgotten: a missing guard corrupts under
    /// concurrency, a missing recovery bricks the Nexus after a poisoned
    /// flush, and an unspent approval stays available for a second use.
    pub(crate) fn governed<T>(
        &self,
        space_id: &str,
        permission: Permission,
        operation: impl AsyncFnOnce() -> Result<T, KipError>,
    ) -> impl Future<Output = Result<T, KipError>> {
        Box::pin(async move {
            let _guard = self.nexus.lock.write().await;
            self.nexus.store.reopen_if_poisoned().await?;
            self.gated(space_id, permission, operation).await
        })
    }

    /// The same gate and spend, for a caller that handles the guard itself.
    ///
    /// Called only after acquiring the execution guard. Resolving authority,
    /// performing the operation and settling its approvals share that guard.
    fn gated<T>(
        &self,
        space_id: &str,
        permission: Permission,
        operation: impl AsyncFnOnce() -> Result<T, KipError>,
    ) -> impl Future<Output = Result<T, KipError>> {
        Box::pin(async move {
            let authority = self.authority(space_id, &self.auth).await?;
            self.gated_under(&authority, permission, operation).await
        })
    }

    /// The same, for a caller that has already resolved the authority.
    ///
    /// Resolving one reads the Space row, the caller's Grants, Delegations and
    /// group memberships and the active policy version; a caller whose body
    /// needs the authority too must not pay for that twice.
    pub(crate) fn gated_under<T>(
        &self,
        authority: &EffectiveAuthority,
        permission: Permission,
        operation: impl AsyncFnOnce() -> Result<T, KipError>,
    ) -> impl Future<Output = Result<T, KipError>> {
        Box::pin(async move {
            let approvals = self.gate_control_plane(authority, permission).await?;
            let result = operation().await?;
            self.spend(approvals).await?;
            Ok(result)
        })
    }

    /// Runs one element-level Governance operation under this Space's authority.
    ///
    /// No Space-scope gate: these authorize *per element*, inside
    /// [`governance::element`](crate::governance::element), because reaching
    /// one element is not reaching the Space.
    pub(crate) fn with_authority<T>(
        &self,
        space_id: &str,
        operation: impl AsyncFnOnce(EffectiveAuthority) -> Result<T, KipError>,
    ) -> impl Future<Output = Result<T, KipError>> {
        Box::pin(async move {
            let _guard = self.nexus.lock.write().await;
            self.nexus.store.reopen_if_poisoned().await?;
            let authority = self.authority(space_id, &self.auth).await?;
            operation(authority).await
        })
    }

    fn require_host_identity(&self) -> Result<(), KipError> {
        if self.auth.principal_id != SYSTEM_PRINCIPAL
            || self.auth.auth_method != "engine"
            || !self.auth.delegation_chain.is_empty()
        {
            return Err(KipError::not_authorized(
                "global identity administration requires a direct engine system session",
            ));
        }
        Ok(())
    }

    /// Creates a Grant in this Space (§29, `manage_grants`).
    ///
    /// The actions are checked against the registry before the record is
    /// written: a Grant naming a permission this engine does not implement
    /// confers nothing, and the holder must learn that here rather than during
    /// an incident.
    pub fn create_grant(
        &self,
        space_id: &str,
        draft: GrantDraft,
    ) -> impl Future<Output = Result<GrantRow, KipError>> + Send {
        Box::pin(async move {
            self.governed(space_id, Permission::ManageGrants, async || {
                for action in &draft.actions {
                    Permission::parse(action)?;
                }
                self.nexus
                    .governance()
                    .create_grant(
                        GrantDraft {
                            space_id: space_id.to_string(),
                            ..draft
                        },
                        &self.auth.principal_id,
                    )
                    .await
            })
            .await
        })
    }

    /// Revokes a Grant (§29, `manage_grants`). Revoked, never deleted.
    pub fn revoke_grant(
        &self,
        space_id: &str,
        id: u64,
    ) -> impl Future<Output = Result<(), KipError>> + Send {
        Box::pin(async move {
            self.governed(space_id, Permission::ManageGrants, async || {
                let row = self.nexus.governance().grant(id).await?.ok_or_else(|| {
                    KipError::not_found_or_not_visible("control record unavailable")
                })?;
                require_control_space(space_id, &row.space_id)?;
                self.nexus
                    .governance()
                    .revoke_grant(id, &self.auth.principal_id)
                    .await
            })
            .await
        })
    }

    /// Creates a Delegation (§29).
    ///
    /// Which permission this asks for depends on whose authority is being
    /// passed on, and the distinction is the whole reason both names exist:
    /// conferring part of *one's own* authority is `delegate`, and
    /// administering a Delegation between two other Principals is
    /// `manage_delegation`. Collapsing them would let anyone who may delegate
    /// their own authority hand out somebody else's.
    pub fn create_delegation(
        &self,
        space_id: &str,
        draft: DelegationDraft,
    ) -> impl Future<Output = Result<DelegationRow, KipError>> + Send {
        Box::pin(async move {
            let permission = if draft.delegator_principal == self.auth.principal_id {
                Permission::Delegate
            } else {
                Permission::ManageDelegation
            };
            self.governed(space_id, permission, async || {
                for action in &draft.actions {
                    Permission::parse(action)?;
                }
                self.nexus
                    .governance()
                    .create_delegation(
                        DelegationDraft {
                            space_id: space_id.to_string(),
                            ..draft
                        },
                        &self.auth.principal_id,
                    )
                    .await
            })
            .await
        })
    }

    /// Revokes a Delegation (§29, `manage_delegation`).
    ///
    /// Revoking one's own asks for the same thing as revoking another's:
    /// unlike conferring, withdrawing authority is never the more dangerous
    /// direction, and a caller who could not reach the record could not
    /// withdraw at all.
    pub fn revoke_delegation(
        &self,
        space_id: &str,
        id: u64,
    ) -> impl Future<Output = Result<(), KipError>> + Send {
        Box::pin(async move {
            self.governed(space_id, Permission::ManageDelegation, async || {
                let row = self
                    .nexus
                    .governance()
                    .delegation(id)
                    .await?
                    .ok_or_else(|| {
                        KipError::not_found_or_not_visible("control record unavailable")
                    })?;
                require_control_space(space_id, &row.space_id)?;
                self.nexus
                    .governance()
                    .revoke_delegation(id, &self.auth.principal_id)
                    .await
            })
            .await
        })
    }

    /// Creates or replaces a global Principal group. Requires a direct system
    /// session as well as `manage_membership`; Space grants are not global authority.
    pub fn put_group(
        &self,
        space_id: &str,
        draft: GroupDraft,
    ) -> impl Future<Output = Result<PrincipalGroupRow, KipError>> + Send {
        Box::pin(async move {
            self.require_host_identity()?;
            self.governed(space_id, Permission::ManageMembership, async || {
                self.nexus
                    .governance()
                    .put_group(draft, &self.auth.principal_id)
                    .await
            })
            .await
        })
    }

    /// Suspends or restores a global Principal. Requires a direct system session
    /// as well as `manage_membership`.
    pub fn set_principal_status(
        &self,
        space_id: &str,
        principal_id: &str,
        status: &str,
    ) -> impl Future<Output = Result<PrincipalRow, KipError>> + Send {
        Box::pin(async move {
            self.require_host_identity()?;
            self.governed(space_id, Permission::ManageMembership, async || {
                self.nexus
                    .governance()
                    .set_principal_status(principal_id, status, &self.auth.principal_id)
                    .await
            })
            .await
        })
    }

    /// Binds a Principal to a semantic actor (§17, `manage_actor_binding`).
    ///
    /// The record that decides whether writing `asserted_by: ?alice` is
    /// attributed recording or speaking as Alice, so writing one is more
    /// authority than either — a writer who could bind itself could authorize
    /// its own impersonation.
    pub fn create_binding(
        &self,
        space_id: &str,
        draft: ActorBindingDraft,
    ) -> impl Future<Output = Result<ActorBindingRow, KipError>> + Send {
        Box::pin(async move {
            self.governed(space_id, Permission::ManageActorBinding, async || {
                if draft.scope == crate::governance::store::ANY_SPACE {
                    self.require_host_identity()?;
                } else {
                    require_control_space(space_id, &draft.scope)?;
                }
                self.nexus
                    .governance()
                    .create_binding(draft, &self.auth.principal_id)
                    .await
            })
            .await
        })
    }

    /// Revokes an ActorBinding (§17, `manage_actor_binding`).
    pub fn revoke_binding(
        &self,
        space_id: &str,
        id: u64,
    ) -> impl Future<Output = Result<(), KipError>> + Send {
        Box::pin(async move {
            self.governed(space_id, Permission::ManageActorBinding, async || {
                let row = self.nexus.governance().binding(id).await?;
                if row.scope == crate::governance::store::ANY_SPACE {
                    self.require_host_identity()?;
                } else {
                    require_control_space(space_id, &row.scope)?;
                }
                self.nexus
                    .governance()
                    .revoke_binding(id, &self.auth.principal_id)
                    .await
            })
            .await
        })
    }

    /// Publishes a Governance Policy version (§29, `manage_policy`).
    pub fn publish_policy(
        &self,
        space_id: &str,
        draft: PolicyDraft,
    ) -> impl Future<Output = Result<GovernancePolicyRow, KipError>> + Send {
        Box::pin(async move {
            self.governed(space_id, Permission::ManagePolicy, async || {
                require_control_space(space_id, &draft.space_id)?;
                if let Some(previous) = self
                    .nexus
                    .governance()
                    .active_policy(&draft.policy_id)
                    .await?
                {
                    require_control_space(space_id, &previous.space_id)?;
                }
                self.nexus
                    .governance()
                    .publish_policy(draft, &self.auth.principal_id)
                    .await
            })
            .await
        })
    }

    /// Supplies one of the independent approvals a high-risk operation needs
    /// (§40, `approve_high_risk`).
    ///
    /// Its own permission rather than the operation's: the point of an
    /// independent approval is that the approver is not the one asking, so the
    /// authority to approve cannot be the authority to act.
    pub fn approve(
        &self,
        space_id: &str,
        id: u64,
        note: &str,
    ) -> impl Future<Output = Result<ApprovalRow, KipError>> + Send {
        Box::pin(async move {
            self.governed(space_id, Permission::ApproveHighRisk, async || {
                let row = self
                    .nexus
                    .governance()
                    .find_approval(id)
                    .await?
                    .ok_or_else(|| {
                        KipError::not_found_or_not_visible("control record unavailable")
                    })?;
                require_control_space(space_id, &row.space_id)?;
                self.nexus
                    .governance()
                    .approve(id, &self.auth.principal_id, note)
                    .await
            })
            .await
        })
    }

    /// Installs a Schema Package artifact (§20, `manage_schema`).
    ///
    /// Installing does not activate: what a symbol means in this Space is
    /// decided by the Schema Lock, and this only makes an artifact available
    /// to be locked onto.
    pub fn install_package(
        &self,
        space_id: &str,
        artifact: &SchemaPackage,
        source: &str,
    ) -> impl Future<Output = Result<crate::schema::PackageRef, KipError>> + Send {
        Box::pin(async move {
            self.governed(space_id, Permission::ManageSchema, async || {
                self.nexus.store.install_package(artifact, source).await
            })
            .await
        })
    }

    /// Activates a Schema Lock over the installed artifacts (§20,
    /// `manage_schema`).
    ///
    /// The operation that changes what every stored symbol resolves to, which
    /// is why it is gated rather than treated as configuration: a package
    /// swapped underneath a Space rewrites the meaning of cognition already
    /// written.
    pub fn activate_schema(
        &self,
        space_id: &str,
        lock: crate::schema::SchemaLock,
    ) -> impl Future<Output = Result<SchemaEnvironment, KipError>> + Send {
        Box::pin(async move {
            self.governed(space_id, Permission::ManageSchema, async || {
                self.nexus.store.activate_schema(space_id, lock).await
            })
            .await
        })
    }

    /// Promotes a draft symbol onto a symbol of the same kind in an installed
    /// package (§20.16, `manage_schema`): a Schema migration recorded as a
    /// lineage mapping in the Space's Schema Environment. `from` is the draft
    /// symbol's local name or exact reference, `to` the target's. Returns the
    /// new environment version. Nothing is ever promoted implicitly.
    pub fn promote_draft_symbol(
        &self,
        space_id: &str,
        kind: crate::schema::SymbolKind,
        from: &str,
        to: &str,
    ) -> impl Future<Output = Result<u64, KipError>> + Send {
        Box::pin(async move {
            let origin = serde_json::to_value(anda_kip::ReceiptOrigin {
                principal_id: self.auth.principal_id.clone(),
                actor_binding_id: None,
                delegation_digest: crate::tx::delegation_digest(&self.auth.delegation_chain),
            })
            .unwrap_or(Json::Null);
            self.governed(space_id, Permission::ManageSchema, async || {
                let row = self
                    .nexus
                    .store
                    .promote_draft_symbol(space_id, kind, from, to, origin)
                    .await?;
                Ok(row.schema_environment_version)
            })
            .await
        })
    }

    /// Accepts another Brain's cognition into a Space (§29, `import`).
    ///
    /// Its own permission, and not `create`: the difference between writing
    /// what this Brain concluded and admitting what another one did is the
    /// whole of §78, and an importer running under a writer's Grant would
    /// erase it. `isolate` lands the records in quarantine (§39.2), which is
    /// the honest answer to "should I accept this?" — accept it where it
    /// cannot do anything, and decide afterwards.
    pub fn import_capsule(
        &self,
        space_id: &str,
        capsule: &anda_kip::Capsule,
        isolate: bool,
    ) -> impl Future<Output = Result<crate::capsule::ImportReport, KipError>> + Send {
        self.import_capsule_mapped(space_id, capsule, isolate, &[])
    }

    /// [`Self::import_capsule`], mapping the source draft symbols the
    /// Capsule's records use onto destination symbols of the same kind
    /// (§20.16, Capsule §41.7). A used source draft symbol without an entry
    /// fails `SchemaPackageUnavailable`; nothing is ever mapped by name.
    pub fn import_capsule_mapped(
        &self,
        space_id: &str,
        capsule: &anda_kip::Capsule,
        isolate: bool,
        symbols: &[crate::capsule::SymbolMapping],
    ) -> impl Future<Output = Result<crate::capsule::ImportReport, KipError>> + Send {
        Box::pin(async move {
            self.governed(space_id, Permission::Import, async || {
                crate::capsule::import(
                    &self.nexus,
                    capsule,
                    space_id,
                    false,
                    (*self.auth).clone(),
                    isolate,
                    symbols,
                )
                .await
            })
            .await
        })
    }

    /// Sets one element's classification (§93, §100).
    ///
    /// A Governance operation rather than a KML clause, because an element's
    /// `governance` block is not author-writable: the protocol's own parser
    /// refuses it in every assignment. Raising a label needs `update` and
    /// lowering one needs `declassify` — it is disclosure that requires
    /// authority, not caution.
    ///
    /// Returns the label the element carried before.
    pub fn classify(
        &self,
        space_id: &str,
        element: crate::id::ElementId,
        classification: &str,
    ) -> impl Future<Output = Result<String, KipError>> + Send {
        Box::pin(async move {
            self.with_authority(space_id, async |authority| {
                crate::governance::element::classify(
                    &self.nexus.store,
                    space_id,
                    element,
                    classification,
                    &authority,
                    &self.auth,
                )
                .await
            })
            .await
        })
    }
}

#[async_trait]
impl Executor for Session {
    async fn execute(
        &self,
        command: Command,
        request: &Request,
        operation: &Operation,
    ) -> Response {
        if let Err(err) = check_numbers(&command, request, operation) {
            return Response::from(err);
        }
        let space = match self.nexus.space_of(request).await {
            Ok(space) => space,
            Err(err) => return Response::from(err),
        };
        if let Err(err) = self.check_envelope(request) {
            return Response::from(err);
        }
        let auth = self.auth.merged_with_request(request);
        let call = Call {
            space: &space,
            request,
            operation,
            auth: &auth,
        };
        match command {
            Command::Kml(statement) => self.run_write(&call, &statement).await,
            Command::Kql(query) => self.run_read(&call, Read::Kql(&query)).await,
            Command::Meta(command) => self.run_read(&call, Read::Meta(&command)).await,
        }
    }
}

impl Session {
    /// The write lane (§32): one exclusive lock, the replay a retried key is
    /// owed, the gate, and the reopen a poisoned handle needs afterwards.
    fn run_write(
        &self,
        call: &Call<'_>,
        statement: &anda_kip::KmlStatement,
    ) -> impl Future<Output = Response> + Send {
        Box::pin(async move {
            let (global_write, space_write) = if statement.is_standalone_define() {
                let guard = self.nexus.lock.write().await;
                if let Err(err) = self.nexus.store.reopen_if_poisoned().await {
                    return Response::from(err);
                }
                (Some(guard), None)
            } else {
                match self.nexus.space_write_guard(call.space).await {
                    Ok(guard) => (None, Some(guard)),
                    Err(err) => return Response::from(err),
                }
            };
            let authority = match self.authority(call.space, call.auth).await {
                Ok(authority) => authority,
                Err(err) => return Response::from(err),
            };
            let permissions = gate::kml_permissions(statement);
            match self.replay(call, statement, &authority, &permissions).await {
                Ok(Some(response)) => return response,
                Ok(None) => {}
                Err(err) => return Response::from(err),
            }
            if let Err(err) = self.check_preconditions(call.space, call.request).await {
                return Response::from(err);
            }
            let base = base_authorizations(&authority, call.auth, permissions);
            let approval_guard = self.approval_guard(&base).await;
            let decisions = match self.gate(&authority, call.auth, base).await {
                Ok(decisions) => decisions,
                Err(err) => return Response::from(err),
            };
            #[cfg(feature = "simulation")]
            let evaluation_time = self.simulated_evaluation_time.as_deref();
            #[cfg(not(feature = "simulation"))]
            let evaluation_time = None;
            let caller = crate::kml::Caller {
                authority: &authority,
                auth: call.auth,
                evaluation_time,
            };
            let response = crate::kml::execute_as(
                &self.nexus.store,
                call.space,
                statement,
                call.request,
                call.operation,
                caller,
            )
            .await;
            let response = if call.request.is_dry_run() {
                response
            } else {
                self.settle(response, decisions).await
            };
            drop(approval_guard);
            if self.nexus.store.has_poisoned_handle() {
                drop(space_write);
                if global_write.is_some() {
                    let _ = self.nexus.store.reopen_if_poisoned().await;
                } else {
                    let _exclusive = self.nexus.lock.write().await;
                    let _ = self.nexus.store.reopen_if_poisoned().await;
                }
            }
            response
        })
    }

    /// The read lane, which KQL and META share: a shared lock, the gate, and
    /// approval settlement; previews do not consume approvals (§63.2).
    fn run_read(&self, call: &Call<'_>, read: Read<'_>) -> impl Future<Output = Response> + Send {
        Box::pin(async move {
            // KML previews write temporary shells, and capsule import previews
            // read the destination Space (which may differ from `call.space`).
            // Space catalog reads may likewise observe sequence updates in
            // another Space.
            let _write_guard = if matches!(
                read,
                Read::Meta(
                    anda_kip::MetaCommand::Preview(_)
                        | anda_kip::MetaCommand::List(anda_kip::ListCommand {
                            target: anda_kip::ListTarget::Spaces,
                            ..
                        })
                        | anda_kip::MetaCommand::Describe(anda_kip::DescribeTarget::Space {
                            value: Some(_)
                        })
                )
            ) {
                let guard = self.nexus.lock.write().await;
                if let Err(error) = self.nexus.store.reopen_if_poisoned().await {
                    return Response::from(error);
                }
                Some(guard)
            } else {
                None
            };
            let _read_guard = if _write_guard.is_none() {
                match self.nexus.read_guard(call.space).await {
                    Ok(guard) => Some(guard),
                    Err(error) => return Response::from(error),
                }
            } else {
                None
            };
            let authority = match self.authority(call.space, call.auth).await {
                Ok(authority) => authority,
                Err(err) => return Response::from(err),
            };
            if let Err(err) = self.check_preconditions(call.space, call.request).await {
                return Response::from(err);
            }
            let mut permissions = read.permissions();
            if call
                .request
                .read
                .as_ref()
                .is_some_and(|r| r.snapshot_token.is_some())
                && !permissions.contains(&Permission::ReadHistory)
            {
                permissions.push(Permission::ReadHistory);
            }
            let base = base_authorizations(&authority, call.auth, permissions);
            let _approval_guard = self.approval_guard(&base).await;
            let decisions = match self.gate(&authority, call.auth, base).await {
                Ok(decisions) => decisions,
                Err(err) => return Response::from(err),
            };
            let preview = matches!(read, Read::Meta(anda_kip::MetaCommand::Preview(_)));
            let response = match read {
                Read::Kql(query) => {
                    crate::kql::execute(
                        &self.nexus.store,
                        call.space,
                        query,
                        call.request,
                        call.operation,
                        &authority,
                        call.auth,
                    )
                    .await
                }
                Read::Meta(command) => {
                    crate::meta::execute(
                        &self.nexus.store,
                        call.space,
                        command,
                        call.request,
                        call.operation,
                        &authority,
                        call.auth,
                    )
                    .await
                }
            };
            if preview {
                response
            } else {
                self.settle(response, decisions).await
            }
        })
    }
}

/// One operation's coordinates: the Space it runs in, the envelope and the
/// operation it arrived in, and the identity it runs as.
struct Call<'a> {
    space: &'a str,
    request: &'a Request,
    operation: &'a Operation,
    auth: &'a AuthContext,
}

/// The two read languages, which run through one lane.
enum Read<'a> {
    Kql(&'a anda_kip::KqlQuery),
    Meta(&'a anda_kip::MetaCommand),
}

impl Read<'_> {
    fn permissions(&self) -> Vec<Permission> {
        match self {
            Read::Kql(query) => gate::kql_permissions(query),
            Read::Meta(command) => gate::meta_permissions(command),
        }
    }
}

/// What a retention sweep does with an element whose retention has lapsed.
///
/// Purge is deliberately absent. §19.3 makes physical erasure a high-impact
/// operation with its own reference policy, its own confirmation and its own
/// destruction of the version log; running it over a set the caller never
/// enumerated would be the largest irreversible action this engine can take,
/// reached by a maintenance call. A host that means to erase expired records
/// sweeps them to tombstones first and purges those it has looked at.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetentionAction {
    /// Out of ordinary recall, still readable and still referenced.
    Archive,
    /// Withdrawn from use, identity and references intact.
    Tombstone,
}

/// What one retention sweep did, and what it left alone.
#[derive(Clone, Debug, Default)]
pub struct RetentionSweep {
    /// The elements it acted on.
    pub swept: Vec<String>,
    /// How many were kept because a legal hold blocks removal (§60.3).
    pub held: usize,
    /// How many the caller was not authorized to act on.
    pub refused: usize,
    /// How many were left for the next sweep by `limit`.
    pub remaining: usize,
}

/// The Space-scope decision for each permission a command needs.
///
/// Resolved once and then read twice — by the approval guard and by the gate.
/// Each `EffectiveAuthority::authorize` call matches every candidate and policy
/// statement again, so asking it the same question twice is not free.
fn base_authorizations(
    authority: &EffectiveAuthority,
    auth: &AuthContext,
    permissions: Vec<Permission>,
) -> Vec<Authorization> {
    let resource = ResourceContext::default();
    permissions
        .into_iter()
        .map(|permission| authority.authorize(permission, &resource, auth))
        .collect()
}

impl Session {
    /// The recorded outcome of a write this key already committed (§26, §33).
    ///
    /// `None` when there is nothing to replay — no key, a dry run, or a key
    /// this Space has not seen. A dry run is excluded in both directions: a
    /// preview establishes no durable commit (§69.3), so there is nothing to
    /// replay and nothing to record, and answering one from an earlier real
    /// commit would report a write as a preview of itself.
    ///
    /// The permission is checked exactly as it would be for the write itself,
    /// so a caller who could not have run the command cannot learn what it did.
    /// An outstanding *approval* obligation deliberately does not block it: an
    /// approval authorizes the work, and on a replay the work already happened
    /// — demanding a second one to learn the outcome of the first is what would
    /// make a lost response unrecoverable.
    async fn replay(
        &self,
        call: &Call<'_>,
        statement: &anda_kip::KmlStatement,
        authority: &EffectiveAuthority,
        permissions: &[Permission],
    ) -> Result<Option<Response>, KipError> {
        if call.request.is_dry_run() {
            return Ok(None);
        }
        let key = crate::kml::idempotency_key(call.request, call.operation);
        if key.is_empty() {
            return Ok(None);
        }
        let Some(row) =
            crate::kml::find_transaction_for_key(&self.nexus.store, call.space, call.auth, &key)
                .await?
        else {
            return Ok(None);
        };
        let resource = ResourceContext::default();
        for permission in permissions {
            let decision = authority.authorize(*permission, &resource, call.auth);
            if decision.decision == crate::governance::Decision::RequireApproval {
                continue;
            }
            decision.into_result()?;
        }
        // Journals written before the digest existed replay as they did.
        let digest = crate::kml::request_digest(statement, call.request, call.operation);
        if !row.request_digest.is_empty() && row.request_digest != digest {
            return Err(anda_kip::KipError::new(
                anda_kip::KipErrorCode::IdempotencyConflict,
                format!(
                    "idempotency key {key:?} already committed transaction {} for a different \
                     request; a key names one piece of work, and reusing it for another would \
                     answer this one with that one's receipt",
                    row.tx_id
                ),
            ));
        }
        Ok(Some(crate::kml::replay(&row)))
    }

    /// State preconditions are checked under the execution lock, after replay.
    async fn check_preconditions(&self, space: &str, request: &Request) -> Result<(), KipError> {
        if let Some(preconditions) = &request.preconditions {
            let row = self.nexus.store.get_space(space).await?;
            if let Some(expected) = preconditions.space_seq
                && row.seq != expected
            {
                return Err(KipError::precondition_failed(format!(
                    "this request expects {space} at sequence {expected}, and it is at {}",
                    row.seq
                )));
            }
            if let Some(expected) = preconditions.schema_environment_version
                && row.schema_environment_version != expected
            {
                return Err(KipError::precondition_failed(format!(
                    "this request expects Schema Environment version {expected}, and {space} is on \
                     version {}",
                    row.schema_environment_version
                )));
            }
        }

        Ok(())
    }

    /// Stateless envelope validation cannot race with an execution.
    fn check_envelope(&self, request: &Request) -> Result<(), KipError> {
        // A `critical` extension is a precondition, not a hint (request schema,
        // `extensions`): this engine implements no request extensions, so one
        // it is told it must honor fails the request rather than being ignored.
        let critical = request.critical_extensions();
        if !critical.is_empty() {
            return Err(KipError::unsupported_capability(format!(
                "this request marks the extension(s) {critical:?} critical, and this engine \
                 implements no request extensions; a critical extension it cannot honor fails \
                 the request rather than being silently ignored"
            )));
        }
        for (name, wanted) in request.requires.iter().flatten() {
            // A requirement is satisfied only by a capability this engine can
            // name. An unknown one is refused rather than assumed present: a
            // fail-fast check that passes because nobody recognized it is worse
            // than no check, because the caller believes it ran.
            let satisfied =
                crate::meta::capability_state(&self.nexus.store.host_capabilities(), name);
            match (satisfied, wanted) {
                (Some(true), Json::Bool(true)) | (Some(false), Json::Bool(false)) => {}
                (Some(have), wanted) => {
                    return Err(KipError::unsupported_capability(format!(
                        "this request requires the capability {name:?} to be {wanted}, and this \
                         engine reports {have}; DESCRIBE CAPABILITIES lists what it does and does \
                         not implement"
                    )));
                }
                (None, _) => {
                    return Err(KipError::unsupported_capability(format!(
                        "this request requires the capability {name:?}, which this engine does not \
                         recognize; it will not report an unknown requirement as satisfied"
                    )));
                }
            }
        }

        // §32.2: weaker isolation must be capability-declared, and a request
        // for stronger isolation must never be silently satisfied. This engine
        // serializes every mutation behind one write lock, which is
        // `serializable` and nothing else — so a name it cannot map onto that
        // is refused rather than echoed back as if it had been honoured.
        if let Some(execution) = &request.execution
            && let Some(isolation) = &execution.isolation
            && isolation != "serializable"
        {
            return Err(anda_kip::KipError::new(
                anda_kip::KipErrorCode::UnsupportedIsolation,
                format!(
                    "this engine commits every mutation under one exclusive write lock, which is \
                     `serializable`, and offers no other isolation; it will not accept \
                     {isolation:?} by ignoring it"
                ),
            ));
        }

        if let Some(options) = &request.options
            && options.deadline_ms.is_some()
        {
            return Err(KipError::unsupported_capability(
                "this engine does not enforce `options.deadline_ms`: a KML statement runs under one \
                 exclusive lock and is not cancellable mid-commit, and §80.2 is explicit that a \
                 client timeout is not an abort. Accepting the deadline would promise a cancellation \
                 that never happens",
            ));
        }

        Ok(())
    }

    fn authority(
        &self,
        space: &str,
        auth: &AuthContext,
    ) -> impl Future<Output = Result<EffectiveAuthority, KipError>> + Send {
        EffectiveAuthority::resolve(&self.nexus.store, space, auth)
    }

    /// Requires every permission a command asks for, at Space scope.
    ///
    /// Space scope rather than element scope, because at this point no element
    /// has been read yet — and reading one to decide whether it may be read
    /// would be the disclosure the check exists to prevent. Per-element
    /// authorization happens where the elements are.
    fn gate(
        &self,
        authority: &EffectiveAuthority,
        auth: &AuthContext,
        needed: Vec<Authorization>,
    ) -> impl Future<Output = Result<Vec<Approved>, KipError>> + Send {
        Box::pin(async move {
            let resource = ResourceContext::default();
            let mut decisions = Vec::with_capacity(needed.len());
            for base in needed {
                // A policy may require independent approval for a whole command
                // family — declassification, elevation, export — and a satisfied
                // approval is what turns that into an allow. An unsatisfied one
                // stays a refusal: `require_approval` is not a soft yes (§40).
                let decision = crate::governance::approval::resolve(
                    &self.nexus.store,
                    &authority.space.space_id,
                    &resource,
                    base,
                    auth,
                )
                .await?;
                if !decision.is_permitted() {
                    self.audit(authority, auth, &decision).await;
                }
                let approved = Approved::require(decision)?;
                if approved.decision().obligations.audit {
                    self.audit(authority, auth, approved.decision()).await;
                }
                decisions.push(approved);
            }
            Ok(decisions)
        })
    }

    /// Serializes the commands that could otherwise spend one approval twice.
    ///
    /// Readers and writers in different Spaces can otherwise settle concurrently.
    async fn approval_guard(
        &self,
        base: &[Authorization],
    ) -> Option<tokio::sync::MutexGuard<'_, ()>> {
        if base
            .iter()
            .all(|decision| decision.obligations.approvals_required == 0)
        {
            return None;
        }
        Some(self.nexus.approval_lock.lock().await)
    }

    /// Spends the approvals a command carried, once it has actually succeeded.
    ///
    /// A failed attempt leaves them unspent: an approval buys one completed
    /// operation, not one try at it.
    fn settle(
        &self,
        response: Response,
        approvals: Vec<Approved>,
    ) -> impl Future<Output = Response> + Send {
        Box::pin(async move {
            if response.status != anda_kip::TopLevelStatus::Succeeded {
                return response;
            }
            for approved in approvals {
                if let Err(err) = approved.spend(&self.nexus.store).await {
                    return Response::from(err);
                }
            }
            response
        })
    }

    /// Writes one decision to the Governance audit.
    ///
    /// Best effort by design at this layer: a denial that could not be logged
    /// is still a denial, and failing the request a second time over the log
    /// would turn an audit outage into an availability outage. An obligation
    /// that genuinely must not proceed unlogged is the caller's to enforce
    /// (§86.1), and those paths check the write.
    fn audit(
        &self,
        authority: &EffectiveAuthority,
        auth: &AuthContext,
        decision: &Authorization,
    ) -> impl Future<Output = ()> + Send {
        Box::pin(async move {
            let _ = self
                .nexus
                .store
                .governance
                .record_decision(crate::governance::rows::GovernanceAuditRow {
                    at: crate::time::now(),
                    space_id: authority.space.space_id.clone(),
                    principal_id: auth.principal_id.clone(),
                    delegation_chain: auth.delegation_chain.clone(),
                    operation: decision.permission.as_str().to_string(),
                    decision: decision.decision.as_str().to_string(),
                    reason: decision.reason.clone(),
                    policy_id: decision.policy_id.clone(),
                    policy_version: decision.policy_version,
                    authorities_used: decision.authorities_used.clone(),
                    ..Default::default()
                })
                .await;
        })
    }
}

#[async_trait]
impl Executor for CognitiveNexus {
    /// Runs a command as the system Principal.
    ///
    /// This is the embedded case: one process, one owner, and the process *is*
    /// the owner. It is a real authorization — the system Principal owns the
    /// default Space and the decision goes through the same path as anyone
    /// else's — rather than a bypass, so a Space whose policy denies something
    /// denies it here too.
    ///
    /// A host serving more than one caller must not use this. Authenticate and
    /// go through [`CognitiveNexus::session`], or every caller is the owner.
    async fn execute(
        &self,
        command: Command,
        request: &Request,
        operation: &Operation,
    ) -> Response {
        self.system_session()
            .execute(command, request, operation)
            .await
    }
}

/// The command families this engine can currently run.
///
/// Stated as data rather than prose so a caller can branch on it instead of
/// discovering the gap through an error.
pub fn supported_command_types() -> &'static [CommandType] {
    &[CommandType::Kml, CommandType::Kql, CommandType::Meta]
}

/// Holds what one call carries to the portable numeric profile (§9.3).
///
/// A request reaching an engine through [`anda_kip::Request::execute`] was
/// checked whole already; this is for a host that calls [`Executor`]
/// directly. The envelope is checked without its `operations` — the one this
/// call runs is checked on its own — so a batch costs each operation its own
/// size rather than the whole batch's.
fn check_numbers(
    command: &Command,
    request: &Request,
    operation: &Operation,
) -> Result<(), KipError> {
    #[derive(serde::Serialize)]
    struct Envelope<'a> {
        space: &'a Option<anda_kip::SpaceSelector>,
        execution: &'a Option<anda_kip::Execution>,
        read: &'a Option<anda_kip::ReadBinding>,
        ingest: &'a Option<anda_kip::IngestContext>,
        preconditions: &'a Option<anda_kip::Preconditions>,
        parameters: &'a Option<anda_kip::Map<String, Json>>,
        context: &'a Option<anda_kip::RequestContext>,
        requires: &'a Option<anda_kip::Map<String, Json>>,
        options: &'a Option<anda_kip::RequestOptions>,
        extensions: &'a Option<anda_kip::Map<String, Json>>,
    }
    let envelope = Envelope {
        space: &request.space,
        execution: &request.execution,
        read: &request.read,
        ingest: &request.ingest,
        preconditions: &request.preconditions,
        parameters: &request.parameters,
        context: &request.context,
        requires: &request.requires,
        options: &request.options,
        extensions: &request.extensions,
    };
    serde_json::to_value((command, envelope, operation))
        .map_err(|e| KipError::invalid_request_envelope(e.to_string()))
        .and_then(|value| anda_kip::validate_json(&value))
}

/// A Session's Space authority never administers another Space's records.
fn require_control_space(expected: &str, actual: &str) -> Result<(), KipError> {
    if actual != expected {
        return Err(KipError::not_found_or_not_visible(
            "control record unavailable",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use anda_db::database::AndaDB;

    #[tokio::test]
    async fn queued_space_operations_recover_after_the_previous_writer_exits() {
        let db = Arc::new(
            AndaDB::connect(
                Arc::new(object_store::memory::InMemory::new()),
                Default::default(),
            )
            .await
            .unwrap(),
        );
        let nexus = CognitiveNexus::connect(db).await.unwrap();
        for read in [true, false] {
            let writer = nexus.space_write_guard(DEFAULT_SPACE).await.unwrap();
            let mut queued = std::pin::pin!(async {
                if read {
                    drop(nexus.read_guard(DEFAULT_SPACE).await.unwrap());
                } else {
                    drop(nexus.space_write_guard(DEFAULT_SPACE).await.unwrap());
                }
            });
            assert!(futures::poll!(&mut queued).is_pending());
            let mut row = nexus.store.track_commit_row();
            row.mark_inserted();
            drop(row);
            drop(writer);
            queued.await;
            assert!(!nexus.store.has_pending_commit_recovery());
        }
    }

    #[tokio::test]
    async fn preview_import_capsule_waits_for_concurrent_writer_in_target_space() {
        let db = Arc::new(
            AndaDB::connect(
                Arc::new(object_store::memory::InMemory::new()),
                Default::default(),
            )
            .await
            .unwrap(),
        );
        let nexus = CognitiveNexus::connect(db).await.unwrap();
        let writer = nexus.space_write_guard("kip:space:other").await.unwrap();
        let session = nexus.system_session();
        let request = Request::default();
        let operation = Operation::default();
        let auth = AuthContext::system();
        let call = Call {
            space: DEFAULT_SPACE,
            request: &request,
            operation: &operation,
            auth: &auth,
        };
        let preview_cmd = anda_kip::MetaCommand::Preview(anda_kip::PreviewCommand::ImportCapsule {
            capsule: anda_kip::Scalar::Literal(anda_kip::KipValue::String("{}".into())),
            into: anda_kip::Scalar::Literal(anda_kip::KipValue::String("kip:space:other".into())),
        });
        let mut preview = std::pin::pin!(session.run_read(&call, Read::Meta(&preview_cmd)));
        assert!(
            futures::poll!(&mut preview).is_pending(),
            "PREVIEW IMPORT CAPSULE must serialize against writers in the target Space"
        );
        drop(writer);
        let response = preview.await;
        assert_ne!(response.status, anda_kip::TopLevelStatus::Succeeded);
    }
}
