//! # Executing KQL
//!
//! A query is a `WHERE` block joined into one set of solutions, then projected.
//!
//! ## What a KQL read is
//!
//! The raw Core view (Spec §53.1). `?p PROPOSITION (...)` reports that a tuple
//! exists; `?a ASSERTION {...}` reports that somebody claimed something. What
//! is *currently believed* is a different question, answered by `BELIEF`, which
//! projects the eligible Assertions under the selected policy. "Alice asserted
//! X" and "X is believed" remain separate answers.
//!
//! ## Bounded by construction
//!
//! Two patterns with no shared variable cross-product, so a query can ask for
//! more rows than exist elements. Every candidate a pattern loads is charged
//! against one budget, and exhausting it is a
//! [`ResourceExhausted`](anda_kip::KipErrorCode::ResourceExhausted) — an
//! explicit refusal rather than an engine that stops responding.

pub mod binding;
pub mod filter;
pub mod matching;
pub mod project;
mod validation;

use anda_db::query::Filter;
use anda_db_schema::Fv;
use anda_kip::{
    ElementKind, Json, KipError, KqlQuery, Map, Operation, Request, Response, ResponseContext,
    ResultContext, Scalar, WhereClause,
};
use futures::StreamExt;
use rustc_hash::{FxHashMap, FxHashSet};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::error::db_error;
use crate::governance::decision::Visibility;
use crate::governance::redact;
use crate::governance::{AuthContext, EffectiveAuthority, Permission, ResourceContext};
use crate::id::ElementId;
use crate::schema::SchemaEnvironment;
use crate::store::history::Seek;
use crate::store::row_cache::CachedRow;
use crate::store::{Element, Store, eq_field};
use binding::Solutions;
use project::Projected;

/// How many candidate elements one query may load.
///
/// A cap rather than a timeout: a timeout makes the same query succeed or fail
/// depending on machine load, which is a worse contract than a limit a caller
/// can reason about.
pub const MAX_CANDIDATES: usize = 100_000;
/// Total intermediate rows/candidate join pairs per query, including nested blocks.
pub const MAX_SOLUTIONS: usize = 100_000;

/// Read-only counters for an embedded query's charged work and memoization.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct QueryWork {
    pub charged_candidates: usize,
    pub charged_solutions: usize,
    pub loaded_elements: usize,
    pub cached_frames: usize,
}

/// The state one query execution carries.
pub struct Context<'a> {
    /// The storage layer.
    pub store: &'a Store,
    /// The Space this query reads.
    pub space: String,
    /// The Schema Environment local names resolve against.
    pub env: Arc<SchemaEnvironment>,
    /// Request-level parameters.
    pub request: Option<&'a Map<String, Json>>,
    /// Operation-level parameters, which shadow request-level ones.
    pub operation: Option<&'a Map<String, Json>>,
    /// Elements loaded so far, so one query reads each row once.
    loaded: FxHashMap<ElementId, Option<Arc<Element>>>,
    views: FxHashMap<ElementId, Arc<Json>>,
    /// The read decision each admitted element was let in under, decided once.
    visibility: FxHashMap<ElementId, Visibility>,
    /// Elements whose read-time attachments [`Context::load`] has made.
    ///
    /// Tracked apart from `views`: an element first reached through
    /// [`Context::load_unattached`] — a merge chain, a Proposition endpoint —
    /// already has a view, and treating that as "loaded" skipped the
    /// reference audit for it when a later pattern bound it.
    attached: FxHashSet<ElementId>,
    /// Whether a referenced element's content is readable, per reference.
    audit_readable: FxHashMap<ElementId, bool>,
    /// The elements under identity review at this read's coordinate.
    identity_reviews: Option<BTreeSet<String>>,
    /// Merge classes already resolved at this read's coordinate.
    merge_classes: FxHashMap<ElementId, Vec<ElementId>>,
    /// The policy `BELIEF` projects under.
    pub policy: crate::projection::Policy,
    /// Whether [`Self::policy`] has been resolved from storage for the current
    /// coordinate (`open_lazy` defers loading until a query actually needs it).
    policy_loaded: bool,
    /// The world time a projection is evaluated at.
    pub at: String,
    /// The wall-clock instant this read is evaluated at: what read-time
    /// computed members use, never `FOR TIME` (Profile §6.1).
    evaluated_at: String,
    /// Whether any clause actually projected, so the answer can report the
    /// policy it ran under — and stay silent about one it never used.
    pub projected: bool,
    /// The past coordinate this read is bound to, when it is bound to one.
    ///
    /// `None` means now. Every read in this context answers at the same
    /// coordinate: a query whose patterns disagreed about *when* they were
    /// reading would join two different Brains together.
    pub as_of: Option<u64>,
    /// The coordinate this read answers at, historical or not.
    ///
    /// Always known, unlike [`Context::as_of`], which is `None` for a read of
    /// the present. §50 asks a KQL answer to identify its `snapshot_seq`, and
    /// §44.8 makes a page cursor carry it so the next page continues over the
    /// same canonical snapshot rather than over whatever the Space holds by
    /// then.
    pub pinned_seq: u64,
    /// The identity of this traversal, for the cursors it reads and issues.
    pub traversal: String,
    /// What the caller may see here, resolved once for the whole read.
    pub authority: &'a EffectiveAuthority,
    /// Who the caller is.
    pub auth: &'a AuthContext,
    /// See `authorization_view()`.
    pub(crate) authorization_view: std::sync::OnceLock<String>,
    /// Whether `_system.origin` may be returned at all (§29).
    ///
    /// Space-scoped and decided once: engine origin is operational information
    /// about the deployment rather than about any one element, so a caller
    /// either may see who writes here or may not.
    pub read_origin: bool,
    governed_limit: Option<usize>,
    budget: usize,
    solution_budget: usize,
    historical_ids: FxHashMap<(String, u64), Vec<ElementId>>,
    pub(crate) dependency_cache: FxHashMap<String, Json>,
    /// Explicit mutation output handles are ambient values, unlike query
    /// variables introduced by a WHERE branch. Standalone KQL has none.
    ambient: Solutions,
    next_internal_variable: u64,
    /// The batch the leading pattern reads next, until it has read it.
    batch: Option<Batch>,
    /// Where the batch after that one starts, when there may be one.
    next_batch: Option<u64>,
    /// Set when the answer is a page over leading elements: how many rows
    /// before `offset` this page never solved.
    page_base: Option<usize>,
    element_hints: Vec<anda_db::query::Filter>,
    existential: bool,
    pub(crate) belief_cache: FxHashMap<(String, ElementId), crate::projection::Belief>,
    pub(crate) frame_cache:
        BTreeMap<(String, crate::projection::Frame), Arc<Vec<crate::projection::Belief>>>,
    selector_depth: u8,
}

/// The leading elements the next pattern reads instead of every candidate.
#[derive(Clone, Copy, Debug)]
struct Batch {
    /// The first row id to read.
    from: u64,
    /// How many candidates to read.
    window: usize,
}

impl<'a> Context<'a> {
    /// Opens a query context with its projection policy resolved eagerly.
    pub fn open(
        store: &'a Store,
        space: &str,
        request: Option<&'a Map<String, Json>>,
        operation: Option<&'a Map<String, Json>>,
        authority: &'a EffectiveAuthority,
        auth: &'a AuthContext,
    ) -> impl Future<Output = Result<Self, KipError>> + Send {
        Box::pin(async move {
            let mut cx = Self::open_lazy(store, space, request, operation, authority, auth).await?;
            cx.ensure_policy().await?;
            Ok(cx)
        })
    }

    /// Opens a query context, deferring [`Store::projection_policy_at`] until
    /// `BELIEF`, a derived element, or a policy-reporting META command needs it.
    pub(crate) fn open_lazy(
        store: &'a Store,
        space: &str,
        request: Option<&'a Map<String, Json>>,
        operation: Option<&'a Map<String, Json>>,
        authority: &'a EffectiveAuthority,
        auth: &'a AuthContext,
    ) -> impl Future<Output = Result<Self, KipError>> + Send {
        Box::pin(async move {
            let space_row = store.get_space(space).await?;
            let now = crate::time::now();
            Ok(Self {
                env: store
                    .shared_schema_environment_at(space, space_row.schema_environment_version)
                    .await?,
                store,
                space: space.to_string(),
                request,
                operation,
                loaded: FxHashMap::default(),
                views: FxHashMap::default(),
                visibility: FxHashMap::default(),
                attached: FxHashSet::default(),
                audit_readable: FxHashMap::default(),
                identity_reviews: None,
                merge_classes: FxHashMap::default(),
                policy: crate::projection::Policy::baseline(),
                policy_loaded: false,
                at: now.clone(),
                evaluated_at: now,
                projected: false,
                as_of: None,
                pinned_seq: space_row.seq,
                traversal: String::new(),
                authority,
                auth,
                read_origin: authority
                    .authorize(
                        crate::governance::Permission::ReadRawOrigin,
                        &crate::governance::ResourceContext::default(),
                        auth,
                    )
                    .is_permitted(),
                governed_limit: authority
                    .authorize(Permission::Read, &ResourceContext::default(), auth)
                    .constraints
                    .max_results
                    .map(|limit| limit as usize),
                budget: MAX_CANDIDATES,
                solution_budget: MAX_SOLUTIONS,
                historical_ids: FxHashMap::default(),
                dependency_cache: FxHashMap::default(),
                ambient: Solutions::unit(),
                next_internal_variable: 0,
                authorization_view: Default::default(),
                batch: None,
                next_batch: None,
                page_base: None,
                element_hints: Vec::new(),
                existential: false,
                belief_cache: FxHashMap::default(),
                frame_cache: BTreeMap::new(),
                selector_depth: 0,
            })
        })
    }

    /// Loads the Space's active projection policy once for this read's coordinate.
    pub(crate) async fn ensure_policy(&mut self) -> Result<&crate::projection::Policy, KipError> {
        if !self.policy_loaded {
            let mut policy = match self.as_of {
                Some(seq) => self
                    .store
                    .projection_policy_at(&self.space, seq, &Map::new())
                    .await
                    .unwrap_or_else(|_| {
                        let mut p = crate::projection::Policy::baseline();
                        p.trust_version = "unavailable".into();
                        p
                    }),
                None => {
                    self.store
                        .projection_policy_at(&self.space, u64::MAX, &Map::new())
                        .await?
                }
            };
            if !policy.context_refs.is_empty() {
                self.resolve_projection_context(&mut policy).await?;
            }
            self.policy = policy;
            self.policy_loaded = true;
        }
        Ok(&self.policy)
    }

    /// Looks up a `:parameter`.
    pub fn param_ref(&self, name: &str) -> Result<Json, KipError> {
        self.operation
            .and_then(|map| map.get(name))
            .or_else(|| self.request.and_then(|map| map.get(name)))
            .cloned()
            .ok_or_else(|| {
                KipError::reference_error(format!(
                    "the query uses the parameter :{name}, which the request does not bind"
                ))
            })
    }

    /// Loads an element once per query, caching both the row and its view.
    ///
    /// A bound read loads the version that was current at its coordinate, so
    /// every dot path, filter and sort key downstream reads the same past.
    ///
    /// **This is the read path's authorization choke point.** Every pattern in
    /// [`matching`] reaches an element through here and skips what comes back
    /// `None`, so an element this caller may not read is outside the query
    /// universe for the whole query — not matched, not counted, not ranked, not
    /// paginated over (§104). Putting the check anywhere later would mean each
    /// new pattern had to remember to apply it.
    pub async fn load(&mut self, id: ElementId) -> Result<Option<Arc<Element>>, KipError> {
        let element = self.load_unattached(id).await?;
        // The attachments below depend on the element, this read's coordinate
        // and its policy, none of which move while the read runs, so they are
        // made once per element however many patterns reach it.
        let Some(row) = element.as_deref() else {
            return Ok(element);
        };
        if !self.attached.insert(id) {
            return Ok(element);
        }
        let visibility = self.visibility.get(&id).cloned();
        if let Some(reference) = crate::repair::repair_ref(row.governance()) {
            // Current discovery governs the reference, even for a historical
            // Assertion. Admission leaves it null until this check succeeds.
            let repair = match reference.parse::<ElementId>() {
                Ok(id) if id.kind == ElementKind::Activity => self.store.find_element(id).await?,
                _ => None,
            };
            let discoverable = repair.as_ref().is_some_and(|row| {
                row.space() == self.space
                    && row.state() != crate::store::rows::state::PURGED
                    && self.authority.may_read(row, self.auth).is_some()
            });
            if let Some(view) = self.views.get_mut(&id) {
                crate::repair::set_visible_reference(
                    Arc::make_mut(view),
                    discoverable.then_some(reference),
                );
            }
        }
        if crate::schema::contracts::is_derived(row) || self.under_identity_review(id).await? {
            let policy = self.ensure_policy().await?.clone();
            let at = self.at.clone();
            let validity = self.dependency_validity(row, &policy, &at).await?;
            if visibility.as_ref().is_some_and(|v| v.content)
                && let Some(view) = self.views.get_mut(&id)
                && let Some(system) = Arc::make_mut(view)
                    .get_mut("_system")
                    .and_then(Json::as_object_mut)
            {
                system.insert("dependency_validity".into(), validity);
            }
        }
        if visibility.as_ref().is_some_and(|v| v.content)
            && let Some(computed) = self.compute_profile_views(row).await?
            && let Some(view) = self.views.get_mut(&id)
            && let Some(obj) = Arc::make_mut(view).as_object_mut()
        {
            if let Some((sym, grade_val)) = computed.grading {
                let facets = obj
                    .entry("facets")
                    .or_insert_with(|| Json::Object(Map::new()));
                if let Some(fmap) = facets.as_object_mut() {
                    fmap.insert(sym, grade_val);
                }
            }
            if !computed.structural.is_empty() {
                let structural = obj
                    .entry("structural")
                    .or_insert_with(|| Json::Object(Map::new()));
                if let Some(smap) = structural.as_object_mut() {
                    for (sym, targets) in computed.structural {
                        smap.insert(sym, Json::Array(targets));
                    }
                }
            }
        }
        // §43.2: a Proposition's view keeps both readings of each endpoint —
        // `subject` / `object` as stored, `canonical_subject` /
        // `canonical_object` merge-resolved at this read's coordinate.
        if let Element::Proposition(row) = row {
            let subject = self.canonical_endpoint(&row.subject).await?;
            let object = self.canonical_endpoint(&row.object).await?;
            if let Some(view) = self.views.get_mut(&id)
                && let Some(object_view) = Arc::make_mut(view).as_object_mut()
            {
                object_view.insert("canonical_subject".to_string(), subject);
                object_view.insert("canonical_object".to_string(), object);
            }
        }
        // The attachments are new members, so the read decision is applied
        // again over them.
        if let Some(visibility) = &visibility
            && let Some(mut view) = self.views.remove(&id)
        {
            self.withhold(&mut view, visibility);
            self.views.insert(id, view);
        }
        self.filter_reference_audit(id).await?;
        Ok(element)
    }

    /// Whether an identity withdrawal left this element to be reviewed (§11),
    /// at this read's coordinate.
    ///
    /// Reviews are rare, so the Space's reviews are read once per read rather
    /// than looked up once per element.
    pub(crate) async fn under_identity_review(&mut self, id: ElementId) -> Result<bool, KipError> {
        if self.identity_reviews.is_none() {
            let reviews = self
                .store
                .identity_reviews(&self.space, self.pinned_seq)
                .await?;
            self.identity_reviews = Some(reviews);
        }
        Ok(self
            .identity_reviews
            .as_ref()
            .is_some_and(|reviews| reviews.contains(&id.to_string())))
    }

    /// Runtime reference audit is useful only for inputs this caller may read.
    /// Filtering both spellings prevents a visible canonical target from
    /// disclosing a hidden alias that another write originally supplied.
    async fn filter_reference_audit(&mut self, id: ElementId) -> Result<(), KipError> {
        let Some(bindings) = self
            .views
            .get(&id)
            .and_then(|view| view["_system"]["input_references"].as_array())
            .cloned()
        else {
            return Ok(());
        };
        let mut visible = Vec::with_capacity(bindings.len());
        'bindings: for binding in bindings {
            for key in ["supplied", "resolved"] {
                let Some(reference) = binding[key]
                    .as_str()
                    .and_then(|value| value.parse::<ElementId>().ok())
                else {
                    continue 'bindings;
                };
                if !self.content_readable(reference).await? {
                    continue 'bindings;
                }
            }
            visible.push(binding);
        }
        if let Some(view) = self.views.get_mut(&id)
            && let Some(system) = Arc::make_mut(view)
                .get_mut("_system")
                .and_then(Json::as_object_mut)
        {
            system.insert("input_references".into(), Json::Array(visible));
        }
        Ok(())
    }

    /// Whether this caller may read one element's content at this read's
    /// coordinate, asked once per element per read.
    ///
    /// Outside the query universe on purpose: the audit asks about a
    /// reference, and admitting the element would let it tighten this read's
    /// governed limit as if it were a result.
    async fn content_readable(&mut self, id: ElementId) -> Result<bool, KipError> {
        if let Some(readable) = self.audit_readable.get(&id) {
            return Ok(*readable);
        }
        let row = match self.as_of {
            Some(seq) => self.store.element_at(&self.space, id, seq).await?,
            None => self.store.find_element(id).await?,
        };
        let readable = row.as_ref().is_some_and(|row| {
            self.authority
                .may_read(row, self.auth)
                .is_some_and(|visibility| visibility.content)
        });
        self.audit_readable.insert(id, readable);
        Ok(readable)
    }

    /// Loads and admits one element without attaching the canonical
    /// endpoints a Proposition's view carries.
    ///
    /// The merge chain a Proposition's endpoints resolve through is walked
    /// with this, so following a pointer never re-enters the attachment that
    /// asked for it.
    pub(crate) async fn load_unattached(
        &mut self,
        id: ElementId,
    ) -> Result<Option<Arc<Element>>, KipError> {
        if let Some(cached) = self.loaded.get(&id) {
            return Ok(cached.clone());
        }
        let row = self.read_row(id).await?;
        self.admit_loaded(id, row).await
    }

    /// One element as stored at this read's coordinate, before any decision.
    async fn read_row(&self, id: ElementId) -> Result<Option<Arc<CachedRow>>, KipError> {
        match self.as_of {
            Some(seq) => Ok(self
                .store
                .element_at(&self.space, id, seq)
                .await?
                .map(|element| Arc::new(CachedRow::new(element)))),
            None => self.store.find_row(id).await,
        }
    }

    async fn admit_loaded(
        &mut self,
        id: ElementId,
        row: Option<Arc<CachedRow>>,
    ) -> Result<Option<Arc<Element>>, KipError> {
        if row
            .as_ref()
            .is_some_and(|row| crate::schema::contracts::is_derived(&row.element))
        {
            self.ensure_policy().await?;
        }
        let element = row.and_then(|row| self.admit(&row));
        self.loaded.insert(id, element.clone());
        Ok(element)
    }

    /// Admit an immutable, explicitly declared transaction output for a raw
    /// WHERE read. The caller supplies the transaction Space on the snapshot;
    /// the same authorization/redaction path as storage reads still applies.
    pub(crate) fn seed_element(&mut self, id: ElementId, element: Element) -> bool {
        self.attached.remove(&id);
        self.belief_cache.clear();
        self.frame_cache.clear();
        let admitted = self.admit(&CachedRow::new(element));
        let visible = admitted.is_some();
        self.loaded.insert(id, admitted);
        visible
    }

    /// Follows a Concept's `merged_into` chain to the identity that survived
    /// (§11.1, §12.3), at this read's coordinate.
    ///
    /// Walked through the read path's own admission, so a Concept the caller
    /// may not discover ends the chain rather than being named through it
    /// (§30.4). Bounded independently of the cycle check the write path keeps,
    /// because a corrupt chain must refuse rather than spin.
    pub async fn canonical_of(&mut self, id: ElementId) -> Result<ElementId, KipError> {
        const MAX_HOPS: usize = 64;
        let mut cursor = id;
        for _ in 0..MAX_HOPS {
            if cursor.kind != ElementKind::Concept {
                return Ok(cursor);
            }
            let next = match self.load_unattached(cursor).await?.as_deref() {
                Some(Element::Concept(_)) => {
                    let view = self.view_of(cursor);
                    let Some(next) = view
                        .get("merged_into")
                        .and_then(Json::as_str)
                        .filter(|v| !v.is_empty())
                    else {
                        return Ok(cursor);
                    };
                    next.parse::<ElementId>()?
                }
                _ => return Ok(cursor),
            };
            if next == cursor {
                return Ok(cursor);
            }
            if self.load_unattached(next).await?.is_none() {
                return Ok(cursor);
            }
            cursor = next;
        }
        Err(KipError::internal_error(format!(
            "the merged_into chain above {id} is longer than {MAX_HOPS} hops"
        )))
    }

    /// Every Concept whose `merged_into` chain resolves to the same canonical
    /// identity as `id` — the class a canonical term matches (§12.3, §43.2).
    ///
    /// After `MERGE CONCEPT :alicia INTO :alice` the class of either is
    /// `{alice, alicia}`, so a term naming B finds the tuples recorded on an A
    /// merged into B, and a term naming A still finds them. Sorted, so two
    /// engines walk the same class in the same order.
    pub async fn merge_class(&mut self, id: ElementId) -> Result<Vec<ElementId>, KipError> {
        if id.kind != ElementKind::Concept {
            return Ok(vec![id]);
        }
        // Stable for the whole read, and a walk asks once per hop.
        if let Some(class) = self.merge_classes.get(&id) {
            return Ok(class.clone());
        }
        let canonical = self.canonical_of(id).await?;
        let mut class = vec![canonical];
        let mut frontier = vec![canonical];
        while let Some(target) = frontier.pop() {
            for source in self.merged_sources(target).await? {
                if !class.contains(&source) {
                    class.push(source);
                    frontier.push(source);
                }
            }
        }
        if !class.contains(&id) {
            class.push(id);
        }
        class.sort();
        self.merge_classes.insert(id, class.clone());
        Ok(class)
    }

    /// The Concepts merged directly into one, at this read's coordinate.
    async fn merged_sources(&mut self, target: ElementId) -> Result<Vec<ElementId>, KipError> {
        let ids = self
            .candidates(
                ElementKind::Concept,
                Some(anda_db::query::Filter::And(vec![
                    Box::new(eq_field("space", Fv::Text(self.space.clone()))),
                    Box::new(eq_field("merged_into", Fv::Text(target.to_string()))),
                ])),
            )
            .await?;
        self.charge(ids.len())?;
        let mut out = Vec::new();
        for id in ids {
            // At a past coordinate the index could not narrow, so the pointer
            // is checked on the row that was current then.
            if let Some(Element::Concept(row)) = self.load_unattached(id).await?.as_deref()
                && row.merged_into == target.to_string()
            {
                out.push(id);
            }
        }
        Ok(out)
    }

    /// The equality keys a fixed tuple endpoint matches: the merge class of a
    /// Concept, the endpoint itself otherwise.
    pub async fn endpoint_keys(
        &mut self,
        endpoint: &crate::term::Endpoint,
    ) -> Result<Vec<String>, KipError> {
        Ok(match endpoint {
            crate::term::Endpoint::Local(id) if id.kind == ElementKind::Concept => self
                .merge_class(*id)
                .await?
                .into_iter()
                .map(|member| crate::term::Endpoint::Local(member).key())
                .collect(),
            other => vec![other.key()],
        })
    }

    /// A stored endpoint, merge-resolved, as a read returns it.
    pub(crate) async fn canonical_endpoint(&mut self, value: &Json) -> Result<Json, KipError> {
        match crate::term::Endpoint::from_json(value) {
            Ok(crate::term::Endpoint::Local(id)) if id.kind == ElementKind::Concept => {
                let canonical = self.canonical_of(id).await?;
                Ok(crate::term::Endpoint::Local(canonical).to_json())
            }
            _ => Ok(crate::view::endpoint_view(value)),
        }
    }

    /// Applies the read decision to one loaded element, caching its view.
    ///
    /// Returns `None` for an element this caller may not *discover*, and caches
    /// the **redacted** view for one it may — so a `FILTER` or an `ORDER BY` on
    /// a masked field sees what the projection would, rather than being able to
    /// probe the value through row membership (§29.2).
    ///
    /// An element the caller may discover but not read comes back with its
    /// identity and nothing else (§29.2). It still exists, is still counted and
    /// can still be cited; what it says stays closed.
    fn admit(&mut self, row: &CachedRow) -> Option<Arc<Element>> {
        let element = &row.element;
        if element.space() != self.space {
            return None;
        }
        let visibility = self.authority.may_read(element, self.auth)?;
        self.narrow_limit(
            visibility
                .constraints
                .max_results
                .map(|limit| limit as usize),
        );
        // The row's own view, copied only where this read differs from it.
        let mut view = row.view.clone();
        // Computed members exist only on a read (§18.2): decay is evaluated
        // now and never written back (§59.1).
        if crate::projection::strength::decays(element.facets()) {
            crate::projection::strength::compute(Arc::make_mut(&mut view), &self.evaluated_at);
        }
        if crate::schema::contracts::is_derived(element) {
            Arc::make_mut(&mut view)["_system"]["dependency_validity"] = serde_json::json!({
                "status": "unverifiable", "action_eligible": false,
                "reasons": ["recursive dependency validation is unavailable"],
                "basis": self.projection_basis(&self.policy, &self.at, None),
            });
        }
        self.withhold(&mut view, &visibility);
        let id = element.id();
        self.views.insert(id, view);
        self.visibility.insert(id, visibility);
        Some(element.clone())
    }

    /// Takes out of a view what this caller may not see of it.
    fn withhold(&self, view: &mut Arc<Json>, visibility: &Visibility) {
        if !visibility.content {
            // `discover` without `read` (§29.1, §29.2): the element is in the
            // query universe and its contents are not. Everything but identity
            // goes, and the view says so rather than looking like an element
            // that happens to have no fields.
            redact::to_identity_only(Arc::make_mut(view));
        } else if redact::withholds(&visibility.constraints, self.read_origin) {
            redact::apply(
                Arc::make_mut(view),
                &visibility.constraints,
                self.read_origin,
            );
        }
    }

    pub(crate) fn readable_tuple(&self, id: ElementId) -> bool {
        let view = self.view_of(id);
        ["subject", "predicate_ref", "object"]
            .iter()
            .all(|field| view.get(*field).is_some())
    }

    /// The rendered view of an already-loaded element.
    ///
    /// Shared rather than copied: a view is the whole rendered element, and the
    /// read path asks for one per row per filter operand, per sort key and per
    /// projected column. Deep-copying on every hit made the cache cost about
    /// what not having it did.
    pub fn cached_view(&self, id: ElementId) -> Option<Arc<Json>> {
        self.views.get(&id).cloned()
    }

    pub(crate) fn cached_loaded(&self, id: ElementId) -> Option<Option<&Arc<Element>>> {
        self.loaded.get(&id).map(Option::as_ref)
    }

    pub(crate) fn cached_visibility(&self, id: ElementId) -> Option<&Visibility> {
        self.visibility.get(&id)
    }

    /// The rendered view of an element this read has admitted.
    ///
    /// `Context::admit` caches a view for every element it lets through, so
    /// the empty object is unreachable for anything that came back from
    /// [`Context::load`]. It exists so the read paths do not each invent their
    /// own answer to a question that has one — which is how one of them once
    /// came to fall back on the *unredacted* renderer, three lines under a
    /// comment saying why the redacted view was required.
    pub fn view_of(&self, id: ElementId) -> Arc<Json> {
        self.cached_view(id)
            .unwrap_or_else(|| Arc::new(Json::Object(Default::default())))
    }

    /// The tightest result cap carried by any authority used by this read.
    pub fn governed_limit(&self) -> Option<usize> {
        self.governed_limit
    }

    pub(crate) fn narrow_limit(&mut self, limit: Option<usize>) {
        if let Some(limit) = limit {
            self.governed_limit = Some(self.governed_limit.map_or(limit, |old| old.min(limit)));
        }
    }

    /// The result cap admitting this one element placed on the read, if any.
    pub(crate) fn read_limit_of(&self, id: ElementId) -> Option<usize> {
        let limit = self.visibility.get(&id)?.constraints.max_results?;
        Some(limit as usize)
    }

    /// Fetch independent bodies concurrently; admission and attachments still
    /// run in the deterministic candidate order. The batch bounds I/O and
    /// yields between chunks without weakening the Nexus snapshot guard.
    pub(super) async fn prefetch(&mut self, ids: &[ElementId]) -> Result<(), KipError> {
        let pending: Vec<_> = ids
            .iter()
            .copied()
            .filter(|id| !self.loaded.contains_key(id))
            .collect();
        for chunk in pending.chunks(128) {
            let this = &*self;
            let mut stream = futures::stream::iter(chunk.iter().copied())
                .map(|id| async move { Ok::<_, KipError>((id, this.read_row(id).await?)) })
                .buffered(8);
            let mut rows = Vec::with_capacity(chunk.len());
            while let Some(row) = stream.next().await {
                rows.push(row?);
            }
            drop(stream);
            for (id, row) in rows {
                self.admit_loaded(id, row).await?;
            }
            tokio::task::yield_now().await;
        }
        Ok(())
    }

    /// Loads every element a solution set mentions.
    ///
    /// A pattern binds an endpoint it never loaded — `(?person, "prefers",
    /// ?thing)` learns both ids from the tuple row without reading either
    /// element — and a later dot path, filter or sort key needs the view. This
    /// is where that debt is paid, once, before anything reads a field.
    pub fn warm(
        &mut self,
        solutions: &Solutions,
    ) -> impl Future<Output = Result<(), KipError>> + Send {
        Box::pin(async move {
            let ids: BTreeSet<ElementId> = solutions
                .rows
                .iter()
                .flat_map(|row| row.iter())
                .filter_map(binding::Binding::element)
                .filter(|id| !self.attached.contains(id))
                .collect();
            self.charge(
                ids.iter()
                    .filter(|id| !self.loaded.contains_key(id))
                    .count(),
            )?;
            self.prefetch(&ids.iter().copied().collect::<Vec<_>>())
                .await?;
            for id in ids {
                self.load(id).await?;
            }
            Ok(())
        })
    }

    pub fn work(&self) -> QueryWork {
        QueryWork {
            charged_candidates: MAX_CANDIDATES - self.budget,
            charged_solutions: MAX_SOLUTIONS - self.solution_budget,
            loaded_elements: self.loaded.len(),
            cached_frames: self.frame_cache.len(),
        }
    }

    /// Charges candidates against the query budget.
    pub fn charge(&mut self, count: usize) -> Result<(), KipError> {
        self.budget = self.budget.checked_sub(count).ok_or_else(|| {
            KipError::resource_exhausted(format!(
                "this query would examine more than {MAX_CANDIDATES} elements; narrow it with a \
                 more selective pattern or a FILTER"
            ))
        })?;
        Ok(())
    }

    /// Every active element of one kind in this Space.
    ///
    /// For patterns no index narrows. A Core structural field belongs to an
    /// Assertion, an Evidence record or an Activity, so a `STRUCTURAL` pattern with an unbound source has to be able to start from
    /// the kind that could carry the field rather than always from Concepts.
    pub async fn active_of(&mut self, kind: ElementKind) -> Result<Vec<ElementId>, KipError> {
        if self.as_of.is_some() {
            return Ok(self.candidates(kind, None).await?.into_iter().collect());
        }
        let ids = self
            .store
            .elements(kind)
            .query_all_ids(anda_db::query::Filter::And(vec![
                Box::new(eq_field("space", Fv::Text(self.space.clone()))),
                Box::new(eq_field(
                    "state",
                    Fv::Text(crate::store::rows::state::ACTIVE.into()),
                )),
            ]))
            .await
            .map_err(db_error)?;
        Ok(ids
            .into_iter()
            .map(|seq| ElementId::new(kind, seq))
            .collect())
    }

    /// The candidate elements one pattern starts from.
    ///
    /// Now: the index narrows, and `filters` is what it narrows by. At a past
    /// coordinate: the indexes describe the present and say nothing about what
    /// was there then, so the version log is reconstructed instead and every
    /// constraint is re-checked against the loaded element. Same answers,
    /// different cost — which is why it is charged to the same budget.
    pub async fn candidates(
        &mut self,
        kind: ElementKind,
        filters: Option<Filter>,
    ) -> Result<Vec<ElementId>, KipError> {
        self.candidates_in(kind, filters, None).await
    }

    /// Like [`Self::candidates`], consuming the leading-element batch when one
    /// is active. Helper lookups (such as `merged_sources`) call `candidates`
    /// instead so they never steal the leading clause's batch window.
    pub(super) async fn leading_candidates(
        &mut self,
        kind: ElementKind,
        filters: Option<Filter>,
    ) -> Result<Vec<ElementId>, KipError> {
        let batch = self.batch.take();
        self.candidates_in(kind, filters, batch).await
    }

    async fn candidates_in(
        &mut self,
        kind: ElementKind,
        filters: Option<Filter>,
        batch: Option<Batch>,
    ) -> Result<Vec<ElementId>, KipError> {
        if let Some(seq) = self.as_of {
            let key = (kind.to_string(), seq);
            if let Some(ids) = self.historical_ids.get(&key) {
                return Ok(ids.clone());
            }
            let (elements, scanned) = self
                .store
                .elements_at(&self.space, kind, seq, self.budget)
                .await?;
            self.charge(scanned)?;
            let mut ids = Vec::with_capacity(elements.len());
            for element in elements {
                let id = element.id();
                // Seed the cache: the historical row was just read, and
                // re-reading it through `load` would answer from the present.
                // It still goes through `admit`, because a past coordinate is
                // not a way around the present's authorization — the read is
                // happening now, by this caller.
                let row = Arc::new(CachedRow::new(element));
                if self.admit_loaded(id, Some(row)).await?.is_some() {
                    ids.push(id);
                }
            }
            self.historical_ids.insert(key, ids.clone());
            return Ok(ids);
        }
        let mut filter = filters.unwrap_or_else(|| eq_field("space", Fv::Text(self.space.clone())));
        let mut window = self.budget.saturating_add(1);
        if let Some(batch) = batch {
            window = window.min(batch.window);
            if batch.from > 0 {
                let from = anda_db::query::RangeQuery::Ge(Fv::U64(batch.from));
                let from = Filter::Field(("_id".into(), from));
                match &mut filter {
                    Filter::And(filters) => filters.push(Box::new(from)),
                    _ => filter = Filter::And(vec![Box::new(filter), Box::new(from)]),
                }
            }
        }
        let ids = self
            .store
            .elements(kind)
            .query_candidate_ids_on_worker(filter, window)
            .await
            .map_err(db_error)?;
        if batch.is_some() && ids.len() == window {
            self.next_batch = ids.last().map(|last| last + 1);
        }
        Ok(ids
            .into_iter()
            .map(|seq| ElementId::new(kind, seq))
            .collect())
    }

    /// Whether this read is bound to a past coordinate.
    pub fn is_historical(&self) -> bool {
        self.as_of.is_some()
    }

    /// Binds this read to a coordinate, from `AS OF` or from the envelope.
    ///
    /// Both may not disagree: a request that pinned one coordinate and a
    /// command that named another would leave the answer's own `snapshot_seq`
    /// unable to say which one it means.
    pub fn bind_read(
        &mut self,
        as_of: Option<&anda_kip::AsOf>,
        request: &Request,
        cursor: Option<crate::store::history::PageCursor>,
    ) -> impl Future<Output = Result<(), KipError>> + Send {
        Box::pin(async move {
            let from_token = match request
                .read
                .as_ref()
                .and_then(|read| read.snapshot_token.as_ref())
            {
                Some(token) => {
                    Some(crate::store::history::Coordinate::from_token(token, &self.space)?.seq)
                }
                None => None,
            };
            let from_command = match as_of {
                Some(as_of) => Some(self.resolve_as_of(as_of).await?),
                None => None,
            };
            match (from_token, from_command) {
                (Some(bound), Some(named)) if bound != named => {
                    return Err(KipError::invalid_request_envelope(format!(
                        "this request is bound to snapshot {bound} and its command reads AS OF \
                         {named}; one read answers at one coordinate"
                    )));
                }
                _ => {}
            }
            if from_token
                .into_iter()
                .chain(from_command)
                .chain(cursor.as_ref().map(|c| c.snapshot_seq))
                .any(|seq| seq > self.pinned_seq)
            {
                return Err(KipError::new(
                    anda_kip::KipErrorCode::HistoricalSnapshotUnavailable,
                    "read coordinate is ahead of the Space",
                ));
            }
            // A continuation is pinned to the coordinate its own first page read
            // at (§44.8). It does not ask for `read_history`: the caller is
            // resuming a traversal it already began, over the same rows page one
            // returned, so requiring a permission page one did not need would make
            // paging a privilege rather than a mechanic.
            //
            // Reconstruction is only engaged when the Space has actually moved on.
            // At the current coordinate the version log would rebuild exactly what
            // the live indexes already hold, at the cost of scanning it.
            let from_cursor = cursor.as_ref().and_then(|cursor| {
                (cursor.snapshot_seq < self.pinned_seq).then_some(cursor.snapshot_seq)
            });
            if let Some(cursor) = cursor {
                match from_command.or(from_token) {
                    Some(named) if named != cursor.snapshot_seq => {
                        return Err(KipError::invalid_request_envelope(format!(
                            "this cursor continues a traversal pinned to snapshot {}, and this read \
                             names {named}; one traversal answers at one coordinate",
                            cursor.snapshot_seq
                        )));
                    }
                    _ => {}
                }
                self.pinned_seq = cursor.snapshot_seq;
            }
            self.as_of = from_command.or(from_token).or(from_cursor);
            if let Some(seq) = self.as_of {
                self.pinned_seq = seq;
            }
            // Answers memoized per read belong to one coordinate.
            self.identity_reviews = None;
            self.audit_readable.clear();
            self.merge_classes.clear();
            self.belief_cache.clear();
            self.frame_cache.clear();
            if self.as_of.is_some() {
                self.policy_loaded = false;
            }
            // The Schema that was in force then is what a historical read resolves
            // symbols through: reconstructing the past under today's schema would
            // answer a question nobody asked (§20.9).
            if let Some(seq) = self.as_of {
                let version = self.store.schema_version_at(&self.space, seq).await?;
                self.env = self
                    .store
                    .shared_schema_environment_at(&self.space, version)
                    .await?;
            }
            Ok(())
        })
    }

    /// Resolves an `AS OF` coordinate to a Space sequence.
    ///
    /// `AS OF SEQ` is the only historical axis (§48.1): a transaction id
    /// resolves to its sequence through `DESCRIBE TRANSACTION`, and an instant
    /// through `DESCRIBE SNAPSHOT AT TIME`, so a historical read always names
    /// the exact coordinate it was served from.
    pub async fn resolve_as_of(&mut self, as_of: &anda_kip::AsOf) -> Result<u64, KipError> {
        let anda_kip::AsOf::Seq(scalar) = as_of;
        let value = match scalar {
            Scalar::Literal(literal) => Json::from(literal.clone()),
            Scalar::Param(name) => self.param_ref(name)?,
        };
        match value {
            Json::Number(number) => number
                .as_u64()
                .ok_or_else(|| KipError::type_mismatch("AS OF SEQ takes a non-negative sequence")),
            other => Err(KipError::type_mismatch(format!(
                "AS OF SEQ does not take {other}"
            ))),
        }
    }

    fn join(&mut self, left: Solutions, right: Solutions) -> Result<Solutions, KipError> {
        left.join_bounded(right, &mut self.solution_budget)
    }
    fn union(&mut self, left: Solutions, right: Solutions) -> Result<Solutions, KipError> {
        left.union_bounded(right, &mut self.solution_budget)
    }

    /// Evaluates a `WHERE` block into one set of solutions.
    ///
    /// Boxed because `NOT`, `OPTIONAL` and `UNION` nest blocks inside blocks,
    /// and a self-referential `async fn` needs a heap-allocated future.
    pub fn solve<'s>(
        &'s mut self,
        clauses: &'s [WhereClause],
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Solutions, KipError>> + Send + 's>> {
        self.solve_seeded(clauses, Solutions::unit())
    }

    /// Evaluate raw WHERE with explicit enclosing mutation output handles.
    pub fn solve_seeded<'s>(
        &'s mut self,
        clauses: &'s [WhereClause],
        incoming: Solutions,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Solutions, KipError>> + Send + 's>> {
        Box::pin(async move {
            let previous = std::mem::replace(&mut self.ambient, incoming.clone());
            let result = async {
                let scope = validation::Scope(incoming.vars.clone());
                let vars = validation::validate_block(self, clauses, &scope)?;
                let solutions = self.solve_with(clauses, incoming).await?;
                // The columns the block declares, whatever its data skipped.
                let mut solutions = Solutions::table(vars.0, vec![]).union(solutions);
                solutions.deduplicate();
                Ok(solutions)
            }
            .await;
            self.ambient = previous;
            result
        })
    }

    /// A query's rows, restricted to its world time when it names one.
    fn solve_at<'s>(
        &'s mut self,
        query: &'s KqlQuery,
        valid_at: Option<&'s str>,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Solutions, KipError>> + Send + 's>> {
        Box::pin(async move {
            let mut solutions = self.solve(&query.where_clauses).await?;
            if let Some(at) = valid_at {
                self.warm(&solutions).await?;
                restrict_to_valid_time(self, &mut solutions, at);
            }
            Ok(solutions)
        })
    }

    /// At least the first `needed` rows of a block [`matching::solves_by_element`]
    /// accepts, from the leading element `from` on, or all it has.
    ///
    /// Rows come in the order of their leading element's id, so batches of
    /// leading elements yield them in the order the whole block would. Later
    /// batches grow, which bounds how often a query that matches little asks
    /// the index again. `None` when the batches ran out of budget: solving the
    /// block whole reads what batches share once.
    fn solve_first<'s>(
        &'s mut self,
        query: &'s KqlQuery,
        valid_at: Option<&'s str>,
        needed: usize,
        from: u64,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Option<Solutions>, KipError>> + Send + 's>>
    {
        Box::pin(async move {
            let budgets = (self.budget, self.solution_budget);
            let mut batch = Batch {
                from,
                window: needed,
            };
            let mut found: Option<Solutions> = None;
            loop {
                self.batch = Some(batch);
                self.next_batch = None;
                let solved = self.solve_at(query, valid_at).await;
                self.batch = None;
                let rows = match solved {
                    Ok(solutions) => match found {
                        Some(found) => found.union(solutions),
                        None => solutions,
                    },
                    Err(err) if err.code == anda_kip::KipErrorCode::ResourceExhausted => {
                        (self.budget, self.solution_budget) = budgets;
                        return Ok(None);
                    }
                    Err(err) => return Err(err),
                };
                match self.next_batch {
                    Some(next) if rows.rows.len() < needed => {
                        batch.from = next;
                        batch.window = batch.window.saturating_mul(4);
                        found = Some(rows);
                    }
                    _ => return Ok(Some(rows)),
                }
            }
        })
    }

    fn solve_with<'s>(
        &'s mut self,
        clauses: &'s [WhereClause],
        mut solutions: Solutions,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Solutions, KipError>> + Send + 's>> {
        Box::pin(async move {
            for (at, clause) in clauses.iter().enumerate() {
                let mut hints = Vec::new();
                if let WhereClause::Concept { variable, .. } = clause {
                    for next in &clauses[at + 1..] {
                        let WhereClause::Filter { expression } = next else {
                            break;
                        };
                        if !self.filter_hint(variable, &mut hints, expression) {
                            break;
                        }
                    }
                }
                self.element_hints = hints;
                solutions = self.apply_clause(solutions, clause).await?;
                self.batch = None;
            }
            Ok(solutions)
        })
    }

    fn apply_clause<'s>(
        &'s mut self,
        solutions: Solutions,
        clause: &'s WhereClause,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Solutions, KipError>> + Send + 's>> {
        Box::pin(async move {
            // Nothing extends an empty table, so no index is asked. A UNION
            // branch starts over, and SEARCH reports what it cannot do.
            if solutions.is_empty()
                && !matches!(clause, WhereClause::Union(_) | WhereClause::Search(_))
            {
                if matches!(
                    clause,
                    WhereClause::Belief { .. } | WhereClause::BeliefSlot { .. }
                ) {
                    self.projected = true;
                    self.ensure_policy().await?;
                }
                let mut scope = validation::Scope(solutions.vars);
                validation::bind_clause(clause, &mut scope);
                return Ok(Solutions::table(scope.0, vec![]));
            }
            Ok(match clause {
                WhereClause::Concept { variable, matcher } => {
                    let table = self
                        .match_element_bound(ElementKind::Concept, variable, matcher, &solutions)
                        .await?;
                    self.join(solutions, table)?
                }
                WhereClause::Assertion { variable, matcher } => {
                    let table = self
                        .match_element_bound(ElementKind::Assertion, variable, matcher, &solutions)
                        .await?;
                    self.join(solutions, table)?
                }
                WhereClause::Evidence { variable, matcher } => {
                    let table = self
                        .match_element_bound(ElementKind::Evidence, variable, matcher, &solutions)
                        .await?;
                    self.join(solutions, table)?
                }
                WhereClause::Activity { variable, matcher } => {
                    let table = self
                        .match_element_bound(ElementKind::Activity, variable, matcher, &solutions)
                        .await?;
                    self.join(solutions, table)?
                }
                WhereClause::Proposition { variable, matcher } => {
                    // The solutions so far are passed in so a traversal can start
                    // from what an earlier pattern already pinned: `?a CONCEPT
                    // {name: "A"} (?a, "leads_to"{1,3}, ?b)` should walk from A,
                    // not walk the whole Space and then throw most of it away in
                    // the join.
                    let table = self
                        .match_proposition(variable.as_deref(), matcher, &solutions)
                        .await?;
                    self.join(solutions, table)?
                }
                WhereClause::Structural {
                    variable,
                    subject,
                    field,
                    object,
                } => {
                    let table = self
                        .match_structural(variable.as_deref(), subject, field, object, &solutions)
                        .await?;
                    self.join(solutions, table)?
                }
                WhereClause::Filter { expression } => {
                    let mut solutions = solutions;
                    // A filter may read a dot path off any bound element, so the
                    // views have to exist before it runs.
                    self.warm(&solutions).await?;
                    self.apply_filter(&mut solutions, expression)?;
                    solutions
                }
                WhereClause::Not(inner) => {
                    let columns = correlation_columns(inner, &solutions);
                    let mut memo = std::collections::HashMap::new();
                    let mut out = solutions.header();
                    for row in &solutions.rows {
                        let key: Vec<_> = columns.iter().map(|i| row[*i].identity_key()).collect();
                        let incoming = solutions.with_rows(vec![row.clone()]);
                        let exists = if let Some(found) = memo.get(&key) {
                            *found
                        } else {
                            let previous = self.existential;
                            self.existential = self.can_test_existence(inner);
                            let result = self.solve_with(inner, incoming.clone()).await;
                            self.existential = previous;
                            let found = !self.join(incoming.clone(), result?)?.is_empty();
                            memo.insert(key, found);
                            found
                        };
                        if !exists {
                            out = self.union(out, incoming)?;
                        }
                    }
                    out
                }
                WhereClause::Optional(inner) => {
                    let columns = correlation_columns(inner, &solutions);
                    let retained: BTreeSet<_> =
                        columns.iter().map(|i| &solutions.vars[*i]).collect();
                    let mut memo = std::collections::HashMap::<Vec<String>, Solutions>::new();
                    // One header for every row, whatever each row's block bound.
                    let mut scope = validation::Scope(solutions.vars.clone());
                    validation::bind_clause(clause, &mut scope);
                    let mut out = Solutions::table(scope.0, vec![]);
                    for row in &solutions.rows {
                        let key: Vec<_> = columns.iter().map(|i| row[*i].identity_key()).collect();
                        let incoming = solutions.with_rows(vec![row.clone()]);
                        let table = if let Some(table) = memo.get(&key) {
                            table.clone()
                        } else {
                            let mut table = self.solve_with(inner, incoming.clone()).await?;
                            for index in (0..table.vars.len()).rev() {
                                if solutions.vars.contains(&table.vars[index])
                                    && !retained.contains(&table.vars[index])
                                {
                                    table.vars.remove(index);
                                    for row in &mut table.rows {
                                        row.remove(index);
                                    }
                                }
                            }
                            memo.insert(key, table.clone());
                            table
                        };
                        let joined =
                            incoming.left_join_bounded(table, &mut self.solution_budget)?;
                        let joined = out.header().union(joined);
                        out = self.union(out, joined)?;
                    }
                    out
                }
                WhereClause::Union(inner) => {
                    // An alternative branch with its own scope: its solutions are
                    // added to what came before rather than intersected with it,
                    // so a branch binding different variables widens the result
                    // instead of filtering the other side away.
                    let branch = self.solve_with(inner, self.ambient.clone()).await?;
                    self.union(solutions, branch)?
                }
                WhereClause::Belief { variable, target } => {
                    let table = self.match_belief(variable, target, &solutions).await?;
                    self.join(solutions, table)?
                }
                WhereClause::BeliefSlot {
                    variable,
                    subject,
                    predicate,
                    partition,
                } => {
                    let table = self
                        .match_belief_slot(
                            variable,
                            subject,
                            predicate,
                            partition.as_ref(),
                            &solutions,
                        )
                        .await?;
                    self.join(solutions, table)?
                }
                WhereClause::Search(pattern) => {
                    let table = self.match_search(pattern).await?;
                    self.join(solutions, table)?
                }
            })
        })
    }

    /// `?x SEARCH <KIND> <term> ... LIMIT <k>` (§43.8): the top `k` authorized
    /// hits of the same retrieval as META `SEARCH`, against this query's
    /// snapshot, each bound as an element. A hit's view carries the transient
    /// `retrieval.score` / `retrieval.mode`; a miss proves nothing (§66.6).
    fn match_search(
        &mut self,
        pattern: &anda_kip::SearchPattern,
    ) -> impl Future<Output = Result<Solutions, KipError>> + Send {
        Box::pin(async move {
            if self.is_historical() {
                return Err(KipError::new(
                    anda_kip::KipErrorCode::HistoricalSearchUnavailable,
                    "this engine keeps no historical index, so a Search Pattern under AS OF is \
                     unavailable (historical_search)",
                ));
            }
            let limit = crate::meta::describe::scalar_usize(self, &pattern.limit, "LIMIT")?;
            let spec = crate::meta::inspect::SearchSpec {
                target: pattern.target,
                term: &pattern.term,
                with_type: pattern.with_type.as_ref(),
                with_predicate: pattern.with_predicate.as_ref(),
                mode: pattern.mode.as_ref(),
                threshold: pattern.threshold.as_ref(),
            };
            let ranked = crate::meta::inspect::rank(self, &spec, limit).await?;
            let limit = ranked.cap.map_or(limit, |cap| cap.min(limit));
            let mut rows = Vec::new();
            for (score, id, _) in ranked.hits.into_iter().take(limit) {
                if let Some(view) = self.views.get_mut(&id) {
                    let mut view = view.as_ref().clone();
                    view["retrieval"] = serde_json::json!({"score": score, "mode": "keyword"});
                    self.views.insert(id, Arc::new(view));
                }
                rows.push(vec![binding::Binding::Element(id)]);
            }
            Ok(Solutions::table(vec![pattern.variable.clone()], rows))
        })
    }

    /// Re-evaluates a `DependencyBasis.queries` selector at this read's exact
    /// coordinate, policy, world time and authorization view (Spec §57.7).
    pub(crate) fn evaluate_selector<'s>(
        &'s mut self,
        query: &'s KqlQuery,
        parameters: Option<&'s Map<String, Json>>,
        policy: &'s crate::projection::Policy,
        at: &'s str,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Projected, KipError>> + Send + 's>> {
        Box::pin(async move {
            const MAX_SELECTOR_DEPTH: u8 = 16;
            if self.selector_depth >= MAX_SELECTOR_DEPTH {
                return Err(KipError::constraint_violation(
                    "query dependency evaluation exceeded recursion depth",
                ));
            }
            if query.cursor.is_some() || query.as_of.is_some() {
                return Err(KipError::constraint_violation(
                    "query dependency selector must evaluate at the current read basis without CURSOR or AS OF",
                ));
            }
            let mut sub = Context {
                store: self.store,
                space: self.space.clone(),
                env: self.env.clone(),
                request: parameters,
                operation: None,
                loaded: FxHashMap::default(),
                views: FxHashMap::default(),
                visibility: FxHashMap::default(),
                attached: FxHashSet::default(),
                audit_readable: FxHashMap::default(),
                identity_reviews: self.identity_reviews.clone(),
                merge_classes: FxHashMap::default(),
                policy: policy.clone(),
                policy_loaded: true,
                at: at.to_string(),
                evaluated_at: self.evaluated_at.clone(),
                projected: false,
                as_of: self.as_of,
                pinned_seq: self.pinned_seq,
                traversal: String::new(),
                authority: self.authority,
                auth: self.auth,
                read_origin: self.read_origin,
                governed_limit: self.governed_limit,
                budget: self.budget,
                solution_budget: self.solution_budget,
                historical_ids: FxHashMap::default(),
                dependency_cache: FxHashMap::default(),
                ambient: Solutions::unit(),
                next_internal_variable: 0,
                authorization_view: Default::default(),
                batch: None,
                next_batch: None,
                page_base: None,
                element_hints: Vec::new(),
                existential: false,
                belief_cache: FxHashMap::default(),
                frame_cache: BTreeMap::new(),
                selector_depth: self.selector_depth + 1,
            };
            let projected = sub.run_selector(query).await;
            // Charged whether or not it answered. The caller reads a failure as
            // `unverifiable` and goes on, so a selector that ran out would
            // otherwise leave the next one a full budget.
            self.budget = sub.budget;
            self.solution_budget = sub.solution_budget;
            projected
        })
    }

    /// The query itself, in the context [`Self::evaluate_selector`] built for it.
    fn run_selector<'s>(
        &'s mut self,
        query: &'s KqlQuery,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Projected, KipError>> + Send + 's>> {
        Box::pin(async move {
            if let Some(block) = &query.epistemic {
                let settings = crate::projection::settings_of(block, |name| self.param_ref(name))?;
                if !settings.is_empty() {
                    let mut overridden = self
                        .store
                        .projection_policy_at(&self.space, self.pinned_seq, &settings)
                        .await?;
                    self.resolve_projection_context(&mut overridden).await?;
                    self.policy = overridden;
                }
            }
            let valid_at = match &query.for_time {
                Some(for_time) => {
                    let value = match for_time {
                        Scalar::Literal(literal) => Json::from(literal.clone()),
                        Scalar::Param(name) => self.param_ref(name)?,
                    };
                    let Json::String(ts) = value else {
                        return Err(KipError::type_mismatch(
                            "FOR TIME takes an RFC 3339 timestamp",
                        ));
                    };
                    self.at = crate::time::normalize(&ts, "FOR TIME")?;
                    Some(self.at.clone())
                }
                None => None,
            };
            let visible =
                validation::validate_block(self, &query.where_clauses, &Default::default())?;
            validation::validate_projection(self, query, &visible)?;
            let limit = query
                .limit
                .as_ref()
                .map(|value| scalar_usize(self, value, "LIMIT"))
                .transpose()?;
            let solutions = self.solve_at(query, valid_at.as_deref()).await?;
            self.warm(&solutions).await?;
            self.project(
                solutions,
                &query.find_clause,
                query.order_by.as_ref(),
                limit,
                0,
                self.pinned_seq,
            )
        })
    }
}

/// Runs one KQL query.
fn correlation_columns(clauses: &[WhereClause], solutions: &Solutions) -> Vec<usize> {
    fn strings(value: &Json, out: &mut BTreeSet<String>) {
        match value {
            Json::String(value) => {
                out.insert(value.clone());
            }
            Json::Array(values) => {
                for value in values {
                    strings(value, out);
                }
            }
            Json::Object(values) => {
                for value in values.values() {
                    strings(value, out);
                }
            }
            _ => {}
        }
    }
    let mut used = BTreeSet::new();
    strings(
        &serde_json::to_value(clauses).expect("validated query serializes"),
        &mut used,
    );
    solutions
        .vars
        .iter()
        .enumerate()
        .filter_map(|(i, name)| used.contains(name).then_some(i))
        .collect()
}

pub fn execute(
    store: &Store,
    space: &str,
    query: &KqlQuery,
    request: &Request,
    operation: &Operation,
    authority: &EffectiveAuthority,
    auth: &AuthContext,
) -> impl Future<Output = Response> + Send {
    Box::pin(async move {
        match run(store, space, query, request, operation, authority, auth).await {
            Ok(Answer {
                projected,
                schema_environment_version,
                epistemic_policy,
                snapshot_seq,
                valid_at,
            }) => {
                let result = Json::Array(projected.rows);
                Response {
                    context: Some(ResponseContext {
                        space_id: Some(space.to_string()),
                        schema_environment_version: Some(schema_environment_version),
                        compatibility_profile_used: None,
                        extensions: None,
                    }),
                    next_cursor: projected.next_cursor.clone(),
                    results: vec![anda_kip::OperationResult {
                        context: Some(ResultContext {
                            space_id: Some(space.to_string()),
                            // §50: an answer that cannot say which coordinate it
                            // read is an answer a caller cannot reproduce, and it
                            // is the same field a page cursor pins.
                            snapshot_seq: Some(snapshot_seq),
                            schema_environment_version: Some(schema_environment_version),
                            // Spec §54: a belief reported without the policy it was
                            // projected under is not auditable.
                            epistemic_policy,
                            // The world-time basis, when `FOR TIME` named one.
                            // §48.3 makes it an axis independent of the snapshot:
                            // reporting one without the other leaves a caller
                            // unable to tell a stale answer from a deliberately
                            // historical one.
                            valid_at: valid_at.clone(),
                            cursor: query.cursor.as_ref().and_then(|scalar| match scalar {
                                Scalar::Literal(anda_kip::KipValue::String(text)) => {
                                    Some(text.clone())
                                }
                                _ => None,
                            }),
                            ..Default::default()
                        }),
                        next_cursor: projected.next_cursor,
                        ..anda_kip::OperationResult::ok(result)
                    }],
                    ..Default::default()
                }
            }
            Err(err) => Response::from(err),
        }
    })
}

/// One KQL answer, with the coordinates and policies it was produced under.
///
/// A struct rather than a tuple because §50 keeps adding to it, and a
/// five-element tuple is where `snapshot_seq` and `schema_environment_version`
/// swap places without a compiler complaint.
struct Answer {
    projected: Projected,
    schema_environment_version: u64,
    epistemic_policy: Option<anda_kip::PolicyIdentity>,
    snapshot_seq: u64,
    /// The world-time basis, when `FOR TIME` named one.
    valid_at: Option<String>,
}

/// Reads a `CURSOR` slot as the opaque token this engine issues, with the
/// seek the cursor was issued with.
fn page_cursor(
    cx: &Context<'_>,
    scalar: &Scalar,
    space: &str,
) -> Result<(crate::store::history::PageCursor, Option<Seek>), KipError> {
    let token = match scalar {
        Scalar::Literal(literal) => Json::from(literal.clone()),
        Scalar::Param(name) => cx.param_ref(name)?,
    };
    let Json::String(token) = token else {
        return Err(KipError::cursor_invalid(
            crate::store::history::CursorFamily::Query.tag(),
            "malformed",
            format!("CURSOR takes the opaque token this engine issued, got {token}"),
        ));
    };
    let cursor = crate::store::history::PageCursor::from_token(
        &token,
        space,
        crate::store::history::CursorFamily::Query,
        &cx.traversal,
    )?;
    let seek = cursor.require_issued(cx.store, &token, &cx.auth.principal_id)?;
    Ok((cursor, seek))
}

/// Whether ids read straight from an index are this query's candidates, in the
/// order its rows come in: a current read with no ORDER BY, by an authority that
/// reaches the whole Space unnarrowed and without clock-dependent conditions.
fn reads_whole_space_by_id(cx: &Context<'_>, query: &KqlQuery) -> bool {
    !cx.is_historical()
        && query.order_by.as_ref().is_none_or(Vec::is_empty)
        && cx.authority.searches_whole_space(cx.auth)
        && !cx.authority.has_time_conditions()
}

/// `FIND(COUNT(?x))` over one covering pattern: the index's match count is
/// the answer, so no element body is read. `None` leaves the query to the
/// general path, which also serves the cursor and grouping cases.
async fn covering_count(
    cx: &mut Context<'_>,
    query: &KqlQuery,
    limit: Option<usize>,
) -> Result<Option<Projected>, KipError> {
    use anda_kip::{AggregationFunction, FindExpression};
    fn counted(expression: &FindExpression) -> Option<&str> {
        match expression {
            FindExpression::Aggregation {
                func: AggregationFunction::Count,
                var,
                ..
            } if var.path.is_empty() => Some(var.var.as_str()),
            _ => None,
        }
    }
    let [clause] = query.where_clauses.as_slice() else {
        return Ok(None);
    };
    if query.for_time.is_some() {
        return Ok(None);
    }
    let expressions = &query.find_clause.expressions;
    let Some(variable) = expressions.first().and_then(counted) else {
        return Ok(None);
    };
    if !expressions.iter().all(|e| counted(e) == Some(variable)) {
        return Ok(None);
    }
    // Checked after the FIND shape: building the covering filter walks
    // lineage index keys, which a non-COUNT query would only repeat.
    let Some((kind, pattern_variable, filter)) = cx.covering_element(clause)? else {
        return Ok(None);
    };
    if pattern_variable != variable {
        return Ok(None);
    }
    let count = cx
        .store
        .elements(kind)
        .query_all_ids_on_worker(filter)
        .await
        .map_err(db_error)?
        .len();
    let value = if expressions.len() == 1 {
        Json::from(count)
    } else {
        Json::Array(vec![Json::from(count); expressions.len()])
    };
    let rows = if limit == Some(0) || cx.governed_limit() == Some(0) {
        vec![]
    } else {
        vec![value]
    };
    Ok(Some(Projected {
        rows,
        next_cursor: None,
    }))
}

fn run(
    store: &Store,
    space: &str,
    query: &KqlQuery,
    request: &Request,
    operation: &Operation,
    authority: &EffectiveAuthority,
    auth: &AuthContext,
) -> impl Future<Output = Result<Answer, KipError>> + Send {
    Box::pin(async move {
        let mut cx = Context::open_lazy(
            store,
            space,
            request.parameters.as_ref(),
            operation.parameters.as_ref(),
            authority,
            auth,
        )
        .await?;
        cx.traversal = crate::store::history::traversal_of(
            query,
            request.parameters.as_ref(),
            operation.parameters.as_ref(),
        );
        // The cursor is read before the coordinate is bound, because it *is* one
        // of the things that decides the coordinate.
        let (cursor, seek) = match &query.cursor {
            Some(scalar) => {
                let (cursor, seek) = page_cursor(&cx, scalar, space)?;
                (Some(cursor), seek)
            }
            None => (None, None),
        };
        cx.bind_read(query.as_of.as_ref(), request, cursor.clone())
            .await?;
        let environment_version = cx.env.version;

        let settings = match &query.epistemic {
            Some(block) => crate::projection::settings_of(block, |name| cx.param_ref(name))?,
            None => Map::new(),
        };
        // Without settings the policy is resolved lazily by `ensure_policy`
        // only when `BELIEF`, a derived element, or an identity review runs.
        // A `WITH EPISTEMIC` block must still be validated and resolved eagerly.
        if !settings.is_empty() {
            let mut policy = match store
                .projection_policy_at(space, cx.pinned_seq, &settings)
                .await
            {
                Ok(policy) => policy,
                Err(e) if e.code == anda_kip::KipErrorCode::HistoricalSnapshotUnavailable => {
                    let mut p = crate::projection::Policy::from_settings(&settings)?;
                    p.trust_version = "unavailable".into();
                    p
                }
                Err(e) => return Err(e),
            };
            cx.resolve_projection_context(&mut policy).await?;
            cx.policy = policy;
            cx.policy_loaded = true;
        }
        // `FOR TIME` names the world time a claim has to apply at, so a projection
        // in the same query answers about that instant rather than about now.
        let valid_at = match &query.for_time {
            Some(for_time) => {
                let at = match for_time {
                    Scalar::Literal(literal) => Json::from(literal.clone()),
                    Scalar::Param(name) => cx.param_ref(name)?,
                };
                let Json::String(at) = at else {
                    return Err(KipError::type_mismatch(
                        "FOR TIME takes an RFC 3339 timestamp",
                    ));
                };
                cx.at = crate::time::normalize(&at, "FOR TIME")?;
                Some(cx.at.clone())
            }
            None => None,
        };

        let visible =
            validation::validate_block(&mut cx, &query.where_clauses, &Default::default())?;
        validation::validate_projection(&cx, query, &visible)?;
        let limit = query
            .limit
            .as_ref()
            .map(|value| scalar_usize(&cx, value, "LIMIT"))
            .transpose()?;
        let mut offset = cursor.as_ref().map_or(0, |cursor| cursor.offset);
        let mut solutions = None;
        if reads_whole_space_by_id(&cx, query) {
            if cursor.is_none()
                && let Some(projected) = covering_count(&mut cx, query, limit).await?
            {
                return Ok(Answer {
                    projected,
                    schema_environment_version: environment_version,
                    epistemic_policy: None,
                    snapshot_seq: cx.pinned_seq,
                    valid_at: None,
                });
            }
            if let Some(limit) = limit
                && query
                    .find_clause
                    .expressions
                    .iter()
                    .all(|expr| matches!(expr, anda_kip::FindExpression::Variable(_)))
                && matching::solves_by_element(&query.where_clauses)
            {
                // A remembered seek starts at the element the last page ended
                // in, and skips the rows of it that page already returned.
                let seek = seek.unwrap_or(Seek {
                    element: 0,
                    returned: offset,
                });
                let needed = seek.returned.saturating_add(limit).saturating_add(1);
                solutions = cx
                    .solve_first(query, valid_at.as_deref(), needed, seek.element)
                    .await?;
                if solutions.is_some() {
                    cx.page_base = Some(offset.saturating_sub(seek.returned));
                    offset = seek.returned;
                }
            }
        }
        let solutions = match solutions {
            Some(solutions) => solutions,
            None => cx.solve_at(query, valid_at.as_deref()).await?,
        };

        // ORDER BY and the projection both read fields off bound elements. The
        // governed cap is merged in by `project`, after this — every element that
        // could tighten it has been admitted by then.
        cx.warm(&solutions).await?;
        let policy = cx.projected.then(|| cx.policy.identity());
        let pinned_seq = cx.pinned_seq;
        let projected = cx.project(
            solutions,
            &query.find_clause,
            query.order_by.as_ref(),
            limit,
            offset,
            pinned_seq,
        )?;
        Ok(Answer {
            projected,
            schema_environment_version: environment_version,
            epistemic_policy: policy,
            snapshot_seq: pinned_seq,
            valid_at,
        })
    })
}

/// Drops solutions whose Assertions did not apply at the given world time.
///
/// `FOR TIME` is world-valid time, an axis independent of `AS OF` (Spec §36.1):
/// it asks what was *applicable* then, not what the Brain contained then.
/// Only Assertions carry validity, so only Assertion-bound columns are
/// restricted. A row is kept unless its written interval lies outside the
/// instant (§25.5): a missing `from` is {latest: asserted_at} (§25.2), and an
/// indeterminate interval may hold, so it is not excluded. Succession is a
/// projection rule over a slot's line and does not narrow a raw row.
fn restrict_to_valid_time(cx: &mut Context<'_>, solutions: &mut Solutions, at: &str) {
    let assertion_vars: Vec<String> = solutions
        .vars
        .iter()
        .filter(|var| {
            solutions
                .values_of(var)
                .iter()
                .any(|binding| binding.kind() == Some(ElementKind::Assertion))
        })
        .cloned()
        .collect();
    if assertion_vars.is_empty() {
        return;
    }
    let views: BTreeMap<ElementId, Arc<Json>> = solutions
        .rows
        .iter()
        .flat_map(|row| row.iter())
        .filter_map(|binding| binding.element())
        .filter(|id| id.kind == ElementKind::Assertion)
        .filter_map(|id| cx.cached_view(id).map(|view| (id, view)))
        .collect();

    let snapshot = solutions.header();
    solutions.rows.retain(|row| {
        assertion_vars.iter().all(|var| {
            let Some(id) = snapshot.get(row, var).and_then(binding::Binding::element) else {
                return true;
            };
            let Some(view) = views.get(&id) else {
                return true;
            };
            crate::projection::world::place_written(
                &view["valid_time"],
                view["asserted_at"].as_str().unwrap_or(""),
                at,
            ) != crate::projection::world::Placement::Outside
        })
    });
}

fn scalar_usize(cx: &Context<'_>, scalar: &Scalar, what: &str) -> Result<usize, KipError> {
    let value = match scalar {
        Scalar::Literal(literal) => Json::from(literal.clone()),
        Scalar::Param(name) => cx.param_ref(name)?,
    };
    match &value {
        Json::Number(n) => n
            .as_f64()
            .filter(|n| {
                n.is_finite() && *n >= 0.0 && *n <= 9_007_199_254_740_991.0 && n.fract() == 0.0
            })
            .and_then(|n| usize::try_from(n as u64).ok())
            .ok_or_else(|| {
                KipError::type_mismatch(format!(
                    "{what} must be a non-negative safe integer, got {n}"
                ))
            }),
        other => Err(KipError::type_mismatch(format!(
            "{what} must be a non-negative safe integer, got {other}"
        ))),
    }
}
