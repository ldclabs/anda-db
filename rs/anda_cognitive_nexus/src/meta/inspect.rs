//! # `SEARCH`, `VALIDATE`, `PREVIEW`, `VERIFY`
//!
//! Four different questions, deliberately not merged:
//!
//! ```text
//! SEARCH     what might this be?      grounding, and only grounding
//! VALIDATE   would this be accepted?  legality, without touching state
//! PREVIEW    what would it do?        effect, without committing
//! VERIFY     is this artifact real?   integrity
//! ```
//!
//! ## What a SEARCH result is not
//!
//! A relevance score is not a confidence and not a belief, and a miss is not an
//! absence (§2.10, §66.6). The result therefore carries
//! its score semantics and its index freshness, and never a `confidence` field
//! — a caller that copied a score into an Assertion would be inventing an
//! epistemic commitment out of a text match.

use anda_kip::{
    ElementKind, Json, KipError, KipErrorCode, PreviewCommand, Scalar, SearchCommand, SearchTarget,
    ValidateCommand, ValidateTarget, VerifyTarget,
};

use super::Answer;
use super::describe::{scalar_json, scalar_str, scalar_usize};
use crate::id::ElementId;
use crate::kql::Context;
use crate::store::history::CursorFamily;
use std::collections::BTreeMap;

/// One ranked, authorized hit: relevance score, element, redacted view.
pub(crate) type Hit = (f64, ElementId, std::sync::Arc<Json>);

pub(crate) struct Ranked {
    pub hits: Vec<Hit>,
    pub cap: Option<usize>,
    descriptions: BTreeMap<String, String>,
}

/// Descriptions belong to the snapshot's Schema Environment. Keep the persistent
/// row index for queries that only match tuple text.
fn matching_descriptions(cx: &Context<'_>, term: &str) -> BTreeMap<String, String> {
    let mut matches = BTreeMap::new();
    if !cx
        .authority
        .authorize(
            crate::governance::Permission::Discover,
            &Default::default(),
            cx.auth,
        )
        .is_permitted()
    {
        return matches;
    }
    let mut tokenizer = anda_db_tfs::jieba_tokenizer();
    let tokens = anda_db_tfs::collect_tokens(&mut tokenizer, term, None);
    for (id, version) in &cx.env.lock.packages {
        if !cx.env.state(id).allows_read() {
            continue;
        }
        let reference = format!("{id}@{version}");
        if let Some(package) = cx.env.artifact(&reference) {
            for (name, predicate) in &package.definitions.predicates {
                if !anda_db_tfs::collect_tokens(
                    &mut tokenizer,
                    &predicate.description,
                    Some(&tokens),
                )
                .is_empty()
                {
                    matches.insert(format!("{id}/{name}"), predicate.description.clone());
                }
            }
        }
    }
    // A tuple keeps its exact draft ref after promotion. A matching description
    // from the promoted predicate also applies when the draft text didn't match.
    for promotion in &cx.env.lock.lineage_maps {
        if promotion.kind == "PredicateType"
            && !matches.contains_key(&promotion.from)
            && let Some(description) = matches.get(&promotion.to).cloned()
        {
            matches.insert(promotion.from.clone(), description);
        }
    }
    matches
}

const SEARCH_CACHE_BYTES: usize = 64 * 1024 * 1024;
const SEARCH_CACHE_ENTRIES: usize = 4;

type BoundedCache<V> = std::collections::VecDeque<(String, std::sync::Arc<V>)>;

fn find_cached<V>(cache: &BoundedCache<V>, key: &str) -> Option<std::sync::Arc<V>> {
    cache
        .iter()
        .find(|(cached, _)| cached == key)
        .map(|(_, value)| value.clone())
}

/// Keeps the newest few entries within the byte budget, oldest out first.
/// An entry over the whole budget is not kept at all.
fn push_bounded<V>(
    cache: &mut BoundedCache<V>,
    key: String,
    value: std::sync::Arc<V>,
    weight: impl Fn(&V) -> usize,
) {
    let added = weight(&value);
    if added > SEARCH_CACHE_BYTES {
        return;
    }
    while !cache.is_empty()
        && (cache.len() >= SEARCH_CACHE_ENTRIES
            || cache
                .iter()
                .map(|(_, cached)| weight(cached))
                .sum::<usize>()
                .saturating_add(added)
                > SEARCH_CACHE_BYTES)
    {
        cache.pop_front();
    }
    cache.push_back((key, value));
}

pub(crate) struct AuthorizedCorpus {
    index: anda_db_tfs::BM25Index<anda_db_tfs::TokenizerChain>,
    cap: Option<usize>,
    read_cap: Option<usize>,
    weight: usize,
}
impl std::fmt::Debug for AuthorizedCorpus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthorizedCorpus")
            .field("weight", &self.weight)
            .finish()
    }
}

/// What one search asks for, as the META statement and the KQL Search
/// Pattern (§43.8) both spell it.
pub(crate) struct SearchSpec<'a> {
    pub target: SearchTarget,
    pub term: &'a Scalar,
    pub with_type: Option<&'a Scalar>,
    pub with_predicate: Option<&'a Scalar>,
    pub mode: Option<&'a Scalar>,
    pub threshold: Option<&'a Scalar>,
}

/// Ranks the authorized, redacted corpus for one search (§66), best first.
///
/// Shared by the META `SEARCH` statement and the KQL Search Pattern (§43.8),
/// so the two cannot drift into different notions of a hit. The second value
/// is the tightest `max_results` a Grant placed on the hits.
///
/// `want` is how many hits the caller can use. A caller whose authority
/// reaches the whole Space unnarrowed is ranked from the persistent index and
/// reads only those hits; any other reads its whole authorized corpus, where
/// the bound changes nothing.
pub(crate) fn rank(
    cx: &mut Context<'_>,
    spec: &SearchSpec<'_>,
    want: usize,
) -> impl Future<Output = Result<Ranked, KipError>> + Send {
    Box::pin(async move {
        let SearchSpec {
            target,
            term,
            with_type,
            with_predicate,
            mode,
            threshold,
        } = *spec;
        let term = scalar_str(cx, term, "SEARCH")?;
        if let Some(mode) = mode {
            let mode = scalar_str(cx, mode, "MODE")?;
            if mode != "keyword" {
                return Err(KipError::new(
                    KipErrorCode::SearchModeUnsupported,
                    format!(
                        "this engine has no embedding model, so {mode:?} search is unavailable; \
                         \"keyword\" is the only mode"
                    ),
                ));
            }
        }
        let threshold = match threshold {
            Some(scalar) => match scalar_json(cx, scalar)? {
                Json::Number(n) => n.as_f64().unwrap_or(0.0),
                other => {
                    return Err(KipError::type_mismatch(format!(
                        "THRESHOLD takes a number, got {other}"
                    )));
                }
            },
            None => 0.0,
        };
        if !threshold.is_finite() || !(0.0..=1.0).contains(&threshold) {
            return Err(KipError::type_mismatch(
                "THRESHOLD must be a number in [0, 1]",
            ));
        }
        if (with_type.is_some() && target != SearchTarget::Concept)
            || (with_predicate.is_some() && target != SearchTarget::Proposition)
        {
            return Err(KipError::invalid_syntax(
                "SEARCH modifier is not meaningful for this kind",
            ));
        }
        let with_type = match with_type {
            Some(scalar) => Some(
                cx.env
                    .resolve_symbol(
                        crate::schema::SymbolKind::ConceptType,
                        &scalar_str(cx, scalar, "WITH TYPE")?,
                        crate::schema::Intent::Read,
                    )?
                    .to_string(),
            ),
            None => None,
        };
        let with_predicate = match with_predicate {
            Some(scalar) => Some(
                cx.env
                    .resolve_symbol(
                        crate::schema::SymbolKind::PredicateType,
                        &scalar_str(cx, scalar, "WITH PREDICATE")?,
                        crate::schema::Intent::Read,
                    )?
                    .to_string(),
            ),
            None => None,
        };

        let kind = match target {
            SearchTarget::Concept => ElementKind::Concept,
            SearchTarget::Proposition => ElementKind::Proposition,
            SearchTarget::Evidence => ElementKind::Evidence,
            // An Assertion's content is a stance and a number, and an Activity's is
            // a class and two timestamps. Neither carries text worth indexing, and
            // returning nothing would read as "no such claim exists".
            //
            // `UnsupportedCapability`, not `SearchIndexUnavailable`: the second
            // carries the `safe_same_request` retry class, which would send an
            // Agent back to re-run a search that can never work. A permanent
            // absence reported as a transient one is a retry loop.
            SearchTarget::Assertion | SearchTarget::Activity => {
                return Err(KipError::new(
                    KipErrorCode::UnsupportedCapability,
                    "Assertions and Activities carry no free text, so this engine builds no \
                     full-text index over them; reach them through the Proposition or Evidence they \
                     are about",
                ));
            }
        };

        let descriptions = if kind == ElementKind::Proposition {
            matching_descriptions(cx, &term)
        } else {
            BTreeMap::new()
        };
        if descriptions.is_empty()
            && !cx.is_historical()
            && cx.authority.searches_whole_space(cx.auth)
            && let Some(hits) = rank_indexed(
                cx,
                kind,
                &term,
                with_type.as_deref().or(with_predicate.as_deref()),
                threshold,
                want,
            )
            .await?
        {
            return Ok(Ranked {
                hits,
                cap: None,
                descriptions,
            });
        }

        // A cache contains only searchable text, never time-dependent rendered
        // views. The Space's sequence (every change to its rows commits one),
        // its schema and the complete effective authority invalidate it; another
        // Space's writes do not.
        let corpus_key = crate::schema::contracts::digest(&serde_json::json!([
            cx.space,
            cx.pinned_seq,
            cx.env.version,
            kind.to_string(),
            with_type,
            with_predicate,
            descriptions,
            format!("{:?}:{:?}", cx.authority, cx.auth),
            cx.ensure_policy().await?,
            cx.read_origin
        ]))?;
        let cacheable_corpus = !cx.is_historical() && !cx.authority.has_time_conditions();
        if cacheable_corpus {
            let cached = find_cached(&cx.store.search_corpora.lock(), &corpus_key);
            if let Some(corpus) = cached {
                cx.narrow_limit(corpus.read_cap);
                let mut hits = Vec::new();
                let scored = {
                    let corpus = corpus.clone();
                    let term = term.clone();
                    anda_db::query::run_query_task(move || {
                        corpus.index.search_by(&term, want, None, search_order)
                    })
                    .await
                    .map_err(crate::error::db_error)?
                };
                for (seq, raw) in scored {
                    let score = normalized(raw)?;
                    if score < threshold {
                        continue;
                    }
                    let id = ElementId::new(kind, seq);
                    cx.charge(1)?;
                    let Some(element) = cx.load(id).await? else {
                        continue;
                    };
                    let decision = cx.authority.authorize(
                        crate::governance::Permission::Search,
                        &crate::governance::ResourceContext::of_element(&element),
                        cx.auth,
                    );
                    if !decision.is_permitted() {
                        continue;
                    }
                    let mut view = cx.view_of(id).as_ref().clone();
                    crate::governance::redact::apply(
                        &mut view,
                        &decision.constraints,
                        cx.read_origin,
                    );
                    hits.push((score, id, std::sync::Arc::new(view)));
                }
                return Ok(Ranked {
                    hits,
                    cap: corpus.cap,
                    descriptions,
                });
            }
        }

        // Rank only the authorized, redacted corpus. Filtering global BM25 hits
        // afterwards leaks hidden document statistics and can crowd visible hits
        // out of an over-fetch window. This temporary index changes no stored state.
        let mut hits: Vec<Hit> = Vec::new();
        let mut cap: Option<usize> = None;
        let index = anda_db_tfs::BM25Index::new(
            "authorized-search".into(),
            anda_db_tfs::jieba_tokenizer(),
            None,
        );
        let mut views = std::collections::BTreeMap::new();
        let mut corpus_weight = 0usize;
        // Only the caps these candidates' admission placed: the query's own
        // governed limit may also carry other patterns' elements.
        let mut read_cap: Option<usize> = None;
        let mut filters = vec![
            crate::store::eq_field("space", anda_db_schema::Fv::Text(cx.space.clone())),
            crate::store::eq_field(
                "state",
                anda_db_schema::Fv::Text(crate::store::rows::state::ACTIVE.into()),
            ),
        ];
        let selector = match kind {
            ElementKind::Concept => with_type.as_ref().map(|v| ("schema_ref", v)),
            ElementKind::Proposition => with_predicate.as_ref().map(|v| ("predicate_ref", v)),
            _ => None,
        };
        // The same promotion-aware lineage keys as the whole-Space path, so the
        // authority a caller holds never changes which types a search reaches.
        if let Some((field, symbol)) = selector {
            filters.push(cx.symbol_filter(kind, field, std::slice::from_ref(symbol))?);
        }
        let ids = cx
            .candidates(
                kind,
                Some(anda_db::query::Filter::And(
                    filters.into_iter().map(Box::new).collect(),
                )),
            )
            .await?;
        cx.charge(ids.len())?;
        cx.prefetch(&ids).await?;
        for (ordinal, id) in ids.into_iter().enumerate() {
            if ordinal % 64 == 0 {
                tokio::task::yield_now().await;
            }
            let Some(element) = cx.load(id).await? else {
                continue;
            };
            if let Some(limit) = cx.read_limit_of(id) {
                read_cap = Some(read_cap.map_or(limit, |c| c.min(limit)));
            }
            if !element.is_active() {
                continue;
            }
            let decision = cx.authority.authorize(
                crate::governance::Permission::Search,
                &crate::governance::ResourceContext::of_element(&element),
                cx.auth,
            );
            if !decision.is_permitted() {
                continue;
            }
            if let Some(max) = decision.constraints.max_results {
                cap = Some(cap.map_or(max as usize, |c| c.min(max as usize)));
            }
            let mut rendered = cx.view_of(id).as_ref().clone();
            crate::governance::redact::apply(&mut rendered, &decision.constraints, cx.read_origin);
            let rendered = std::sync::Arc::new(rendered);
            if let Some(expected) = &with_type
                && !rendered["schema_ref"].as_str().is_some_and(|actual| {
                    cx.env
                        .same_lineage(crate::schema::SymbolKind::ConceptType, actual, expected)
                })
            {
                continue;
            }
            if let Some(expected) = &with_predicate
                && !rendered["predicate_ref"].as_str().is_some_and(|actual| {
                    cx.env
                        .same_lineage(crate::schema::SymbolKind::PredicateType, actual, expected)
                })
            {
                continue;
            }
            let text = grounding_text(kind, rendered.as_ref(), &descriptions);
            corpus_weight = corpus_weight
                .saturating_add(text.len().saturating_mul(16))
                .saturating_add(512);
            match index.insert(id.seq, &text, 0) {
                Ok(()) => {
                    views.insert(id.seq, rendered);
                }
                Err(anda_db_tfs::BM25Error::TokenizeFailed { .. }) => {}
                Err(err) => return Err(KipError::internal_error(err.to_string())),
            }
        }
        // Score all admitted documents before applying the threshold or page.
        for (seq, raw_score) in index.search_by(&term, want, None, search_order) {
            let score = normalized(raw_score)?;
            if score < threshold {
                continue;
            }
            let rendered = views[&seq].clone();
            hits.push((score, ElementId::new(kind, seq), rendered));
        }
        hits.sort_by(|a, b| by_rank((a.0, a.1), (b.0, b.1)));
        if cacheable_corpus {
            let corpus = std::sync::Arc::new(AuthorizedCorpus {
                index,
                cap,
                read_cap,
                weight: corpus_weight,
            });
            push_bounded(
                &mut cx.store.search_corpora.lock(),
                corpus_key,
                corpus,
                |corpus| corpus.weight,
            );
        }
        Ok(Ranked {
            hits,
            cap,
            descriptions,
        })
    })
}

// All hits in a search share a kind. Preserve the protocol's lexical ID tie
// order inside top-k selection, not after a numerically truncated boundary.
fn search_order(a: &(u64, f32), b: &(u64, f32)) -> std::cmp::Ordering {
    b.1.total_cmp(&a.1)
        .then_with(|| a.0.to_string().cmp(&b.0.to_string()))
}

/// Best first; equal scores in id order, so a traversal pages stably.
fn by_rank(a: (f64, ElementId), b: (f64, ElementId)) -> std::cmp::Ordering {
    b.0.total_cmp(&a.0)
        .then_with(|| a.1.to_string().cmp(&b.1.to_string()))
}

/// A raw BM25 score as `retrieval.score`: `s / (1 + s)`, in `[0, 1)`.
fn normalized(raw: f32) -> Result<f64, KipError> {
    let raw = f64::from(raw);
    if !raw.is_finite() || raw < 0.0 {
        return Err(KipError::internal_error("invalid SEARCH ranking score"));
    }
    Ok(raw / (1.0 + raw))
}

/// Ranks a caller's whole-Space corpus straight from the persistent index.
///
/// For a caller whose authority reaches every element unnarrowed, the
/// authorized corpus *is* the Space's active corpus of the kind, so a search
/// scoped to exactly those documents scores them as the scan would — no other
/// Space's text and no inactive record moves a statistic (§66.4) — and only
/// the hits a caller can use are read. `None` sends the caller back to the
/// scan: a hit that is not readable after all.
fn rank_indexed(
    cx: &mut Context<'_>,
    kind: ElementKind,
    term: &str,
    lineage: Option<&str>,
    threshold: f64,
    want: usize,
) -> impl Future<Output = Result<Option<Vec<Hit>>, KipError>> + Send {
    Box::pin(async move {
        let collection = cx.store.elements(kind);
        let (fields, symbol_column): (&[&str], &str) = match kind {
            ElementKind::Concept => (&["name", "aliases", "attributes"], "schema_ref"),
            ElementKind::Proposition => (&["predicate_ref", "object"], "predicate_ref"),
            _ => (&["payload_inline"], ""),
        };
        let mut filters = vec![
            Box::new(crate::store::eq_field(
                "space",
                anda_db_schema::Fv::Text(cx.space.clone()),
            )),
            Box::new(crate::store::eq_field(
                "state",
                anda_db_schema::Fv::Text(crate::store::rows::state::ACTIVE.into()),
            )),
        ];
        if let Some(symbol) = lineage {
            filters.push(Box::new(cx.symbol_filter(
                kind,
                symbol_column,
                &[symbol.to_string()],
            )?));
        }
        // The scope is this Space's rows and their lengths: it moves only with
        // the Space's own sequence or schema, not with other Spaces' writes.
        let scope_key = format!(
            "{}:{}:{}:{kind:?}:{lineage:?}",
            cx.space, cx.pinned_seq, cx.env.version
        );
        let cached = find_cached(&cx.store.search_scopes.lock(), &scope_key);
        let scope = if let Some(scope) = cached {
            scope
        } else {
            let ids = collection
                .clone()
                .query_all_ids_on_worker(anda_db::query::Filter::And(filters))
                .await
                .map_err(crate::error::db_error)?;
            let scope = {
                let collection = collection.clone();
                let fields = fields.iter().map(|s| s.to_string()).collect::<Vec<_>>();
                std::sync::Arc::new(
                    anda_db::query::run_query_task(move || {
                        collection
                            .get_bm25_index(&fields.iter().map(String::as_str).collect::<Vec<_>>())
                            .map(|index| index.prepare_scope(&ids))
                    })
                    .await
                    .map_err(crate::error::db_error)?
                    .map_err(crate::error::db_error)?,
                )
            };
            push_bounded(
                &mut cx.store.search_scopes.lock(),
                scope_key,
                scope.clone(),
                anda_db_tfs::PreparedScope::cache_weight,
            );
            scope
        };
        let scored = {
            let collection = collection.clone();
            let scope = scope.clone();
            let term = term.to_string();
            let fields = fields.iter().map(|s| s.to_string()).collect::<Vec<_>>();
            anda_db::query::run_query_task(move || {
                collection
                    .get_bm25_index(&fields.iter().map(String::as_str).collect::<Vec<_>>())
                    .map(|index| index.search_prepared_by(&term, want, None, &scope, search_order))
            })
            .await
            .map_err(crate::error::db_error)?
            .map_err(crate::error::db_error)?
        };
        let mut ranked = Vec::with_capacity(scored.len());
        for (seq, raw) in scored {
            let score = normalized(raw)?;
            if score >= threshold {
                ranked.push((score, ElementId::new(kind, seq)));
            }
        }
        ranked.sort_by(|a, b| by_rank(*a, *b));
        let mut hits = Vec::with_capacity(want.min(ranked.len()));
        for (score, id) in ranked.into_iter().take(want) {
            cx.charge(1)?;
            let Some(element) = cx.load(id).await? else {
                return Ok(None);
            };
            let decision = cx.authority.authorize(
                crate::governance::Permission::Search,
                &crate::governance::ResourceContext::of_element(&element),
                cx.auth,
            );
            if !element.is_active() || !decision.is_permitted() {
                return Ok(None);
            }
            let mut rendered = cx.view_of(id).as_ref().clone();
            crate::governance::redact::apply(&mut rendered, &decision.constraints, cx.read_origin);
            hits.push((score, id, std::sync::Arc::new(rendered)));
        }
        Ok(Some(hits))
    })
}

pub fn search(
    cx: &mut Context<'_>,
    command: &SearchCommand,
) -> impl Future<Output = Result<Answer, KipError>> + Send {
    Box::pin(async move {
        if command.as_of_seq.is_some() {
            return Err(KipError::new(
                KipErrorCode::HistoricalSearchUnavailable,
                "this engine keeps no historical index, so AS OF SEQ search is unavailable",
            ));
        }
        let limit = match &command.limit {
            Some(scalar) => scalar_usize(cx, scalar, "LIMIT")?.min(100),
            None => 10,
        };
        let offset = match &command.cursor {
            Some(scalar) => {
                let cursor = super::read_cursor(cx, scalar, CursorFamily::Search)?;
                if cursor.snapshot_seq != cx.pinned_seq {
                    return Err(KipError::cursor_expired(
                        "search",
                        "SEARCH index changed; start a new traversal",
                    ));
                }
                cursor.offset
            }
            None => 0,
        };
        let term = scalar_str(cx, &command.term, "SEARCH")?;
        let spec = SearchSpec {
            target: command.target,
            term: &command.term,
            with_type: command.with_type.as_ref(),
            with_predicate: command.with_predicate.as_ref(),
            mode: command.mode.as_ref(),
            threshold: command.threshold.as_ref(),
        };
        // One past the page: enough to know whether another page remains.
        let Ranked {
            hits: ranked,
            cap,
            descriptions,
        } = rank(cx, &spec, offset + limit + 1).await?;
        let search_limit = cap.map_or(limit, |cap| cap.min(limit));
        let hits: Vec<(f64, Json)> = ranked
            .into_iter()
            .map(|(score, id, rendered)| {
                (
                    score,
                    serde_json::json!({
                        "id": id.to_string(), "kind": id.kind.to_string(),
                        "score": score,
                        "retrieval": {"score": score, "mode": "keyword"},
                        "snippet": window(&grounding_text(id.kind, rendered.as_ref(), &descriptions), &term, SNIPPET_WIDTH),
                        "element": rendered.as_ref(),
                    }),
                )
            })
            .collect();

        let limit = search_limit.min(cx.governed_limit().unwrap_or(limit));
        let total = hits.len();
        let page: Vec<Json> = hits
            .into_iter()
            .skip(offset)
            .take(limit)
            .map(|(_, hit)| hit)
            .collect();
        let consumed = offset + page.len();

        let space = cx.store.get_space(&cx.space).await?;
        Ok(Answer {
            result: serde_json::json!({
                "hits": page,
                "search_context": {
                    "mode": "keyword",
                    "score_semantics": "bm25_relevance_not_confidence",
                    "normalization": "s / (1 + s), authorized redacted corpus only",
                    // §77: the index may lag the committed state, and a caller
                    // deciding whether a miss means anything needs to know that.
                    "index_seq": space.seq,
                    "current_space_seq": space.seq,
                    "consistency": "index is maintained synchronously with commits",
                },
                "caveat": "a SEARCH score is not a confidence and a miss is not an absence; \
                           ground with SEARCH, then read with FIND or BELIEF",
                "exhaustive": true,
            }),
            next_cursor: if limit == 0 {
                None
            } else {
                super::next_cursor(cx, CursorFamily::Search, consumed, total)
            },
            warnings: Vec::new(),
        })
    })
}

/// `VALIDATE` — legality, without touching state.
pub fn validate(cx: &mut Context<'_>, command: &ValidateCommand) -> Result<Answer, KipError> {
    let input = scalar_str(cx, &command.value, "VALIDATE")?;
    let report = |valid: bool, violations: Vec<Json>| {
        Answer::whole(serde_json::json!({
            "valid": valid,
            "violations": violations,
            "warnings": [],
            // Spec's five-layer discipline: legality is not a promise of
            // commit. Preconditions, conflicts and Governance all decide later.
            "note": "VALIDATE reports legality only; a valid command may still fail to commit",
        }))
    };

    Ok(match command.target {
        ValidateTarget::Kql | ValidateTarget::Kml => {
            let parsed = anda_kip::parse_kip(&input);
            match parsed {
                Ok(parsed) => {
                    let expected_mutation = command.target == ValidateTarget::Kml;
                    if parsed.is_mutation() != expected_mutation {
                        report(
                            false,
                            vec![serde_json::json!({
                                "code": "LanguageMismatch",
                                "message": format!(
                                    "this parses as {}, not as the requested language",
                                    anda_kip::CommandType::from(&parsed)
                                ),
                            })],
                        )
                    } else {
                        report(true, vec![])
                    }
                }
                Err(err) => report(
                    false,
                    vec![serde_json::json!({
                        "code": err.name(),
                        "message": err.message,
                    })],
                ),
            }
        }
        ValidateTarget::SchemaPackage => match crate::schema::SchemaPackage::parse(&input) {
            Ok(_) => report(true, vec![]),
            Err(err) => report(
                false,
                vec![serde_json::json!({"code": err.name(), "message": err.message})],
            ),
        },
        ValidateTarget::Capsule | ValidateTarget::ImportPlan => {
            match crate::capsule::parse(&input) {
                Ok(capsule) => report(true, vec![])
                    .with_detail("records", Json::from(capsule.payload.records.len())),
                Err(err) => report(
                    false,
                    vec![serde_json::json!({"code": err.name(), "message": err.message})],
                ),
            }
        }
    })
}

/// `EXPORT CAPSULE` — the portable form of a subgraph.
pub fn export_capsule(
    cx: &mut Context<'_>,
    command: &anda_kip::ExportCapsuleCommand,
) -> impl Future<Output = Result<Answer, KipError>> + Send {
    Box::pin(async move {
        // An export is snapshot-consistent (§41.1): binding the read coordinate
        // before the roots are selected is what makes the closure it walks one
        // coherent state rather than several.
        if let Some(as_of) = &command.as_of {
            let seq = cx.resolve_as_of(as_of).await?;
            cx.as_of = Some(seq);
            let version = cx.store.schema_version_at(&cx.space, seq).await?;
            cx.env = cx
                .store
                .shared_schema_environment_at(&cx.space, version)
                .await?;
        }
        let mut options = anda_kip::Map::new();
        if let Some(block) = &command.options {
            options = crate::projection::settings_of(block, |name| cx.param_ref(name))?;
        }

        // The roots come from the selection block, exactly as a KQL read would
        // find them — an export selects with the same solver a query uses, so the
        // two cannot disagree about what a pattern matches.
        let solutions = cx.solve(&command.where_clauses).await?;
        let roots: Vec<crate::id::ElementId> = match &command.target {
            anda_kip::ElementRef::Handle(name) => solutions.elements_of(name),
            anda_kip::ElementRef::Id(id) => vec![id.parse()?],
            anda_kip::ElementRef::Param(name) => match cx.param_ref(name)? {
                Json::String(id) => vec![id.parse()?],
                other => {
                    return Err(KipError::type_mismatch(format!(
                        "the parameter :{name} must carry an element id, got {other}"
                    )));
                }
            },
        };
        if roots.is_empty() {
            return Err(KipError::projection_target_unbound(
                "the selection block bound no root elements, so there is nothing to export",
            ));
        }

        let capsule = crate::capsule::export(cx, roots, &options).await?;
        Ok(Answer::whole(serde_json::to_value(&capsule).map_err(
            |err| KipError::internal_error(format!("a Capsule failed to encode: {err}")),
        )?))
    })
}

/// `PREVIEW KML` and `PREVIEW IMPORT CAPSULE` — effect, without committing.
pub fn preview(
    cx: &mut Context<'_>,
    command: &PreviewCommand,
) -> impl Future<Output = Result<Answer, KipError>> + Send {
    Box::pin(async move {
        let PreviewCommand::Kml(scalar) = command else {
            let PreviewCommand::ImportCapsule { capsule, into } = command else {
                unreachable!("the two preview forms are exhaustive");
            };
            let source = scalar_str(cx, capsule, "PREVIEW IMPORT CAPSULE")?;
            let into = scalar_str(cx, into, "INTO")?;
            let parsed = crate::capsule::parse(&source)?;
            // Validation runs against the destination Space, because that is where
            // the schema has to resolve — an artifact that is fine here may be
            // unreadable there.
            let nexus = crate::CognitiveNexus::attach(cx.store.clone());
            let report =
                crate::capsule::import(&nexus, &parsed, &into, true, cx.auth.clone(), false, &[])
                    .await?;
            return Ok(Answer::whole(report.to_json(true)));
        };
        let source = scalar_str(cx, scalar, "PREVIEW KML")?;
        let statement = match anda_kip::parse_kip(&source)? {
            anda_kip::Command::Kml(statement) => statement,
            other => {
                return Err(KipError::language_mismatch(format!(
                    "PREVIEW KML takes a mutation, and this is {}",
                    anda_kip::CommandType::from(&other)
                )));
            }
        };

        // A preview is a dry run, which is the same code path a committing run
        // takes right up to the commit. Simulating it separately would let the two
        // drift, and the drift would only show up as a preview that lied.
        let mut request = anda_kip::Request::single(&source);
        request.options = Some(anda_kip::RequestOptions {
            dry_run: Some(true),
            ..Default::default()
        });
        let operation = request.operations[0].clone();
        let response = crate::kml::execute(
            cx.store,
            &cx.space,
            &statement,
            &request,
            &operation,
            cx.authority,
            cx.auth,
        )
        .await;

        if let Some(error) = response.error {
            return Ok(Answer::whole(serde_json::json!({
                "would_commit": false,
                "error": error,
            })));
        }
        // §75 puts a single operation's Receipt on its own result; the top-level
        // slot belongs to an `atomic` transaction, which this engine does not run.
        // Reading the wrong one made every preview report a null Receipt.
        let receipt = response
            .results
            .first()
            .and_then(|result| result.receipt.as_ref());
        Ok(Answer::whole(serde_json::json!({
            "would_commit": true,
            "effect": response.first_result(),
            "receipt": receipt,
            "note": "a preview reserves no identity and establishes no durable state",
        })))
    })
}

/// `VERIFY` — integrity.
pub fn verify(
    cx: &mut Context<'_>,
    target: VerifyTarget,
    value: &Scalar,
) -> impl Future<Output = Result<Answer, KipError>> + Send {
    Box::pin(async move {
        match target {
            VerifyTarget::Capsule => {
                let source = scalar_str(cx, value, "VERIFY CAPSULE")?;
                let capsule = crate::capsule::parse(&source)?;
                Ok(Answer::whole(crate::capsule::verify(&capsule)?))
            }
            VerifyTarget::Receipt => verify_receipt(cx, value).await,
            VerifyTarget::SchemaPackage => verify_package(cx, value).await,
        }
    })
}

/// The artifact a `VERIFY` operand names: JSON text, or the object itself
/// when it arrives bound as a parameter.
fn artifact_json(cx: &Context<'_>, scalar: &Scalar, what: &str) -> Result<Json, KipError> {
    let value = match scalar {
        Scalar::Literal(literal) => Json::from(literal.clone()),
        Scalar::Param(name) => cx.param_ref(name)?,
    };
    match value {
        Json::String(text) => serde_json::from_str(&text).map_err(|err| {
            KipError::new(
                KipErrorCode::ArtifactParseError,
                format!(
                    "{what} takes the artifact as JSON text or as an object, and this text does \
                     not parse: {err}"
                ),
            )
        }),
        Json::Object(_) => Ok(value),
        other => Err(KipError::new(
            KipErrorCode::ArtifactParseError,
            format!("{what} takes the artifact as JSON text or as an object, got {other}"),
        )),
    }
}

/// `VERIFY RECEIPT` (§69.1): the digest §33.2 seals a Receipt with, recomputed,
/// and — where the Receipt names a transaction this Space committed — the
/// Commit Record it describes, compared field by field.
async fn verify_receipt(cx: &mut Context<'_>, value: &Scalar) -> Result<Answer, KipError> {
    let artifact = artifact_json(cx, value, "VERIFY RECEIPT")?;
    let receipt: anda_kip::Receipt = serde_json::from_value(artifact).map_err(|err| {
        KipError::new(
            KipErrorCode::ArtifactParseError,
            format!("this is not a readable Receipt: {err}"),
        )
    })?;
    let Some(declared) = receipt.receipt_digest.clone() else {
        return Err(KipError::new(
            KipErrorCode::ArtifactParseError,
            "a Receipt carries `receipt_digest` (§33.2), and one without it cannot be checked",
        ));
    };
    let recomputed = crate::tx::receipt_digest(&receipt);
    if declared != recomputed {
        return Err(KipError::new(
            KipErrorCode::DigestMismatch,
            format!(
                "this Receipt declares the digest {declared} and its content digests to \
                 {recomputed}; it was modified after it was issued"
            ),
        ));
    }
    let attestation = attest_receipt(cx, &receipt).await?;
    let valid = attestation
        .get("matches")
        .and_then(Json::as_bool)
        .unwrap_or(true);
    Ok(Answer::whole(serde_json::json!({
        "valid": valid,
        "receipt_digest": recomputed,
        "signed": !receipt.proofs.is_empty(),
        "signature": {
            "checked": false,
            "reason": "signed_receipts is not advertised (§33.3); a proof on this Receipt is \
                       carried, not checked",
        },
        "attestation": attestation,
        "note": "a matching digest means the Receipt is intact; attestation says whether this \
                 runtime committed what it describes",
    })))
}

/// Whether the journal holds the transaction a Receipt describes, and whether
/// it says the same thing. Reading the journal takes `read_history`; a caller
/// without it gets the digest check alone, and no hint about which
/// transactions exist (§30.4).
async fn attest_receipt(
    cx: &mut Context<'_>,
    receipt: &anda_kip::Receipt,
) -> Result<Json, KipError> {
    let allowed = cx
        .authority
        .authorize(
            crate::governance::Permission::ReadHistory,
            &crate::governance::ResourceContext::default(),
            cx.auth,
        )
        .into_result()
        .is_ok();
    if !allowed {
        return Ok(serde_json::json!({
            "checked": false,
            "reason": "attestation reads the transaction journal, which takes read_history",
        }));
    }
    let unknown = serde_json::json!({"checked": true, "known": false});
    let Some(tx_id) = receipt.tx_id.as_deref() else {
        return Ok(unknown);
    };
    let Some(row) = cx.store.find_transaction(tx_id).await? else {
        return Ok(unknown);
    };
    if row.space != cx.space {
        return Ok(unknown);
    }
    let mut mismatched: Vec<&str> = Vec::new();
    let status = serde_json::to_value(receipt.status)
        .ok()
        .and_then(|value| value.as_str().map(str::to_string))
        .unwrap_or_default();
    if status != row.status {
        mismatched.push("status");
    }
    if receipt
        .space_id
        .as_deref()
        .is_some_and(|id| id != row.space)
    {
        mismatched.push("space_id");
    }
    if receipt.space_seq.is_some_and(|seq| seq != row.seq) {
        mismatched.push("space_seq");
    }
    if receipt
        .snapshot_seq
        .is_some_and(|seq| seq != row.snapshot_seq)
    {
        mismatched.push("snapshot_seq");
    }
    if receipt
        .committed_at
        .as_deref()
        .is_some_and(|at| at != row.committed_at)
    {
        mismatched.push("committed_at");
    }
    if receipt
        .transaction_class
        .as_deref()
        .is_some_and(|class| class != row.transaction_class)
    {
        mismatched.push("transaction_class");
    }
    if receipt
        .request_digest
        .as_deref()
        .is_some_and(|digest| !row.request_digest.is_empty() && digest != row.request_digest)
    {
        mismatched.push("request_digest");
    }
    if receipt
        .schema_environment_version
        .is_some_and(|version| version != row.schema_environment_version)
    {
        mismatched.push("schema_environment_version");
    }
    Ok(serde_json::json!({
        "checked": true,
        "known": true,
        "tx_id": tx_id,
        "matches": mismatched.is_empty(),
        "mismatched": mismatched,
    }))
}

/// `VERIFY SCHEMA PACKAGE` (§69.1): the artifact's own declared digest
/// (§20.11, sha256 over every top-level field except `integrity`), and —
/// where a package is installed under the same reference — whether it is the
/// same content.
fn verify_package(
    cx: &mut Context<'_>,
    value: &Scalar,
) -> impl Future<Output = Result<Answer, KipError>> + Send {
    Box::pin(async move {
        let artifact = artifact_json(cx, value, "VERIFY SCHEMA PACKAGE")?;
        let text = serde_json::to_string(&artifact).map_err(|err| {
            KipError::internal_error(format!("a JSON value failed to re-encode: {err}"))
        })?;
        let package = crate::schema::SchemaPackage::parse(&text)?;
        let package_ref = package.package_ref()?.to_string();
        let integrity = artifact.get("integrity");
        let declared = integrity
            .and_then(|integrity| integrity.get("content_digest"))
            .and_then(Json::as_str)
            .filter(|digest| !digest.is_empty());
        let declared = match declared {
            Some(declared) => {
                let mut covered = artifact.clone();
                if let Some(object) = covered.as_object_mut() {
                    object.remove("integrity");
                }
                let recomputed = declared_package_digest(&covered);
                if recomputed != declared {
                    return Err(KipError::new(
                        KipErrorCode::DigestMismatch,
                        format!(
                            "this package declares the digest {declared} and its content digests to \
                             {recomputed}; it was modified after it was published"
                        ),
                    ));
                }
                serde_json::json!({
                    "checked": true,
                    "content_digest": declared,
                    "covers": "all top-level fields except integrity",
                })
            }
            None => serde_json::json!({
                "checked": false,
                "reason": "the artifact declares no integrity.content_digest",
            }),
        };
        let engine_digest = crate::store::schema::content_digest(
            &serde_json::to_value(&package).unwrap_or(Json::Null),
        );
        let installed = match cx.store.installed_packages().await?.get(&package_ref) {
            Some(stored) => {
                let stored_digest = crate::store::schema::content_digest(
                    &serde_json::to_value(stored.as_ref()).unwrap_or(Json::Null),
                );
                serde_json::json!({"known": true, "matches": stored_digest == engine_digest})
            }
            None => serde_json::json!({"known": false}),
        };
        let valid = installed
            .get("matches")
            .and_then(Json::as_bool)
            .unwrap_or(true);
        let signatures = integrity
            .and_then(|integrity| integrity.get("signatures"))
            .and_then(Json::as_array)
            .map(Vec::len)
            .unwrap_or(0);
        Ok(Answer::whole(serde_json::json!({
            "valid": valid,
            "package_ref": package_ref,
            "content_digest": engine_digest,
            "declared": declared,
            "signed": signatures > 0,
            "signature": {
                "checked": false,
                "reason": "capsule_signatures is not advertised (§37.8); a signature on this package \
                           is carried, not checked",
            },
            "installed": installed,
            "note": "a matching digest means the artifact is intact, not that its definitions are \
                     wanted; VALIDATE SCHEMA PACKAGE and DESCRIBE PACKAGE answer that",
        })))
    })
}

/// The digest a published package declares (§20.11): `sha256:` over the RFC
/// 8785 canonical JSON of the artifact without its `integrity` block, which
/// is how the Cognitive Memory Profile's own artifact was sealed.
fn declared_package_digest(covered: &Json) -> String {
    use sha2::{Digest, Sha256};
    format!(
        "sha256:{}",
        hex::encode(Sha256::digest(anda_kip::canonical_json(covered).as_bytes()))
    )
}

/// The characters a search snippet shows.
const SNIPPET_WIDTH: usize = 200;

/// Searchable text from the redacted view (§66.4), shared by ranking and snippets.
fn grounding_text(
    kind: ElementKind,
    view: &Json,
    descriptions: &BTreeMap<String, String>,
) -> String {
    if kind == ElementKind::Proposition {
        let predicate = view["predicate_ref"].as_str();
        return [
            predicate,
            view["object"].as_str(),
            predicate
                .filter(|_| !descriptions.is_empty())
                .and_then(|r| descriptions.get(&crate::schema::lineage_of(r)))
                .map(String::as_str),
        ]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
        .join(" ");
    }
    let fields: &[&Json] = match kind {
        ElementKind::Concept => &[&view["name"], &view["aliases"], &view["attributes"]],
        // The persistent index holds payload_inline, without the view's
        // mode/content_ref wrapper. Read the same content after redaction.
        ElementKind::Evidence => &[&view["payload"]["inline"]],
        _ => &[],
    };
    let mut text = String::new();
    for field in fields {
        collect_text(field, &mut text);
    }
    text
}

fn collect_text(value: &Json, out: &mut String) {
    match value {
        Json::String(text) => {
            if !out.is_empty() {
                out.push(' ');
            }
            out.push_str(text);
        }
        Json::Array(items) => items.iter().for_each(|item| collect_text(item, out)),
        Json::Object(map) => map.values().for_each(|item| collect_text(item, out)),
        _ => {}
    }
}

/// `width` characters of `text` around the first case-insensitive occurrence
/// of `term`, or from the start when it does not occur as a phrase. Character
/// based on both engines, so the two produce the same snippet.
fn window(text: &str, term: &str, width: usize) -> String {
    let chars: Vec<char> = text.chars().collect();
    let fold = |c: char| c.to_lowercase().next().unwrap_or(c);
    let lower: Vec<char> = chars.iter().map(|c| fold(*c)).collect();
    let needle: Vec<char> = term.chars().map(fold).collect();
    let at = (!needle.is_empty())
        .then(|| {
            lower
                .windows(needle.len())
                .position(|w| w == needle.as_slice())
        })
        .flatten();
    let start = at.map(|i| i.saturating_sub(width / 4)).unwrap_or(0);
    let end = (start + width).min(chars.len());
    chars[start..end]
        .iter()
        .collect::<String>()
        .trim()
        .to_string()
}
