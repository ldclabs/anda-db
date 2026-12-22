use super::*;
use parking_lot::Mutex;
use std::cmp::Ordering as Order;

/// Documents to search as a corpus of their own, with their statistics as of
/// the index version they were read at. The caller decides when a scope is
/// stale: compare [`PreparedScope::version`] with the index's stats version,
/// or key the scope by whatever guarantees its documents did not change.
#[derive(Debug)]
pub struct PreparedScope {
    ids: Vec<u64>,
    len: usize,
    total_tokens: u64,
    version: u64,
    /// The slots of `ids`, and the index layout they are valid for. Changes
    /// outside the scope can move its documents, so they are looked up again
    /// when the layout is another one.
    slots: Mutex<(Arc<()>, Arc<Slots>)>,
}

impl PreparedScope {
    pub fn len(&self) -> usize {
        self.len
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
    /// The index stats version the lengths were read at.
    pub fn version(&self) -> u64 {
        self.version
    }
    /// Approximate memory use in bytes, for bounded caller caches.
    pub fn cache_weight(&self) -> usize {
        let slots = self.slots.lock();
        let bitmaps = &slots.1;
        let words = bitmaps.values().map(Vec::capacity).sum::<usize>();
        (self.ids.capacity() + words) * size_of::<u64>()
            + bitmaps.capacity() * size_of::<(u32, Vec<u64>)>()
    }

    fn resolve(&self, state: &State) -> Scope {
        let mut slots = self.slots.lock();
        if !Arc::ptr_eq(&slots.0, &state.layout) {
            *slots = (state.layout.clone(), Arc::new(state.slots_of(&self.ids)));
        }
        Scope {
            slots: slots.1.clone(),
            corpus: Some((self.len, self.total_tokens)),
        }
    }
}

/// A set of documents: one bit per slot, for the buckets that have any.
type Slots = FxHashMap<u32, Vec<u64>>;

impl State {
    fn slots_of(&self, ids: &[u64]) -> Slots {
        let mut slots = Slots::default();
        for (bucket_id, slot) in ids.iter().filter_map(|id| self.docs.get(id)) {
            let words = self.buckets[bucket_id].ids.len().div_ceil(64);
            let bits = slots.entry(*bucket_id).or_insert_with(|| vec![0; words]);
            bits[*slot as usize / 64] |= 1 << (slot % 64);
        }
        slots
    }
}

/// Which documents a search may return, and the corpus it scores against.
struct Scope {
    slots: Arc<Slots>,
    /// Document count and token count of the scope if it is the corpus;
    /// `None` to use the statistics of the whole index.
    corpus: Option<(usize, u64)>,
}

impl<T: Tokenizer> BM25Index<T> {
    /// Searches the index and returns the highest-scoring documents.
    ///
    /// The query is tokenized with the index's tokenizer. Multiple tokens are
    /// treated as a disjunction (OR). Use
    /// [`try_search_advanced`](Self::try_search_advanced) for boolean
    /// expressions with `AND` / `OR` / `NOT` and parentheses.
    ///
    /// # Arguments
    ///
    /// * `query` — raw query text.
    /// * `top_k` — maximum number of results to return; `0` yields an empty vector.
    /// * `params` — override the default [`BM25Params`] for this call only.
    ///
    /// # Returns
    ///
    /// A vector of `(document_id, score)` pairs sorted by descending score.
    pub fn search(&self, query: &str, top_k: usize, params: Option<BM25Params>) -> Vec<(u64, f32)> {
        self.search_by(query, top_k, params, compare_scored_docs)
    }

    /// Like [`search`](Self::search), with a caller-defined order of results.
    /// `compare` must rank higher scores first; it may customize ties.
    pub fn search_by<F>(
        &self,
        query: &str,
        top_k: usize,
        params: Option<BM25Params>,
        compare: F,
    ) -> Vec<(u64, f32)>
    where
        F: Fn(&(u64, f32), &(u64, f32)) -> Order,
    {
        if top_k == 0 {
            return Vec::new();
        }
        let plan = self.plan_words(query);
        self.run(&self.state.read(), plan, params, None, top_k, compare)
    }

    /// Like [`try_search_advanced`](Self::try_search_advanced), but a rejected
    /// query yields an empty result.
    pub fn search_advanced(
        &self,
        query: &str,
        top_k: usize,
        params: Option<BM25Params>,
    ) -> Vec<(u64, f32)> {
        self.try_search_advanced(query, top_k, params)
            .unwrap_or_default()
    }

    /// Searches the index with a boolean query, e.g.
    /// `"(hello AND world) OR (rust AND NOT java)"`. See [`QueryType`] for the
    /// syntax.
    ///
    /// A document scores the sum over the operands it matched. `NOT` adds
    /// nothing, so documents that only match by a `NOT` score `0`.
    ///
    /// # Errors
    ///
    /// Fails if the query is too long or too complex, see
    /// [`QueryType::try_parse`].
    pub fn try_search_advanced(
        &self,
        query: &str,
        top_k: usize,
        params: Option<BM25Params>,
    ) -> Result<Vec<(u64, f32)>, BM25Error> {
        if top_k == 0 {
            return Ok(Vec::new());
        }
        let plan = self.plan_expression(query)?;
        let state = self.state.read();
        Ok(self.run(&state, plan, params, None, top_k, compare_scored_docs))
    }

    /// Searches only `ids`, with the statistics and therefore the scores of
    /// the whole index. Useful for selective external filters. With `logical`,
    /// `query` is a boolean expression.
    pub fn try_search_in_ids(
        &self,
        query: &str,
        top_k: usize,
        params: Option<BM25Params>,
        ids: &[u64],
        logical: bool,
    ) -> Result<Vec<(u64, f32)>, BM25Error> {
        if top_k == 0 {
            return Ok(Vec::new());
        }
        let plan = if logical {
            self.plan_expression(query)?
        } else {
            self.plan_words(query)
        };
        let state = self.state.read();
        let scope = Scope {
            slots: Arc::new(state.slots_of(ids)),
            corpus: None,
        };
        Ok(self.run(
            &state,
            plan,
            params,
            Some(scope),
            top_k,
            compare_scored_docs,
        ))
    }

    /// Searches the supplied document ids as if they were the whole corpus.
    ///
    /// Unlike [`Self::try_search_in_ids`], the document count, the average
    /// document length and every document frequency are computed over `ids`
    /// alone, so a document outside the scope cannot move a score inside it.
    /// This is what a caller needs when the scope is an authorization
    /// boundary: the result equals searching a fresh index built from exactly
    /// those documents. Ids the index does not hold are ignored.
    pub fn search_scoped(
        &self,
        query: &str,
        top_k: usize,
        params: Option<BM25Params>,
        ids: &[u64],
    ) -> Vec<(u64, f32)> {
        if top_k == 0 || ids.is_empty() {
            return Vec::new();
        }
        // Tokenize first, then keep membership, lengths and postings under
        // one read lock even if a writer ran during tokenization.
        let plan = self.plan_words(query);
        let state = self.state.read();
        let scope = Self::prepare(&state, ids);
        if scope.is_empty() {
            return Vec::new();
        }
        self.run(
            &state,
            plan,
            params,
            Some(scope.resolve(&state)),
            top_k,
            compare_scored_docs,
        )
    }

    /// Looks up `ids` once for several [`Self::search_prepared_by`] calls.
    pub fn prepare_scope(&self, ids: &[u64]) -> PreparedScope {
        Self::prepare(&self.state.read(), ids)
    }

    fn prepare(state: &State, ids: &[u64]) -> PreparedScope {
        let mut held: Vec<u64> = ids.to_vec();
        held.sort_unstable();
        held.dedup();
        let mut total_tokens = 0;
        held.retain(|id| match state.docs.get(id) {
            Some((bucket_id, slot)) => {
                total_tokens += state.buckets[bucket_id].lengths[*slot as usize] as u64;
                true
            }
            None => false,
        });
        PreparedScope {
            len: held.len(),
            total_tokens,
            version: state.stats.version,
            slots: Mutex::new((state.layout.clone(), Arc::new(state.slots_of(&held)))),
            ids: held,
        }
    }

    /// Searches a prepared corpus like [`Self::search_scoped`]. The scope's
    /// membership and statistics are used as prepared; a caller that changed
    /// scoped documents prepares anew. `compare` must rank higher scores
    /// first; it may customize ties.
    pub fn search_prepared_by<F>(
        &self,
        query: &str,
        top_k: usize,
        params: Option<BM25Params>,
        scope: &PreparedScope,
        compare: F,
    ) -> Vec<(u64, f32)>
    where
        F: Fn(&(u64, f32), &(u64, f32)) -> Order,
    {
        if top_k == 0 || scope.is_empty() {
            return Vec::new();
        }
        let plan = self.plan_words(query);
        let state = self.state.read();
        let scope = scope.resolve(&state);
        self.run(&state, plan, params, Some(scope), top_k, compare)
    }

    fn plan_words(&self, query: &str) -> Plan {
        Plan::Terms(query_tokens(&mut self.tokenizer.clone(), query.trim()))
    }

    fn plan_expression(&self, query: &str) -> Result<Plan, BM25Error> {
        let query = QueryType::try_parse(query).map_err(|err| self.error(err))?;
        Ok(Plan::new(&query, &mut self.tokenizer.clone()))
    }

    fn run<F>(
        &self,
        state: &State,
        mut plan: Plan,
        params: Option<BM25Params>,
        scope: Option<Scope>,
        top_k: usize,
        compare: F,
    ) -> Vec<(u64, f32)>
    where
        F: Fn(&(u64, f32), &(u64, f32)) -> Order,
    {
        self.search_count.fetch_add(1, Ordering::Relaxed);
        let (documents, total_tokens) = scope
            .as_ref()
            .and_then(|scope| scope.corpus)
            .unwrap_or((state.docs.len(), state.total_tokens));
        let mut top = TopK {
            hits: Vec::new(),
            limit: top_k,
            floor: f32::NEG_INFINITY,
            compare,
        };
        if documents == 0 || scope.as_ref().is_some_and(|scope| scope.slots.is_empty()) {
            return top.hits;
        }

        let (k1, b) = params.as_ref().unwrap_or(&self.config.bm25).sanitized();
        let average = (total_tokens as f32 / documents as f32).max(1.0);
        let mut evaluator = Evaluator {
            terms: FxHashMap::default(),
            // Factored so that the average divides only once.
            norm_base: k1 * (1.0 - b),
            norm_length: k1 * b / average,
            idle: Vec::new(),
        };
        let mut tokens = Vec::new();
        plan.collect_tokens(&mut tokens);
        for token in tokens {
            if evaluator.terms.contains_key(&token) {
                continue;
            }
            let postings: Vec<Option<&[(u32, u32)]>> = state
                .buckets
                .values()
                .map(|bucket| bucket.terms.get(token.as_str()).map(Vec::as_slice))
                .collect();
            let frequency = match &scope {
                Some(Scope {
                    slots,
                    corpus: Some(_),
                }) => state
                    .buckets
                    .keys()
                    .zip(&postings)
                    .filter_map(|(id, postings)| Some((slots.get(id)?, (*postings)?)))
                    .map(|(allowed, postings)| {
                        let inside = postings.iter().filter(|(slot, _)| has(allowed, *slot));
                        inside.count()
                    })
                    .sum(),
                _ => postings
                    .iter()
                    .flatten()
                    .map(|postings| postings.len())
                    .sum(),
            };
            // ln_1p preserves the tiny IDF of common terms in large corpora.
            let n = documents.max(frequency) as f64;
            let df = frequency as f64;
            let idf = ((n - df + 0.5) / (df + 0.5)).ln_1p() as f32;
            evaluator.terms.insert(
                token,
                Term {
                    postings,
                    frequency,
                    weight: idf * (k1 + 1.0),
                },
            );
        }
        plan.sort_operands(&evaluator.terms);

        for (index, (bucket_id, bucket)) in state.buckets.iter().enumerate() {
            let allowed = match &scope {
                Some(scope) => match scope.slots.get(bucket_id) {
                    Some(allowed) => Some(allowed.as_slice()),
                    None => continue,
                },
                None => None,
            };
            if let Some(hits) = evaluator.evaluate(&plan, index, bucket, allowed) {
                for (word, bits) in hits.matched.iter().enumerate() {
                    for_each_bit(word, *bits, |slot| {
                        top.push(bucket.ids[slot], hits.scores[slot]);
                    });
                }
                evaluator.release(hits);
            }
        }
        top.finish()
    }
}

/// Total order over scored documents: descending score, `NaN` last, ties
/// broken by ascending document id.
///
/// `partial_cmp(..).unwrap_or(Equal)` is **not** a total order once a
/// single `NaN` is present (it degrades to id-order against the `NaN` while
/// the other pairs stay score-ordered, which produces comparison cycles and
/// can make `sort_unstable_by` / `select_nth_unstable_by` panic). Scoring
/// sanitizes its parameters so a `NaN` should be impossible, but the sort
/// must not depend on that: `total_cmp` orders every `f32` bit pattern, and
/// the explicit `NaN` bucket keeps unscorable documents at the end.
pub(super) fn compare_scored_docs(a: &(u64, f32), b: &(u64, f32)) -> Order {
    match (a.1.is_nan(), b.1.is_nan()) {
        (true, true) => a.0.cmp(&b.0),
        (true, false) => Order::Greater,
        (false, true) => Order::Less,
        (false, false) => b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)),
    }
}

/// Keeps the best `limit` hits, pruning once a multiple of that accumulated.
struct TopK<F> {
    hits: Vec<(u64, f32)>,
    limit: usize,
    /// Score of the worst hit that survived the last pruning.
    floor: f32,
    compare: F,
}

impl<F: Fn(&(u64, f32), &(u64, f32)) -> Order> TopK<F> {
    fn push(&mut self, id: u64, score: f32) {
        if score < self.floor {
            return;
        }
        self.hits.push((id, score));
        if self.hits.len() >= self.limit.saturating_mul(2).max(1024) {
            self.prune();
        }
    }

    fn prune(&mut self) {
        if self.hits.len() > self.limit {
            self.hits
                .select_nth_unstable_by(self.limit - 1, &self.compare);
            self.hits.truncate(self.limit);
            self.floor = self.hits[self.limit - 1].1;
        }
    }

    fn finish(mut self) -> Vec<(u64, f32)> {
        self.prune();
        self.hits.sort_unstable_by(&self.compare);
        self.hits
    }
}

struct Term<'a> {
    /// The postings in every bucket, by its position in the bucket map.
    postings: Vec<Option<&'a [(u32, u32)]>>,
    /// Number of documents with the token in the corpus.
    frequency: usize,
    weight: f32,
}

/// The matches within one bucket. Slots that did not match score zero.
#[derive(Default)]
struct Hits {
    matched: Vec<u64>,
    scores: Vec<f32>,
}

impl Hits {
    fn add(&mut self, other: &Hits) {
        for (word, bits) in other.matched.iter().enumerate() {
            for_each_bit(word, *bits, |slot| self.scores[slot] += other.scores[slot]);
            self.matched[word] |= bits;
        }
    }

    /// Keeps only the matches that `keep` holds.
    fn restrict(&mut self, keep: impl Fn(usize) -> u64) {
        for (word, bits) in self.matched.iter_mut().enumerate() {
            let dropped = *bits & !keep(word);
            for_each_bit(word, dropped, |slot| self.scores[slot] = 0.0);
            *bits &= !dropped;
        }
    }
}

/// Evaluates a query bucket by bucket. `None` stands for no match.
struct Evaluator<'a> {
    terms: FxHashMap<String, Term<'a>>,
    norm_base: f32,
    norm_length: f32,
    /// Released [`Hits`], all zeros, to be used again.
    idle: Vec<Hits>,
}

impl Evaluator<'_> {
    fn evaluate(
        &mut self,
        plan: &Plan,
        index: usize,
        bucket: &Bucket,
        allowed: Option<&[u64]>,
    ) -> Option<Hits> {
        match plan {
            Plan::Terms(tokens) => self.score(tokens, index, bucket, allowed),
            Plan::Or(operands) => {
                let mut result: Option<Hits> = None;
                for operand in operands {
                    let Some(hits) = self.evaluate(operand, index, bucket, allowed) else {
                        continue;
                    };
                    match &mut result {
                        Some(result) => {
                            result.add(&hits);
                            self.release(hits);
                        }
                        None => result = Some(hits),
                    }
                }
                result
            }
            Plan::And(operands) => {
                let mut result: Option<Hits> = None;
                for operand in operands {
                    let matched = match result.take() {
                        None => self.evaluate(operand, index, bucket, allowed)?,
                        // Each operand only looks at what the others left.
                        Some(mut matched) => {
                            if let Plan::Not(inner) = operand {
                                self.exclude(&mut matched, inner, index, bucket);
                            } else if let Some(hits) =
                                self.evaluate(operand, index, bucket, Some(&matched.matched))
                            {
                                matched.restrict(|word| hits.matched[word]);
                                matched.add(&hits);
                                self.release(hits);
                            } else {
                                self.release(matched);
                                return None;
                            }
                            matched
                        }
                    };
                    if matched.matched.iter().all(|word| *word == 0) {
                        self.release(matched);
                        return None;
                    }
                    result = Some(matched);
                }
                result
            }
            Plan::Not(inner) => {
                let mut matched = self.everything(bucket, allowed);
                self.exclude(&mut matched, inner, index, bucket);
                Some(matched)
            }
        }
    }

    fn score(
        &mut self,
        tokens: &[String],
        index: usize,
        bucket: &Bucket,
        allowed: Option<&[u64]>,
    ) -> Option<Hits> {
        let mut result: Option<Hits> = None;
        for token in tokens {
            let term = &self.terms[token];
            let Some(postings) = term.postings[index] else {
                continue;
            };
            let hits = result.get_or_insert_with(|| blank(&mut self.idle, bucket));
            for &(slot, freq) in postings {
                if allowed.is_some_and(|allowed| !has(allowed, slot)) {
                    continue;
                }
                let slot = slot as usize;
                let freq = freq as f32;
                let length = bucket.lengths[slot] as f32;
                hits.matched[slot / 64] |= 1 << (slot % 64);
                hits.scores[slot] +=
                    freq * term.weight / (freq + self.norm_base + self.norm_length * length);
            }
        }
        result
    }

    /// Every document that may be returned, with a score of zero.
    fn everything(&mut self, bucket: &Bucket, allowed: Option<&[u64]>) -> Hits {
        let mut hits = blank(&mut self.idle, bucket);
        match allowed {
            Some(allowed) => hits.matched[..allowed.len()].copy_from_slice(allowed),
            None => {
                for (word, lengths) in hits.matched.iter_mut().zip(bucket.lengths.chunks(64)) {
                    for (bit, length) in lengths.iter().enumerate() {
                        *word |= ((*length != 0) as u64) << bit;
                    }
                }
            }
        }
        hits
    }

    fn exclude(&mut self, matched: &mut Hits, plan: &Plan, index: usize, bucket: &Bucket) {
        if let Some(hits) = self.evaluate(plan, index, bucket, Some(&matched.matched)) {
            matched.restrict(|word| !hits.matched[word]);
            self.release(hits);
        }
    }

    fn release(&mut self, mut hits: Hits) {
        hits.restrict(|_| 0);
        self.idle.push(hits);
    }
}

/// Empty hits with room for every slot of `bucket`.
fn blank(idle: &mut Vec<Hits>, bucket: &Bucket) -> Hits {
    let mut hits = idle.pop().unwrap_or_default();
    let slots = bucket.ids.len();
    hits.matched.resize(slots.div_ceil(64), 0);
    if hits.scores.len() < slots {
        hits.scores.resize(slots, 0.0);
    }
    hits
}

fn has(slots: &[u64], slot: u32) -> bool {
    // Documents added after the set was made are not in it.
    slots
        .get(slot as usize / 64)
        .is_some_and(|word| word >> (slot % 64) & 1 == 1)
}

// Called for every 64 documents of a bucket, most of which match nothing.
#[inline(always)]
fn for_each_bit(word: usize, mut bits: u64, mut f: impl FnMut(usize)) {
    while bits != 0 {
        f(word * 64 + bits.trailing_zeros() as usize);
        bits &= bits - 1;
    }
}

/// A query with its words tokenized.
enum Plan {
    /// Sorted, unique tokens; a document matches with any of them.
    Terms(Vec<String>),
    Or(Vec<Plan>),
    And(Vec<Plan>),
    Not(Box<Plan>),
}

fn query_tokens<T: Tokenizer>(tokenizer: &mut T, text: &str) -> Vec<String> {
    let mut tokens: Vec<_> = collect_tokens(tokenizer, text, None).into_keys().collect();
    tokens.sort_unstable();
    tokens
}

impl Plan {
    fn new<T: Tokenizer>(query: &QueryType, tokenizer: &mut T) -> Self {
        match query {
            QueryType::Term(text) => Self::Terms(query_tokens(tokenizer, text)),
            // `NOT NOT x` is `x`, including its scores.
            QueryType::Not(query) => match Self::new(query, tokenizer) {
                Self::Not(inner) => *inner,
                inner => Self::Not(Box::new(inner)),
            },
            QueryType::And(queries) => {
                Self::And(queries.iter().map(|q| Self::new(q, tokenizer)).collect())
            }
            QueryType::Or(queries) => {
                let mut tokens = Vec::new();
                let mut branches = Vec::new();
                for query in queries {
                    Self::new(query, tokenizer).collect_or(&mut tokens, &mut branches);
                }
                // Normalize the entire associative OR, including when it has
                // AND/NOT branches. Parentheses must not change term weights.
                // Tokenize operands independently to preserve custom tokenizers.
                tokens.sort_unstable();
                tokens.dedup();
                if branches.is_empty() {
                    return Self::Terms(tokens);
                }
                if !tokens.is_empty() {
                    branches.insert(0, Self::Terms(tokens));
                }
                Self::Or(branches)
            }
        }
    }

    fn collect_or(self, tokens: &mut Vec<String>, branches: &mut Vec<Self>) {
        match self {
            Self::Terms(mut terms) => tokens.append(&mut terms),
            Self::Or(queries) => {
                for query in queries {
                    query.collect_or(tokens, branches);
                }
            }
            query => branches.push(query),
        }
    }

    fn collect_tokens(&self, tokens: &mut Vec<String>) {
        match self {
            Self::Terms(terms) => tokens.extend_from_slice(terms),
            Self::Or(plans) | Self::And(plans) => {
                for plan in plans {
                    plan.collect_tokens(tokens);
                }
            }
            Self::Not(plan) => plan.collect_tokens(tokens),
        }
    }

    /// Puts the rarest operand of every AND first and its NOTs last, so a
    /// bucket without a match is given up early and a NOT only looks at what
    /// the others matched. Returns the number of documents this can match.
    fn sort_operands(&mut self, terms: &FxHashMap<String, Term<'_>>) -> usize {
        match self {
            Self::Terms(tokens) => tokens.iter().map(|token| terms[token].frequency).sum(),
            Self::Or(plans) => plans
                .iter_mut()
                .map(|plan| plan.sort_operands(terms))
                .fold(0, usize::saturating_add),
            Self::And(plans) => {
                let mut keyed: Vec<(usize, Plan)> = plans
                    .drain(..)
                    .map(|mut plan| (plan.sort_operands(terms), plan))
                    .collect();
                keyed.sort_by_key(|(matches, _)| *matches);
                let fewest = keyed.first().map_or(0, |(matches, _)| *matches);
                plans.extend(keyed.into_iter().map(|(_, plan)| plan));
                fewest
            }
            Self::Not(plan) => {
                plan.sort_operands(terms);
                usize::MAX
            }
        }
    }
}
