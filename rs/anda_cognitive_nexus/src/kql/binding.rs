//! # Solutions
//!
//! A `WHERE` block is a conjunction of patterns over shared variables, so
//! evaluating it is relational algebra: each pattern produces a table, and the
//! tables natural-join on the variables they have in common.
//!
//! The one thing worth stating up front is what a variable can hold. A KQL
//! variable is not always an element:
//!
//! ```text
//! ?c   in  ?c CONCEPT {...}              an element
//! ?tz  in  (:alice, "timezone", ?tz)     a Literal — the object of a tuple
//! ?p   in  (?s, ?p, ?o)                  a predicate symbol
//! ```
//!
//! Collapsing those into "some JSON value" would lose the distinction between
//! the *element* `C-1` and the *string* `"C-1"`, which is exactly the
//! distinction a filter like `IS_ELEMENT(?x)` exists to ask about.

use anda_kip::{ElementKind, Json, KipError};
use rustc_hash::{FxHashMap, FxHashSet};

use crate::id::ElementId;

/// Boxed payload for [`Binding::Virtual`] so every solution cell stays compact.
#[derive(Clone, Debug)]
pub struct VirtualBinding {
    /// Canonical identity key of the virtual state.
    pub identity: String,
    /// Rendered JSON payload exposed to projections and dot-path filters.
    pub value: Json,
}

/// What one variable is bound to in one solution.
#[derive(Clone, Debug)]
pub enum Binding {
    /// A Cognitive Element.
    Element(ElementId),
    /// A Literal value — the object endpoint of a tuple, or a read field.
    Literal(Json),
    /// A schema symbol, when a predicate slot was written as a variable.
    Symbol(String),
    /// Virtual query state, whose identity need not equal its rendered data.
    Virtual(Box<VirtualBinding>),
    /// Unbound. Produced only by `OPTIONAL`, which pads the rows it could not
    /// extend rather than dropping them.
    Null,
}

impl PartialEq for Binding {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Element(a), Self::Element(b)) => a == b,
            (Self::Literal(a), Self::Literal(b)) => json_canonical_eq(a, b),
            (Self::Symbol(a), Self::Symbol(b)) => crate::schema::same_lineage(a, b),
            (Self::Virtual(a), Self::Virtual(b)) => a.identity == b.identity,
            (Self::Null, Self::Null) => true,
            _ => false,
        }
    }
}

/// Canonical JSON equality matching [`value_key`] without allocating strings.
///
/// Handles scalars inline and compares nested containers iteratively so deep
/// structures cannot overflow the call stack.
pub(crate) fn json_canonical_eq(a: &Json, b: &Json) -> bool {
    match (a, b) {
        (Json::Null, Json::Null) => return true,
        (Json::Bool(x), Json::Bool(y)) => return x == y,
        (Json::Number(x), Json::Number(y)) => {
            return crate::term::canonical_number_json(x) == crate::term::canonical_number_json(y);
        }
        (Json::String(x), Json::String(y)) => return crate::term::eq_nfc(x, y),
        (Json::Array(xs), Json::Array(ys)) if xs.len() == ys.len() => {}
        (Json::Object(xs), Json::Object(ys)) if xs.len() == ys.len() => {}
        _ => return false,
    }
    let mut stack = vec![(a, b)];
    while let Some((left, right)) = stack.pop() {
        match (left, right) {
            (Json::Null, Json::Null) => {}
            (Json::Bool(x), Json::Bool(y)) if x == y => {}
            (Json::Number(x), Json::Number(y))
                if crate::term::canonical_number_json(x)
                    == crate::term::canonical_number_json(y) => {}
            (Json::String(x), Json::String(y)) if crate::term::eq_nfc(x, y) => {}
            (Json::Array(xs), Json::Array(ys)) if xs.len() == ys.len() => {
                for (x, y) in xs.iter().zip(ys.iter()) {
                    stack.push((x, y));
                }
            }
            (Json::Object(xs), Json::Object(ys)) if xs.len() == ys.len() => {
                for (k, v) in xs {
                    let Some(w) = ys.get(k) else {
                        return false;
                    };
                    stack.push((v, w));
                }
            }
            _ => return false,
        }
    }
    true
}

/// Canonical value identity: numeric spelling and object-key order do not
/// introduce another solution, while array order remains meaningful.
pub fn value_key(value: &Json) -> String {
    enum Step<'a> {
        Val(&'a Json),
        Str(&'a str),
        Raw(&'static str),
    }
    let mut out = Vec::with_capacity(64);
    let mut stack = vec![Step::Val(value)];
    while let Some(step) = stack.pop() {
        match step {
            Step::Raw(s) => out.extend_from_slice(s.as_bytes()),
            Step::Str(s) => serde_json::to_writer(&mut out, s).expect("JSON string"),
            Step::Val(Json::Null) => out.extend_from_slice(b"null"),
            Step::Val(Json::Bool(true)) => out.extend_from_slice(b"true"),
            Step::Val(Json::Bool(false)) => out.extend_from_slice(b"false"),
            Step::Val(Json::Number(n)) => {
                let canon = crate::term::canonical_number_json(n);
                serde_json::to_writer(&mut out, &canon).expect("JSON number");
            }
            Step::Val(Json::String(s)) => {
                if s.is_ascii() {
                    serde_json::to_writer(&mut out, s).expect("JSON string");
                } else {
                    use unicode_normalization::UnicodeNormalization;
                    let nfc: String = s.nfc().collect();
                    serde_json::to_writer(&mut out, &nfc).expect("JSON string");
                }
            }
            Step::Val(Json::Array(items)) => {
                out.push(b'[');
                stack.push(Step::Raw("]"));
                for (idx, item) in items.iter().enumerate().rev() {
                    stack.push(Step::Val(item));
                    if idx > 0 {
                        stack.push(Step::Raw(","));
                    }
                }
            }
            Step::Val(Json::Object(map)) => {
                out.push(b'{');
                stack.push(Step::Raw("}"));
                let mut entries: Vec<(&str, &Json)> =
                    map.iter().map(|(k, v)| (k.as_str(), v)).collect();
                if !entries.windows(2).all(|w| w[0].0 <= w[1].0) {
                    entries.sort_unstable_by(|a, b| a.0.cmp(b.0));
                }
                for (idx, (k, v)) in entries.into_iter().enumerate().rev() {
                    stack.push(Step::Val(v));
                    stack.push(Step::Raw(":"));
                    stack.push(Step::Str(k));
                    if idx > 0 {
                        stack.push(Step::Raw(","));
                    }
                }
            }
        }
    }
    String::from_utf8(out).expect("JSON value")
}

impl Binding {
    /// Constructs a boxed [`Binding::Virtual`].
    pub fn virtual_value(identity: String, value: Json) -> Self {
        Self::Virtual(Box::new(VirtualBinding { identity, value }))
    }

    /// Identity with the binding category preserved (not its projected value).
    pub fn identity_key(&self) -> String {
        match self {
            Self::Element(id) => format!("element:{id}"),
            Self::Literal(value) => format!("value:{}", value_key(value)),
            Self::Symbol(symbol) => format!("symbol:{}", crate::schema::lineage_of(symbol)),
            Self::Virtual(vb) => format!("virtual:{}", vb.identity),
            Self::Null => "unbound".into(),
        }
    }

    /// The value a projection or a filter sees.
    pub fn to_json(&self) -> Json {
        match self {
            Binding::Element(id) => Json::String(id.to_string()),
            Binding::Literal(value) => value.clone(),
            Binding::Symbol(symbol) => Json::String(symbol.clone()),
            Binding::Virtual(vb) => vb.value.clone(),
            Binding::Null => Json::Null,
        }
    }

    /// The element this binding names, if it names one.
    pub fn element(&self) -> Option<ElementId> {
        match self {
            Binding::Element(id) => Some(*id),
            _ => None,
        }
    }

    /// Whether this is an element reference rather than a value.
    pub fn is_element(&self) -> bool {
        matches!(self, Binding::Element(_))
    }

    /// Whether this is a Literal value rather than a reference.
    pub fn is_literal(&self) -> bool {
        matches!(self, Binding::Literal(value) if !value.is_array() && !value.is_object())
    }

    /// The Core kind name, when this binding names an element.
    pub fn kind(&self) -> Option<ElementKind> {
        self.element().map(|id| id.kind)
    }
}

/// A set of solutions over a shared set of variables.
#[derive(Clone, Debug, Default)]
pub struct Solutions {
    /// The variable names, in column order.
    pub vars: Vec<String>,
    /// One row per solution.
    pub rows: Vec<Vec<Binding>>,
}

impl Solutions {
    /// The single solution that binds nothing.
    ///
    /// Not the same as [`Solutions::empty`]: this one satisfies every pattern
    /// that constrains no variable, which is what makes an empty `WHERE` block
    /// return one row rather than none.
    pub fn unit() -> Self {
        Self {
            vars: vec![],
            rows: vec![vec![]],
        }
    }

    /// No solutions at all.
    pub fn empty() -> Self {
        Self {
            vars: vec![],
            rows: vec![],
        }
    }

    /// A one-column table.
    pub fn column(var: &str, values: Vec<Binding>) -> Self {
        Self {
            vars: vec![var.to_string()],
            rows: values.into_iter().map(|value| vec![value]).collect(),
        }
    }

    /// A table over several variables.
    pub fn table(vars: Vec<String>, rows: Vec<Vec<Binding>>) -> Self {
        Self { vars, rows }
    }

    /// The column layout alone, with no rows.
    ///
    /// [`Solutions::get`] reads a row a caller already holds and needs nothing
    /// but `vars` to find the column. Passing this instead of a full clone is
    /// what lets a `retain` or a `sort_by` closure read columns without
    /// deep-copying the entire working set to release the mutable borrow.
    pub fn header(&self) -> Self {
        Self {
            vars: self.vars.clone(),
            rows: Vec::new(),
        }
    }

    /// The same column layout over a subset of the rows.
    ///
    /// One group of a grouped aggregate is exactly this: the same columns, the
    /// rows that share a grouping key.
    pub fn with_rows(&self, rows: Vec<Vec<Binding>>) -> Self {
        Self {
            vars: self.vars.clone(),
            rows,
        }
    }

    /// Whether any solution survives.
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// Whether a variable is bound here.
    pub fn binds(&self, var: &str) -> bool {
        self.vars.iter().any(|name| name == var)
    }

    pub(crate) fn index_of(&self, var: &str) -> Option<usize> {
        self.vars.iter().position(|name| name == var)
    }

    /// Reads one variable out of one row.
    pub fn get<'a>(&'a self, row: &'a [Binding], var: &str) -> Option<&'a Binding> {
        self.index_of(var).and_then(|index| row.get(index))
    }

    /// The distinct values one variable takes.
    pub fn values_of(&self, var: &str) -> Vec<Binding> {
        let Some(index) = self.index_of(var) else {
            return vec![];
        };
        let mut seen = FxHashSet::default();
        self.rows
            .iter()
            .filter_map(|row| row.get(index))
            .filter(|value| seen.insert(value.identity_key()))
            .cloned()
            .collect()
    }

    /// The distinct elements one variable takes.
    pub fn elements_of(&self, var: &str) -> Vec<ElementId> {
        let Some(index) = self.index_of(var) else {
            return vec![];
        };
        let mut seen = FxHashSet::default();
        self.rows
            .iter()
            .filter_map(|row| row.get(index).and_then(Binding::element))
            .filter(|id| seen.insert(*id))
            .collect()
    }

    /// Natural join: rows agree on every shared variable.
    ///
    /// With no shared variable this is a cross product, which is the correct
    /// reading of two independent patterns in one `WHERE` block — and also why
    /// the caller caps result size rather than trusting the query to be small.
    pub fn join(self, other: Solutions) -> Solutions {
        let mut budget = usize::MAX;
        self.join_bounded(other, &mut budget)
            .expect("unbounded join")
    }

    /// The query engine supplies one shared work budget for every nested join.
    pub(crate) fn join_bounded(
        self,
        other: Solutions,
        budget: &mut usize,
    ) -> Result<Solutions, KipError> {
        if self.vars.is_empty() && self.rows.len() == 1 {
            spend(budget, other.rows.len())?;
            return Ok(other);
        }
        if other.vars.is_empty() && other.rows.len() == 1 {
            spend(budget, self.rows.len())?;
            return Ok(self);
        }
        let shared: Vec<(usize, usize)> = self
            .vars
            .iter()
            .enumerate()
            .filter_map(|(l, name)| other.index_of(name).map(|r| (l, r)))
            .collect();
        let carried: Vec<usize> = (0..other.vars.len())
            .filter(|r| !shared.iter().any(|(_, right)| right == r))
            .collect();
        let mut vars = self.vars.clone();
        vars.extend(carried.iter().map(|r| other.vars[*r].clone()));
        if self.is_empty() || other.is_empty() {
            return Ok(Solutions { vars, rows: vec![] });
        }
        if shared.is_empty()
            && self
                .rows
                .len()
                .checked_mul(other.rows.len())
                .is_none_or(|n| n > *budget)
        {
            return Err(exhausted());
        }
        // Fully bound keys use a hash join. OPTIONAL's missing values remain
        // wildcards and are checked separately, preserving their compatibility.
        let mut index: FxHashMap<Vec<String>, Vec<usize>> = FxHashMap::default();
        let mut wildcard = Vec::new();
        for (i, row) in other.rows.iter().enumerate() {
            if shared.iter().any(|(_, r)| matches!(row[*r], Binding::Null)) {
                wildcard.push(i);
            } else {
                index
                    .entry(shared.iter().map(|(_, r)| row[*r].identity_key()).collect())
                    .or_default()
                    .push(i);
            }
        }
        let mut rows = Vec::new();
        let mut key_buf = Vec::with_capacity(shared.len());
        for left in &self.rows {
            if shared
                .iter()
                .any(|(l, _)| matches!(left[*l], Binding::Null))
            {
                spend(budget, other.rows.len())?;
                for right in &other.rows {
                    if !shared
                        .iter()
                        .all(|(l, r)| compatible(&left[*l], &right[*r]))
                    {
                        continue;
                    }
                    let mut row = Vec::with_capacity(vars.len());
                    row.extend(left.iter().cloned());
                    for (l, r) in &shared {
                        if matches!(row[*l], Binding::Null) {
                            row[*l] = right[*r].clone();
                        }
                    }
                    row.extend(carried.iter().map(|r| right[*r].clone()));
                    rows.push(row);
                }
            } else {
                key_buf.clear();
                key_buf.extend(shared.iter().map(|(l, _)| left[*l].identity_key()));
                let exact = index.get(&key_buf).map(Vec::as_slice).unwrap_or(&[]);
                if wildcard.is_empty() {
                    spend(budget, exact.len())?;
                    for &i in exact {
                        let right = &other.rows[i];
                        if !shared
                            .iter()
                            .all(|(l, r)| compatible(&left[*l], &right[*r]))
                        {
                            continue;
                        }
                        let mut row = Vec::with_capacity(vars.len());
                        row.extend(left.iter().cloned());
                        row.extend(carried.iter().map(|r| right[*r].clone()));
                        rows.push(row);
                    }
                } else {
                    let mut candidates = Vec::with_capacity(exact.len() + wildcard.len());
                    candidates.extend_from_slice(exact);
                    candidates.extend_from_slice(&wildcard);
                    candidates.sort_unstable();
                    spend(budget, candidates.len())?;
                    for i in candidates {
                        let right = &other.rows[i];
                        if !shared
                            .iter()
                            .all(|(l, r)| compatible(&left[*l], &right[*r]))
                        {
                            continue;
                        }
                        let mut row = Vec::with_capacity(vars.len());
                        row.extend(left.iter().cloned());
                        row.extend(carried.iter().map(|r| right[*r].clone()));
                        rows.push(row);
                    }
                }
            }
        }
        Ok(Solutions { vars, rows })
    }

    /// Left join: every left row survives, padded when nothing matched.
    ///
    /// This is `OPTIONAL` (§46). Dropping the unmatched rows instead would
    /// turn "we have no birth date for Bob" into "Bob does not exist", which
    /// is the open-world mistake in miniature.
    pub fn left_join(self, other: Solutions) -> Solutions {
        let mut budget = usize::MAX;
        self.left_join_bounded(other, &mut budget)
            .expect("unbounded left join")
    }

    pub(crate) fn left_join_bounded(
        self,
        other: Solutions,
        budget: &mut usize,
    ) -> Result<Solutions, KipError> {
        let shared: Vec<(usize, usize)> = self
            .vars
            .iter()
            .enumerate()
            .filter_map(|(l, name)| other.index_of(name).map(|r| (l, r)))
            .collect();
        let carried: Vec<usize> = (0..other.vars.len())
            .filter(|r| !shared.iter().any(|(_, right)| right == r))
            .collect();
        let mut vars = self.vars.clone();
        vars.extend(carried.iter().map(|r| other.vars[*r].clone()));
        if self.is_empty() {
            return Ok(Solutions { vars, rows: vec![] });
        }
        if other.is_empty() {
            spend(budget, self.rows.len())?;
            let rows = self
                .rows
                .into_iter()
                .map(|mut left| {
                    left.resize(vars.len(), Binding::Null);
                    left
                })
                .collect();
            return Ok(Solutions { vars, rows });
        }
        let mut index: FxHashMap<Vec<String>, Vec<usize>> = FxHashMap::default();
        let mut wildcard = Vec::new();
        for (i, row) in other.rows.iter().enumerate() {
            if shared.iter().any(|(_, r)| matches!(row[*r], Binding::Null)) {
                wildcard.push(i);
            } else {
                index
                    .entry(shared.iter().map(|(_, r)| row[*r].identity_key()).collect())
                    .or_default()
                    .push(i);
            }
        }
        let mut rows = Vec::with_capacity(self.rows.len());
        let mut key_buf = Vec::with_capacity(shared.len());
        let unit_other = other.vars.is_empty() && other.rows.len() == 1;
        for left in &self.rows {
            let before = rows.len();
            if self.vars.is_empty() {
                spend(budget, other.rows.len())?;
                for right in &other.rows {
                    rows.push(carried.iter().map(|r| right[*r].clone()).collect());
                }
            } else if unit_other {
                spend(budget, 1)?;
                rows.push(left.clone());
            } else if shared
                .iter()
                .any(|(l, _)| matches!(left[*l], Binding::Null))
            {
                spend(budget, other.rows.len())?;
                for right in &other.rows {
                    if !shared
                        .iter()
                        .all(|(l, r)| compatible(&left[*l], &right[*r]))
                    {
                        continue;
                    }
                    let mut row = Vec::with_capacity(vars.len());
                    row.extend(left.iter().cloned());
                    for (l, r) in &shared {
                        if matches!(row[*l], Binding::Null) {
                            row[*l] = right[*r].clone();
                        }
                    }
                    row.extend(carried.iter().map(|r| right[*r].clone()));
                    rows.push(row);
                }
            } else {
                key_buf.clear();
                key_buf.extend(shared.iter().map(|(l, _)| left[*l].identity_key()));
                let exact = index.get(&key_buf).map(Vec::as_slice).unwrap_or(&[]);
                if wildcard.is_empty() {
                    spend(budget, exact.len())?;
                    for &i in exact {
                        let right = &other.rows[i];
                        if !shared
                            .iter()
                            .all(|(l, r)| compatible(&left[*l], &right[*r]))
                        {
                            continue;
                        }
                        let mut row = Vec::with_capacity(vars.len());
                        row.extend(left.iter().cloned());
                        row.extend(carried.iter().map(|r| right[*r].clone()));
                        rows.push(row);
                    }
                } else {
                    let mut candidates = Vec::with_capacity(exact.len() + wildcard.len());
                    candidates.extend_from_slice(exact);
                    candidates.extend_from_slice(&wildcard);
                    candidates.sort_unstable();
                    spend(budget, candidates.len())?;
                    for i in candidates {
                        let right = &other.rows[i];
                        if !shared
                            .iter()
                            .all(|(l, r)| compatible(&left[*l], &right[*r]))
                        {
                            continue;
                        }
                        let mut row = Vec::with_capacity(vars.len());
                        row.extend(left.iter().cloned());
                        row.extend(carried.iter().map(|r| right[*r].clone()));
                        rows.push(row);
                    }
                }
            }
            let added = rows.len() - before;
            if added == 0 {
                spend(budget, 1)?;
                let mut padded = Vec::with_capacity(vars.len());
                padded.extend(left.iter().cloned());
                padded.resize(vars.len(), Binding::Null);
                rows.push(padded);
            } else {
                spend(budget, added)?;
            }
        }
        Ok(Solutions { vars, rows })
    }

    /// Anti-join: keep the left rows that the right side cannot extend.
    ///
    /// This is `NOT { ... }`. It asks about the *recorded* graph, never about
    /// the world: "no Assertion says so" is not "it is false" (§24).
    pub fn anti_join(self, other: Solutions) -> Solutions {
        if self.is_empty() || other.is_empty() {
            return self;
        }
        let shared: Vec<(usize, usize)> = self
            .vars
            .iter()
            .enumerate()
            .filter_map(|(l, name)| other.index_of(name).map(|r| (l, r)))
            .collect();
        if shared.is_empty() {
            return Solutions {
                vars: self.vars,
                rows: vec![],
            };
        }
        let mut index: FxHashMap<Vec<String>, Vec<usize>> = FxHashMap::default();
        let mut wildcard = Vec::new();
        for (i, row) in other.rows.iter().enumerate() {
            if shared.iter().any(|(_, r)| matches!(row[*r], Binding::Null)) {
                wildcard.push(i);
            } else {
                index
                    .entry(shared.iter().map(|(_, r)| row[*r].identity_key()).collect())
                    .or_default()
                    .push(i);
            }
        }
        let mut key_buf = Vec::with_capacity(shared.len());
        let rows = self
            .rows
            .into_iter()
            .filter(|left| {
                if shared
                    .iter()
                    .any(|(l, _)| matches!(left[*l], Binding::Null))
                {
                    !other.rows.iter().any(|right| {
                        shared
                            .iter()
                            .all(|(l, r)| compatible(&left[*l], &right[*r]))
                    })
                } else {
                    key_buf.clear();
                    key_buf.extend(shared.iter().map(|(l, _)| left[*l].identity_key()));
                    let matched_exact = index.get(&key_buf).is_some_and(|ids| {
                        ids.iter().any(|&i| {
                            let right = &other.rows[i];
                            shared
                                .iter()
                                .all(|(l, r)| compatible(&left[*l], &right[*r]))
                        })
                    });
                    if matched_exact {
                        return false;
                    }
                    !wildcard.iter().any(|&i| {
                        let right = &other.rows[i];
                        shared
                            .iter()
                            .all(|(l, r)| compatible(&left[*l], &right[*r]))
                    })
                }
            })
            .collect();
        Solutions {
            vars: self.vars,
            rows,
        }
    }

    /// Deduplicate complete bindings before projection or aggregation (§42.5).
    pub fn deduplicate(&mut self) {
        let mut seen = FxHashSet::default();
        self.rows
            .retain(|row| seen.insert(row.iter().map(Binding::identity_key).collect::<Vec<_>>()));
    }

    /// Union: both sides' rows, widened to the same columns.
    ///
    /// A branch that does not bind a column pads it with `Null`, so a `UNION`
    /// of differently-shaped branches stays one table rather than silently
    /// dropping the narrower side.
    pub(crate) fn union_bounded(
        self,
        other: Solutions,
        budget: &mut usize,
    ) -> Result<Solutions, KipError> {
        spend(budget, other.rows.len())?;
        Ok(self.union(other))
    }

    pub fn union(mut self, other: Solutions) -> Solutions {
        if self.vars == other.vars {
            self.rows.extend(other.rows);
            return self;
        }
        let vars = union_vars(&self.vars, &other.vars);
        let left_map: Vec<Option<usize>> = vars.iter().map(|name| self.index_of(name)).collect();
        let right_map: Vec<Option<usize>> = vars.iter().map(|name| other.index_of(name)).collect();
        let mut rows = Vec::with_capacity(self.rows.len() + other.rows.len());
        for (source, col_map) in [(&self.rows, &left_map), (&other.rows, &right_map)] {
            for row in source {
                rows.push(
                    col_map
                        .iter()
                        .map(|idx| {
                            idx.and_then(|i| row.get(i))
                                .cloned()
                                .unwrap_or(Binding::Null)
                        })
                        .collect(),
                );
            }
        }
        Solutions { vars, rows }
    }
}

fn exhausted() -> KipError {
    KipError::resource_exhausted(
        "query intermediate-solution budget exhausted; narrow the patterns",
    )
}

fn spend(budget: &mut usize, count: usize) -> Result<(), KipError> {
    *budget = budget.checked_sub(count).ok_or_else(exhausted)?;
    Ok(())
}

/// Whether two bindings of the same variable agree.
///
/// `Null` agrees with anything: it is the padding an `OPTIONAL` left behind,
/// meaning "this pattern had nothing to say here", not "this pattern says the
/// value is null".
fn compatible(left: &Binding, right: &Binding) -> bool {
    matches!(left, Binding::Null) || matches!(right, Binding::Null) || left == right
}

fn union_vars(left: &[String], right: &[String]) -> Vec<String> {
    let mut vars = left.to_vec();
    for name in right {
        if !vars.contains(name) {
            vars.push(name.clone());
        }
    }
    vars
}

#[cfg(test)]
mod tests {
    use super::*;

    fn concept(seq: u64) -> Binding {
        Binding::Element(ElementId::new(ElementKind::Concept, seq))
    }

    fn table(vars: &[&str], rows: Vec<Vec<Binding>>) -> Solutions {
        Solutions::table(vars.iter().map(|s| s.to_string()).collect(), rows)
    }

    #[test]
    fn an_element_and_its_id_string_are_different_bindings() {
        // `IS_ELEMENT(?x)` exists to ask this question, so the two must not
        // collapse into one representation.
        let element = concept(1);
        let text = Binding::Literal(Json::from("C-1"));
        assert_eq!(element.to_json(), text.to_json());
        assert_ne!(element, text);
        assert!(element.is_element() && !element.is_literal());
        assert!(text.is_literal() && !text.is_element());
    }

    #[test]
    fn a_join_agrees_on_shared_variables_and_crosses_the_rest() {
        let left = table(&["a"], vec![vec![concept(1)], vec![concept(2)]]);
        let right = table(
            &["a", "b"],
            vec![vec![concept(1), concept(10)], vec![concept(3), concept(30)]],
        );
        let joined = left.clone().join(right);
        assert_eq!(joined.vars, vec!["a", "b"]);
        assert_eq!(joined.rows.len(), 1);
        assert_eq!(joined.rows[0], vec![concept(1), concept(10)]);

        // No shared variable is a cross product — two independent patterns.
        let independent = table(&["z"], vec![vec![concept(9)], vec![concept(8)]]);
        assert_eq!(left.join(independent).rows.len(), 4);
    }

    #[test]
    fn the_unit_solution_is_the_identity_of_join() {
        let some = table(&["a"], vec![vec![concept(1)]]);
        assert_eq!(Solutions::unit().join(some.clone()).rows.len(), 1);
        assert_eq!(some.join(Solutions::unit()).rows.len(), 1);
        // And an empty `WHERE` produces exactly one solution, not zero.
        assert_eq!(Solutions::unit().rows.len(), 1);
        assert!(Solutions::empty().is_empty());
    }

    #[test]
    fn an_optional_pads_rather_than_drops() {
        // Spec §46: dropping the unmatched row would turn "no birth date on
        // record" into "this person does not exist".
        let people = table(&["p"], vec![vec![concept(1)], vec![concept(2)]]);
        let dates = table(
            &["p", "d"],
            vec![vec![concept(1), Binding::Literal(Json::from("1970"))]],
        );
        let result = people.left_join(dates);
        assert_eq!(result.vars, vec!["p", "d"]);
        assert_eq!(result.rows.len(), 2);
        let padded = result.rows.iter().find(|row| row[0] == concept(2)).unwrap();
        assert_eq!(padded[1], Binding::Null);
    }

    #[test]
    fn an_anti_join_keeps_what_the_pattern_could_not_extend() {
        let people = table(&["p"], vec![vec![concept(1)], vec![concept(2)]]);
        let has_date = table(&["p"], vec![vec![concept(1)]]);
        let result = people.anti_join(has_date);
        assert_eq!(result.rows, vec![vec![concept(2)]]);
    }

    #[test]
    fn a_union_widens_both_branches_to_one_shape() {
        let left = table(&["a"], vec![vec![concept(1)]]);
        let right = table(&["b"], vec![vec![concept(2)]]);
        let result = left.union(right);
        assert_eq!(result.vars, vec!["a", "b"]);
        assert_eq!(result.rows.len(), 2);
        assert_eq!(result.rows[0], vec![concept(1), Binding::Null]);
        assert_eq!(result.rows[1], vec![Binding::Null, concept(2)]);
    }

    #[test]
    fn optional_padding_does_not_block_a_later_join() {
        // A padded column means "this branch had nothing to say", so a later
        // pattern that does bind it must still be able to.
        let padded = table(&["a", "b"], vec![vec![concept(1), Binding::Null]]);
        let bound = table(&["b"], vec![vec![concept(5)]]);
        assert_eq!(padded.join(bound).rows, vec![vec![concept(1), concept(5)]]);
    }
    #[test]
    fn dedup_preserves_missing_null_and_binding_categories() {
        let mut values = table(
            &["value"],
            vec![
                vec![Binding::Null],
                vec![Binding::Literal(Json::Null)],
                vec![Binding::Literal(Json::from(1))],
                vec![Binding::Literal(Json::from(1.0))],
            ],
        );
        values.deduplicate();
        assert_eq!(values.rows.len(), 3);
        assert_eq!(
            Binding::Literal(Json::from("é")),
            Binding::Literal(Json::from("e\u{301}"))
        );
        assert!(!Binding::Literal(serde_json::json!({"id": "C-1"})).is_literal());
        assert_ne!(
            Binding::Literal(serde_json::json!({"id": "C-1"})),
            concept(1)
        );
    }
}
