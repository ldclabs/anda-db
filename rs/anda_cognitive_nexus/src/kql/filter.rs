//! # `FILTER` evaluation
//!
//! Filters run over solutions that already exist, so they narrow rather than
//! find. Two consequences worth naming:
//!
//! **A filter over an unbound variable removes the row.** `?x` padded by an
//! `OPTIONAL` is not a value, and comparing it as one would silently treat
//! "we have nothing recorded" as a number.
//!
//! **Comparison is typed.** A string never compares less than a number; the
//! comparison simply fails, and the row goes. Ordering unlike types would
//! invent an answer out of representation.

use anda_kip::{
    ComparisonOperator, FilterExpression, FilterFunction, FilterOperand, Json, KipError,
    LogicalOperator, PathStep,
};
use rustc_hash::FxHashMap;

use std::borrow::Cow;
use std::sync::{LazyLock, Mutex};

use super::Context;
use super::binding::{Binding, Solutions, json_canonical_eq};

/// How many distinct `REGEX` patterns stay compiled.
///
/// A cap rather than an unbounded map: patterns can come from `:parameters`, so
/// the set is caller-controlled and must not grow without limit.
const MAX_CACHED_REGEXES: usize = 256;
/// Maximum byte length accepted for a `REGEX` pattern.
const MAX_REGEX_PATTERN_BYTES: usize = 4096;
/// Compiled NFA size ceiling passed to [`regex::RegexBuilder::size_limit`].
const REGEX_SIZE_LIMIT: usize = 1 << 20;
/// Lazy DFA cache ceiling passed to [`regex::RegexBuilder::dfa_size_limit`].
const REGEX_DFA_SIZE_LIMIT: usize = 512 * 1024;
/// Maximum AST depth evaluated or validated for a `FILTER` expression. It covers
/// the deepest one `anda_kip` parses: 128 `&&` and `||` operators on one path,
/// plus 64 levels of `!`, unary `-` and nested lists.
const MAX_FILTER_DEPTH: usize = 192;

#[derive(Default)]
struct RegexCache {
    entries: FxHashMap<String, (regex::Regex, u64)>,
    tick: u64,
}

impl RegexCache {
    fn get(&mut self, pattern: &str) -> Option<regex::Regex> {
        let entry = self.entries.get_mut(pattern)?;
        self.tick = self.tick.wrapping_add(1);
        entry.1 = self.tick;
        Some(entry.0.clone())
    }

    fn insert(&mut self, pattern: String, regex: regex::Regex) {
        self.tick = self.tick.wrapping_add(1);
        let stamp = self.tick;
        if let Some(entry) = self.entries.get_mut(&pattern) {
            entry.0 = regex;
            entry.1 = stamp;
            return;
        }
        if self.entries.len() >= MAX_CACHED_REGEXES
            && let Some(oldest) = self
                .entries
                .iter()
                .min_by_key(|(_, (_, last_used))| *last_used)
                .map(|(key, _)| key.clone())
        {
            self.entries.remove(&oldest);
        }
        self.entries.insert(pattern, (regex, stamp));
    }
}

static REGEX_CACHE: LazyLock<Mutex<RegexCache>> =
    LazyLock::new(|| Mutex::new(RegexCache::default()));

/// One operand's value in one row.
#[derive(Clone)]
enum Value {
    /// A single value.
    One(Binding),
    /// A bracketed list, the second argument of `IN`.
    List(Vec<Binding>),
}

/// One operand's borrowed or owned value during zero-clone row evaluation.
enum EvalValue<'a> {
    One(Cow<'a, Binding>),
    List(Cow<'a, [Binding]>),
}

impl<'a> EvalValue<'a> {
    fn as_binding(&self) -> Option<&Binding> {
        match self {
            Self::One(b) => Some(b.as_ref()),
            Self::List(_) => None,
        }
    }
}

enum PreparedExpr<'a> {
    Not(Box<PreparedExpr<'a>>),
    Logical {
        left: Box<PreparedExpr<'a>>,
        operator: LogicalOperator,
        right: Box<PreparedExpr<'a>>,
    },
    Comparison {
        left: PreparedOperand<'a>,
        operator: ComparisonOperator,
        right: PreparedOperand<'a>,
    },
    Function {
        func: FilterFunction,
        args: Vec<PreparedOperand<'a>>,
        /// Pre-compiled regex when `func == Regex` and `args[1]` is constant.
        compiled_regex: Option<Result<regex::Regex, KipError>>,
    },
}

enum PreparedOperand<'a> {
    Const(Value),
    /// Deferred error so short-circuited `&&` / `||` branches keep exact semantics.
    Error(KipError),
    Var {
        column: Option<usize>,
        path: &'a [PathStep],
    },
    List(Vec<PreparedOperand<'a>>),
    Negate(Box<PreparedOperand<'a>>),
}

fn check_depth(depth: usize) -> Result<(), KipError> {
    if depth > MAX_FILTER_DEPTH {
        return Err(KipError::resource_exhausted(format!(
            "FILTER expression exceeds maximum nesting depth ({MAX_FILTER_DEPTH})"
        )));
    }
    Ok(())
}

impl Context<'_> {
    /// Applies one `FILTER` to a set of solutions.
    pub fn apply_filter(
        &mut self,
        solutions: &mut Solutions,
        expression: &FilterExpression,
    ) -> Result<(), KipError> {
        if solutions.rows.is_empty() {
            return Ok(());
        }
        let prepared = prepare_expr(self, solutions, expression, 0)?;
        // Errors are collected rather than returned per row: a filter that
        // cannot be evaluated at all is a query bug, and reporting it once is
        // more useful than failing on whichever row happened to be first.
        let mut failure: Option<KipError> = None;
        let mut args_buf = Vec::new();
        solutions.rows.retain(|row| {
            if failure.is_some() {
                return false;
            }
            match evaluate_prepared(self, row, &prepared, &mut args_buf) {
                Ok(keep) => keep == Some(true),
                Err(err) => {
                    failure = Some(err);
                    false
                }
            }
        });
        match failure {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }
}

fn prepare_expr<'a>(
    cx: &Context<'_>,
    solutions: &Solutions,
    expression: &'a FilterExpression,
    depth: usize,
) -> Result<PreparedExpr<'a>, KipError> {
    check_depth(depth)?;
    Ok(match expression {
        FilterExpression::Not(inner) => {
            PreparedExpr::Not(Box::new(prepare_expr(cx, solutions, inner, depth + 1)?))
        }
        FilterExpression::Logical {
            left,
            operator,
            right,
        } => PreparedExpr::Logical {
            left: Box::new(prepare_expr(cx, solutions, left, depth + 1)?),
            operator: *operator,
            right: Box::new(prepare_expr(cx, solutions, right, depth + 1)?),
        },
        FilterExpression::Comparison {
            left,
            operator,
            right,
        } => PreparedExpr::Comparison {
            left: prepare_operand(cx, solutions, left, depth + 1)?,
            operator: *operator,
            right: prepare_operand(cx, solutions, right, depth + 1)?,
        },
        FilterExpression::Function { func, args } => {
            let mut prepared_args = Vec::with_capacity(args.len());
            for arg in args {
                prepared_args.push(prepare_operand(cx, solutions, arg, depth + 1)?);
            }
            let precompiled = if *func == FilterFunction::Regex
                && prepared_args.len() == 2
                && let PreparedOperand::Const(Value::One(binding)) = &prepared_args[1]
                && let Some(pattern) = as_str_cow(binding)
            {
                Some(compiled_regex(&pattern))
            } else {
                None
            };
            PreparedExpr::Function {
                func: *func,
                args: prepared_args,
                compiled_regex: precompiled,
            }
        }
    })
}

fn prepare_operand<'a>(
    cx: &Context<'_>,
    solutions: &Solutions,
    item: &'a FilterOperand,
    depth: usize,
) -> Result<PreparedOperand<'a>, KipError> {
    check_depth(depth)?;
    Ok(match item {
        FilterOperand::Literal(literal) => {
            PreparedOperand::Const(Value::One(Binding::Literal(Json::from(literal.clone()))))
        }
        FilterOperand::Param(name) => match cx.param_ref(name) {
            Ok(value) => PreparedOperand::Const(Value::One(Binding::Literal(value))),
            Err(err) => PreparedOperand::Error(err),
        },
        FilterOperand::Variable(path) => PreparedOperand::Var {
            column: solutions.index_of(&path.var),
            path: &path.path,
        },
        FilterOperand::List(items) => {
            let mut prepared = Vec::with_capacity(items.len());
            let mut all_const = true;
            for item in items {
                let op = prepare_operand(cx, solutions, item, depth + 1)?;
                if !matches!(op, PreparedOperand::Const(_)) {
                    all_const = false;
                }
                prepared.push(op);
            }
            if all_const {
                let mut folded = Vec::with_capacity(prepared.len());
                for op in prepared {
                    if let PreparedOperand::Const(val) = op {
                        match val {
                            Value::One(b) => folded.push(b),
                            Value::List(mut nested) => folded.append(&mut nested),
                        }
                    }
                }
                PreparedOperand::Const(Value::List(folded))
            } else {
                PreparedOperand::List(prepared)
            }
        }
        FilterOperand::Negate(inner) => {
            let inner = prepare_operand(cx, solutions, inner, depth + 1)?;
            match inner {
                PreparedOperand::Const(Value::One(binding)) => match negate_binding(&binding) {
                    Ok(negated) => PreparedOperand::Const(Value::One(negated)),
                    Err(err) => PreparedOperand::Error(err),
                },
                PreparedOperand::Const(Value::List(_)) => PreparedOperand::Error(
                    KipError::type_mismatch("unary minus requires a numeric operand"),
                ),
                PreparedOperand::Error(err) => PreparedOperand::Error(err),
                other => PreparedOperand::Negate(Box::new(other)),
            }
        }
    })
}

fn negate_binding(binding: &Binding) -> Result<Binding, KipError> {
    match binding {
        Binding::Literal(Json::Number(n)) => {
            let negated = -n.as_f64().unwrap_or(f64::NAN);
            Ok(Binding::Literal(
                serde_json::Number::from_f64(negated)
                    .map(Json::Number)
                    .unwrap_or(Json::Null),
            ))
        }
        value if is_null(value) => Ok(Binding::Null),
        _ => Err(KipError::type_mismatch(
            "unary minus requires a numeric operand",
        )),
    }
}

fn evaluate_prepared<'a>(
    cx: &Context<'_>,
    row: &'a [Binding],
    expression: &'a PreparedExpr<'a>,
    _scratch: &mut Vec<()>,
) -> Result<Option<bool>, KipError> {
    Ok(match expression {
        PreparedExpr::Not(inner) => {
            evaluate_prepared(cx, row, inner, _scratch)?.map(|value| !value)
        }
        PreparedExpr::Logical {
            left,
            operator,
            right,
        } => {
            let left = evaluate_prepared(cx, row, left, _scratch)?;
            match (operator, left) {
                (LogicalOperator::And, Some(false)) => Some(false),
                (LogicalOperator::Or, Some(true)) => Some(true),
                _ => {
                    let right = evaluate_prepared(cx, row, right, _scratch)?;
                    match (operator, left, right) {
                        (LogicalOperator::And, _, Some(false)) => Some(false),
                        (LogicalOperator::Or, _, Some(true)) => Some(true),
                        (_, Some(left), Some(right)) => Some(match operator {
                            LogicalOperator::And => left && right,
                            LogicalOperator::Or => left || right,
                        }),
                        _ => None,
                    }
                }
            }
        }
        PreparedExpr::Comparison {
            left,
            operator,
            right,
        } => {
            let left = eval_prepared_operand(cx, row, left)?;
            let right = eval_prepared_operand(cx, row, right)?;
            let (Some(left), Some(right)) = (left.as_binding(), right.as_binding()) else {
                return Err(KipError::type_mismatch(
                    "a comparison takes single values, not lists",
                ));
            };
            if is_null(left) || is_null(right) {
                None
            } else {
                if is_composite(left) || is_composite(right) {
                    return Err(KipError::type_mismatch(
                        "FILTER comparisons require scalar operands",
                    ));
                }
                Some(compare(left, right, *operator))
            }
        }
        PreparedExpr::Function {
            func,
            args,
            compiled_regex,
        } => {
            let mut values = Vec::with_capacity(args.len());
            for arg in args {
                values.push(eval_prepared_operand(cx, row, arg)?);
            }
            nullable_call_eval(*func, &values, compiled_regex.as_ref())?
        }
    })
}

fn eval_prepared_operand<'a>(
    cx: &Context<'_>,
    row: &'a [Binding],
    item: &'a PreparedOperand<'a>,
) -> Result<EvalValue<'a>, KipError> {
    static NULL_BINDING: Binding = Binding::Null;
    Ok(match item {
        PreparedOperand::Const(Value::One(binding)) => EvalValue::One(Cow::Borrowed(binding)),
        PreparedOperand::Const(Value::List(items)) => EvalValue::List(Cow::Borrowed(items)),
        PreparedOperand::Error(err) => return Err(err.clone()),
        PreparedOperand::Var { column, path } => {
            let binding = column.and_then(|idx| row.get(idx)).unwrap_or(&NULL_BINDING);
            if path.is_empty() {
                return Ok(EvalValue::One(Cow::Borrowed(binding)));
            }
            // A dot path reads either a projection result — which is already
            // a value — or an element's rendered view, which is why the
            // element has to be loaded before a filter can mention it.
            match binding {
                Binding::Literal(value) => {
                    return Ok(EvalValue::One(Cow::Owned(Binding::Literal(
                        crate::view::read_path_in(&cx.env, value, path),
                    ))));
                }
                Binding::Virtual(vb) => {
                    return Ok(EvalValue::One(Cow::Owned(Binding::Literal(
                        crate::view::read_path_in(&cx.env, &vb.value, path),
                    ))));
                }
                _ => {}
            }
            let Some(id) = binding.element() else {
                return Ok(EvalValue::One(Cow::Borrowed(&NULL_BINDING)));
            };
            let Some(view) = cx.cached_view(id) else {
                return Ok(EvalValue::One(Cow::Borrowed(&NULL_BINDING)));
            };
            EvalValue::One(Cow::Owned(Binding::Literal(crate::view::read_path_in(
                &cx.env, &view, path,
            ))))
        }
        PreparedOperand::List(items) => {
            let mut values = Vec::with_capacity(items.len());
            for item in items {
                match eval_prepared_operand(cx, row, item)? {
                    EvalValue::One(value) => values.push(value.into_owned()),
                    EvalValue::List(nested) => values.extend(nested.iter().cloned()),
                }
            }
            EvalValue::List(Cow::Owned(values))
        }
        PreparedOperand::Negate(inner) => match eval_prepared_operand(cx, row, inner)? {
            EvalValue::One(binding) => EvalValue::One(Cow::Owned(negate_binding(&binding)?)),
            EvalValue::List(_) => {
                return Err(KipError::type_mismatch(
                    "unary minus requires a numeric operand",
                ));
            }
        },
    })
}

fn operand_inner(
    cx: &Context<'_>,
    solutions: &Solutions,
    row: &[Binding],
    operand: &FilterOperand,
    depth: usize,
) -> Result<Value, KipError> {
    check_depth(depth)?;
    Ok(match operand {
        FilterOperand::Literal(literal) => {
            Value::One(Binding::Literal(Json::from(literal.clone())))
        }
        FilterOperand::Param(name) => Value::One(Binding::Literal(cx.param_ref(name)?)),
        FilterOperand::Variable(path) => {
            let binding = solutions
                .get(row, &path.var)
                .cloned()
                .unwrap_or(Binding::Null);
            if path.path.is_empty() {
                return Ok(Value::One(binding));
            }
            match &binding {
                Binding::Literal(value) => {
                    return Ok(Value::One(Binding::Literal(crate::view::read_path_in(
                        &cx.env, value, &path.path,
                    ))));
                }
                Binding::Virtual(vb) => {
                    return Ok(Value::One(Binding::Literal(crate::view::read_path_in(
                        &cx.env, &vb.value, &path.path,
                    ))));
                }
                _ => {}
            }
            let Some(id) = binding.element() else {
                return Ok(Value::One(Binding::Null));
            };
            let Some(view) = cx.cached_view(id) else {
                return Ok(Value::One(Binding::Null));
            };
            Value::One(Binding::Literal(crate::view::read_path_in(
                &cx.env, &view, &path.path,
            )))
        }
        FilterOperand::List(items) => {
            let mut values = Vec::new();
            for item in items {
                match operand_inner(cx, solutions, row, item, depth + 1)? {
                    Value::One(value) => values.push(value),
                    Value::List(mut nested) => values.append(&mut nested),
                }
            }
            Value::List(values)
        }
        FilterOperand::Negate(inner) => {
            match operand_inner(cx, solutions, row, inner, depth + 1)? {
                Value::One(binding) => Value::One(negate_binding(&binding)?),
                Value::List(_) => {
                    return Err(KipError::type_mismatch(
                        "unary minus requires a numeric operand",
                    ));
                }
            }
        }
    })
}

/// Whether a binding carries no value.
///
/// Two spellings reach the same state and both have to answer yes. `Null` is an
/// unbound variable — what `OPTIONAL` pads a row with. `Literal(Json::Null)` is
/// what reading a dot path off an element produces when the member is absent,
/// because §24 is open-world: "this Concept has no `last_metabolized_at`" is an
/// answer, not a failure. Matching only the first would make `IS_NULL` over a
/// dot path permanently false — which is the one question the open-world read
/// exists to let a caller ask.
fn is_null(binding: &Binding) -> bool {
    matches!(binding, Binding::Null | Binding::Literal(Json::Null))
}

#[inline]
fn is_composite(binding: &Binding) -> bool {
    match binding {
        Binding::Literal(v) => v.is_array() || v.is_object(),
        Binding::Virtual(vb) => vb.value.is_array() || vb.value.is_object(),
        _ => false,
    }
}

#[inline]
fn is_array(binding: &Binding) -> bool {
    match binding {
        Binding::Literal(v) => v.is_array(),
        Binding::Virtual(vb) => vb.value.is_array(),
        _ => false,
    }
}

#[inline]
fn is_string(binding: &Binding) -> bool {
    match binding {
        Binding::Literal(Json::String(_)) | Binding::Symbol(_) | Binding::Element(_) => true,
        Binding::Virtual(vb) => vb.value.is_string(),
        _ => false,
    }
}

#[inline]
fn as_str_cow(binding: &Binding) -> Option<Cow<'_, str>> {
    match binding {
        Binding::Literal(Json::String(s)) | Binding::Symbol(s) => Some(Cow::Borrowed(s.as_str())),
        Binding::Element(id) => Some(Cow::Owned(id.to_string())),
        Binding::Virtual(vb) => vb.value.as_str().map(Cow::Borrowed),
        _ => None,
    }
}

#[inline]
fn as_number(binding: &Binding) -> Option<&serde_json::Number> {
    match binding {
        Binding::Literal(Json::Number(n)) => Some(n),
        Binding::Virtual(vb) => match &vb.value {
            Json::Number(n) => Some(n),
            _ => None,
        },
        _ => None,
    }
}

#[inline]
fn as_bool(binding: &Binding) -> Option<bool> {
    match binding {
        Binding::Literal(Json::Bool(v)) => Some(*v),
        Binding::Virtual(vb) => vb.value.as_bool(),
        _ => None,
    }
}

/// Typed comparison.
///
/// Returns `false` rather than an error when the operands are of unlike types:
/// two things that cannot be ordered are simply not in that order, and the row
/// is filtered out. Erroring would make one badly-typed row fail a whole query
/// that is otherwise answerable.
fn compare(left: &Binding, right: &Binding, operator: ComparisonOperator) -> bool {
    if is_null(left) || is_null(right) {
        // An unbound variable has no value to compare, so only an explicit
        // `IS_NULL` can ask about it.
        return false;
    }
    match operator {
        ComparisonOperator::Equal => left == right,
        ComparisonOperator::NotEqual => left != right,
        _ => {
            let ordering = if let (Some(x), Some(y)) = (as_number(left), as_number(right)) {
                x.as_f64()
                    .zip(y.as_f64())
                    .and_then(|(x, y)| x.partial_cmp(&y))
            } else if let (Some(x), Some(y)) = (as_str_cow(left), as_str_cow(right)) {
                Some(crate::term::cmp_nfc(&x, &y))
            } else if let (Some(x), Some(y)) = (as_bool(left), as_bool(right)) {
                Some(x.cmp(&y))
            } else {
                None
            };
            match ordering {
                None => false,
                Some(ordering) => match operator {
                    ComparisonOperator::LessThan => ordering.is_lt(),
                    ComparisonOperator::LessEqual => ordering.is_le(),
                    ComparisonOperator::GreaterThan => ordering.is_gt(),
                    ComparisonOperator::GreaterEqual => ordering.is_ge(),
                    _ => unreachable!("equality handled above"),
                },
            }
        }
    }
}

fn arity(func: FilterFunction, count: usize) -> Result<(), KipError> {
    if func.arity().contains(&count) {
        Ok(())
    } else {
        Err(KipError::invalid_syntax(format!(
            "invalid {func:?} argument count: {count}"
        )))
    }
}

fn nullable_call(func: FilterFunction, args: &[Value]) -> Result<Option<bool>, KipError> {
    let borrowed: Vec<EvalValue<'_>> = args
        .iter()
        .map(|arg| match arg {
            Value::One(b) => EvalValue::One(Cow::Borrowed(b)),
            Value::List(items) => EvalValue::List(Cow::Borrowed(items)),
        })
        .collect();
    nullable_call_eval(func, &borrowed, None)
}

fn nullable_call_eval(
    func: FilterFunction,
    args: &[EvalValue<'_>],
    precompiled_regex: Option<&Result<regex::Regex, KipError>>,
) -> Result<Option<bool>, KipError> {
    arity(func, args.len())?;
    if matches!(
        func,
        FilterFunction::Contains
            | FilterFunction::StartsWith
            | FilterFunction::EndsWith
            | FilterFunction::Regex
            | FilterFunction::In
    ) && args
        .iter()
        .any(|arg| matches!(arg, EvalValue::One(value) if is_null(value)))
    {
        return Ok(None);
    }
    let result = call_eval(func, args, precompiled_regex)?;
    if func == FilterFunction::In && !result {
        let unknown_member = match args.get(1) {
            Some(EvalValue::List(values)) => values.iter().any(is_null),
            Some(EvalValue::One(binding)) => match binding.as_ref() {
                Binding::Literal(Json::Array(values)) => values.iter().any(Json::is_null),
                _ => false,
            },
            _ => false,
        };
        if unknown_member {
            return Ok(None);
        }
    }
    Ok(Some(result))
}

fn compiled_regex(pattern: &str) -> Result<regex::Regex, KipError> {
    if pattern.len() > MAX_REGEX_PATTERN_BYTES {
        return Err(KipError::resource_exhausted(format!(
            "REGEX pattern exceeds maximum length of {MAX_REGEX_PATTERN_BYTES} bytes"
        )));
    }
    {
        let mut cache = REGEX_CACHE.lock().unwrap_or_else(|err| err.into_inner());
        if let Some(regex) = cache.get(pattern) {
            return Ok(regex);
        }
    }
    let regex = regex::RegexBuilder::new(pattern)
        .size_limit(REGEX_SIZE_LIMIT)
        .dfa_size_limit(REGEX_DFA_SIZE_LIMIT)
        .build()
        .map_err(|err| {
            KipError::invalid_syntax(format!("REGEX pattern {pattern:?} is invalid: {err}"))
        })?;
    let mut cache = REGEX_CACHE.lock().unwrap_or_else(|err| err.into_inner());
    cache.insert(pattern.to_string(), regex.clone());
    Ok(regex)
}

/// Check command/parameter-determined errors before reading any solutions.
pub fn validate_expression(
    cx: &Context<'_>,
    expression: &FilterExpression,
) -> Result<(), KipError> {
    validate_expression_inner(cx, expression, 0)
}

fn validate_expression_inner(
    cx: &Context<'_>,
    expression: &FilterExpression,
    depth: usize,
) -> Result<(), KipError> {
    fn static_operand(
        cx: &Context<'_>,
        arg: &FilterOperand,
        depth: usize,
    ) -> Result<Option<Value>, KipError> {
        check_depth(depth)?;
        match arg {
            FilterOperand::Variable(_) => Ok(None),
            FilterOperand::List(items) => {
                let mut values = Vec::new();
                let mut complete = true;
                for item in items {
                    match static_operand(cx, item, depth + 1)? {
                        Some(Value::One(value)) => values.push(value),
                        Some(Value::List(_)) => {
                            return Err(KipError::type_mismatch(
                                "IN requires a flat candidate list",
                            ));
                        }
                        None => complete = false,
                    }
                }
                Ok(complete.then_some(Value::List(values)))
            }
            FilterOperand::Negate(inner) => {
                if static_operand(cx, inner, depth + 1)?.is_none() {
                    return Ok(None);
                }
                operand_inner(cx, &Solutions::unit(), &[], arg, depth).map(Some)
            }
            _ => operand_inner(cx, &Solutions::unit(), &[], arg, depth).map(Some),
        }
    }
    check_depth(depth)?;
    match expression {
        FilterExpression::Not(inner) => validate_expression_inner(cx, inner, depth + 1),
        FilterExpression::Logical { left, right, .. } => {
            validate_expression_inner(cx, left, depth + 1)?;
            validate_expression_inner(cx, right, depth + 1)
        }
        FilterExpression::Comparison {
            left,
            right,
            operator,
        } => {
            let values = (
                static_operand(cx, left, depth + 1)?,
                static_operand(cx, right, depth + 1)?,
            );
            for value in [&values.0, &values.1].into_iter().flatten() {
                if matches!(value, Value::List(_))
                    || matches!(value, Value::One(binding) if is_composite(binding))
                {
                    return Err(KipError::type_mismatch(
                        "FILTER comparisons require scalar operands",
                    ));
                }
            }
            if let (Some(Value::One(left)), Some(Value::One(right))) = values {
                compare(&left, &right, *operator);
            }
            Ok(())
        }
        FilterExpression::Function { func, args } => {
            arity(*func, args.len())?;
            let values = args
                .iter()
                .map(|arg| static_operand(cx, arg, depth + 1))
                .collect::<Result<Vec<_>, _>>()?;
            if matches!(
                func,
                FilterFunction::Contains
                    | FilterFunction::StartsWith
                    | FilterFunction::EndsWith
                    | FilterFunction::Regex
            ) {
                for value in values.iter().flatten() {
                    match value {
                        Value::One(value) if is_null(value) || is_string(value) => {}
                        _ => {
                            return Err(KipError::type_mismatch(
                                "string tests require string operands",
                            ));
                        }
                    }
                }
            }
            if *func == FilterFunction::In
                && let Some(Some(Value::One(value))) = values.get(1)
                && !is_null(value)
                && !is_array(value)
            {
                return Err(KipError::type_mismatch(
                    "IN requires a candidate list as its second argument",
                ));
            }
            if matches!(func, FilterFunction::IsKind | FilterFunction::LiteralType)
                && let Some(Some(value)) = values.get(1)
                && !matches!(value, Value::One(binding) if is_string(binding))
            {
                return Err(KipError::type_mismatch(format!(
                    "{func:?} requires a string as its second argument"
                )));
            }
            if *func == FilterFunction::Regex
                && let Some(Some(Value::One(binding))) = values.get(1)
                && let Some(pattern) = as_str_cow(binding)
            {
                compiled_regex(&pattern)?;
            }
            if let Some(values) = values.into_iter().collect::<Option<Vec<_>>>() {
                nullable_call(*func, &values)?;
            }
            Ok(())
        }
    }
}

#[cfg(test)]
fn call(func: FilterFunction, args: &[Value]) -> Result<bool, KipError> {
    let borrowed: Vec<EvalValue<'_>> = args
        .iter()
        .map(|arg| match arg {
            Value::One(b) => EvalValue::One(Cow::Borrowed(b)),
            Value::List(items) => EvalValue::List(Cow::Borrowed(items)),
        })
        .collect();
    call_eval(func, &borrowed, None)
}

fn call_eval(
    func: FilterFunction,
    args: &[EvalValue<'_>],
    precompiled_regex: Option<&Result<regex::Regex, KipError>>,
) -> Result<bool, KipError> {
    arity(func, args.len())?;
    let single = |index: usize| -> Result<&Binding, KipError> {
        match args.get(index) {
            Some(EvalValue::One(binding)) => Ok(binding.as_ref()),
            _ => Err(KipError::type_mismatch(format!(
                "{func:?} takes single values in position {}",
                index + 1
            ))),
        }
    };
    let text = |index: usize| -> Result<Cow<'_, str>, KipError> {
        let binding = single(index)?;
        as_str_cow(binding).ok_or_else(|| {
            KipError::type_mismatch(format!(
                "{func:?} requires a string, got {}",
                binding.to_json()
            ))
        })
    };

    Ok(match func {
        FilterFunction::IsNull => is_null(single(0)?),
        FilterFunction::IsNotNull => !is_null(single(0)?),
        FilterFunction::IsElement => single(0)?.is_element(),
        FilterFunction::IsLiteral => single(0)?.is_literal(),
        FilterFunction::IsKind => {
            let expected = text(1)?;
            single(0)?
                .kind()
                .is_some_and(|kind| kind_name(kind).eq_ignore_ascii_case(&expected))
        }
        FilterFunction::LiteralType => {
            // Registered as a function rather than an operator, and it answers
            // a question about representation: what datatype family a value is.
            let expected = if args.len() == 2 {
                text(1)?
            } else {
                Cow::Borrowed("")
            };
            let actual = literal_type(single(0)?);
            if expected.is_empty() {
                !actual.is_empty()
            } else {
                actual == expected.as_ref()
            }
        }
        FilterFunction::Contains => text(0)?.contains(text(1)?.as_ref()),
        FilterFunction::StartsWith => text(0)?.starts_with(text(1)?.as_ref()),
        FilterFunction::EndsWith => text(0)?.ends_with(text(1)?.as_ref()),
        FilterFunction::Regex => {
            let haystack = text(0)?;
            match precompiled_regex {
                Some(Ok(re)) => re.is_match(&haystack),
                Some(Err(err)) => return Err(err.clone()),
                None => compiled_regex(&text(1)?)?.is_match(&haystack),
            }
        }
        FilterFunction::In => {
            let needle = single(0)?;
            if is_null(needle) {
                return Ok(false);
            }
            match args.get(1) {
                Some(EvalValue::List(items)) => {
                    items.iter().any(|item| !is_null(item) && item == needle)
                }
                Some(EvalValue::One(binding)) => match binding.as_ref() {
                    Binding::Literal(Json::Array(items)) => match needle {
                        Binding::Literal(needle_json) => items
                            .iter()
                            .any(|item| !item.is_null() && json_canonical_eq(item, needle_json)),
                        _ => false,
                    },
                    _ => {
                        return Err(KipError::type_mismatch(
                            "IN requires a candidate list as its second argument",
                        ));
                    }
                },
                _ => {
                    return Err(KipError::type_mismatch(
                        "IN requires a candidate list as its second argument",
                    ));
                }
            }
        }
    })
}

fn kind_name(kind: anda_kip::ElementKind) -> &'static str {
    match kind {
        anda_kip::ElementKind::Concept => "Concept",
        anda_kip::ElementKind::Proposition => "Proposition",
        anda_kip::ElementKind::Assertion => "Assertion",
        anda_kip::ElementKind::Evidence => "Evidence",
        anda_kip::ElementKind::Activity => "Activity",
    }
}

fn literal_type(binding: &Binding) -> &'static str {
    match binding {
        Binding::Literal(Json::String(_)) => crate::term::DT_STRING,
        Binding::Literal(Json::Number(_)) => crate::term::DT_NUMBER,
        Binding::Literal(Json::Bool(_)) => crate::term::DT_BOOLEAN,
        Binding::Literal(Json::Null) => crate::term::DT_NULL,
        _ => "",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anda_kip::Number;

    fn number(value: f64) -> Binding {
        Binding::Literal(Json::Number(Number::from_f64(value).unwrap()))
    }

    fn text(value: &str) -> Binding {
        Binding::Literal(Json::from(value))
    }

    #[test]
    fn unlike_types_are_not_ordered() {
        // Ordering a string against a number would invent an answer out of
        // representation rather than out of meaning.
        assert!(!compare(
            &text("2"),
            &number(10.0),
            ComparisonOperator::LessThan
        ));
        assert!(!compare(
            &number(10.0),
            &text("2"),
            ComparisonOperator::GreaterThan
        ));
        // Equality across types is simply false, which is well-defined.
        assert!(compare(
            &text("2"),
            &number(2.0),
            ComparisonOperator::NotEqual
        ));
    }

    #[test]
    fn an_unbound_variable_compares_to_nothing() {
        for operator in [
            ComparisonOperator::Equal,
            ComparisonOperator::NotEqual,
            ComparisonOperator::LessThan,
            ComparisonOperator::GreaterEqual,
        ] {
            assert!(
                !compare(&Binding::Null, &number(1.0), operator),
                "{operator:?} should not decide against an unbound variable"
            );
        }
    }

    #[test]
    fn an_absent_member_is_null_to_a_filter() {
        // Reading a dot path off an element yields `Literal(Json::Null)` for a
        // member the element does not carry, not the `Null` an unbound
        // variable gets. Both mean "no value", and a sweep that asks
        // `IS_NULL(?c.facets["MnemonicState"].last_metabolized_at)` — "never
        // metabolized" — is asking about exactly this one.
        let absent = Binding::Literal(Json::Null);
        assert!(
            call(FilterFunction::IsNull, &[Value::One(absent.clone())]).unwrap(),
            "an absent member must read as null"
        );
        assert!(!call(FilterFunction::IsNotNull, &[Value::One(absent.clone())]).unwrap());
        // And it still compares to nothing, so it cannot slip through an
        // ordering test either.
        for operator in [
            ComparisonOperator::Equal,
            ComparisonOperator::NotEqual,
            ComparisonOperator::LessThan,
        ] {
            assert!(!compare(
                &absent,
                &text("2026-01-01T00:00:00.000Z"),
                operator
            ));
        }
    }

    #[test]
    fn numbers_order_by_value_and_strings_by_code_point() {
        assert!(compare(
            &number(2.0),
            &number(10.0),
            ComparisonOperator::LessThan
        ));
        assert!(compare(
            &text("a"),
            &text("b"),
            ComparisonOperator::LessThan
        ));
        assert!(compare(
            &number(1.0),
            &number(1.0),
            ComparisonOperator::LessEqual
        ));
    }

    #[test]
    fn is_element_and_is_literal_ask_different_questions() {
        let element =
            Binding::Element(crate::id::ElementId::new(anda_kip::ElementKind::Concept, 1));
        let looks_the_same = text("C-1");
        assert!(call(FilterFunction::IsElement, &[Value::One(element.clone())]).unwrap());
        assert!(
            !call(
                FilterFunction::IsElement,
                &[Value::One(looks_the_same.clone())]
            )
            .unwrap()
        );
        assert!(call(FilterFunction::IsLiteral, &[Value::One(looks_the_same)]).unwrap());
        assert!(
            call(
                FilterFunction::IsKind,
                &[Value::One(element), Value::One(text("Concept"))]
            )
            .unwrap()
        );
    }

    #[test]
    fn in_is_membership_over_a_bracketed_list() {
        let args = [
            Value::One(number(2.0)),
            Value::List(vec![number(1.0), number(2.0)]),
        ];
        assert!(call(FilterFunction::In, &args).unwrap());
        let missing = [
            Value::One(number(9.0)),
            Value::List(vec![number(1.0), number(2.0)]),
        ];
        assert!(!call(FilterFunction::In, &missing).unwrap());
    }

    #[test]
    fn an_invalid_regex_is_reported_rather_than_treated_as_no_match() {
        let args = [Value::One(text("abc")), Value::One(text("("))];
        let err = call(FilterFunction::Regex, &args).unwrap_err();
        assert_eq!(err.name(), "InvalidSyntax");
    }

    #[test]
    fn nfc_ordering_agrees_with_equality_and_regex_pattern_is_bounded() {
        let nfc = text("é");
        let nfd = text("e\u{301}");
        assert!(compare(&nfc, &nfd, ComparisonOperator::Equal));
        assert!(compare(&nfc, &nfd, ComparisonOperator::LessEqual));
        assert!(compare(&nfc, &nfd, ComparisonOperator::GreaterEqual));
        assert!(!compare(&nfc, &nfd, ComparisonOperator::LessThan));
        assert!(!compare(&nfc, &nfd, ComparisonOperator::GreaterThan));

        let huge = "a".repeat(MAX_REGEX_PATTERN_BYTES + 1);
        let err = compiled_regex(&huge).unwrap_err();
        assert_eq!(err.code, anda_kip::KipErrorCode::ResourceExhausted);
    }
}
