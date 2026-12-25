//! The rules the three KIP 2.0 grammars share.
//!
//! Two rules deliberately diverge between the surfaces, and both divergences
//! are owned by KQL (see the EBNF preambles):
//!
//! - `proposition_tuple` admits raw predicate *paths* in KQL, but only an exact
//!   `predicate_atom` in KML and META;
//! - `where_clause` admits `BELIEF` / `BELIEF SLOT` in KQL only — a virtual
//!   Projection can never be a mutation target or an export selector.
//!
//! Both are threaded through as [`Flavor`] rather than duplicated, so the rest
//! of the shared grammar has exactly one definition.

use super::MAX_KIP_NESTING_DEPTH;
use super::lexer::{
    Parsed, SyntaxError, TrailingComma, at_boundary, block, eat, eat_one_of, expecting, fail,
    first, identifier, list, literal, map, number, opt_after, quoted_string, stopped, symbol,
    trivia,
};
use crate::ast::{
    Assignments, BeliefTarget, BoundObject, BoundValue, ComparisonOperator, DotPathVar, ElementRef,
    FilterExpression, FilterFunction, FilterOperand, HopRange, KipValue, LogicalOperator,
    MatchValue, MutationValue, Number, ObjectMatcher, PathStep, PredAtom, PredPathAtom, PredTerm,
    PropositionMatcher, PropositionTriple, Scalar, SearchPattern, SearchTarget, SymbolRef, Term,
    UpdateExpr, UpdateFunction, WhereClause,
};

/// Which surface a shared rule is being parsed for.
///
/// The two reviewed divergences travel together: only KQL walks raw predicate
/// paths, and only KQL projects belief.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Flavor {
    /// KQL — raw predicate paths and BELIEF patterns are admitted.
    Kql,
    /// KML and META — exact predicates only, no BELIEF.
    Exact,
}

impl Flavor {
    fn raw_paths(self) -> bool {
        matches!(self, Flavor::Kql)
    }
}

/// Engine-owned state no cognitive mutation may write (Spec §6.3, §2.11).
///
/// Checked on every assignment, not only on `UPDATE`: author content that could
/// rewrite engine truth or its own authority is exactly what "external
/// cognition cannot self-escalate authority" forbids.
///
/// These are top-level field names. The members inside `_system` are
/// [`crate::types::PROTECTED_SYSTEM_FIELDS`]; nothing may write either, but
/// only this list is reachable from a command's syntax.
pub(crate) const PROTECTED_FIELDS: &[&str] = &[
    "_system",
    "governance",
    "space_id",
    "space_seq",
    "merged_into",
];

/// True when a mutation may not write this field name.
pub(crate) fn is_protected_field(name: &str) -> bool {
    PROTECTED_FIELDS.contains(&name)
}

/// The refusal for an assignment to a [`PROTECTED_FIELDS`] name. A parser
/// context is a static string, so the list is spelled out; a test holds it to
/// the constant.
const PROTECTED_FIELD_MESSAGE: &str = "a writable field: _system, governance, space_id, space_seq and merged_into are \
     engine-maintained";

/// How a key block breaks the rule that every key means one thing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum KeyFault {
    /// The key repeats an earlier one. Spec §70.2 rejects it rather than
    /// letting the last write win, which would swallow a generation slip.
    Duplicate,
    /// The key names engine-owned state.
    Protected,
}

/// The first key, by position, that breaks the rule. `writable` blocks —
/// assignments and removals — also refuse the engine-owned field names.
///
/// One definition for the text parser and the transported-AST checks, so the
/// two channels cannot disagree about which blocks are well-formed.
pub(crate) fn key_fault<'k>(
    keys: impl IntoIterator<Item = &'k str>,
    writable: bool,
) -> Option<(usize, KeyFault)> {
    let mut seen = std::collections::HashSet::new();
    keys.into_iter().enumerate().find_map(|(index, key)| {
        if writable && is_protected_field(key) {
            Some((index, KeyFault::Protected))
        } else if !seen.insert(key) {
            Some((index, KeyFault::Duplicate))
        } else {
            None
        }
    })
}

// ---------------------------------------------------------------------------
// Atoms
// ---------------------------------------------------------------------------

/// `variable = "?", identifier` — returns the bare name, without the sigil.
pub(crate) fn variable(input: &str) -> Parsed<'_, String> {
    match input.strip_prefix('?') {
        Some(name) => map(identifier(name), str::to_string),
        None => fail(input, "a variable such as ?name"),
    }
}

/// `parameter = ":", identifier` — returns the bare name, without the sigil.
pub(crate) fn parameter(input: &str) -> Parsed<'_, String> {
    match input.strip_prefix(':') {
        Some(name) => map(identifier(name), str::to_string),
        None => fail(input, "a parameter such as :name"),
    }
}

/// `field_name = identifier | string_literal`
pub(crate) fn field_name(input: &str) -> Parsed<'_, String> {
    match first(input) {
        b'"' => quoted_string(input),
        _ => expecting(
            "a field name",
            input,
            map(identifier(input), str::to_string),
        ),
    }
}

/// `scalar_value` / `scalar_or_parameter` / `meta_value` = `parameter | literal`
pub(crate) fn scalar(input: &str) -> Parsed<'_, Scalar> {
    match first(input) {
        b':' => map(parameter(input), Scalar::Param),
        _ => map(literal(input, "a literal or a :parameter"), Scalar::Literal),
    }
}

/// `schema_symbol = string_literal | parameter`
pub(crate) fn symbol_ref(input: &str) -> Parsed<'_, SymbolRef> {
    match first(input) {
        b'"' => map(quoted_string(input), SymbolRef::Name),
        b':' => map(parameter(input), SymbolRef::Param),
        _ => fail(input, "a quoted schema symbol or a :parameter"),
    }
}

/// `target_ref = variable | parameter | string_literal`
pub(crate) fn element_ref(input: &str) -> Parsed<'_, ElementRef> {
    match first(input) {
        b'?' => map(variable(input), ElementRef::Handle),
        b':' => map(parameter(input), ElementRef::Param),
        b'"' => map(quoted_string(input), ElementRef::Id),
        _ => fail(input, "a ?handle, a :parameter or a quoted element id"),
    }
}

/// `field_access = variable, { field_step }`, whose steps are glued to it.
pub(crate) fn dot_path_var(input: &str) -> Parsed<'_, DotPathVar> {
    let (mut rest, var) = variable(input)?;
    let mut path = Vec::new();
    loop {
        if let Some(name) = rest.strip_prefix('.') {
            let (next, name) = expecting("a field name after `.`", name, identifier(name))?;
            path.push(PathStep::Field(name.to_string()));
            rest = next;
        } else if let Some(key) = rest.strip_prefix('[') {
            let (next, key) = quoted_string(trivia(key))?;
            path.push(PathStep::Key(key));
            // Not `symbol`: white space after the step would let a separate
            // `[list]` be read as one more of them.
            rest = match trivia(next).strip_prefix(']') {
                Some(next) => next,
                None => return fail(trivia(next), "`]` after the quoted key"),
            };
        } else {
            return Ok((rest, DotPathVar { var, path }));
        }
    }
}

/// The name and the `(` of a function call, when one comes next.
fn call(input: &str) -> Option<(&str, &str)> {
    let (rest, name) = identifier(input).ok()?;
    let arguments = trivia(rest);
    arguments.starts_with('(').then_some((arguments, name))
}

/// Looks a registered function name up, ASCII case-insensitively and without
/// allocating: function names are keywords, and keywords are case-insensitive.
pub(crate) fn named<T: Copy>(table: &[(&str, T)], name: &str) -> Option<T> {
    table
        .iter()
        .find(|(spelling, _)| spelling.eq_ignore_ascii_case(name))
        .map(|(_, value)| *value)
}

// ---------------------------------------------------------------------------
// Keyed blocks
// ---------------------------------------------------------------------------

/// `"{" [ field_name ":" value { "," field_name ":" value } ] "}"`
///
/// No key repeats, and a `writable` block names no engine-owned field — not
/// only inside `UPDATE`, but wherever a block assigns.
fn members<'a, T>(
    input: &'a str,
    writable: bool,
    value: impl Fn(&'a str) -> Parsed<'a, T>,
) -> Parsed<'a, Vec<(String, T)>> {
    let (rest, members) = list(input, ('{', '}'), TrailingComma::Allowed, |at| {
        let (rest, name) = field_name(at)?;
        let (rest, ()) = symbol(rest, ':')?;
        let (rest, value) = value(rest)?;
        Ok((rest, (at, (name, value))))
    })?;
    check_keys(
        members.iter().map(|(at, (name, _))| (*at, name.as_str())),
        writable,
    )?;
    Ok((
        rest,
        members.into_iter().map(|(_, member)| member).collect(),
    ))
}

/// Refuses the first key that breaks a block's rule, where it is written.
fn check_keys<'a, 'k>(
    keys: impl Iterator<Item = (&'a str, &'k str)> + Clone,
    writable: bool,
) -> Result<(), SyntaxError<'a>> {
    let Some((index, fault)) = key_fault(keys.clone().map(|(_, name)| name), writable) else {
        return Ok(());
    };
    let at = keys.map(|(at, _)| at).nth(index).unwrap_or_default();
    Err(stopped(
        at,
        match fault {
            KeyFault::Protected => PROTECTED_FIELD_MESSAGE,
            KeyFault::Duplicate => "a key that this block does not already hold (keys are unique)",
        },
    ))
}

/// `assignment_object = "{" [ assignment_member { "," assignment_member } ] "}"`
pub(crate) fn assignments(input: &str) -> Parsed<'_, Assignments> {
    members(input, true, mutation_value)
}

/// `unset_field_set = "{" [ unset_field { "," unset_field } ] "}"`
pub(crate) fn unset_field_set(input: &str) -> Parsed<'_, Vec<String>> {
    let (rest, fields) = list(input, ('{', '}'), TrailingComma::Allowed, |at| {
        map(field_name(at), |name| (at, name))
    })?;
    check_keys(fields.iter().map(|(at, name)| (*at, name.as_str())), true)?;
    Ok((rest, fields.into_iter().map(|(_, name)| name).collect()))
}

/// `object_literal` in a position that wants a keyed block, e.g. `WITH {...}`.
pub(crate) fn bound_object(input: &str) -> Parsed<'_, BoundObject> {
    map(members(input, false, bound_value), |members| {
        members.into_iter().collect()
    })
}

/// `object_pattern = "{" [ pattern_member { "," pattern_member } ] "}"`
pub(crate) fn object_matcher(input: &str, flavor: Flavor) -> Parsed<'_, ObjectMatcher> {
    map(
        members(input, false, |i| match_value(i, flavor)),
        |members| members.into_iter().collect(),
    )
}

// ---------------------------------------------------------------------------
// Predicates
// ---------------------------------------------------------------------------

/// `predicate_atom = string_literal | parameter | variable`
pub(crate) fn pred_atom(input: &str) -> Parsed<'_, PredAtom> {
    match first(input) {
        b'"' => map(quoted_string(input), PredAtom::Literal),
        b':' => map(parameter(input), PredAtom::Param),
        b'?' => map(variable(input), PredAtom::Variable),
        _ => fail(input, "a quoted predicate, a :parameter or a ?variable"),
    }
}

/// `path_quantifier = "{" unsigned [ "," [ unsigned ] ] "}"`
fn path_quantifier(input: &str) -> Parsed<'_, HopRange> {
    let (input, ()) = symbol(input, '{')?;
    let (rest, min) = unsigned_integer(input)?;
    let rest = trivia(rest);
    let (rest, max) = match rest.strip_prefix(',').map(trivia) {
        None => (rest, Some(min)),
        Some(open) if open.starts_with('}') => (open, None),
        Some(bounded) => map(unsigned_integer(bounded), Some)?,
    };
    if max.is_some_and(|max| max < min) {
        return fail(
            input,
            "a hop quantifier whose maximum is at least its minimum",
        );
    }
    let (rest, ()) = symbol(rest, '}')?;
    Ok((rest, HopRange { min, max }))
}

fn unsigned_integer(input: &str) -> Parsed<'_, u32> {
    match number(input) {
        Ok((rest, hops)) if hops.as_u64().is_some_and(|n| n <= u64::from(u32::MAX)) => {
            Ok((rest, hops.as_u64().unwrap_or_default() as u32))
        }
        _ => fail(input, "a non-negative whole number of hops"),
    }
}

/// `raw_predicate_expression = predicate_path_atom { "|" predicate_path_atom }`
///
/// Collapses to [`PredTerm::Atom`] when a single unquantified atom was written,
/// which is the only shape KML and META accept.
fn predicate_term(input: &str, flavor: Flavor) -> Parsed<'_, PredTerm> {
    if !flavor.raw_paths() {
        return map(pred_atom(input), PredTerm::Atom);
    }
    let mut atoms = Vec::new();
    let mut input = input;
    loop {
        let (mut rest, predicate) = pred_atom(input)?;
        let mut hops = None;
        // A quantifier is glued to its predicate.
        if rest.starts_with('{') {
            let (next, range) = path_quantifier(rest)?;
            rest = next;
            hops = Some(range);
        }
        if let Some(next) = trivia(rest).strip_prefix('|') {
            atoms.push(PredPathAtom { predicate, hops });
            input = trivia(next);
        } else if atoms.is_empty() && hops.is_none() {
            return Ok((rest, PredTerm::Atom(predicate)));
        } else {
            atoms.push(PredPathAtom { predicate, hops });
            return Ok((rest, PredTerm::Path(atoms)));
        }
    }
}

// ---------------------------------------------------------------------------
// Proposition expressions, terms and matchers
// ---------------------------------------------------------------------------

/// The `id:` head of the identity spelling of a Proposition expression.
///
/// `id` is spelled lowercase: it is an ordinary identifier in the grammar, not a
/// protocol keyword, so unlike keywords it is case-sensitive.
fn id_key(input: &str) -> Option<&str> {
    let rest = input.strip_prefix("id").filter(|rest| at_boundary(rest))?;
    trivia(rest).strip_prefix(':').map(trivia)
}

/// `proposition_tuple = "(" term "," predicate "," term ")" | "(" "id" ":" scalar ")"`
pub(crate) fn proposition_matcher(input: &str, flavor: Flavor) -> Parsed<'_, PropositionMatcher> {
    let (input, ()) = symbol(input, '(')?;

    // `(id: ...)` and `(subject, ...)` are told apart by the literal `id:`.
    if let Some(input) = id_key(input) {
        let (input, id) = scalar(input)?;
        let (input, ()) = symbol(input, ')')?;
        return Ok((input, PropositionMatcher::Id(id)));
    }

    let (input, subject) = proposition_subject(input, flavor)?;
    let (input, ()) = symbol(input, ',')?;
    let (input, predicate) = predicate_term(input, flavor)?;
    let (input, ()) = symbol(input, ',')?;
    let (input, object) = term(input, flavor)?;
    let (input, ()) = symbol(input, ')')?;
    Ok((
        input,
        PropositionMatcher::Tuple(PropositionTriple {
            subject,
            predicate,
            object,
        }),
    ))
}

/// `term = variable | parameter | literal | object_pattern | proposition_tuple`
pub(crate) fn term(input: &str, flavor: Flavor) -> Parsed<'_, Term> {
    match first(input) {
        b'?' => map(variable(input), Term::Variable),
        b':' => map(parameter(input), Term::Param),
        b'{' => map(object_matcher(input, flavor), Term::Match),
        b'(' => map(proposition_matcher(input, flavor), |matcher| {
            Term::Proposition(Box::new(matcher))
        }),
        _ => map(
            literal(
                input,
                "a term: a ?variable, a :parameter, a literal, an {object pattern} or a (subject, \
             predicate, object) tuple",
            ),
            Term::Literal,
        ),
    }
}

/// A Proposition subject is always an Element reference, never a Literal.
pub(crate) fn proposition_subject(input: &str, flavor: Flavor) -> Parsed<'_, Term> {
    match term(input, flavor)? {
        (_, Term::Literal(_)) => fail(
            input,
            "a Proposition subject that is a local Element reference, never a Literal",
        ),
        subject => Ok(subject),
    }
}

/// `pattern_value = variable | parameter | literal | array_pattern | object_pattern | proposition_tuple`
fn match_value(input: &str, flavor: Flavor) -> Parsed<'_, MatchValue> {
    match first(input) {
        b'?' => map(variable(input), MatchValue::Variable),
        b':' => map(parameter(input), MatchValue::Param),
        b'[' => map(
            list(input, ('[', ']'), TrailingComma::Allowed, |i| {
                match_value(i, flavor)
            }),
            MatchValue::Array,
        ),
        b'{' => map(object_matcher(input, flavor), MatchValue::Match),
        b'(' => map(proposition_matcher(input, flavor), MatchValue::Proposition),
        _ => map(
            literal(
                input,
                "a pattern value: a ?variable, a :parameter, a literal, an [array], an {object \
             pattern} or a (subject, predicate, object) tuple",
            ),
            MatchValue::Literal,
        ),
    }
}

// ---------------------------------------------------------------------------
// Data values and update expressions
// ---------------------------------------------------------------------------

/// `data_value` — anything that may still carry unbound parameters.
///
/// A bare `?x` is a **handle** here: in a value position a variable names an
/// element the plan created. `?x.field` is a read of that element's own field,
/// which is a different thing and keeps its path.
pub(crate) fn bound_value(input: &str) -> Parsed<'_, BoundValue> {
    match first(input) {
        b':' => map(parameter(input), BoundValue::Param),
        b'?' => map(dot_path_var(input), |path| {
            if path.path.is_empty() {
                BoundValue::Handle(path.var)
            } else {
                BoundValue::Variable(path)
            }
        }),
        b'[' => map(
            list(input, ('[', ']'), TrailingComma::Allowed, bound_value),
            collapse_array,
        ),
        b'{' => map(members(input, false, bound_value), collapse_object),
        _ => map(
            literal(
                input,
                "a value: a literal, a :parameter, a ?handle, an [array] or an {object}",
            ),
            BoundValue::Value,
        ),
    }
}

fn into_literal(value: BoundValue) -> Option<KipValue> {
    match value {
        BoundValue::Value(value) => Some(value),
        _ => None,
    }
}

/// Collapses a fully literal array so an engine with nothing to bind never
/// walks a binding tree.
fn collapse_array(items: Vec<BoundValue>) -> BoundValue {
    if items.iter().any(|v| !matches!(v, BoundValue::Value(_))) {
        return BoundValue::Array(items);
    }
    let literals = items.into_iter().filter_map(into_literal);
    BoundValue::Value(KipValue::Array(literals.collect()))
}

fn collapse_object(entries: Vec<(String, BoundValue)>) -> BoundValue {
    if entries
        .iter()
        .any(|(_, v)| !matches!(v, BoundValue::Value(_)))
    {
        return BoundValue::Object(entries);
    }
    let literals = entries
        .into_iter()
        .filter_map(|(key, value)| Some((key, into_literal(value)?)));
    BoundValue::Value(KipValue::Object(literals.collect()))
}

/// `mutation_value` — a `data_value`, or a deterministic update expression.
pub(crate) fn mutation_value(input: &str) -> Parsed<'_, MutationValue> {
    if call(input).is_some() {
        return map(update_function_call(input), MutationValue::Expr);
    }
    map(bound_value(input), MutationValue::from)
}

/// A call to one of the registered update functions (Spec §59).
fn update_function_call(input: &str) -> Parsed<'_, UpdateExpr> {
    const UPDATE_FUNCTIONS: &[(&str, UpdateFunction)] = &[
        ("ADD", UpdateFunction::Add),
        ("MUL", UpdateFunction::Mul),
        ("CLAMP", UpdateFunction::Clamp),
        ("COALESCE", UpdateFunction::Coalesce),
    ];
    let Some((rest, func)) =
        call(input).and_then(|(rest, name)| Some((rest, named(UPDATE_FUNCTIONS, name)?)))
    else {
        return fail(
            input,
            "a registered update function: ADD, MUL, CLAMP or COALESCE",
        );
    };
    let (rest, args) = list(rest, ('(', ')'), TrailingComma::Allowed, update_expr)?;
    if args.len() != func.arity() {
        return fail(
            input,
            "an update function called with its declared arity: two arguments, or three for CLAMP",
        );
    }
    Ok((rest, UpdateExpr::Function { func, args }))
}

/// An update expression may read only the element being updated; which element
/// that is depends on the statement, so the check happens once the whole
/// `UPDATE` is known (see `kml::guard_update`).
fn update_expr(input: &str) -> Parsed<'_, UpdateExpr> {
    match first(input) {
        b':' => map(parameter(input), UpdateExpr::Param),
        b'?' => map(dot_path_var(input), UpdateExpr::Variable),
        b'-' | b'0'..=b'9' => map(signed_number(input), UpdateExpr::Number),
        _ if call(input).is_some() => update_function_call(input),
        _ => fail(
            input,
            "a number, a :parameter, a field of the target such as ?x.attributes.n, or an update \
             function call",
        ),
    }
}

/// Whether a `-` stands on its own instead of starting a number.
fn is_unary_minus(input: &str) -> bool {
    matches!(input.as_bytes(), [b'-', next, ..] if !next.is_ascii_digit()) || input == "-"
}

/// A number, with the unary-minus spelling folded into the literal.
fn signed_number(input: &str) -> Parsed<'_, Number> {
    if !is_unary_minus(input) {
        return number(input);
    }
    let (rest, operand) = number(trivia(&input[1..]))?;
    // `number` admits only finite values and whole ones within ±(2^53 − 1),
    // so both kinds negate exactly.
    let negated = match operand.as_i64() {
        Some(n) => Some(Number::from(-n)),
        None => operand.as_f64().and_then(|f| Number::from_f64(-f)),
    };
    match negated {
        Some(negated) => Ok((rest, negated)),
        None => fail(input, "a finite number"),
    }
}

// ---------------------------------------------------------------------------
// FILTER expressions
// ---------------------------------------------------------------------------

/// The error a filter that outgrows the nesting budget is rejected with.
const FILTER_TOO_DEEP: &str = "a filter expression within the nesting budget: `!`, unary `-`, `&&` and `||` each nest one \
     level deeper without opening a bracket";

/// `expression` in a `FILTER` position, closed to what a filter can mean.
///
/// Every level below carries an explicit depth, because
/// [`super::MAX_KIP_NESTING_DEPTH`] is enforced by counting brackets and these
/// operators open none: `!!!!…`, `----…` and `a && a && a …` all build an AST
/// exactly as deep as they are long. Without a ceiling the recursive descent —
/// and, for the iterative `&&`/`||` chains, the recursive `Drop` of the tree
/// they build — exhausts the stack, which aborts the process rather than
/// failing the one request.
pub(crate) fn filter_expression(input: &str) -> Parsed<'_, FilterExpression> {
    map(filter_chain(input, 0, LogicalOperator::Or), |(expr, _)| {
        expr
    })
}

// Parentheses start a new chain but leave the inner tree intact. Carry the
// height of its binary operators so grouping cannot stack unlimited chains.
type FilterTree = (FilterExpression, usize);

/// `||` over `&&` over single conditions, each chain leaning left.
fn filter_chain(input: &str, depth: usize, operator: LogicalOperator) -> Parsed<'_, FilterTree> {
    let symbol = match operator {
        LogicalOperator::Or => "||",
        LogicalOperator::And => "&&",
    };
    let operand = |input| match operator {
        LogicalOperator::Or => filter_chain(input, depth, LogicalOperator::And),
        LogicalOperator::And => filter_unary(input, depth),
    };
    let (mut rest, (mut left, mut height)) = operand(input)?;
    let mut terms = depth;
    while let Some(next) = trivia(rest).strip_prefix(symbol) {
        terms += 1;
        if terms > MAX_KIP_NESTING_DEPTH {
            return fail(next, FILTER_TOO_DEEP);
        }
        let (rest_after, (right, right_height)) = operand(trivia(next))?;
        height = height.max(right_height) + 1;
        // Allow both precedence levels a full chain on the same path.
        if height > 2 * MAX_KIP_NESTING_DEPTH {
            return fail(next, FILTER_TOO_DEEP);
        }
        left = FilterExpression::Logical {
            left: Box::new(left),
            operator,
            right: Box::new(right),
        };
        rest = rest_after;
    }
    Ok((rest, (left, height)))
}

fn filter_unary(input: &str, depth: usize) -> Parsed<'_, FilterTree> {
    if depth >= MAX_KIP_NESTING_DEPTH {
        return fail(input, FILTER_TOO_DEEP);
    }
    if let Some(rest) = input.strip_prefix('!') {
        return map(filter_unary(trivia(rest), depth + 1), |(inner, height)| {
            (FilterExpression::Not(Box::new(inner)), height)
        });
    }
    if call(input).is_some() {
        return map(filter_function_call(input, depth), |expr| (expr, 0));
    }
    let comparison = || map(filter_comparison(input, depth), |expr| (expr, 0));
    if !input.starts_with('(') {
        return comparison();
    }
    // The one place the next token does not decide: `(` regroups conditions or
    // wraps one operand, and only what follows tells. Reading an operand again
    // is linear, so nested groups stay cheap.
    let group = || {
        let (rest, ()) = symbol(input, '(')?;
        let (rest, inner) = filter_chain(rest, depth + 1, LogicalOperator::Or)?;
        let (rest, ()) = symbol(rest, ')')?;
        Ok((rest, inner))
    };
    group().or_else(|err: SyntaxError<'_>| comparison().map_err(|other| err.or_further(other)))
}

/// `operand comparison_operator operand`
fn filter_comparison(input: &str, depth: usize) -> Parsed<'_, FilterExpression> {
    // Longer spellings first: `<=` is not `<` and a stray `=`.
    const OPERATORS: [(&str, ComparisonOperator); 6] = [
        ("==", ComparisonOperator::Equal),
        ("!=", ComparisonOperator::NotEqual),
        ("<=", ComparisonOperator::LessEqual),
        (">=", ComparisonOperator::GreaterEqual),
        ("<", ComparisonOperator::LessThan),
        (">", ComparisonOperator::GreaterThan),
    ];
    let (rest, left) = filter_operand(input, depth)?;
    let rest = trivia(rest);
    let Some((rest, operator)) = OPERATORS
        .iter()
        .find_map(|(symbol, operator)| Some((rest.strip_prefix(symbol)?, *operator)))
    else {
        return fail(
            rest,
            "a comparison: ==, !=, <, <=, > or >= after the first operand",
        );
    };
    let (rest, right) = filter_operand(trivia(rest), depth)?;
    Ok((
        rest,
        FilterExpression::Comparison {
            left,
            operator,
            right,
        },
    ))
}

fn filter_function_call(input: &str, depth: usize) -> Parsed<'_, FilterExpression> {
    const FILTER_FUNCTIONS: &[(&str, FilterFunction)] = &[
        ("CONTAINS", FilterFunction::Contains),
        ("STARTS_WITH", FilterFunction::StartsWith),
        ("ENDS_WITH", FilterFunction::EndsWith),
        ("REGEX", FilterFunction::Regex),
        ("IN", FilterFunction::In),
        ("IS_NULL", FilterFunction::IsNull),
        ("IS_NOT_NULL", FilterFunction::IsNotNull),
        ("IS_LITERAL", FilterFunction::IsLiteral),
        ("IS_ELEMENT", FilterFunction::IsElement),
        ("IS_KIND", FilterFunction::IsKind),
        ("LITERAL_TYPE", FilterFunction::LiteralType),
    ];
    let Some((rest, func)) =
        call(input).and_then(|(rest, name)| Some((rest, named(FILTER_FUNCTIONS, name)?)))
    else {
        return fail(
            input,
            "a registered filter function: CONTAINS, STARTS_WITH, ENDS_WITH, REGEX, IN, IS_NULL, \
             IS_NOT_NULL, IS_LITERAL, IS_ELEMENT, IS_KIND or LITERAL_TYPE",
        );
    };
    map(
        list(rest, ('(', ')'), TrailingComma::Allowed, |i| {
            filter_operand(i, depth + 1)
        }),
        |args| FilterExpression::Function { func, args },
    )
}

/// One side of a comparison, or one argument of a filter function.
fn filter_operand(input: &str, depth: usize) -> Parsed<'_, FilterOperand> {
    if depth >= MAX_KIP_NESTING_DEPTH {
        return fail(input, FILTER_TOO_DEEP);
    }
    match first(input) {
        b':' => map(parameter(input), FilterOperand::Param),
        b'?' => map(dot_path_var(input), FilterOperand::Variable),
        // A trailing comma is legal in a JSON-value position but not here: a
        // filter list is an operand list, and only the source says which was
        // written.
        b'[' => map(
            list(input, ('[', ']'), TrailingComma::Refused, |i| {
                filter_operand(i, depth + 1)
            }),
            FilterOperand::List,
        ),
        b'{' => match bound_value(input)? {
            (rest, BoundValue::Value(value)) => Ok((rest, FilterOperand::Literal(value))),
            _ => fail(input, "a filter operand with no unbound parameters"),
        },
        b'(' => {
            let (rest, ()) = symbol(input, '(')?;
            let (rest, operand) = filter_operand(rest, depth + 1)?;
            let (rest, ()) = symbol(rest, ')')?;
            Ok((rest, operand))
        }
        b'-' if is_unary_minus(input) => {
            map(filter_operand(trivia(&input[1..]), depth + 1), |operand| {
                FilterOperand::Negate(Box::new(operand))
            })
        }
        _ => map(
            literal(
                input,
                "a filter operand: a ?variable or one of its fields, a :parameter, a literal or a \
             [list]",
            ),
            FilterOperand::Literal,
        ),
    }
}

// ---------------------------------------------------------------------------
// WHERE blocks
// ---------------------------------------------------------------------------

/// `where_block = "{" { where_clause } "}"`
pub(crate) fn where_block(input: &str, flavor: Flavor) -> Parsed<'_, Vec<WhereClause>> {
    block(input, |i| where_clause(i, flavor))
}

fn where_clause(input: &str, flavor: Flavor) -> Parsed<'_, WhereClause> {
    type Nested = fn(Vec<WhereClause>) -> WhereClause;
    const NESTED: &[(&[&str], Nested)] = &[
        (&["NOT"], WhereClause::Not),
        (&["OPTIONAL"], WhereClause::Optional),
        (&["UNION"], WhereClause::Union),
    ];
    match first(input) {
        b'?' => {
            let (rest, name) = variable(input)?;
            return bound_clause(trivia(rest), name, flavor);
        }
        b'(' => return proposition_clause(input, None, flavor),
        _ => {}
    }
    if let Some((rest, build)) = eat_one_of(input, NESTED) {
        return map(where_block(rest, flavor), build);
    }
    if let Some(rest) = eat(input, &["FILTER"]) {
        return filter_clause(rest);
    }
    if let Some(rest) = eat(input, &["PROPOSITION"]) {
        return proposition_clause(rest, None, flavor);
    }
    if let Some(rest) = eat(input, &["STRUCTURAL"]) {
        return structural_clause(rest, None, flavor);
    }
    fail(
        input,
        "a pattern — ?x {...}, ?x KIND {...} or (subject, \"predicate\", object) — or FILTER, \
         NOT, OPTIONAL, UNION, PROPOSITION, STRUCTURAL, or `}`",
    )
}

/// What follows the `?v` a pattern binds.
///
/// `?v {...}` with no keyword is a Concept pattern too (Spec §43.1): the
/// keyword is optional exactly there.
fn bound_clause(input: &str, variable: String, flavor: Flavor) -> Parsed<'_, WhereClause> {
    type Keyed = fn(String, ObjectMatcher) -> WhereClause;
    const CONCEPT: Keyed = |variable, matcher| WhereClause::Concept { variable, matcher };
    const KEYED: &[(&[&str], Keyed)] = &[
        (&["CONCEPT"], CONCEPT),
        (&["ASSERTION"], |variable, matcher| WhereClause::Assertion {
            variable,
            matcher,
        }),
        (&["EVIDENCE"], |variable, matcher| WhereClause::Evidence {
            variable,
            matcher,
        }),
        (&["ACTIVITY"], |variable, matcher| WhereClause::Activity {
            variable,
            matcher,
        }),
    ];
    let keyed = match first(input) {
        b'{' => Some((input, CONCEPT)),
        b'(' => return proposition_clause(input, Some(variable), flavor),
        _ => eat_one_of(input, KEYED),
    };
    if let Some((rest, build)) = keyed {
        return map(object_matcher(rest, flavor), |matcher| {
            build(variable, matcher)
        });
    }
    if let Some(rest) = eat(input, &["PROPOSITION"]) {
        return proposition_clause(rest, Some(variable), flavor);
    }
    if let Some(rest) = eat(input, &["STRUCTURAL"]) {
        return structural_clause(rest, Some(variable), flavor);
    }
    if let Some(rest) = eat(input, &["SEARCH"]) {
        if flavor != Flavor::Kql {
            return fail(
                input,
                "an exact pattern: a Search Pattern is approximate and cannot select mutation or \
                 export targets",
            );
        }
        return map(search_pattern(rest, variable), WhereClause::Search);
    }
    if let Some(rest) = eat(input, &["BELIEF"]) {
        if flavor != Flavor::Kql {
            return fail(
                input,
                "a mutable pattern: BELIEF is a read-only Projection and can never be a mutation \
                 target or an export selector",
            );
        }
        return belief_clause(rest, variable, flavor);
    }
    fail(
        input,
        "what the variable binds: {...}, (subject, \"predicate\", object), or CONCEPT, \
         ASSERTION, EVIDENCE, ACTIVITY, PROPOSITION, STRUCTURAL, SEARCH or BELIEF",
    )
}

fn filter_clause(input: &str) -> Parsed<'_, WhereClause> {
    let (rest, ()) = symbol(input, '(')?;
    let (rest, expression) = filter_expression(rest)?;
    let (rest, ()) = symbol(rest, ')')?;
    Ok((rest, WhereClause::Filter { expression }))
}

fn proposition_clause(
    input: &str,
    variable: Option<String>,
    flavor: Flavor,
) -> Parsed<'_, WhereClause> {
    map(proposition_matcher(input, flavor), |matcher| {
        WhereClause::Proposition { variable, matcher }
    })
}

/// `STRUCTURAL (source, "field", target)`, after the keyword.
fn structural_clause(
    input: &str,
    variable: Option<String>,
    flavor: Flavor,
) -> Parsed<'_, WhereClause> {
    let (rest, ()) = symbol(input, '(')?;
    let (rest, subject) = term(rest, flavor)?;
    let (rest, ()) = symbol(rest, ',')?;
    let (rest, field) = symbol_ref(rest)?;
    let (rest, ()) = symbol(rest, ',')?;
    let (rest, object) = term(rest, flavor)?;
    let (rest, ()) = symbol(rest, ')')?;
    Ok((
        rest,
        WhereClause::Structural {
            variable,
            subject,
            field,
            object,
        },
    ))
}

/// The kind word after `SEARCH`, shared by the META statement and the pattern.
pub(crate) fn search_target(input: &str) -> Parsed<'_, SearchTarget> {
    const TARGETS: &[(&[&str], SearchTarget)] = &[
        (&["CONCEPT"], SearchTarget::Concept),
        (&["PROPOSITION"], SearchTarget::Proposition),
        (&["ASSERTION"], SearchTarget::Assertion),
        (&["EVIDENCE"], SearchTarget::Evidence),
        (&["ACTIVITY"], SearchTarget::Activity),
    ];
    match eat_one_of(input, TARGETS) {
        Some(target) => Ok(target),
        None => fail(
            input,
            "what to search: CONCEPT, PROPOSITION, ASSERTION, EVIDENCE or ACTIVITY",
        ),
    }
}

/// `WITH TYPE`, `WITH PREDICATE`, `MODE`, `THRESHOLD`, in grammar order.
pub(crate) type SearchModifiers = (
    Option<Scalar>,
    Option<Scalar>,
    Option<Scalar>,
    Option<Scalar>,
);

/// The optional modifiers shared by the META `SEARCH` and the Search Pattern.
pub(crate) fn search_modifiers(input: &str) -> Parsed<'_, SearchModifiers> {
    let (input, with_type) = opt_after(input, &["WITH", "TYPE"], scalar)?;
    let (input, with_predicate) = opt_after(input, &["WITH", "PREDICATE"], scalar)?;
    let (input, mode) = opt_after(input, &["MODE"], scalar)?;
    let (input, threshold) = opt_after(input, &["THRESHOLD"], scalar)?;
    Ok((input, (with_type, with_predicate, mode, threshold)))
}

/// `?x SEARCH <KIND> <term> [modifiers] LIMIT <k>` after the `SEARCH` word
/// (Spec §43.8). The LIMIT bounds the candidate set and is required; the
/// pattern takes no CURSOR and no AS OF, which belong to the enclosing FIND.
fn search_pattern(input: &str, variable: String) -> Parsed<'_, SearchPattern> {
    let (input, target) = search_target(input)?;
    let (input, term) = scalar(input)?;
    let (input, (with_type, with_predicate, mode, threshold)) = search_modifiers(input)?;
    let Some(input) = eat(input, &["LIMIT"]) else {
        return fail(
            trivia(input),
            "LIMIT: a Search Pattern requires LIMIT, which bounds the candidate set",
        );
    };
    let (input, limit) = scalar(input)?;
    Ok((
        input,
        SearchPattern {
            variable,
            target,
            term,
            with_type,
            with_predicate,
            mode,
            threshold,
            limit,
        },
    ))
}

/// `BELIEF <target>` or `BELIEF SLOT (subject, predicate [, partition])`,
/// after `BELIEF`.
fn belief_clause(input: &str, variable: String, flavor: Flavor) -> Parsed<'_, WhereClause> {
    let Some(input) = eat(input, &["SLOT"]) else {
        return map(belief_target(input, flavor), |target| WhereClause::Belief {
            variable,
            target,
        });
    };
    let (rest, ()) = symbol(input, '(')?;
    let (rest, subject) = proposition_subject(rest, flavor)?;
    let (rest, ()) = symbol(rest, ',')?;
    let (rest, predicate) = pred_atom(rest)?;
    let (rest, partition) = match symbol(rest, ',') {
        Ok((rest, ())) => map(symbol_ref(trivia(rest)), Some)?,
        Err(_) => (rest, None),
    };
    let (rest, ()) = symbol(rest, ')')?;
    Ok((
        rest,
        WhereClause::BeliefSlot {
            variable,
            subject,
            predicate,
            partition,
        },
    ))
}

/// The operand of a `BELIEF`, which is the Proposition expression slot.
fn belief_target(input: &str, flavor: Flavor) -> Parsed<'_, BeliefTarget> {
    // `BELIEF (?p)` names an already-bound Proposition; the closing paren is
    // what tells it apart from a tuple whose subject happens to be a variable.
    let (inner, ()) = symbol(input, '(')?;
    if inner.starts_with('?') {
        let (rest, name) = variable(inner)?;
        if let Some(rest) = trivia(rest).strip_prefix(')') {
            return Ok((rest, BeliefTarget::Proposition(name)));
        }
    }
    let (rest, matcher) = proposition_matcher(input, flavor)?;
    match matcher {
        PropositionMatcher::Id(id) => Ok((rest, BeliefTarget::Id(id))),
        PropositionMatcher::Tuple(triple) if matches!(triple.predicate, PredTerm::Atom(_)) => {
            Ok((rest, BeliefTarget::Tuple(triple)))
        }
        // Projection must not propagate belief along a path (Spec §45), so the
        // predicate here is always exact, even inside KQL.
        PropositionMatcher::Tuple(_) => fail(
            inner,
            "a BELIEF tuple with one exact predicate: belief does not propagate along a path",
        ),
    }
}

// ---------------------------------------------------------------------------
// The names a tree uses, for the KML validators
// ---------------------------------------------------------------------------

/// Visits every variable a WHERE block binds.
///
/// Filter operands carry a [`DotPathVar`] rather than a bare name and are
/// deliberately skipped: reading `?x.score` inside a FILTER does not bind `?x`.
/// Neither does anything inside a `NOT`, whose variables stay local to it.
pub(crate) fn where_variables<'a>(clauses: &'a [WhereClause], visit: &mut impl FnMut(&'a str)) {
    for clause in clauses {
        match clause {
            WhereClause::Concept { variable, matcher }
            | WhereClause::Assertion { variable, matcher }
            | WhereClause::Evidence { variable, matcher }
            | WhereClause::Activity { variable, matcher } => {
                visit(variable);
                matcher_variables(matcher, visit);
            }
            WhereClause::Proposition { variable, matcher } => {
                variable.iter().for_each(|name| visit(name));
                proposition_variables(matcher, visit);
            }
            WhereClause::Structural {
                variable,
                subject,
                object,
                ..
            } => {
                variable.iter().for_each(|name| visit(name));
                term_variables(subject, visit);
                term_variables(object, visit);
            }
            WhereClause::Belief { variable, target } => {
                visit(variable);
                match target {
                    BeliefTarget::Proposition(name) => visit(name),
                    BeliefTarget::Id(_) => {}
                    BeliefTarget::Tuple(triple) => triple_variables(triple, visit),
                }
            }
            WhereClause::BeliefSlot {
                variable,
                subject,
                predicate,
                partition: _,
            } => {
                visit(variable);
                term_variables(subject, visit);
                pred_atom_variable(predicate, visit);
            }
            WhereClause::Search(pattern) => visit(&pattern.variable),
            WhereClause::Optional(inner) | WhereClause::Union(inner) => {
                where_variables(inner, visit)
            }
            WhereClause::Filter { .. } | WhereClause::Not(_) => {}
        }
    }
}

fn matcher_variables<'a>(matcher: &'a ObjectMatcher, visit: &mut impl FnMut(&'a str)) {
    for value in matcher.values() {
        match_value_variables(value, visit);
    }
}

fn match_value_variables<'a>(value: &'a MatchValue, visit: &mut impl FnMut(&'a str)) {
    match value {
        MatchValue::Variable(name) => visit(name),
        MatchValue::Array(items) => {
            for item in items {
                match_value_variables(item, visit);
            }
        }
        MatchValue::Match(inner) => matcher_variables(inner, visit),
        MatchValue::Proposition(inner) => proposition_variables(inner, visit),
        MatchValue::Param(_) | MatchValue::Literal(_) => {}
    }
}

fn proposition_variables<'a>(matcher: &'a PropositionMatcher, visit: &mut impl FnMut(&'a str)) {
    if let PropositionMatcher::Tuple(triple) = matcher {
        triple_variables(triple, visit);
    }
}

fn triple_variables<'a>(triple: &'a PropositionTriple, visit: &mut impl FnMut(&'a str)) {
    term_variables(&triple.subject, visit);
    term_variables(&triple.object, visit);
    match &triple.predicate {
        PredTerm::Atom(atom) => pred_atom_variable(atom, visit),
        PredTerm::Path(atoms) => {
            for atom in atoms {
                pred_atom_variable(&atom.predicate, visit);
            }
        }
    }
}

pub(crate) fn term_variables<'a>(term: &'a Term, visit: &mut impl FnMut(&'a str)) {
    match term {
        Term::Variable(name) => visit(name),
        Term::Match(matcher) => matcher_variables(matcher, visit),
        Term::Proposition(matcher) => proposition_variables(matcher, visit),
        Term::Param(_) | Term::Literal(_) => {}
    }
}

fn pred_atom_variable<'a>(atom: &'a PredAtom, visit: &mut impl FnMut(&'a str)) {
    if let PredAtom::Variable(name) = atom {
        visit(name);
    }
}

/// How a value names an element: by its handle, or to read one of its fields.
#[derive(Clone, Copy)]
pub(crate) enum Reference<'a> {
    Handle(&'a str),
    Field(&'a DotPathVar),
}

/// Visits every element a value refers to.
pub(crate) fn bound_references<'a>(value: &'a BoundValue, visit: &mut impl FnMut(Reference<'a>)) {
    match value {
        BoundValue::Handle(name) => visit(Reference::Handle(name)),
        BoundValue::Variable(path) => visit(Reference::Field(path)),
        BoundValue::Array(items) => {
            for item in items {
                bound_references(item, visit);
            }
        }
        BoundValue::Object(entries) => {
            for (_, item) in entries {
                bound_references(item, visit);
            }
        }
        BoundValue::Value(_) | BoundValue::Param(_) => {}
    }
}

/// Visits every element a mutation right-hand side refers to.
pub(crate) fn mutation_references<'a>(
    value: &'a MutationValue,
    visit: &mut impl FnMut(Reference<'a>),
) {
    match value {
        MutationValue::Handle(name) => visit(Reference::Handle(name)),
        MutationValue::Variable(path) => visit(Reference::Field(path)),
        MutationValue::Expr(expr) => update_expr_references(expr, visit),
        MutationValue::Array(items) => {
            for item in items {
                bound_references(item, visit);
            }
        }
        MutationValue::Object(entries) => {
            for (_, item) in entries {
                bound_references(item, visit);
            }
        }
        MutationValue::Value(_) | MutationValue::Param(_) => {}
    }
}

fn update_expr_references<'a>(expr: &'a UpdateExpr, visit: &mut impl FnMut(Reference<'a>)) {
    match expr {
        UpdateExpr::Variable(path) => visit(Reference::Field(path)),
        UpdateExpr::Function { args, .. } => {
            for arg in args {
                update_expr_references(arg, visit);
            }
        }
        UpdateExpr::Number(_) | UpdateExpr::Param(_) => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse<T>(f: impl Fn(&str) -> Parsed<'_, T>, input: &str) -> T {
        let (rest, value) = f(input).unwrap_or_else(|e| panic!("failed to parse {input:?}: {e:?}"));
        assert!(rest.trim().is_empty(), "unconsumed input {rest:?}");
        value
    }

    #[test]
    fn keywords_are_case_insensitive_but_literals_are_not() {
        assert!(eat("find(", &["FIND"]).is_some());
        assert!(eat("FiNd(", &["FIND"]).is_some());
        // Glued to an identifier character it is not a keyword at all.
        assert!(eat("FINDX", &["FIND"]).is_none());

        assert_eq!(
            parse(|i| literal(i, "a literal"), "true"),
            KipValue::Bool(true)
        );
        assert!(literal("TRUE", "a literal").is_err());
        assert!(literal("Null", "a literal").is_err());
    }

    #[test]
    fn keywords_double_as_field_names() {
        // Spec examples use `by`, `mode`, `type` and `status` as object keys;
        // rejecting a keyword there would make them unparseable.
        let matcher = parse(
            |i| object_matcher(i, Flavor::Exact),
            r#"{ type: "Person", status: "open", by: ?actor }"#,
        );
        assert_eq!(matcher.len(), 3);
        assert!(matches!(matcher["by"], MatchValue::Variable(_)));
    }

    #[test]
    fn dot_paths_carry_both_step_kinds() {
        let path = parse(dot_path_var, r#"?x.facets["MnemonicState"].salience"#);
        assert_eq!(path.var, "x");
        assert_eq!(
            path.path,
            vec![
                PathStep::Field("facets".into()),
                PathStep::Key("MnemonicState".into()),
                PathStep::Field("salience".into()),
            ]
        );
        assert!(dot_path_var("?x.").is_err());
    }

    #[test]
    fn a_bare_variable_in_a_value_position_is_a_handle() {
        assert_eq!(
            parse(bound_value, "?evidence"),
            BoundValue::Handle("evidence".into())
        );
        assert!(matches!(
            parse(bound_value, "?evidence.observed_at"),
            BoundValue::Variable(_)
        ));
    }

    #[test]
    fn fully_literal_subtrees_collapse_to_one_value() {
        assert_eq!(
            parse(bound_value, r#"[1, "a"]"#),
            BoundValue::Value(KipValue::Array(vec![
                KipValue::Number(Number::from(1)),
                KipValue::String("a".into())
            ]))
        );
        // One unbound leaf keeps the whole shape.
        assert!(matches!(
            parse(bound_value, r#"[1, :p]"#),
            BoundValue::Array(_)
        ));
    }

    #[test]
    fn assignments_reject_engine_owned_and_duplicate_fields() {
        assert!(assignments(r#"{ _system: 1 }"#).is_err());
        assert!(assignments(r#"{ governance: {} }"#).is_err());
        assert!(assignments(r#"{ space_seq: 1 }"#).is_err());
        assert!(assignments(r#"{ a: 1, a: 2 }"#).is_err());
        assert_eq!(parse(assignments, r#"{ a: 1, b: 2 }"#).len(), 2);
        // The refusal names every protected field, not a stale subset.
        for field in PROTECTED_FIELDS {
            assert!(PROTECTED_FIELD_MESSAGE.contains(field), "{field}");
            assert!(
                assignments(&format!("{{ {field}: 1 }}")).is_err(),
                "{field}"
            );
            assert!(
                unset_field_set(&format!("{{ {field} }}")).is_err(),
                "{field}"
            );
        }
        // The first fault by position is the one reported.
        assert_eq!(
            key_fault(["a", "b", "a", "_system"], true),
            Some((2, KeyFault::Duplicate))
        );
        assert_eq!(
            key_fault(["a", "_system", "a"], true),
            Some((1, KeyFault::Protected))
        );
        assert_eq!(key_fault(["_system", "a"], false), None);
    }

    #[test]
    fn duplicate_keys_are_rejected_in_every_block_kind() {
        assert!(object_matcher(r#"{ a: 1, a: 2 }"#, Flavor::Exact).is_err());
        assert!(bound_object(r#"{ a: 1, "a": 2 }"#).is_err());
        assert!(unset_field_set(r#"{ a, a }"#).is_err());
    }

    #[test]
    fn a_single_unquantified_atom_collapses_to_an_exact_predicate() {
        assert_eq!(
            parse(|i| predicate_term(i, Flavor::Kql), r#""treats""#),
            PredTerm::Atom(PredAtom::Literal("treats".into()))
        );
        let path = parse(|i| predicate_term(i, Flavor::Kql), r#""part_of"{1,3}"#);
        assert_eq!(
            path,
            PredTerm::Path(vec![PredPathAtom {
                predicate: PredAtom::Literal("part_of".into()),
                hops: Some(HopRange {
                    min: 1,
                    max: Some(3)
                })
            }])
        );
        // `{2}` and `{2,}` are different quantifiers.
        let exact = parse(|i| predicate_term(i, Flavor::Kql), r#""p"{2}"#);
        let open = parse(|i| predicate_term(i, Flavor::Kql), r#""p"{2,}"#);
        assert_ne!(exact, open);
    }

    #[test]
    fn raw_paths_are_kql_only() {
        assert!(predicate_term(r#""a"|"b""#, Flavor::Kql).is_ok());
        // In the mutation flavor the alternation is simply not part of the
        // predicate, so the `|` is left unconsumed for the caller to reject.
        let (rest, _) = predicate_term(r#""a"|"b""#, Flavor::Exact).unwrap();
        assert_eq!(rest, r#"|"b""#);
    }

    #[test]
    fn proposition_tuples_accept_both_spellings_of_the_slot() {
        assert!(matches!(
            parse(|i| proposition_matcher(i, Flavor::Kql), r#"(id: "P-1")"#),
            PropositionMatcher::Id(_)
        ));
        assert!(matches!(
            parse(
                |i| proposition_matcher(i, Flavor::Kql),
                r#"(?s, "pred", ?o)"#
            ),
            PropositionMatcher::Tuple(_)
        ));
        // `id` is an ordinary identifier, so it stays case-sensitive.
        assert!(proposition_matcher(r#"(ID: "P-1")"#, Flavor::Kql).is_err());
    }

    #[test]
    fn a_proposition_subject_is_never_a_literal() {
        assert!(proposition_subject(r#""Alice""#, Flavor::Kql).is_err());
        assert!(proposition_subject("?alice", Flavor::Kql).is_ok());
    }

    #[test]
    fn where_clauses_dispatch_on_keyword_then_bracket() {
        let clauses = parse(
            |i| where_block(i, Flavor::Kql),
            r#"{
                ?drug {type: "Drug"}
                ?p CONCEPT {name: "x"}
                (?drug, "treats", ?p)
                ?prop PROPOSITION (?drug, "treats", ?p)
                ?a ASSERTION {stance: "support"}
                ?e EVIDENCE {evidence_class: "user_statement"}
                ?act ACTIVITY {activity_class: "import"}
                ?edge STRUCTURAL (?x, "has_step", ?y)
                ?b BELIEF (?prop)
                ?slot BELIEF SLOT (?drug, "treats")
                FILTER(?drug.risk < 3)
                NOT { ?x {type: "Y"} }
                OPTIONAL { ?x {type: "Y"} }
                UNION { ?x {type: "Y"} }
            }"#,
        );
        assert_eq!(clauses.len(), 14);
        assert!(matches!(clauses[0], WhereClause::Concept { .. }));
        assert!(matches!(
            clauses[2],
            WhereClause::Proposition { variable: None, .. }
        ));
        assert!(matches!(clauses[8], WhereClause::Belief { .. }));
        assert!(matches!(
            clauses[9],
            WhereClause::BeliefSlot {
                partition: None,
                ..
            }
        ));
    }

    #[test]
    fn a_belief_slot_may_select_one_partition() {
        fn parse_one(input: &str) -> Option<WhereClause> {
            where_block(input, Flavor::Kql)
                .ok()
                .map(|(_, mut clauses)| clauses.remove(0))
        }
        for (input, expected) in [
            (
                r#"{ ?slot BELIEF SLOT (:alice, "prefers", "color_scheme") }"#,
                SymbolRef::Name("color_scheme".into()),
            ),
            (
                r#"{ ?slot BELIEF SLOT (:alice, "prefers", :partition) }"#,
                SymbolRef::Param("partition".into()),
            ),
        ] {
            let clause = parse_one(input).unwrap();
            let WhereClause::BeliefSlot { partition, .. } = &clause else {
                panic!("expected a slot");
            };
            assert_eq!(partition.as_ref(), Some(&expected));
            let json = serde_json::to_value(&clause).unwrap();
            assert_eq!(serde_json::from_value::<WhereClause>(json).unwrap(), clause);
        }
        // The two-argument tree keeps the wire form it always had.
        let two = parse_one(r#"{ ?slot BELIEF SLOT (:alice, "prefers") }"#).unwrap();
        let json = serde_json::to_value(&two).unwrap();
        assert!(json["BeliefSlot"].get("partition").is_none(), "{json}");
        for refused in [
            r#"{ ?slot BELIEF SLOT (:alice, "prefers", ?x) }"#,
            r#"{ ?slot BELIEF SLOT (:alice, "prefers", ) }"#,
            r#"{ ?slot BELIEF SLOT (:alice, "prefers", "a", "b") }"#,
        ] {
            assert!(parse_one(refused).is_none(), "{refused}");
        }
    }

    #[test]
    fn belief_is_rejected_outside_kql() {
        assert!(where_block(r#"{ ?b BELIEF (?p) }"#, Flavor::Kql).is_ok());
        assert!(where_block(r#"{ ?b BELIEF (?p) }"#, Flavor::Exact).is_err());
    }

    #[test]
    fn belief_accepts_all_three_operand_forms() {
        use crate::ast::BeliefTarget;
        let block = parse(
            |i| where_block(i, Flavor::Kql),
            r#"{ ?b BELIEF (?p) ?c BELIEF (id: "P-1") ?d BELIEF (?s, "pred", ?o) }"#,
        );
        assert!(matches!(
            &block[0],
            WhereClause::Belief {
                target: BeliefTarget::Proposition(_),
                ..
            }
        ));
        assert!(matches!(
            &block[1],
            WhereClause::Belief {
                target: BeliefTarget::Id(_),
                ..
            }
        ));
        assert!(matches!(
            &block[2],
            WhereClause::Belief {
                target: BeliefTarget::Tuple(_),
                ..
            }
        ));
    }

    #[test]
    fn belief_never_walks_a_raw_path() {
        // Spec §45: projection must not propagate belief along a path.
        assert!(where_block(r#"{ ?b BELIEF (?s, "a"|"b", ?o) }"#, Flavor::Kql).is_err());
        assert!(where_block(r#"{ ?b BELIEF (?s, "a"{1,2}, ?o) }"#, Flavor::Kql).is_err());
    }

    #[test]
    fn filters_build_the_closed_expression_tree() {
        use crate::ast::{ComparisonOperator, LogicalOperator};
        let expr = parse(filter_expression, r#"?a.x > 1 && !IS_NULL(?b)"#);
        match expr {
            FilterExpression::Logical {
                operator: LogicalOperator::And,
                left,
                right,
            } => {
                assert!(matches!(
                    *left,
                    FilterExpression::Comparison {
                        operator: ComparisonOperator::GreaterThan,
                        ..
                    }
                ));
                assert!(matches!(*right, FilterExpression::Not(_)));
            }
            other => panic!("unexpected {other:?}"),
        }

        // `!=` must not be split into `!` and `=`.
        assert!(matches!(
            parse(filter_expression, r#"?a != 1"#),
            FilterExpression::Comparison {
                operator: ComparisonOperator::NotEqual,
                ..
            }
        ));
    }

    #[test]
    fn a_filter_list_rejects_the_trailing_comma_a_json_array_allows() {
        assert!(filter_expression(r#"IN(?x, [1, 2])"#).is_ok());
        assert!(filter_expression(r#"IN(?x, [1, 2,])"#).is_err());
        // The same bytes are fine in a JSON-value position.
        assert!(bound_value(r#"[1, 2,]"#).is_ok());
    }

    #[test]
    fn an_unknown_function_is_not_a_filter() {
        assert!(filter_expression(r#"NOT_A_FUNCTION(?x)"#).is_err());
        // Aggregates summarize a solution set; a filter runs per candidate row.
        assert!(filter_expression(r#"COUNT(?x) > 1"#).is_err());
    }

    #[test]
    fn update_functions_check_their_arity() {
        assert!(mutation_value("ADD(?x.n, 1)").is_ok());
        assert!(mutation_value("ADD(?x.n)").is_err());
        assert!(mutation_value("CLAMP(?x.n, 0, 1)").is_ok());
        assert!(mutation_value("CLAMP(?x.n, 0)").is_err());
        assert!(mutation_value("NOPE(?x.n, 1)").is_err());
        // Case-insensitive, like every other registered name.
        assert!(mutation_value("mul(?x.n, 0.9)").is_ok());
    }

    #[test]
    fn negating_unsafe_integers_is_rejected() {
        for input in [
            "--9223372036854775808",
            "-9223372036854775808",
            "-18446744073709551615",
        ] {
            assert!(update_expr(input).is_err(), "{input}");
        }
        assert_eq!(
            parse(update_expr, "-9007199254740991"),
            UpdateExpr::Number(Number::from(-9_007_199_254_740_991i64))
        );
    }

    #[test]
    fn operators_that_open_no_bracket_still_hit_the_nesting_budget() {
        // The input budget counts brackets; `!`, unary `-`, `&&` and `||` nest
        // one level each while opening none, so an unbounded run used to walk
        // the recursive-descent parser (or the tree's Drop) off the stack.
        let deep_not = format!("{}1 == 1", "!".repeat(MAX_KIP_NESTING_DEPTH + 2));
        assert!(filter_expression(&deep_not).is_err());

        let deep_neg = format!("?x > {}1", "-".repeat(MAX_KIP_NESTING_DEPTH + 2));
        assert!(filter_expression(&deep_neg).is_err());

        let long_chain = std::iter::repeat_n("1 == 1", MAX_KIP_NESTING_DEPTH + 2)
            .collect::<Vec<_>>()
            .join(" && ");
        assert!(filter_expression(&long_chain).is_err());

        let long_or = std::iter::repeat_n("1 == 1", MAX_KIP_NESTING_DEPTH + 2)
            .collect::<Vec<_>>()
            .join(" || ");
        assert!(filter_expression(&long_or).is_err());

        // Ordinary filters are nowhere near the ceiling.
        assert!(filter_expression(r#"!(?a.x > 1 && ?b < 2 || IS_NULL(?c))"#).is_ok());
        let ok_chain = std::iter::repeat_n("1 == 1", MAX_KIP_NESTING_DEPTH - 1)
            .collect::<Vec<_>>()
            .join(" && ");
        assert!(filter_expression(&ok_chain).is_ok());
    }

    #[test]
    fn grouping_does_not_reset_the_depth_of_a_logical_chain() {
        let mut expression = "1 == 1".to_string();
        let tail = " && 1 == 1".repeat(MAX_KIP_NESTING_DEPTH - 4);
        for _ in 0..4 {
            expression = format!("({expression}){tail}");
        }
        assert!(filter_expression(&expression).is_err());
    }

    #[test]
    fn hop_quantifiers_must_be_well_ordered() {
        assert!(predicate_term(r#""p"{3,1}"#, Flavor::Kql).is_err());
        assert!(predicate_term(r#""p"{1,3}"#, Flavor::Kql).is_ok());
    }

    #[test]
    fn comments_separate_keywords() {
        let by = &["ORDER", "BY"];
        assert!(eat("ORDER // pick one\n BY", by).is_some());
        assert!(eat("ORDERBY", by).is_none());
    }
}
