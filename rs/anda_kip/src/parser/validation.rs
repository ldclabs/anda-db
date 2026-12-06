//! Shape checks shared by text parsing and transported executable ASTs.
use super::MAX_KIP_NESTING_DEPTH;
use super::common::{Flavor, key_fault};
use crate::KipError;
use crate::ast::*;

/// Maximum structural nesting depth permitted for transported AST subtrees.
const MAX_AST_DEPTH: usize = MAX_KIP_NESTING_DEPTH * 2;
/// Maximum total AST tree depth permitted for a `FILTER` expression
/// (`||` chain + `&&` chain + unary/parenthesized nesting, mirroring `common.rs`).
const MAX_FILTER_TOTAL_DEPTH: usize = MAX_KIP_NESTING_DEPTH * 3;
/// Maximum number of AST nodes visited during a single validation pass.
const MAX_AST_NODES: usize = 65_536;

#[derive(Default)]
struct Budget {
    nodes: usize,
}

impl Budget {
    #[inline]
    fn step(&mut self) -> Result<(), KipError> {
        self.nodes += 1;
        if self.nodes > MAX_AST_NODES {
            return Err(KipError::resource_exhausted(format!(
                "command AST exceeds the {MAX_AST_NODES}-node limit"
            )));
        }
        Ok(())
    }

    #[inline]
    fn check_depth(depth: usize, limit: usize, what: &str) -> Result<(), KipError> {
        if depth > limit {
            return Err(KipError::resource_exhausted(format!(
                "{what} exceeds maximum nesting depth ({limit})"
            )));
        }
        Ok(())
    }
}

/// Iteratively validates nesting depth and node budget of an embedded [`KipValue`].
fn kip_value(root: &KipValue, budget: &mut Budget) -> Result<(), KipError> {
    if !matches!(root, KipValue::Array(_) | KipValue::Object(_)) {
        return budget.step();
    }
    let mut stack = vec![(root, 0usize)];
    while let Some((value, depth)) = stack.pop() {
        budget.step()?;
        Budget::check_depth(depth, MAX_AST_DEPTH, "literal value")?;
        match value {
            KipValue::Array(items) => {
                for item in items {
                    stack.push((item, depth + 1));
                }
            }
            KipValue::Object(entries) => {
                for v in entries.values() {
                    stack.push((v, depth + 1));
                }
            }
            _ => {}
        }
    }
    Ok(())
}

pub(super) fn scalar(value: &Scalar) -> Result<(), KipError> {
    if matches!(
        value,
        Scalar::Literal(KipValue::Array(_) | KipValue::Object(_))
    ) {
        return Err(KipError::invalid_syntax(
            "a scalar literal cannot be an array or object",
        ));
    }
    Ok(())
}

fn scalars<'a>(values: impl IntoIterator<Item = &'a Scalar>) -> Result<(), KipError> {
    values.into_iter().try_for_each(scalar)
}

pub(super) fn bound(value: &BoundValue) -> Result<(), KipError> {
    let mut budget = Budget::default();
    bound_inner(value, 0, &mut budget)
}

fn bound_inner(value: &BoundValue, depth: usize, budget: &mut Budget) -> Result<(), KipError> {
    budget.step()?;
    Budget::check_depth(depth, MAX_AST_DEPTH, "value expression")?;
    match value {
        BoundValue::Value(literal) => kip_value(literal, budget),
        BoundValue::Array(items) => items
            .iter()
            .try_for_each(|item| bound_inner(item, depth + 1, budget)),
        BoundValue::Object(entries) => entries_unique_inner(entries, depth + 1, budget),
        _ => Ok(()),
    }
}

pub(super) fn entries_unique(entries: &[(String, BoundValue)]) -> Result<(), KipError> {
    let mut budget = Budget::default();
    entries_unique_inner(entries, 0, &mut budget)
}

fn entries_unique_inner(
    entries: &[(String, BoundValue)],
    depth: usize,
    budget: &mut Budget,
) -> Result<(), KipError> {
    Budget::check_depth(depth, MAX_AST_DEPTH, "object expression")?;
    if let Some((index, _)) = key_fault(entries.iter().map(|(key, _)| key.as_str()), false) {
        return Err(KipError::invalid_syntax(format!(
            "duplicate object key {:?}",
            entries[index].0
        )));
    }
    entries
        .iter()
        .try_for_each(|(_, value)| bound_inner(value, depth, budget))
}

pub(super) fn bound_object(object: &BoundObject) -> Result<(), KipError> {
    let mut budget = Budget::default();
    bound_object_inner(object, 0, &mut budget)
}

fn bound_object_inner(
    object: &BoundObject,
    depth: usize,
    budget: &mut Budget,
) -> Result<(), KipError> {
    Budget::check_depth(depth, MAX_AST_DEPTH, "object expression")?;
    object
        .values()
        .try_for_each(|value| bound_inner(value, depth + 1, budget))
}

pub(super) fn query(query: &KqlQuery) -> Result<(), KipError> {
    let mut budget = Budget::default();
    if query.find_clause.expressions.is_empty() {
        return Err(KipError::invalid_syntax(
            "FIND needs at least one projection",
        ));
    }
    if query.order_by.as_ref().is_some_and(Vec::is_empty) {
        return Err(KipError::invalid_syntax(
            "ORDER BY needs at least one sort key",
        ));
    }
    if query
        .order_by
        .iter()
        .flatten()
        .any(|item| item.distinct && item.aggregation.is_none())
    {
        return Err(KipError::invalid_syntax(
            "DISTINCT requires an aggregate sort key",
        ));
    }
    if let Some(AsOf::Seq(value)) = &query.as_of {
        scalar(value)?;
    }
    scalars(
        [&query.for_time, &query.limit, &query.cursor]
            .into_iter()
            .flatten(),
    )?;
    if let Some(object) = &query.epistemic {
        bound_object_inner(object, 0, &mut budget)?;
    }
    patterns_inner(&query.where_clauses, Flavor::Kql, 0, &mut budget)
}

pub(super) fn patterns(clauses: &[WhereClause], flavor: Flavor) -> Result<(), KipError> {
    let mut budget = Budget::default();
    patterns_inner(clauses, flavor, 0, &mut budget)
}

fn patterns_inner(
    clauses: &[WhereClause],
    flavor: Flavor,
    depth: usize,
    budget: &mut Budget,
) -> Result<(), KipError> {
    Budget::check_depth(depth, MAX_AST_DEPTH, "WHERE clause")?;
    for clause in clauses {
        budget.step()?;
        match clause {
            WhereClause::Concept { matcher, .. }
            | WhereClause::Assertion { matcher, .. }
            | WhereClause::Evidence { matcher, .. }
            | WhereClause::Activity { matcher, .. } => {
                object_matcher_inner(matcher, flavor, depth + 1, budget)?
            }
            WhereClause::Proposition { matcher, .. } => {
                proposition_inner(matcher, flavor, depth + 1, budget)?
            }
            WhereClause::Structural {
                subject, object, ..
            } => {
                term_inner(subject, flavor, depth + 1, budget)?;
                term_inner(object, flavor, depth + 1, budget)?;
            }
            WhereClause::Not(inner) => {
                if contains_search(inner) {
                    return Err(KipError::invalid_syntax(
                        "a Search Pattern cannot appear inside NOT: a search miss never proves \
                         absence (Spec §66.6)",
                    ));
                }
                patterns_inner(inner, flavor, depth + 1, budget)?;
            }
            WhereClause::Optional(inner) | WhereClause::Union(inner) => {
                patterns_inner(inner, flavor, depth + 1, budget)?
            }
            WhereClause::Search(_) if flavor == Flavor::Exact => {
                return Err(KipError::invalid_syntax(
                    "a Search Pattern is approximate and cannot select mutation or export targets",
                ));
            }
            WhereClause::Search(pattern) => {
                scalars(
                    [
                        Some(&pattern.term),
                        pattern.with_type.as_ref(),
                        pattern.with_predicate.as_ref(),
                        pattern.mode.as_ref(),
                        pattern.threshold.as_ref(),
                        Some(&pattern.limit),
                    ]
                    .into_iter()
                    .flatten(),
                )?;
            }
            WhereClause::Belief { .. } | WhereClause::BeliefSlot { .. }
                if flavor == Flavor::Exact =>
            {
                return Err(KipError::invalid_syntax(
                    "BELIEF cannot be a mutation target or an export selector",
                ));
            }
            WhereClause::Belief { target, .. } => match target {
                BeliefTarget::Tuple(triple) => {
                    if !matches!(triple.predicate, PredTerm::Atom(_)) {
                        return Err(KipError::invalid_syntax("BELIEF needs one exact predicate"));
                    }
                    triple_shape_inner(triple, flavor, depth + 1, budget)?;
                }
                BeliefTarget::Id(value) => scalar(value)?,
                BeliefTarget::Proposition(_) => {}
            },
            WhereClause::BeliefSlot { subject, .. } => {
                proposition_subject_inner(subject, flavor, depth + 1, budget)?
            }
            WhereClause::Filter { expression } => {
                filter_expression(expression, 0, None, 0, 0, budget)?;
            }
        }
    }
    Ok(())
}

fn filter_expression(
    expr: &FilterExpression,
    nesting: usize,
    chain_op: Option<LogicalOperator>,
    chain_len: usize,
    total_depth: usize,
    budget: &mut Budget,
) -> Result<(), KipError> {
    budget.step()?;
    Budget::check_depth(total_depth, MAX_FILTER_TOTAL_DEPTH, "FILTER expression")?;
    match expr {
        FilterExpression::Logical {
            left,
            operator,
            right,
        } => {
            let (next_nesting, next_chain) = match chain_op {
                Some(prev) if prev == *operator => (nesting, chain_len + 1),
                Some(LogicalOperator::And) if *operator == LogicalOperator::Or => (nesting + 1, 1),
                _ => (nesting, 1),
            };
            if next_nesting + next_chain > MAX_KIP_NESTING_DEPTH {
                return Err(KipError::resource_exhausted(format!(
                    "FILTER expression exceeds maximum nesting depth ({MAX_KIP_NESTING_DEPTH})"
                )));
            }
            filter_expression(
                left,
                next_nesting,
                Some(*operator),
                next_chain,
                total_depth + 1,
                budget,
            )?;
            filter_expression(
                right,
                next_nesting,
                Some(*operator),
                next_chain,
                total_depth + 1,
                budget,
            )
        }
        FilterExpression::Not(inner) => {
            if nesting >= MAX_KIP_NESTING_DEPTH {
                return Err(KipError::resource_exhausted(format!(
                    "FILTER expression exceeds maximum nesting depth ({MAX_KIP_NESTING_DEPTH})"
                )));
            }
            filter_expression(inner, nesting + 1, None, 0, total_depth + 1, budget)
        }
        FilterExpression::Comparison { left, right, .. } => {
            if nesting >= MAX_KIP_NESTING_DEPTH {
                return Err(KipError::resource_exhausted(format!(
                    "FILTER expression exceeds maximum nesting depth ({MAX_KIP_NESTING_DEPTH})"
                )));
            }
            filter_operand(left, nesting, total_depth + 1, budget)?;
            filter_operand(right, nesting, total_depth + 1, budget)
        }
        FilterExpression::Function { args, .. } => {
            if nesting >= MAX_KIP_NESTING_DEPTH {
                return Err(KipError::resource_exhausted(format!(
                    "FILTER expression exceeds maximum nesting depth ({MAX_KIP_NESTING_DEPTH})"
                )));
            }
            // Do not enforce `func.arity()` here: engines diagnose arity at
            // runtime using their dedicated error code.
            for arg in args {
                filter_operand(arg, nesting, total_depth + 1, budget)?;
            }
            Ok(())
        }
    }
}

fn filter_operand(
    operand: &FilterOperand,
    depth: usize,
    total_depth: usize,
    budget: &mut Budget,
) -> Result<(), KipError> {
    budget.step()?;
    Budget::check_depth(depth, MAX_KIP_NESTING_DEPTH, "FILTER operand")?;
    Budget::check_depth(total_depth, MAX_FILTER_TOTAL_DEPTH, "FILTER operand")?;
    match operand {
        FilterOperand::Variable(_) | FilterOperand::Param(_) => Ok(()),
        FilterOperand::Literal(value) => kip_value(value, budget),
        FilterOperand::List(items) => items
            .iter()
            .try_for_each(|item| filter_operand(item, depth + 1, total_depth + 1, budget)),
        FilterOperand::Negate(inner) => filter_operand(inner, depth + 1, total_depth + 1, budget),
    }
}

/// Whether a Search Pattern is reachable in these clauses without crossing
/// another `NOT` (which is checked on its own).
///
/// Iterative so a deeply nested transported `WHERE` tree cannot overflow the
/// call stack before depth validation runs.
fn contains_search(clauses: &[WhereClause]) -> bool {
    let mut stack = vec![clauses];
    while let Some(batch) = stack.pop() {
        for clause in batch {
            match clause {
                WhereClause::Search(_) => return true,
                WhereClause::Optional(inner) | WhereClause::Union(inner) => stack.push(inner),
                _ => {}
            }
        }
    }
    false
}

pub(super) fn proposition_subject(value: &Term, flavor: Flavor) -> Result<(), KipError> {
    let mut budget = Budget::default();
    proposition_subject_inner(value, flavor, 0, &mut budget)
}

fn proposition_subject_inner(
    value: &Term,
    flavor: Flavor,
    depth: usize,
    budget: &mut Budget,
) -> Result<(), KipError> {
    if matches!(value, Term::Literal(_)) {
        return Err(KipError::invalid_syntax(
            "a Proposition subject must be an Element reference, never a Literal",
        ));
    }
    term_inner(value, flavor, depth, budget)
}

fn proposition_inner(
    value: &PropositionMatcher,
    flavor: Flavor,
    depth: usize,
    budget: &mut Budget,
) -> Result<(), KipError> {
    budget.step()?;
    Budget::check_depth(depth, MAX_AST_DEPTH, "proposition matcher")?;
    match value {
        PropositionMatcher::Id(value) => scalar(value),
        PropositionMatcher::Tuple(triple) => triple_shape_inner(triple, flavor, depth + 1, budget),
    }
}

fn triple_shape_inner(
    triple: &PropositionTriple,
    flavor: Flavor,
    depth: usize,
    budget: &mut Budget,
) -> Result<(), KipError> {
    budget.step()?;
    Budget::check_depth(depth, MAX_AST_DEPTH, "proposition triple")?;
    if let PredTerm::Path(atoms) = &triple.predicate {
        if flavor == Flavor::Exact {
            return Err(KipError::invalid_syntax(
                "predicate paths are KQL traversal syntax only",
            ));
        }
        if atoms.is_empty()
            || atoms.iter().any(|atom| {
                atom.hops
                    .is_some_and(|h| h.max.is_some_and(|max| max < h.min))
            })
        {
            return Err(KipError::invalid_syntax(
                "a predicate path needs atoms with ordered hop bounds",
            ));
        }
    }
    proposition_subject_inner(&triple.subject, flavor, depth + 1, budget)?;
    term_inner(&triple.object, flavor, depth + 1, budget)
}

pub(super) fn term(value: &Term, flavor: Flavor) -> Result<(), KipError> {
    let mut budget = Budget::default();
    term_inner(value, flavor, 0, &mut budget)
}

fn term_inner(
    value: &Term,
    flavor: Flavor,
    depth: usize,
    budget: &mut Budget,
) -> Result<(), KipError> {
    budget.step()?;
    Budget::check_depth(depth, MAX_AST_DEPTH, "term")?;
    match value {
        Term::Match(matcher) => object_matcher_inner(matcher, flavor, depth + 1, budget),
        Term::Proposition(matcher) => proposition_inner(matcher, flavor, depth + 1, budget),
        Term::Literal(KipValue::Array(_) | KipValue::Object(_)) => {
            Err(KipError::invalid_syntax("a tuple literal must be scalar"))
        }
        _ => Ok(()),
    }
}

pub(super) fn object_matcher(matcher: &ObjectMatcher, flavor: Flavor) -> Result<(), KipError> {
    let mut budget = Budget::default();
    object_matcher_inner(matcher, flavor, 0, &mut budget)
}

fn object_matcher_inner(
    matcher: &ObjectMatcher,
    flavor: Flavor,
    depth: usize,
    budget: &mut Budget,
) -> Result<(), KipError> {
    budget.step()?;
    Budget::check_depth(depth, MAX_AST_DEPTH, "object matcher")?;
    matcher
        .values()
        .try_for_each(|value| match_value_inner(value, flavor, depth + 1, budget))
}

fn match_value_inner(
    value: &MatchValue,
    flavor: Flavor,
    depth: usize,
    budget: &mut Budget,
) -> Result<(), KipError> {
    budget.step()?;
    Budget::check_depth(depth, MAX_AST_DEPTH, "match value")?;
    match value {
        MatchValue::Literal(literal) => kip_value(literal, budget),
        MatchValue::Array(items) => items
            .iter()
            .try_for_each(|value| match_value_inner(value, flavor, depth + 1, budget)),
        MatchValue::Match(matcher) => object_matcher_inner(matcher, flavor, depth + 1, budget),
        MatchValue::Proposition(matcher) => proposition_inner(matcher, flavor, depth + 1, budget),
        _ => Ok(()),
    }
}

pub(super) fn meta(command: &MetaCommand) -> Result<(), KipError> {
    match command {
        MetaCommand::Describe(target) => match target {
            DescribeTarget::Primer { mode } => scalars(mode)?,
            DescribeTarget::Space { value }
            | DescribeTarget::Trust { value }
            | DescribeTarget::EpistemicPolicy { value } => scalars(value)?,
            DescribeTarget::SchemaEnvironment { as_of } => {
                if let Some(AsOf::Seq(value)) = as_of {
                    scalar(value)?;
                }
            }
            DescribeTarget::Snapshot { as_of, at_time } => {
                if as_of.is_some() && at_time.is_some() {
                    return Err(KipError::invalid_syntax(
                        "DESCRIBE SNAPSHOT takes AS OF SEQ or AT TIME, never both",
                    ));
                }
                if let Some(AsOf::Seq(value)) = as_of {
                    scalar(value)?;
                }
                scalars(at_time)?;
            }
            DescribeTarget::Package(value)
            | DescribeTarget::Type(value)
            | DescribeTarget::Predicate(value)
            | DescribeTarget::Facet(value)
            | DescribeTarget::StructuralField(value)
            | DescribeTarget::Error(value)
            | DescribeTarget::Transaction(value)
            | DescribeTarget::TransactionByIdempotencyKey(value)
            | DescribeTarget::Capsule(value) => scalar(value)?,
            DescribeTarget::Compatibility { from, to } => scalars([from, to])?,
            DescribeTarget::Access { with } => {
                if let Some(object) = with {
                    bound_object(object)?;
                }
            }
            DescribeTarget::Protocol | DescribeTarget::Capabilities => {}
        },
        MetaCommand::List(list) => {
            if (list.target == ListTarget::Dependents) != list.element.is_some()
                || (list.depth.is_some() && list.target != ListTarget::Dependents)
                || (list.status.is_some() && list.target != ListTarget::SchemaPackages)
            {
                return Err(KipError::invalid_syntax(
                    "LIST operands must match its target; DEPENDENTS requires a root",
                ));
            }
            scalars(
                [
                    &list.status,
                    &list.element,
                    &list.depth,
                    &list.limit,
                    &list.cursor,
                ]
                .into_iter()
                .flatten(),
            )?;
        }
        MetaCommand::Search(search) => {
            scalar(&search.term)?;
            scalars(
                [
                    &search.with_type,
                    &search.with_predicate,
                    &search.mode,
                    &search.threshold,
                    &search.as_of_seq,
                    &search.limit,
                    &search.cursor,
                ]
                .into_iter()
                .flatten(),
            )?;
        }
        MetaCommand::Verify { value, .. } | MetaCommand::Preview(PreviewCommand::Kml(value)) => {
            scalar(value)?
        }
        MetaCommand::Validate(command) => {
            scalar(&command.value)?;
            if let Some(object) = &command.options {
                bound_object(object)?;
            }
        }
        MetaCommand::Preview(PreviewCommand::ImportCapsule { capsule, into }) => {
            scalars([capsule, into])?
        }
        MetaCommand::History(history) => match history {
            HistoryCommand::Element {
                value,
                from_seq,
                to_seq,
                limit,
                cursor,
            } => {
                scalar(value)?;
                scalars([from_seq, to_seq, limit, cursor].into_iter().flatten())?;
            }
            HistoryCommand::Space {
                from_seq,
                to_seq,
                limit,
                cursor,
            } => scalars([from_seq, to_seq, limit, cursor].into_iter().flatten())?,
        },
        MetaCommand::Changes(
            ChangesCommand::AfterSeq { seq: value, limit }
            | ChangesCommand::Since {
                cursor: value,
                limit,
            },
        ) => {
            scalar(value)?;
            scalars(limit)?;
        }
        MetaCommand::ExportCapsule(export) => {
            if export.where_clauses.is_empty() {
                return Err(KipError::invalid_syntax(
                    "EXPORT CAPSULE needs at least one selection pattern",
                ));
            }
            patterns(&export.where_clauses, Flavor::Exact)?;
            if let Some(AsOf::Seq(value)) = &export.as_of {
                scalar(value)?;
            }
            if let Some(object) = &export.options {
                bound_object(object)?;
            }
        }
    }
    Ok(())
}
