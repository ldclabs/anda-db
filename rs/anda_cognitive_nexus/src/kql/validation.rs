//! Static variable scopes and expression checks, shared by KQL and raw WHERE.
use super::Context;
use anda_kip::{
    BeliefTarget, FilterExpression, FilterOperand, FindExpression, KipError, KqlQuery, MatchValue,
    ObjectMatcher, PredAtom, PredTerm, PropositionMatcher, Term, WhereClause,
};

/// The variables a block binds, in the column order its solutions carry them.
#[derive(Clone, Default)]
pub(super) struct Scope(pub(super) Vec<String>);

impl Scope {
    pub(super) fn contains(&self, name: &str) -> bool {
        self.0.iter().any(|known| known == name)
    }
    fn insert(&mut self, name: &str) {
        if !self.contains(name) {
            self.0.push(name.to_string());
        }
    }
}

fn visible(name: &str, scope: &Scope) -> Result<(), KipError> {
    if scope.contains(name) {
        Ok(())
    } else {
        Err(KipError::invalid_syntax(format!(
            "?{name} has no visible pattern binding site in this scope"
        )))
    }
}

fn operand(cx: &Context<'_>, arg: &FilterOperand, scope: &Scope) -> Result<(), KipError> {
    match arg {
        FilterOperand::Variable(path) => {
            visible(&path.var, scope)?;
            validate_path(cx, path)
        }
        FilterOperand::List(items) => items.iter().try_for_each(|item| operand(cx, item, scope)),
        FilterOperand::Negate(inner) => operand(cx, inner, scope),
        _ => Ok(()),
    }
}

fn expression(cx: &Context<'_>, expr: &FilterExpression, scope: &Scope) -> Result<(), KipError> {
    match expr {
        FilterExpression::Comparison { left, right, .. } => {
            operand(cx, left, scope)?;
            operand(cx, right, scope)
        }
        FilterExpression::Logical { left, right, .. } => {
            expression(cx, left, scope)?;
            expression(cx, right, scope)
        }
        FilterExpression::Not(inner) => expression(cx, inner, scope),
        FilterExpression::Function { args, .. } => {
            args.iter().try_for_each(|arg| operand(cx, arg, scope))
        }
    }
}

fn matcher(matcher: &ObjectMatcher, scope: &mut Scope) {
    fn value(item: &MatchValue, scope: &mut Scope) {
        match item {
            MatchValue::Variable(name) => {
                scope.insert(name);
            }
            MatchValue::Match(inner) => self::matcher(inner, scope),
            MatchValue::Proposition(inner) => proposition(inner, scope),
            MatchValue::Array(items) => {
                for item in items {
                    value(item, scope);
                }
            }
            _ => {}
        }
    }
    for field in matcher.values() {
        value(field, scope);
    }
}

fn term(term: &Term, scope: &mut Scope) {
    match term {
        Term::Variable(name) => {
            scope.insert(name);
        }
        Term::Match(inner) => matcher(inner, scope),
        Term::Proposition(inner) => proposition(inner, scope),
        _ => {}
    }
}

/// Two endpoints: plain variables take their columns before anything an inline
/// pattern binds, because an inline pattern is joined on afterwards.
fn endpoints(ends: [&Term; 2], predicate: Option<&str>, scope: &mut Scope) {
    for end in ends {
        if let Term::Variable(name) = end {
            scope.insert(name);
        }
    }
    if let Some(name) = predicate {
        scope.insert(name);
    }
    for end in ends {
        term(end, scope);
    }
}

fn proposition(prop: &PropositionMatcher, scope: &mut Scope) {
    if let PropositionMatcher::Tuple(triple) = prop {
        let predicate = match &triple.predicate {
            PredTerm::Atom(PredAtom::Variable(name)) => Some(name.as_str()),
            _ => None,
        };
        endpoints([&triple.subject, &triple.object], predicate, scope);
    }
}

/// Adds the variables one clause binds, whether or not any row reaches it.
pub(super) fn bind_clause(clause: &WhereClause, scope: &mut Scope) {
    match clause {
        WhereClause::Concept {
            variable,
            matcher: fields,
        }
        | WhereClause::Assertion {
            variable,
            matcher: fields,
        }
        | WhereClause::Evidence {
            variable,
            matcher: fields,
        }
        | WhereClause::Activity {
            variable,
            matcher: fields,
        } => {
            scope.insert(variable);
            matcher(fields, scope);
        }
        WhereClause::Proposition { variable, matcher } => {
            if let Some(variable) = variable {
                scope.insert(variable);
            }
            proposition(matcher, scope);
        }
        WhereClause::Structural {
            variable,
            subject,
            object,
            ..
        } => {
            if let Some(variable) = variable {
                scope.insert(variable);
            }
            endpoints([subject, object], None, scope);
        }
        WhereClause::Belief { variable, target } => {
            scope.insert(variable);
            if let BeliefTarget::Tuple(triple) = target {
                proposition(&PropositionMatcher::Tuple(triple.clone()), scope);
            }
        }
        WhereClause::BeliefSlot {
            variable, subject, ..
        } => {
            scope.insert(variable);
            term(subject, scope);
        }
        WhereClause::Search(pattern) => scope.insert(&pattern.variable),
        WhereClause::Filter { .. } | WhereClause::Not(_) => {}
        WhereClause::Optional(inner) | WhereClause::Union(inner) => {
            for clause in inner {
                bind_clause(clause, scope);
            }
        }
    }
}

pub(super) fn validate_block(
    cx: &mut Context<'_>,
    clauses: &[WhereClause],
    incoming: &Scope,
) -> Result<Scope, KipError> {
    let mut scope = incoming.clone();
    for clause in clauses {
        cx.validate_pattern(clause)?;
        match clause {
            WhereClause::Filter { expression: expr } => {
                expression(cx, expr, &scope)?;
                super::filter::validate_expression(cx, expr)?;
            }
            // A projection is about something an earlier pattern identified:
            // one over an unbound variable would range over the whole Space.
            WhereClause::Belief {
                target: BeliefTarget::Proposition(name),
                ..
            } if !scope.contains(name) => {
                return Err(KipError::projection_target_unbound(format!(
                    "?{name} is not bound to a Proposition; BELIEF projects about a \
                     Proposition, so one has to be identified before it can be projected"
                )));
            }
            WhereClause::BeliefSlot {
                subject: Term::Variable(name),
                ..
            } if !scope.contains(name) => {
                return Err(KipError::projection_target_unbounded(format!(
                    "?{name} is unbound, so this would project every slot in the Space; \
                     bind the subject with a pattern first"
                )));
            }
            WhereClause::Not(inner) | WhereClause::Optional(inner) => {
                validate_block(cx, inner, &scope)?;
            }
            WhereClause::Union(inner) => {
                let ambient = Scope(cx.ambient.vars.clone());
                validate_block(cx, inner, &ambient)?;
            }
            _ => {}
        }
        bind_clause(clause, &mut scope);
    }
    Ok(scope)
}

pub(super) fn validate_projection(
    cx: &Context<'_>,
    query: &KqlQuery,
    scope: &Scope,
) -> Result<(), KipError> {
    let grouped = query
        .find_clause
        .expressions
        .iter()
        .any(|expr| matches!(expr, FindExpression::Aggregation { .. }));
    for expr in &query.find_clause.expressions {
        let path = match expr {
            FindExpression::Variable(path) => path,
            FindExpression::Aggregation { var, .. } => var,
        };
        visible(&path.var, scope)?;
        validate_path(cx, path)?;
    }
    for item in query.order_by.iter().flatten() {
        visible(&item.variable.var, scope)?;
        validate_path(cx, &item.variable)?;
        if let Some(func) = item.aggregation {
            if !query.find_clause.expressions.iter().any(|expr| matches!(expr, FindExpression::Aggregation { func: found, var, distinct } if *found == func && *distinct == item.distinct && var == &item.variable)) {
                return Err(KipError::invalid_syntax("an ORDER BY aggregate must also appear in FIND"));
            }
        } else if grouped
            && !query.find_clause.expressions.iter().any(
                |expr| matches!(expr, FindExpression::Variable(path) if path == &item.variable),
            )
        {
            return Err(KipError::invalid_syntax(
                "a grouped ORDER BY value must be a grouping expression in FIND",
            ));
        }
    }
    Ok(())
}

/// A missing Facet value is null; an unknown Schema symbol is a command error.
fn validate_path(cx: &Context<'_>, path: &anda_kip::DotPathVar) -> Result<(), KipError> {
    use anda_kip::PathStep;
    if let [
        PathStep::Field(head) | PathStep::Key(head),
        PathStep::Field(name) | PathStep::Key(name),
        ..,
    ] = path.path.as_slice()
        && head == "facets"
    {
        cx.env.resolve_symbol(
            crate::schema::SymbolKind::Facet,
            name,
            crate::schema::Intent::Read,
        )?;
    }
    Ok(())
}
