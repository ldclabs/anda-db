//! KQL — the Cognitive Query Language (Spec §42–§50).
//!
//! KQL reads raw cognitive state by default. `BELIEF` is the only clause that
//! interprets it, and it is a read-only Projection: never a mutation target.

use super::common::{Flavor, bound_object, dot_path_var, named, scalar, where_block};
use super::lexer::{
    Parsed, TrailingComma, eat, eat_one_of, expecting, fail, first, identifier, list, map,
    opt_after, symbol, trivia, words,
};
use crate::ast::{
    AggregationFunction, AsOf, DotPathVar, FindClause, FindExpression, KqlQuery, OrderByItem,
    OrderDirection,
};

/// Parses a whole `FIND ... WHERE ...` query, after the `FIND` word.
pub(crate) fn query(input: &str) -> Parsed<'_, KqlQuery> {
    let (rest, expressions) = list(input, ('(', ')'), TrailingComma::Refused, find_expression)?;
    if expressions.is_empty() {
        return fail(input, "at least one projection in FIND( ... )");
    }
    let (input, ()) = words(rest, &["WHERE"])?;
    let (input, where_clauses) = where_block(input, Flavor::Kql)?;

    let (input, as_of) = as_of_clause(input)?;
    let (input, for_time) = opt_after(input, &["FOR", "TIME"], scalar)?;
    let (input, epistemic) = opt_after(input, &["WITH", "EPISTEMIC"], bound_object)?;
    let (input, order_by) = opt_after(input, &["ORDER", "BY"], order_items)?;
    let (input, limit) = opt_after(input, &["LIMIT"], scalar)?;
    let (input, cursor) = opt_after(input, &["CURSOR"], scalar)?;

    Ok((
        input,
        KqlQuery {
            find_clause: FindClause { expressions },
            where_clauses,
            as_of,
            for_time,
            epistemic,
            order_by,
            limit,
            cursor,
        },
    ))
}

/// `[ AS OF SEQ ... ]` — the cognitive history the read runs against (Spec §48.1).
///
/// The sequence is the only historical axis: a transaction id or a wall-clock
/// instant is resolved to one first (`DESCRIBE TRANSACTION`, `DESCRIBE SNAPSHOT
/// AT TIME`), so the read itself names the coordinate it ran against. Shared
/// with META, which uses the same clause on `DESCRIBE SNAPSHOT`, `DESCRIBE
/// SCHEMA ENVIRONMENT` and `EXPORT CAPSULE`.
pub(crate) fn as_of_clause(input: &str) -> Parsed<'_, Option<AsOf>> {
    let Some(input) = eat(input, &["AS", "OF"]) else {
        return Ok((input, None));
    };
    match eat(input, &["SEQ"]) {
        Some(input) => map(scalar(input), |seq| Some(AsOf::Seq(seq))),
        None => fail(
            input,
            "SEQ: AS OF SEQ is the only historical axis — resolve a transaction id through \
             DESCRIBE TRANSACTION and an instant through DESCRIBE SNAPSHOT AT TIME",
        ),
    }
}

/// `projection_expression = aggregate_expression | expression`
///
/// Both spellings must resolve to one variable plus a path: a projection names
/// a column, and an arbitrary expression has no column to name. `FIND` and
/// `ORDER BY` name the same columns, so they read them with the same rule.
fn projection_expression(
    input: &str,
) -> Parsed<'_, (DotPathVar, Option<AggregationFunction>, bool)> {
    const AGGREGATES: &[(&str, AggregationFunction)] = &[
        ("COUNT", AggregationFunction::Count),
        ("SUM", AggregationFunction::Sum),
        ("AVG", AggregationFunction::Avg),
        ("MIN", AggregationFunction::Min),
        ("MAX", AggregationFunction::Max),
    ];
    if first(input) == b'?' {
        return map(dot_path_var(input), |var| (var, None, false));
    }
    let aggregate = identifier(input)
        .ok()
        .and_then(|(rest, name)| Some((rest, named(AGGREGATES, name)?)));
    let Some((rest, func)) = aggregate else {
        return fail(
            input,
            "a ?variable, one of its fields, or an aggregate over one: COUNT, SUM, AVG, MIN or MAX",
        );
    };
    let (rest, ()) = symbol(rest, '(')?;
    let distinct = eat(rest, &["DISTINCT"]);
    let argument = distinct.unwrap_or(rest);
    let (rest, var) = expecting(
        "the aggregated ?variable or field",
        argument,
        dot_path_var(argument),
    )?;
    let (rest, ()) = symbol(rest, ')')?;
    Ok((rest, (var, Some(func), distinct.is_some())))
}

fn find_expression(input: &str) -> Parsed<'_, FindExpression> {
    map(
        projection_expression(input),
        |(var, aggregation, distinct)| match aggregation {
            Some(func) => FindExpression::Aggregation {
                func,
                var,
                distinct,
            },
            None => FindExpression::Variable(var),
        },
    )
}

/// `order_item { "," order_item }`
fn order_items(input: &str) -> Parsed<'_, Vec<OrderByItem>> {
    let mut items = Vec::new();
    let mut input = input;
    loop {
        let (rest, item) = order_item(input)?;
        items.push(item);
        match trivia(rest).strip_prefix(',') {
            Some(next) => input = trivia(next),
            None => return Ok((rest, items)),
        }
    }
}

/// `order_item = projection_expression [ "ASC" | "DESC" ]`
fn order_item(input: &str) -> Parsed<'_, OrderByItem> {
    const DIRECTIONS: &[(&[&str], OrderDirection)] = &[
        (&["ASC"], OrderDirection::Asc),
        (&["DESC"], OrderDirection::Desc),
    ];
    let (rest, (variable, aggregation, distinct)) = projection_expression(input)?;
    let (rest, direction) = eat_one_of(rest, DIRECTIONS).unwrap_or((rest, OrderDirection::Asc));
    Ok((
        rest,
        OrderByItem {
            variable,
            direction,
            aggregation,
            distinct,
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ast::{Scalar, WhereClause};
    use crate::parse_kql;

    fn kql(input: &str) -> KqlQuery {
        parse_kql(input).unwrap_or_else(|e| panic!("failed to parse:\n{input}\n{e}"))
    }

    #[test]
    fn parses_the_full_query_skeleton() {
        let query = kql(r#"
            FIND(?drug.name, COUNT(DISTINCT ?trial))
            WHERE {
                ?drug CONCEPT {type: "Drug"}
                (?drug, "studied_in", ?trial)
                FILTER(?drug.attributes.risk_level < 3)
            }
            AS OF SEQ 4200
            FOR TIME "2026-01-01T00:00:00Z"
            WITH EPISTEMIC { explain: "summary" }
            ORDER BY COUNT(?trial) DESC, ?drug.name
            LIMIT 10
            CURSOR :page
            "#);

        assert_eq!(query.find_clause.expressions.len(), 2);
        assert!(matches!(
            query.find_clause.expressions[1],
            FindExpression::Aggregation {
                func: AggregationFunction::Count,
                distinct: true,
                ..
            }
        ));
        assert!(matches!(query.as_of, Some(AsOf::Seq(_))));
        assert!(query.for_time.is_some());
        assert!(query.epistemic.is_some());

        let order = query.order_by.expect("ORDER BY");
        assert_eq!(order[0].direction, OrderDirection::Desc);
        assert_eq!(order[0].aggregation, Some(AggregationFunction::Count));
        // An unwritten direction is ascending.
        assert_eq!(order[1].direction, OrderDirection::Asc);
        assert_eq!(order[1].aggregation, None);

        assert!(matches!(query.cursor, Some(Scalar::Param(_))));
    }

    #[test]
    fn as_of_and_for_time_are_independent_axes() {
        // Spec §48.3: history basis and world-valid time never imply each other.
        let query = kql(r#"FIND(?x) WHERE { ?x {type: "T"} } AS OF SEQ :seq FOR TIME :t"#);
        assert!(matches!(query.as_of, Some(AsOf::Seq(_))));
        assert!(query.for_time.is_some());

        let only_time = kql(r#"FIND(?x) WHERE { ?x {type: "T"} } FOR TIME :t"#);
        assert!(only_time.as_of.is_none());
        assert!(only_time.for_time.is_some());
    }

    #[test]
    fn the_sequence_is_the_only_historical_axis() {
        // Spec §48.1: a transaction id or an instant resolves to a sequence
        // first, through DESCRIBE TRANSACTION / DESCRIBE SNAPSHOT AT TIME.
        for source in [
            r#"FIND(?x) WHERE { ?x {type: "T"} } AS OF TX "tx-1""#,
            r#"FIND(?x) WHERE { ?x {type: "T"} } AS OF TIME "2026-01-01T00:00:00Z""#,
        ] {
            let err = parse_kql(source).expect_err("not a history axis");
            assert!(err.message.contains("SEQ"), "{err}");
        }
    }

    #[test]
    fn a_malformed_aggregate_is_reported_where_it_breaks() {
        // The projection is committed once the aggregate's name is read, so
        // the error points inside the call rather than at a missing `?var`.
        let err = parse_kql(r#"FIND(COUNT(?x.)) WHERE { ?x {a: 1} }"#).expect_err("truncated path");
        assert!(err.message.contains("column 15"), "{err}");
        assert!(!err.message.contains("a variable such as"), "{err}");
        assert!(parse_kql(r#"find(count(?x)) where { ?x {a: 1} }"#).is_ok());
    }

    #[test]
    fn keywords_are_case_insensitive() {
        let query = kql(r#"find(?x) where { ?x {type: "T"} } limit 5"#);
        assert_eq!(query.where_clauses.len(), 1);
        assert!(query.limit.is_some());
    }

    #[test]
    fn a_projection_must_name_a_column() {
        assert!(parse_kql(r#"FIND("literal") WHERE { ?x {a: 1} }"#).is_err());
        assert!(parse_kql(r#"FIND(1 + 1) WHERE { ?x {a: 1} }"#).is_err());
        assert!(parse_kql(r#"FIND() WHERE { ?x {a: 1} }"#).is_err());
    }

    #[test]
    fn union_is_a_block_not_a_binary_operator() {
        let query = kql(r#"FIND(?x) WHERE { ?x {type: "A"} UNION { ?x {type: "B"} } }"#);
        assert_eq!(query.where_clauses.len(), 2);
        assert!(matches!(query.where_clauses[1], WhereClause::Union(_)));
    }

    #[test]
    fn comments_are_ignored_between_clauses() {
        let query = kql(r#"
            // pick the drug
            FIND(?x) // just the binding
            WHERE {
                // any drug will do
                ?x {type: "Drug"}
            }
            LIMIT 1
            "#);
        assert_eq!(query.where_clauses.len(), 1);
        assert!(query.limit.is_some());
    }
    #[test]
    fn order_by_preserves_distinct_without_changing_plain_key_json() {
        let query = kql(
            "FIND(COUNT(DISTINCT ?x.name)) WHERE { ?x CONCEPT {} } ORDER BY COUNT(DISTINCT ?x.name) DESC, ?x.name",
        );
        let order = query.order_by.unwrap();
        assert!(order[0].distinct);
        assert!(!order[1].distinct);
        let json = serde_json::to_value(&order).unwrap();
        assert_eq!(json[0]["distinct"], true);
        assert!(json[1].get("distinct").is_none());
        let roundtrip: Vec<OrderByItem> = serde_json::from_value(json).unwrap();
        assert_eq!(roundtrip, order);
    }
}
