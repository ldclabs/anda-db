//! META — introspection, grounding, verification, history and export
//! (Spec §63–§69).
//!
//! META is semantically read-only: syntax acceptance never implies access, and
//! nothing here can change durable state.

use super::common::{
    Flavor, bound_object, element_ref, scalar, search_modifiers, search_target, where_block,
};
use super::kql::as_of_clause;
use super::lexer::{Parsed, eat, eat_one_of, fail, map, opt_after, trivia, words};
use crate::ast::{
    ChangesCommand, DescribeTarget, ExportCapsuleCommand, HistoryCommand, ListCommand, ListTarget,
    MetaCommand, PreviewCommand, Scalar, SearchCommand, ValidateCommand, ValidateTarget,
    VerifyTarget,
};

/// Every META command: its opening keywords, and the rule for what follows.
type Rule = for<'a> fn(&'a str) -> Parsed<'a, MetaCommand>;
const COMMANDS: &[(&[&str], Rule)] = &[
    (&["DESCRIBE"], |i| map(describe(i), MetaCommand::Describe)),
    (&["LIST"], |i| map(list(i), MetaCommand::List)),
    (&["SEARCH"], |i| map(search(i), MetaCommand::Search)),
    (&["VERIFY"], verify),
    (&["VALIDATE"], |i| map(validate(i), MetaCommand::Validate)),
    (&["PREVIEW"], |i| map(preview(i), MetaCommand::Preview)),
    (&["HISTORY"], |i| map(history(i), MetaCommand::History)),
    (&["CHANGES"], |i| map(changes(i), MetaCommand::Changes)),
    (&["EXPORT", "CAPSULE"], |i| {
        map(export_capsule(i), MetaCommand::ExportCapsule)
    }),
];

/// The META command `input` opens with, or `None` when it opens with none.
pub(crate) fn command(input: &str) -> Option<Parsed<'_, MetaCommand>> {
    let (rest, rule) = eat_one_of(input, COMMANDS)?;
    Some(rule(rest))
}

/// `[ value ]` where nothing else may follow the command.
fn last_scalar(input: &str) -> Parsed<'_, Option<Scalar>> {
    match trivia(input) {
        "" => Ok(("", None)),
        input => map(scalar(input), Some),
    }
}

// ---------------------------------------------------------------------------
// DESCRIBE
// ---------------------------------------------------------------------------

fn describe(input: &str) -> Parsed<'_, DescribeTarget> {
    type Target = for<'a> fn(&'a str) -> Parsed<'a, DescribeTarget>;
    const TARGETS: &[(&[&str], Target)] = &[
        (&["SCHEMA", "ENVIRONMENT"], |i| {
            map(as_of_clause(i), |as_of| DescribeTarget::SchemaEnvironment {
                as_of,
            })
        }),
        (&["STRUCTURAL", "FIELD"], |i| {
            map(scalar(i), DescribeTarget::StructuralField)
        }),
        (&["EPISTEMIC", "POLICY"], |i| {
            map(last_scalar(i), |value| DescribeTarget::EpistemicPolicy {
                value,
            })
        }),
        (&["PRIMER"], |i| {
            map(opt_after(i, &["MODE"], scalar), |mode| {
                DescribeTarget::Primer { mode }
            })
        }),
        (&["PROTOCOL"], |i| Ok((i, DescribeTarget::Protocol))),
        (&["CAPABILITIES"], |i| Ok((i, DescribeTarget::Capabilities))),
        (&["SPACE"], |i| {
            map(last_scalar(i), |value| DescribeTarget::Space { value })
        }),
        (&["PACKAGE"], |i| map(scalar(i), DescribeTarget::Package)),
        (&["TYPE"], |i| map(scalar(i), DescribeTarget::Type)),
        (&["PREDICATE"], |i| {
            map(scalar(i), DescribeTarget::Predicate)
        }),
        (&["FACET"], |i| map(scalar(i), DescribeTarget::Facet)),
        (&["COMPATIBILITY"], |i| {
            let (i, ()) = words(i, &["FROM"])?;
            let (i, from) = scalar(i)?;
            let (i, ()) = words(i, &["TO"])?;
            map(scalar(i), |to| DescribeTarget::Compatibility { from, to })
        }),
        (&["ERROR"], |i| map(scalar(i), DescribeTarget::Error)),
        (&["TRANSACTION"], |i| {
            match eat(i, &["BY", "IDEMPOTENCY", "KEY"]) {
                Some(i) => map(scalar(i), DescribeTarget::TransactionByIdempotencyKey),
                None => map(scalar(i), DescribeTarget::Transaction),
            }
        }),
        (&["SNAPSHOT"], describe_snapshot),
        (&["CAPSULE"], |i| map(scalar(i), DescribeTarget::Capsule)),
        (&["TRUST"], |i| {
            map(last_scalar(i), |value| DescribeTarget::Trust { value })
        }),
        (&["ACCESS"], |i| {
            map(opt_after(i, &["WITH"], bound_object), |with| {
                DescribeTarget::Access { with }
            })
        }),
    ];
    match eat_one_of(input, TARGETS) {
        Some((rest, target)) => target(rest),
        None => fail(
            input,
            "what to describe: PRIMER, PROTOCOL, CAPABILITIES, SPACE, SCHEMA ENVIRONMENT, \
             PACKAGE, TYPE, PREDICATE, STRUCTURAL FIELD, FACET, COMPATIBILITY, EPISTEMIC POLICY, \
             ERROR, TRANSACTION, SNAPSHOT, CAPSULE, TRUST or ACCESS",
        ),
    }
}

/// `DESCRIBE SNAPSHOT [AS OF SEQ :s | AT TIME :t]` — the snapshot coordinate.
///
/// `AT TIME` is the one place wall-clock time enters cognitive-time
/// addressing: it resolves an instant to the last sequence committed at or
/// before it, and the answer names that sequence, so a later `AS OF SEQ` reads
/// exactly what was described (§68).
fn describe_snapshot(input: &str) -> Parsed<'_, DescribeTarget> {
    let (input, as_of) = as_of_clause(input)?;
    let (input, at_time) = match as_of {
        Some(_) => (input, None),
        None => opt_after(input, &["AT", "TIME"], scalar)?,
    };
    Ok((input, DescribeTarget::Snapshot { as_of, at_time }))
}

// ---------------------------------------------------------------------------
// LIST
// ---------------------------------------------------------------------------

fn list(input: &str) -> Parsed<'_, ListCommand> {
    const TARGETS: &[(&[&str], ListTarget)] = &[
        (&["SCHEMA", "PACKAGES"], ListTarget::SchemaPackages),
        (&["STRUCTURAL", "FIELDS"], ListTarget::StructuralFields),
        (&["EPISTEMIC", "POLICIES"], ListTarget::EpistemicPolicies),
        (&["DEPENDENTS"], ListTarget::Dependents),
        (&["SPACES"], ListTarget::Spaces),
        (&["TYPES"], ListTarget::Types),
        (&["PREDICATES"], ListTarget::Predicates),
        (&["FACETS"], ListTarget::Facets),
    ];
    let Some((input, target)) = eat_one_of(input, TARGETS) else {
        return fail(
            input,
            "what to list: SPACES, SCHEMA PACKAGES, TYPES, PREDICATES, STRUCTURAL FIELDS, \
             FACETS, EPISTEMIC POLICIES or DEPENDENTS",
        );
    };
    let (input, status) = match target {
        ListTarget::SchemaPackages => opt_after(input, &["STATUS"], scalar)?,
        _ => (input, None),
    };
    // §63.5: the element operand is required — a dependents closure with no
    // root is not a shorter question, it is a different one — and the DEPTH
    // bound is optional, defaulting to 1 in the engine.
    let (input, element, depth) = match target {
        ListTarget::Dependents => {
            let (input, element) = scalar(input)?;
            let (input, depth) = opt_after(input, &["DEPTH"], scalar)?;
            (input, Some(element), depth)
        }
        _ => (input, None, None),
    };
    let (input, (limit, cursor)) = paging(input)?;
    Ok((
        input,
        ListCommand {
            target,
            status,
            element,
            depth,
            limit,
            cursor,
        },
    ))
}

/// `paging_clauses = LIMIT v [ CURSOR v ] | CURSOR v`
fn paging(input: &str) -> Parsed<'_, (Option<Scalar>, Option<Scalar>)> {
    let (input, limit) = opt_after(input, &["LIMIT"], scalar)?;
    let (input, cursor) = opt_after(input, &["CURSOR"], scalar)?;
    Ok((input, (limit, cursor)))
}

// ---------------------------------------------------------------------------
// SEARCH
// ---------------------------------------------------------------------------

fn search(input: &str) -> Parsed<'_, SearchCommand> {
    let (input, target) = search_target(input)?;
    let (input, term) = scalar(input)?;
    let (input, (with_type, with_predicate, mode, threshold)) = search_modifiers(input)?;
    let (input, as_of_seq) = opt_after(input, &["AS", "OF", "SEQ"], scalar)?;
    let (input, (limit, cursor)) = paging(input)?;

    Ok((
        input,
        SearchCommand {
            target,
            term,
            with_type,
            with_predicate,
            mode,
            threshold,
            as_of_seq,
            limit,
            cursor,
        },
    ))
}

// ---------------------------------------------------------------------------
// VERIFY / VALIDATE / PREVIEW
// ---------------------------------------------------------------------------

fn verify(input: &str) -> Parsed<'_, MetaCommand> {
    const TARGETS: &[(&[&str], VerifyTarget)] = &[
        (&["SCHEMA", "PACKAGE"], VerifyTarget::SchemaPackage),
        (&["CAPSULE"], VerifyTarget::Capsule),
        (&["RECEIPT"], VerifyTarget::Receipt),
    ];
    let Some((input, target)) = eat_one_of(input, TARGETS) else {
        return fail(input, "what to verify: SCHEMA PACKAGE, CAPSULE or RECEIPT");
    };
    map(scalar(input), |value| MetaCommand::Verify { target, value })
}

fn validate(input: &str) -> Parsed<'_, ValidateCommand> {
    const TARGETS: &[(&[&str], ValidateTarget)] = &[
        (&["SCHEMA", "PACKAGE"], ValidateTarget::SchemaPackage),
        (&["IMPORT", "PLAN"], ValidateTarget::ImportPlan),
        (&["KQL"], ValidateTarget::Kql),
        (&["KML"], ValidateTarget::Kml),
        (&["CAPSULE"], ValidateTarget::Capsule),
    ];
    let Some((input, target)) = eat_one_of(input, TARGETS) else {
        return fail(
            input,
            "what to validate: KQL, KML, SCHEMA PACKAGE, CAPSULE or IMPORT PLAN",
        );
    };
    let (input, value) = scalar(input)?;
    let (input, options) = opt_after(input, &["WITH"], bound_object)?;
    Ok((
        input,
        ValidateCommand {
            target,
            value,
            options,
        },
    ))
}

fn preview(input: &str) -> Parsed<'_, PreviewCommand> {
    if let Some(input) = eat(input, &["KML"]) {
        return map(scalar(input), PreviewCommand::Kml);
    }
    let Some(input) = eat(input, &["IMPORT", "CAPSULE"]) else {
        return fail(input, "what to preview: KML or IMPORT CAPSULE");
    };
    let (input, capsule) = scalar(input)?;
    let (input, ()) = words(input, &["INTO"])?;
    map(scalar(input), |into| PreviewCommand::ImportCapsule {
        capsule,
        into,
    })
}

// ---------------------------------------------------------------------------
// HISTORY / CHANGES
// ---------------------------------------------------------------------------

fn history(input: &str) -> Parsed<'_, HistoryCommand> {
    let (input, element) = match eat(input, &["SPACE"]) {
        Some(input) => (input, None),
        None => match eat(input, &["ELEMENT"]) {
            Some(input) => map(scalar(input), Some)?,
            None => return fail(input, "whose history: ELEMENT or SPACE"),
        },
    };
    let (input, from_seq) = opt_after(input, &["FROM", "SEQ"], scalar)?;
    let (input, to_seq) = opt_after(input, &["TO", "SEQ"], scalar)?;
    let (input, (limit, cursor)) = paging(input)?;
    Ok((
        input,
        match element {
            Some(value) => HistoryCommand::Element {
                value,
                from_seq,
                to_seq,
                limit,
                cursor,
            },
            None => HistoryCommand::Space {
                from_seq,
                to_seq,
                limit,
                cursor,
            },
        },
    ))
}

fn changes(input: &str) -> Parsed<'_, ChangesCommand> {
    if let Some(input) = eat(input, &["AFTER", "SEQ"]) {
        let (input, seq) = scalar(input)?;
        return map(opt_after(input, &["LIMIT"], scalar), |limit| {
            ChangesCommand::AfterSeq { seq, limit }
        });
    }
    let Some(input) = eat(input, &["SINCE"]) else {
        return fail(input, "where the changes start: AFTER SEQ or SINCE");
    };
    let (input, cursor) = scalar(input)?;
    map(opt_after(input, &["LIMIT"], scalar), |limit| {
        ChangesCommand::Since { cursor, limit }
    })
}

// ---------------------------------------------------------------------------
// EXPORT CAPSULE
// ---------------------------------------------------------------------------

fn export_capsule(input: &str) -> Parsed<'_, ExportCapsuleCommand> {
    let (input, target) = element_ref(input)?;
    let (at, ()) = words(input, &["WHERE"])?;
    // BELIEF stays an interpretation primitive, not an export selector, so the
    // selection uses the raw pattern flavor.
    let (input, where_clauses) = where_block(at, Flavor::Exact)?;
    if where_clauses.is_empty() {
        return fail(
            at,
            "at least one selection pattern: an unbounded EXPORT is not a Capsule",
        );
    }
    let (input, options) = opt_after(input, &["WITH"], bound_object)?;
    let (input, as_of) = as_of_clause(input)?;
    Ok((
        input,
        ExportCapsuleCommand {
            target,
            where_clauses,
            options,
            as_of,
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ast::AsOf;
    use crate::parse_meta;

    fn meta(input: &str) -> MetaCommand {
        parse_meta(input).unwrap_or_else(|e| panic!("failed to parse {input:?}: {e}"))
    }

    #[test]
    fn describes_every_operandless_target() {
        assert_eq!(
            meta("DESCRIBE PROTOCOL"),
            MetaCommand::Describe(DescribeTarget::Protocol)
        );
        assert_eq!(
            meta("DESCRIBE CAPABILITIES"),
            MetaCommand::Describe(DescribeTarget::Capabilities)
        );
    }

    #[test]
    fn the_execution_context_and_projection_capability_have_no_statement() {
        // Spec §63.3: the resolved execution context is part of DESCRIBE
        // PRIMER, projection capability part of DESCRIBE CAPABILITIES.
        assert!(parse_meta("DESCRIBE EXECUTION CONTEXT").is_err());
        assert!(parse_meta("DESCRIBE PROJECTION CAPABILITY").is_err());
        // And the SNAPSHOT token statement is gone: a coordinate is described,
        // not issued (§68).
        assert!(parse_meta("SNAPSHOT").is_err());
        assert!(parse_meta("SNAPSHOT AS OF SEQ 3").is_err());
    }

    #[test]
    fn optional_operands_stay_optional() {
        assert_eq!(
            meta("DESCRIBE SPACE"),
            MetaCommand::Describe(DescribeTarget::Space { value: None })
        );
        assert!(matches!(
            meta(r#"DESCRIBE SPACE "space-1""#),
            MetaCommand::Describe(DescribeTarget::Space { value: Some(_) })
        ));
        assert!(matches!(
            meta("DESCRIBE TRUST"),
            MetaCommand::Describe(DescribeTarget::Trust { value: None })
        ));
        assert!(matches!(
            meta("DESCRIBE EPISTEMIC POLICY"),
            MetaCommand::Describe(DescribeTarget::EpistemicPolicy { value: None })
        ));
    }

    #[test]
    fn multi_word_targets_win_over_their_prefixes() {
        assert!(matches!(
            meta("DESCRIBE SCHEMA ENVIRONMENT AS OF SEQ 42"),
            MetaCommand::Describe(DescribeTarget::SchemaEnvironment {
                as_of: Some(AsOf::Seq(_))
            })
        ));
        assert!(matches!(
            meta(r#"DESCRIBE STRUCTURAL FIELD "has_step""#),
            MetaCommand::Describe(DescribeTarget::StructuralField(_))
        ));
    }

    #[test]
    fn a_transaction_is_named_directly_or_by_idempotency_key() {
        assert!(matches!(
            meta(r#"DESCRIBE TRANSACTION "tx-1""#),
            MetaCommand::Describe(DescribeTarget::Transaction(_))
        ));
        assert!(matches!(
            meta(r#"DESCRIBE TRANSACTION BY IDEMPOTENCY KEY "write-1""#),
            MetaCommand::Describe(DescribeTarget::TransactionByIdempotencyKey(_))
        ));
    }

    #[test]
    fn describe_access_takes_an_input_block() {
        let command = meta(r#"DESCRIBE ACCESS WITH { operation: "update", purpose: :why }"#);
        let MetaCommand::Describe(DescribeTarget::Access { with: Some(with) }) = command else {
            panic!("expected DESCRIBE ACCESS WITH");
        };
        assert_eq!(with.len(), 2);
    }

    #[test]
    fn list_dependents_carries_its_root_and_its_bound() {
        // §63.5: the operand names the revised root whose derived cognition is
        // enumerated; DEPTH bounds the closure and defaults engine-side to 1.
        let MetaCommand::List(command) = meta("LIST DEPENDENTS :root DEPTH 2 LIMIT 50") else {
            panic!("expected LIST");
        };
        assert_eq!(command.target, ListTarget::Dependents);
        assert!(command.element.is_some());
        assert!(command.depth.is_some());
        assert!(command.limit.is_some());

        let MetaCommand::List(plain) = meta("LIST DEPENDENTS :root") else {
            panic!("expected LIST");
        };
        assert!(plain.element.is_some());
        assert!(plain.depth.is_none());
    }

    #[test]
    fn list_dependents_without_a_root_is_refused() {
        // A dependents closure with no root is not a shorter question; it is a
        // different one, and answering it with the whole Space would be wrong.
        assert!(parse_meta("LIST DEPENDENTS").is_err());
        assert!(parse_meta("LIST DEPENDENTS LIMIT 10").is_err());
    }

    #[test]
    fn list_paging_accepts_either_spelling() {
        let MetaCommand::List(command) = meta("LIST SCHEMA PACKAGES STATUS :s LIMIT 10 CURSOR :c")
        else {
            panic!("expected LIST");
        };
        assert_eq!(command.target, ListTarget::SchemaPackages);
        assert!(command.status.is_some());
        assert!(command.limit.is_some());
        assert!(command.cursor.is_some());

        let MetaCommand::List(cursor_only) = meta("LIST TYPES CURSOR :c") else {
            panic!("expected LIST");
        };
        assert!(cursor_only.limit.is_none());
        assert!(cursor_only.cursor.is_some());
    }

    #[test]
    fn search_carries_its_whole_option_set() {
        let MetaCommand::Search(command) = meta(
            r#"SEARCH PROPOSITION "dark mode" WITH TYPE "ColorScheme" WITH PREDICATE "prefers"
               MODE "hybrid" THRESHOLD 0.7 AS OF SEQ 100 LIMIT 5 CURSOR :c"#,
        ) else {
            panic!("expected SEARCH");
        };
        assert_eq!(command.target, crate::ast::SearchTarget::Proposition);
        assert!(command.with_type.is_some());
        assert!(command.with_predicate.is_some());
        assert!(command.mode.is_some());
        assert!(command.threshold.is_some());
        assert!(command.as_of_seq.is_some());
        // The kind is gone from the language, not just unimplemented (§43.8).
        assert!(crate::parser::parse_meta(r#"SEARCH COGNITION "x""#).is_err());
    }

    #[test]
    fn verify_and_validate_keep_their_two_word_targets() {
        assert!(matches!(
            meta(r#"VERIFY SCHEMA PACKAGE :pkg"#),
            MetaCommand::Verify {
                target: VerifyTarget::SchemaPackage,
                ..
            }
        ));
        let MetaCommand::Validate(command) = meta(r#"VALIDATE IMPORT PLAN :plan"#) else {
            panic!("expected VALIDATE");
        };
        assert_eq!(command.target, ValidateTarget::ImportPlan);

        let MetaCommand::Validate(with_options) =
            meta(r#"VALIDATE KML :cmd WITH { strict: true }"#)
        else {
            panic!("expected VALIDATE");
        };
        assert!(with_options.options.is_some());
    }

    #[test]
    fn preview_is_frozen_to_its_two_operand_forms() {
        assert!(matches!(
            meta(r#"PREVIEW KML :cmd"#),
            MetaCommand::Preview(PreviewCommand::Kml(_))
        ));
        assert!(matches!(
            meta(r#"PREVIEW IMPORT CAPSULE :c INTO "space-1""#),
            MetaCommand::Preview(PreviewCommand::ImportCapsule { .. })
        ));
        assert!(parse_meta(r#"PREVIEW MERGE :a INTO :b"#).is_err());
    }

    #[test]
    fn history_and_changes_page_independently() {
        assert!(matches!(
            meta(r#"HISTORY ELEMENT "C-1" FROM SEQ 1 TO SEQ 9 LIMIT 5"#),
            MetaCommand::History(HistoryCommand::Element { .. })
        ));
        assert!(matches!(
            meta("HISTORY SPACE LIMIT 5"),
            MetaCommand::History(HistoryCommand::Space { .. })
        ));
        assert!(matches!(
            meta("CHANGES SINCE :cursor LIMIT 100"),
            MetaCommand::Changes(ChangesCommand::Since { .. })
        ));
        assert!(matches!(
            meta("CHANGES AFTER SEQ 42"),
            MetaCommand::Changes(ChangesCommand::AfterSeq { .. })
        ));
    }

    #[test]
    fn describe_snapshot_takes_a_sequence_or_resolves_an_instant() {
        assert!(matches!(
            meta("DESCRIBE SNAPSHOT"),
            MetaCommand::Describe(DescribeTarget::Snapshot {
                as_of: None,
                at_time: None
            })
        ));
        assert!(matches!(
            meta("DESCRIBE SNAPSHOT AS OF SEQ 42"),
            MetaCommand::Describe(DescribeTarget::Snapshot {
                as_of: Some(AsOf::Seq(_)),
                at_time: None
            })
        ));
        // §68: AT TIME is the one place wall-clock time enters cognitive-time
        // addressing, and it answers with the sequence it resolved to.
        assert!(matches!(
            meta(r#"DESCRIBE SNAPSHOT AT TIME "2026-01-01T00:00:00Z""#),
            MetaCommand::Describe(DescribeTarget::Snapshot {
                as_of: None,
                at_time: Some(_)
            })
        ));
        // The removed axes are not a second spelling of AT TIME.
        assert!(parse_meta(r#"DESCRIBE SNAPSHOT AS OF TIME "2026-01-01T00:00:00Z""#).is_err());
        assert!(parse_meta(r#"DESCRIBE SNAPSHOT AS OF TX "tx-1""#).is_err());
        assert!(parse_meta(r#"DESCRIBE SNAPSHOT AS OF SEQ 1 AT TIME :t"#).is_err());
    }

    #[test]
    fn export_selects_raw_state_and_never_belief() {
        let MetaCommand::ExportCapsule(command) = meta(
            r#"EXPORT CAPSULE :out WHERE { ?c CONCEPT {type: "Experience"} } WITH { redact: true } AS OF SEQ 7"#,
        ) else {
            panic!("expected EXPORT CAPSULE");
        };
        assert_eq!(command.where_clauses.len(), 1);
        assert!(command.options.is_some());
        assert!(command.as_of.is_some());

        assert!(parse_meta(r#"EXPORT CAPSULE :out WHERE { ?b BELIEF (?p) }"#).is_err());
        assert!(parse_meta(r#"EXPORT CAPSULE :out WHERE { }"#).is_err());
    }

    #[test]
    fn meta_keywords_are_case_insensitive() {
        assert_eq!(
            meta("describe primer mode \"compact\""),
            MetaCommand::Describe(DescribeTarget::Primer {
                mode: Some(Scalar::Literal(crate::ast::KipValue::String(
                    "compact".into()
                )))
            })
        );
    }
}
